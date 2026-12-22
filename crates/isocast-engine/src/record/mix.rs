//! The program mix: audio sources summed into one stereo track with each
//! source's audio filters, gain, mute and balance (leaving out those
//! monitored only, and those only heard as sidechains), plus level meters.

use parking_lot::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::time::Duration;

use isocast_protocol::{AudioSettings, PanLaw, Setup};

use super::engine::Routes;
use super::{AUDIO_CHUNK, AUDIO_JITTER, Packet, SessionControl, Shared};
use crate::audio_filter::{AudioChain, LiveAudioFilters};
use crate::cover::Cover;
use crate::transition::stinger_id;
use crate::{Platform, SAMPLE_RATE, Time};

/// Live jitter budget, retained even when all input has already arrived.
/// Only a stopping recording or an ending mixer can drain complete blocks
/// early; missing input still gets this allowance while draining.
pub(crate) const MIX_DELAY: Duration = Duration::from_millis(200);

/// The transition is part of the program, never a source or a sidechain.
/// Keep its timed PCM across mixer restarts and the live mix's jitter delay:
/// by the time we mix a block the next switch may already have happened.
#[derive(Default)]
pub(crate) struct StingerAudio {
    playing: Option<(String, Time, Time)>,
    chunks: VecDeque<(Time, Vec<f32>)>,
}

impl StingerAudio {
    /// Stop the old play at the exact switch sample, including any audio
    /// the decoder already queued ahead of the switch.
    pub(super) fn switch(&mut self, at: Time, next: Option<(&str, Duration)>) {
        while self.chunks.back().is_some_and(|(pts, _)| *pts >= at) {
            self.chunks.pop_back();
        }
        if let Some((pts, samples)) = self.chunks.back_mut() {
            samples.truncate(at.ticks_since(*pts, SAMPLE_RATE).max(0) as usize * 2);
        }
        self.playing = next.map(|(file, length)| (stinger_id(file), at, at + length));
    }

    pub(crate) fn since(&self, id: &str) -> Option<Time> {
        let (playing, began, _) = self.playing.as_ref()?;
        (playing == id).then_some(*began)
    }

    /// Only the cued play may write, even if a read from an old play
    /// finished late. Clip the last packet to the transition's duration.
    pub(crate) fn push(&mut self, id: &str, began: Time, mut pts: Time, samples: &[f32]) -> bool {
        let Some((playing, start, end)) = &self.playing else {
            return false;
        };
        if playing != id || *start != began || pts < began || pts >= *end {
            return false;
        }
        // As with source inputs, don't turn rounded container timestamps
        // (e.g. WebM milliseconds) into tiny gaps or repeated samples.
        if let Some((at, previous)) = self.chunks.back()
            && *at >= began
        {
            let next = at.add_ticks((previous.len() / 2) as u64, SAMPLE_RATE);
            if pts.ticks_since(next, SAMPLE_RATE).abs() <= AUDIO_JITTER {
                pts = next;
            }
        }
        let count = (end.ticks_since(pts, SAMPLE_RATE).max(0) as usize * 2).min(samples.len());
        // A media reader can deliver slightly overlapping packet stamps.
        // Never add the same sample twice.
        let skip = self.chunks.back().map_or(0, |(at, previous)| {
            (previous.len() as i64 / 2 - pts.ticks_since(*at, SAMPLE_RATE)).max(0) as usize * 2
        });
        if skip < count {
            // Chunks are at most 10 ms. Bound the queue even if the mixer stalls.
            if self.chunks.len() == super::MIX_QUEUE_DEPTH {
                self.chunks.pop_front();
            }
            self.chunks.push_back((
                pts.add_ticks((skip / 2) as u64, SAMPLE_RATE),
                samples[skip..count]
                    .iter()
                    .map(|&s| clean_source_sample(s))
                    .collect(),
            ));
        }
        count == samples.len()
    }

    fn ready(&self, from: Time, until: Time) -> bool {
        let Some((_, began, end)) = self.playing else {
            return true;
        };
        until <= began
            || from >= end
            || self.chunks.back().is_some_and(|(pts, samples)| {
                until.min(end).ticks_since(*pts, SAMPLE_RATE) <= samples.len() as i64 / 2
            })
    }

    /// The monitor and following canvases may read the same PCM in any
    /// order. Retain a bounded tail for slower mixers after main reads it.
    fn mix(&mut self, pts: Time, out: &mut [f32], consume: bool) {
        let mut finished = 0;
        for (at, samples) in &self.chunks {
            let offset = at.ticks_since(pts, SAMPLE_RATE) * 2;
            if offset >= out.len() as i64 {
                break;
            }
            let skip = (-offset).max(0) as usize;
            if skip < samples.len() {
                for (dst, src) in out[offset.max(0) as usize..]
                    .iter_mut()
                    .zip(&samples[skip..])
                {
                    *dst += src;
                }
            }
            if offset + samples.len() as i64 <= -2 * i64::from(SAMPLE_RATE) {
                finished += 1;
            }
        }
        if consume {
            self.chunks.drain(..finished);
            if self.playing.as_ref().is_some_and(|(_, _, end)| {
                end.ticks_since(pts, SAMPLE_RATE) <= out.len() as i64 / 2
            }) {
                self.playing = None;
            }
        }
    }
}

/// Monitoring must not inherit the recording jitter budget: late input is
/// omitted from the monitor rather than holding every audible source back.
pub(super) const MONITOR_DELAY: Duration = Duration::from_millis(40);
const MONITOR_DELAY_SAMPLES: i64 = MONITOR_DELAY.as_millis() as i64 * SAMPLE_RATE as i64 / 1000;

/// The most blocks one pass of the monitor mix ([`Mixer::run_monitor`])
/// sends at once: twice the capture allowance (one more for rounding).
/// Filter lookahead can retain older blocks, but never grows a catch-up
/// batch or its channel; the next pass handles the rest.
pub(super) const MONITOR_BURST: usize =
    (2 * MONITOR_DELAY_SAMPLES / AUDIO_CHUNK as i64) as usize + 1;

/// Above +24 dBFS (`10^(24/20) ≈ 15.85`) is far beyond valid source audio
/// and indicates corrupt samples; sources entering the mix replace such
/// samples (and any NaN/Inf) with silence.
pub(super) const MAX_SOURCE_SAMPLE: f32 = 15.848_932;

/// Reported meter floor and ceiling in dBFS.
pub(super) const MIN_METER_DB: f64 = -120.0;
pub(super) const MAX_METER_DB: f64 = 36.0;
const MAX_METER_LINEAR: f32 = 63.095_734; // 10^(36/20)

/// Whether a raw source sample is finite and within `+24 dBFS`.
#[inline]
pub(super) fn sample_valid(sample: f32) -> bool {
    // `NaN <= x` and `Inf <= x` are both false, so one comparison catches all.
    sample.abs() <= MAX_SOURCE_SAMPLE
}

#[inline]
fn clean_source_sample(sample: f32) -> f32 {
    if sample_valid(sample) { sample } else { 0.0 }
}

#[inline]
fn clean_filtered_sample(sample: f32) -> f32 {
    if sample.abs() <= MAX_METER_LINEAR {
        sample
    } else {
        0.0
    }
}

/// Replace non-finite or above-+24 dBFS samples in `samples` with silence.
/// Zero allocations on the normal (clean) path, and in-place with zero
/// allocations whenever `samples` is uniquely owned. Returns true if any
/// sample was replaced.
pub(super) fn sanitize_source_samples(samples: &mut Arc<[f32]>) -> bool {
    if samples.iter().all(|&sample| sample_valid(sample)) {
        return false;
    }
    if let Some(slice) = Arc::get_mut(samples) {
        for sample in slice {
            if !sample_valid(*sample) {
                *sample = 0.0;
            }
        }
        return true;
    }
    let mut clean = samples.to_vec();
    for sample in &mut clean {
        if !sample_valid(*sample) {
            *sample = 0.0;
        }
    }
    *samples = clean.into();
    true
}

/// Peak and power of the samples since it was last read.
#[derive(Default)]
pub(super) struct Meter(Mutex<(f32, f64, u64)>);

impl Meter {
    pub(super) fn add(&self, samples: &[f32]) {
        self.add_all(samples.iter().copied());
    }

    /// Add samples one by one, like one side of interleaved audio.
    pub(super) fn add_all(&self, samples: impl Iterator<Item = f32>) {
        let mut state = self.0.lock();
        for sample in samples {
            if !sample.is_finite() {
                state.2 += 1;
                continue;
            }
            let abs = sample.abs().min(MAX_METER_LINEAR);
            state.0 = state.0.max(abs);
            state.1 += f64::from(abs) * f64::from(abs);
            state.2 += 1;
        }
    }

    /// Peak and RMS in dBFS and the number of samples, then reset.
    /// No capture arrived in an empty window; only actual zeros are silence.
    pub(super) fn take(&self) -> Option<(f64, f64, u64)> {
        let (peak, power, count) = std::mem::take(&mut *self.0.lock());
        (count > 0).then(|| {
            let rms = (power / count as f64).sqrt();
            (decibels(f64::from(peak)), decibels(rms), count)
        })
    }
}

/// The program mix's meter: interleaved stereo, each channel on its own
/// as well as both together (as `Meter` measures them).
#[derive(Default)]
pub(super) struct StereoMeter {
    channels: Mutex<([f32; 2], [f64; 2], u64)>,
    /// Independent canvases need only a peak for Mic watch. The mixer
    /// never waits for the observer, even while it resets the peak.
    peak_only: Option<AtomicU32>,
}

type StereoLevels = ((f64, f64), [(f64, f64); 2]);

impl StereoMeter {
    pub(super) fn peak_only() -> Self {
        Self {
            peak_only: Some(AtomicU32::new(0)),
            ..Self::default()
        }
    }

    pub(super) fn take_peak(&self) -> Option<f64> {
        let peak = self.peak_only.as_ref()?.swap(0, Ordering::Relaxed);
        Some(decibels(f64::from(f32::from_bits(peak.checked_sub(1)?))))
    }

    /// Add interleaved stereo frames (left, right, left, right…).
    pub(super) fn add(&self, samples: &[f32]) {
        if samples.is_empty() {
            return;
        }
        if let Some(peak) = &self.peak_only {
            let loudest = samples
                .iter()
                .copied()
                .filter(|v| v.is_finite())
                .map(f32::abs)
                .fold(0.0, f32::max);
            // Non-negative finite floats have the same ordering as their bits.
            // Reserve zero for no samples, one for measured digital zero.
            peak.fetch_max(loudest.to_bits() + 1, Ordering::Relaxed);
            return;
        }
        let mut state = self.channels.lock();
        for frame in samples.as_chunks::<2>().0 {
            for (channel, sample) in frame.iter().enumerate() {
                if !sample.is_finite() {
                    continue;
                }
                let abs = sample.abs().min(MAX_METER_LINEAR);
                state.0[channel] = state.0[channel].max(abs);
                state.1[channel] += f64::from(abs) * f64::from(abs);
            }
            state.2 += 1;
        }
    }

    /// Peak and RMS in dBFS since the last call, both channels together
    /// and each (left, right), and reset.
    pub(super) fn take(&self) -> Option<StereoLevels> {
        let (peak, power, frames) = std::mem::take(&mut *self.channels.lock());
        if frames == 0 {
            return None;
        }
        let rms = |power: f64, count: u64| (power / count as f64).sqrt();
        let both = (
            decibels(f64::from(peak[0].max(peak[1]))),
            decibels(rms(power[0] + power[1], frames * 2)),
        );
        let each = [0, 1].map(|c| {
            (
                decibels(f64::from(peak[c])),
                decibels(rms(power[c], frames)),
            )
        });
        Some((both, each))
    }
}

fn decibels(level: f64) -> f64 {
    if !level.is_finite() || level <= 1e-6 {
        MIN_METER_DB
    } else {
        (20.0 * level.log10()).clamp(MIN_METER_DB, MAX_METER_DB)
    }
}

/// Compile membership on setup publication, never by walking a scene on
/// the audio thread. The clock may be another canvas's (follow_main).
struct SceneAudio {
    clock: Arc<SessionControl>,
    scoped: HashSet<String>,
    first: Option<String>,
    /// The scene heard while covered, if it isn't black.
    cover: Option<String>,
    shown: HashMap<String, HashSet<String>>,
}

impl SceneAudio {
    fn new(setup: &Setup, clock: Arc<SessionControl>) -> Option<Self> {
        let scoped: HashSet<_> = setup
            .sources
            .iter()
            .filter(|s| s.audio.follow_scene)
            .map(|s| s.id.clone())
            .collect();
        if scoped.is_empty() {
            return None;
        }
        let shown = setup
            .scenes
            .iter()
            .map(|scene| {
                let sources = scene
                    .shown_sources(&setup.scenes)
                    .into_iter()
                    .filter(|id| scoped.contains(*id))
                    .map(str::to_owned)
                    .collect();
                (scene.id.clone(), sources)
            })
            .collect();
        Some(Self {
            clock,
            scoped,
            first: setup.scenes.first().map(|scene| scene.id.clone()),
            cover: setup.cover_scene().map(|scene| scene.id.clone()),
            shown,
        })
    }

    /// Resolve at the block's timestamp, not at delivery (200 ms later).
    /// Both sides of a transition are on air, but a shared source is
    /// still a single mixer input.
    fn audible(&self, at: Time) -> impl Fn(&str) -> bool + '_ {
        let covered = self.clock.cover.covers(at);
        let air = (!covered).then(|| self.clock.on_air(at)).flatten();
        let scene = match covered {
            true => self.cover.as_deref(),
            false => air.as_ref().map(|a| &*a.scene).or(self.first.as_deref()),
        };
        let current = scene.and_then(|id| self.shown.get(id));
        let previous = air
            .as_ref()
            .and_then(|a| a.from.as_ref())
            .and_then(|from| self.shown.get(&*from.scene));
        move |id| {
            !self.scoped.contains(id)
                || current.is_some_and(|s| s.contains(id))
                || previous.is_some_and(|s| s.contains(id))
        }
    }
}

struct MixPlan<F> {
    from: Time,
    scenes: Option<SceneAudio>,
    cover: Arc<Cover>,
    stinger: Arc<Mutex<StingerAudio>>,
    outputs: Vec<Arc<Routes<F>>>,
}

/// Each canvas owns stable routes even if a live edit means it can no
/// longer share the main mix. Keep recent plans through the jitter window
/// so a visibility edit can't unmute already captured, off-air samples.
pub(super) struct ProgramAudio<F> {
    pub(super) routes: Arc<Routes<F>>,
    plans: Mutex<VecDeque<Arc<MixPlan<F>>>>,
}

impl<F> Default for ProgramAudio<F> {
    fn default() -> Self {
        let routes = Arc::new(Routes::default());
        // The first publication replaces this placeholder.
        let plan = MixPlan {
            from: Time::MAX,
            scenes: None,
            cover: Arc::default(),
            stinger: Arc::default(),
            outputs: vec![routes.clone()],
        };
        Self {
            routes,
            plans: Mutex::new(VecDeque::from([Arc::new(plan)])),
        }
    }
}

impl<F: Clone> ProgramAudio<F> {
    pub(super) fn publish(
        &self,
        setup: &Setup,
        clock: Arc<SessionControl>,
        mut shared: Vec<Arc<Routes<F>>>,
        at: Time,
    ) {
        shared.push(self.routes.clone());
        let plan = Arc::new(MixPlan {
            from: at,
            stinger: clock.stinger_audio.clone(),
            cover: clock.cover.clone(),
            scenes: SceneAudio::new(setup, clock),
            outputs: shared,
        });
        let mut plans = self.plans.lock();
        if plans.back().is_some_and(|last| last.from >= at) {
            plans.pop_back();
        }
        plans.push_back(plan);
        while plans.len() > 1 && plans[1].from < at - MIX_DELAY - Duration::from_millis(20) {
            plans.pop_front();
        }
    }

    fn at(&self, pts: Time) -> Arc<MixPlan<F>> {
        let plans = self.plans.lock();
        plans
            .iter()
            .rev()
            .find(|plan| plan.from <= pts)
            .unwrap_or(&plans[0])
            .clone()
    }

    pub(super) fn audible(&self, id: &str, pts: Time) -> bool {
        self.at(pts)
            .scenes
            .as_ref()
            .is_none_or(|scenes| scenes.audible(pts)(id))
    }

    pub(super) fn source_gap(&self, id: &str, until: Time, duration: Duration) {
        let plan = self.at(until - duration);
        if plan
            .scenes
            .as_ref()
            .is_none_or(|scenes| scenes.audible(until - duration)(id))
        {
            for routes in &plan.outputs {
                routes.source_gap(until, duration);
            }
        }
    }
}

/// One topology edit, sent only when readers change. Track numbers are
/// stable across edits, even when the summation order changes.
pub(super) struct MixEdit {
    pub at: i64,
    /// Track, source, channel count and whether to mix it (vs sidechain).
    pub inputs: Vec<(usize, String, u32, bool)>,
}

const FADE_SAMPLES: usize = SAMPLE_RATE as usize / 200; // 5 ms

/// One source feeding the mix: its audio as stereo frames from sample
/// `start` of the session timeline.
struct Input {
    /// None while playing the buffered tail of a disconnected reader.
    track: Option<usize>,
    from: i64,
    fade_in: usize,
    id: String,
    channels: usize,
    settings: AudioSettings,
    /// Stamp shared by the queued PCM and filter state. Only microphones
    /// have a stamp, including before the first mute.
    mic_cut: Option<i64>,
    off_air: bool,
    frames: VecDeque<[f32; 2]>,
    start: i64,
    /// Its audio filters, run on its frames just before they are mixed.
    chain: AudioChain,
    /// The next session sample its filters take, ahead of the block being
    /// mixed by their latency; `None` to start afresh.
    fed: Option<i64>,
    /// Heard in the mix; otherwise only by other inputs' sidechains.
    mixed: bool,
}

impl Input {
    fn new(track: usize, id: String, channels: u32, settings: AudioSettings, mixed: bool) -> Self {
        Self {
            track: Some(track),
            from: i64::MIN,
            fade_in: 0,
            id,
            channels: channels as usize,
            settings,
            mic_cut: None,
            off_air: false,
            frames: VecDeque::new(),
            start: 0,
            chain: AudioChain::new((channels as usize).clamp(1, 2)),
            fed: None,
            mixed,
        }
    }

    /// The frame at session sample `at`, if it has one.
    fn frame(&self, at: i64) -> Option<&[f32; 2]> {
        let index = usize::try_from(at - self.start).ok()?;
        self.frames.get(index)
    }

    fn frame_mut(&mut self, at: i64) -> Option<&mut [f32; 2]> {
        let index = usize::try_from(at - self.start).ok()?;
        self.frames.get_mut(index)
    }

    /// Its `count` frames from `at` as stereo samples, as a sidechain
    /// hears it (silence where it has none): `None` while it is muted.
    fn sound(&self, at: i64, count: usize) -> Option<Vec<f32>> {
        if self.off_air || self.settings.muted {
            return None;
        }
        let mut sound = Vec::with_capacity(count * 2);
        for t in at..at + count as i64 {
            sound.extend_from_slice(self.frame(t).unwrap_or(&[0.0, 0.0]));
        }
        Some(sound)
    }

    /// Run its filters, in place, on its `count` frames from session
    /// sample `at`. A chain that delays the sound (noise suppression) is
    /// fed that much further ahead, so what comes out lands where it was
    /// captured. A muted input is skipped and starts afresh when unmuted.
    fn filter<'k>(&mut self, at: i64, count: usize, key: &dyn Fn(&str) -> Option<&'k [f32]>) {
        if self.chain.is_empty() || self.off_air || self.settings.muted {
            self.fed = None;
            return;
        }
        let latency = self.chain.latency() as i64;
        let end = at + count as i64 + latency;
        let fed = self.fed.filter(|fed| (at..=end).contains(fed));
        if fed.is_none() {
            // Starting afresh (first, after a gap or a mute).
            self.chain.reset();
        }
        let from = fed.unwrap_or(at);
        let channels = self.channels.clamp(1, 2);
        let mut samples = vec![0.0; (end - from) as usize * channels];
        for (k, frame) in samples.chunks_exact_mut(channels).enumerate() {
            if let Some(stereo) = self.frame(from + k as i64) {
                frame.copy_from_slice(&stereo[..channels]);
            }
        }
        self.chain.process(&mut samples, key);
        for (k, frame) in samples.chunks_exact(channels).enumerate() {
            let t = from + k as i64 - latency;
            if t >= at
                && let Some(stereo) = self.frame_mut(t)
            {
                *stereo = [
                    clean_filtered_sample(frame[0]),
                    clean_filtered_sample(frame[channels - 1]),
                ];
            }
        }
        self.fed = Some(end);
    }

    /// Discard queued speech before adding new PCM: an earlier positive
    /// offset can otherwise also make fresh samples look like overlaps.
    fn sync_cut(&mut self, cut: Option<i64>) {
        if self.mic_cut != cut {
            if self.mic_cut.is_some() {
                self.frames.clear();
                self.fed = None;
                self.chain.clear_history();
            }
            self.mic_cut = cut;
        }
    }

    fn push_raw(&mut self, samples: &[f32], at: i64, cut: Option<i64>) {
        // A stale packet can still be waiting in the reader channel.
        if let (Some(old), Some(current)) = (cut, self.mic_cut)
            && old < current
        {
            return;
        }
        self.sync_cut(cut);
        self.push(samples, at);
    }

    /// Add a chunk captured at session sample `at`, keeping the input
    /// continuous: small timestamp jitter is ignored, gaps become silence,
    /// overlaps are trimmed.
    fn push(&mut self, samples: &[f32], at: i64) {
        let channels = self.channels.max(1);
        // A file or synthetic source may first deliver a packet from
        // before it joined. Never add that pre-roll to the delayed mix.
        let skip = self.from.saturating_sub(at).max(0) as usize;
        if skip >= samples.len() / channels {
            return;
        }
        let samples = &samples[skip * channels..];
        let at = at + skip as i64;
        let stereo = samples.chunks_exact(channels).map(|frame| match frame {
            [mono] => {
                let s = clean_source_sample(*mono);
                [s, s]
            }
            [left, right, ..] => [clean_source_sample(*left), clean_source_sample(*right)],
            [] => [0.0, 0.0],
        });
        let next = self.start + self.frames.len() as i64;
        if self.frames.is_empty() {
            self.start = at;
            self.frames.extend(stereo);
            return;
        }
        if at > next + AUDIO_JITTER {
            let gap = (at - next) as usize;
            self.frames.extend(std::iter::repeat_n([0.0, 0.0], gap));
            self.frames.extend(stereo);
        } else if at < next - AUDIO_JITTER {
            self.frames.extend(stereo.skip((next - at) as usize));
        } else {
            self.frames.extend(stereo);
        }
    }

    /// Drop frames before session sample `at`.
    fn release(&mut self, at: i64) {
        let old = (at - self.start).clamp(0, self.frames.len() as i64) as usize;
        self.frames.drain(..old);
        self.start += old as i64;
        if self.frames.is_empty() {
            self.start = self.start.max(at);
        }
    }
}

/// Which inputs the monitor mix must wait for: those its output depends
/// on. That's every unmuted input heard in the program, and every unmuted
/// input one of those (or of these, in turn) hears through a sidechain of
/// its filters. A muted input is neither mixed, filtered nor heard by a
/// sidechain, and the rest only feed sound that is thrown away.
fn monitor_waits_for(inputs: &[Input]) -> Vec<bool> {
    let mut waits: Vec<bool> = inputs
        .iter()
        .map(|input| {
            !input.off_air && !input.settings.muted && input.mixed && input.settings.in_program()
        })
        .collect();
    let mut changed = true;
    while changed {
        changed = false;
        for (i, input) in inputs.iter().enumerate() {
            if !waits[i] {
                continue;
            }
            for id in input.chain.sidechains() {
                for (j, key) in inputs.iter().enumerate() {
                    if key.id == id && !key.off_air && !key.settings.muted && !waits[j] {
                        waits[j] = true;
                        changed = true;
                    }
                }
            }
        }
    }
    waits
}

pub(super) struct Mixer<F> {
    inputs: Vec<Input>,
    program: Arc<ProgramAudio<F>>,
    /// How balance pans the inputs.
    law: PanLaw,
    /// Audio from the inputs, tagged with the reader's track.
    packets: Receiver<Packet<F>>,
    meter: Arc<StereoMeter>,
    /// Every source's audio filters, and the revision the inputs have.
    filters: Option<(Arc<LiveAudioFilters>, Option<u64>)>,
}

impl<F: Clone> Mixer<F> {
    /// A mix of the sources `inputs` (id, channels, settings), panned by
    /// `law`, receiving their audio on `packets`.
    pub(super) fn new(
        inputs: Vec<(String, u32, AudioSettings)>,
        law: PanLaw,
        packets: Receiver<Packet<F>>,
        meter: Arc<StereoMeter>,
        program: Arc<ProgramAudio<F>>,
    ) -> Self {
        Self {
            program,
            inputs: inputs
                .into_iter()
                .enumerate()
                .map(|(track, (id, channels, settings))| {
                    Input::new(track, id, channels, settings, true)
                })
                .collect(),
            law,
            packets,
            meter,
            filters: None,
        }
    }

    /// Also take source `id`'s audio, only for other inputs' sidechains
    /// (it isn't mixed). Returns its track.
    pub(super) fn add_key(&mut self, id: String, channels: u32, settings: AudioSettings) -> usize {
        self.inputs
            .push(Input::new(self.inputs.len(), id, channels, settings, false));
        self.inputs.len() - 1
    }

    /// Keep the same jitter buffers, DSP history and sample cursor for
    /// continuing readers. Only the retiring reader loses its route.
    fn edit_inputs(&mut self, edit: MixEdit) {
        let mut old = std::mem::take(&mut self.inputs);
        for (track, id, channels, mixed) in edit.inputs {
            let input = if let Some(i) = old.iter().position(|input| input.track == Some(track)) {
                old.swap_remove(i)
            } else {
                let mut input = Input::new(track, id, channels, AudioSettings::default(), mixed);
                input.from = edit.at;
                input.fade_in = FADE_SAMPLES;
                input
            };
            self.inputs.push(input);
        }
        for mut input in old {
            input.track = None;
            input
                .frames
                .truncate((edit.at - input.start).max(0) as usize);
            if input.mixed && !input.frames.is_empty() {
                self.inputs.push(input);
            }
        }
        if let Some((_, revision)) = &mut self.filters {
            *revision = None; // New inputs also need the current filter definitions.
        }
    }

    /// Run the inputs' audio filters, taken from `filters` whenever they
    /// change.
    pub(super) fn set_filters(&mut self, filters: Arc<LiveAudioFilters>) {
        self.filters = Some((filters, None));
        self.update_filters();
    }

    fn update_filters(&mut self) {
        let Some((live, revision)) = &mut self.filters else {
            return;
        };
        let current = live.revision();
        if *revision == Some(current) {
            return;
        }
        *revision = Some(current);
        for input in self.inputs.iter_mut().filter(|input| input.track.is_some()) {
            let latency = input.chain.latency();
            input.chain.set_place(live.place(&input.id, "mix"));
            let prime = input.chain.update(&live.of(&input.id));
            if prime || input.chain.latency() != latency {
                input.fed = None;
            }
        }
    }

    fn gate(&mut self, pts: Time) -> u64 {
        let plan = self.program.at(pts);
        // Stamp before any gate read: a racing Cover invalidates this block.
        let generation = plan.cover.times();
        {
            let audible = plan.scenes.as_ref().map(|scenes| scenes.audible(pts));
            // Check the original capture stamp even after a complete On/Off
            // between blocks. Offsets can change after capture.
            let cut = plan.cover.last_mute();
            for input in &mut self.inputs {
                if input.mic_cut.is_some() {
                    input.sync_cut(Some(cut));
                }
                input.off_air = audible.as_ref().is_some_and(|heard| !heard(&input.id))
                    || (input.mic_cut.is_some() && plan.cover.mutes(pts));
            }
        }
        if plan.cover.covers(pts) {
            // The transition it belongs to has ended.
            plan.stinger.lock().switch(pts, None);
        }
        generation
    }

    /// Mix from session sample `from` until the session ends.
    pub(super) fn run<P: Platform>(
        &mut self,
        platform: &P,
        shared: &Shared,
        from: i64,
        control: Option<&SessionControl>,
        edits: Receiver<MixEdit>,
    ) {
        let epoch = shared.epoch;
        // The next session sample to mix.
        let mut out: i64 = from;
        // Stop may compute at most MIX_DELAY of audio ahead of live delivery.
        // Only recordings get that tail early; a concurrent stream must not
        // receive a burst when another output stops. Keep the same PTS/order.
        type Pending<F> = VecDeque<(
            Time,
            Time,
            u64,
            Arc<[f32]>,
            Option<Arc<[f32]>>,
            Arc<Routes<F>>,
        )>;
        let mut pending = Pending::new();
        let deliver_pending = |pending: &mut Pending<F>, now| {
            // Mixed ahead of its delivery, so a cover may have muted the
            // microphones since. They can't be taken out of a mix again.
            let muted = control.and_then(|control| control.cover.muted_at());
            while pending.front().is_some_and(|(due, ..)| *due <= now) {
                let (_, pts, cover, mut samples, mut vod, outputs) =
                    pending.pop_front().expect("checked");
                if muted.is_some_and(|muted| pts < muted) {
                    samples = vec![0.0; samples.len()].into();
                    vod = vod.map(|_| samples.clone());
                }
                outputs.audio_to(&samples, vod.as_ref(), pts, Some(false), cover, None);
            }
        };
        loop {
            let end = shared.end();
            let last = if end == Time::MAX {
                i64::MAX
            } else {
                end.ticks_since(epoch, SAMPLE_RATE)
            };
            if !pending.is_empty() {
                deliver_pending(&mut pending, platform.now());
            }
            if out >= last && pending.iter().all(|(.., outputs)| outputs.is_empty()) {
                break;
            }
            let packet = self.packets.recv_timeout(Duration::from_millis(5));
            // A new reader is connected only after its edit was sent.
            // Check here so even its very first packet finds its track.
            while let Ok(edit) = edits.try_recv() {
                self.edit_inputs(edit);
            }
            match packet {
                Ok(Packet::Audio {
                    track,
                    samples,
                    pts,
                    mic_cut,
                    ..
                }) => {
                    if let Some(input) = self.inputs.iter_mut().find(|i| i.track == Some(track)) {
                        input.push_raw(&samples, pts.ticks_since(epoch, SAMPLE_RATE), mic_cut);
                    }
                }
                Ok(Packet::Video { .. } | Packet::Skipped { .. } | Packet::AudioGap { .. })
                | Err(RecvTimeoutError::Timeout) => {}
                // Every source has stopped: mix silence until the end.
                Err(RecvTimeoutError::Disconnected) => {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            if let Some(control) = control {
                self.law = control.pan_law();
                for input in self.inputs.iter_mut().filter(|input| input.track.is_some()) {
                    if let Some(settings) = control.audio_settings(&input.id) {
                        input.settings = settings;
                    }
                }
            }
            self.update_filters();
            let block = AUDIO_CHUNK as i64;
            while out < last {
                let count = block.min(last - out) as usize;
                let until = out + count as i64;
                let due = epoch.add_ticks(until as u64, SAMPLE_RATE);
                let pts = epoch.add_ticks(out as u64, SAMPLE_RATE);
                let plan = self.program.at(pts);
                let now = platform.now();
                // Flush older live blocks before publishing any newer one,
                // including after a scheduler stall while receiving input.
                deliver_pending(&mut pending, now);
                if now < due + MIX_DELAY {
                    let draining = end != Time::MAX
                        || control.is_some_and(|control| {
                            // Include the block straddling the final video
                            // boundary; the writer trims its excess samples.
                            epoch.add_ticks(out as u64, SAMPLE_RATE).as_nanos()
                                < control.mix_drain_until.load(Ordering::Acquire)
                        });
                    // Never generate future audio or discard missing input
                    // to finish sooner. Include sidechains and lookahead.
                    let ready = draining
                        && now >= due
                        && !self.inputs.is_empty()
                        && self.inputs.iter().all(|input| {
                            input.track.is_none()
                                || input.start + input.frames.len() as i64
                                    >= until + input.chain.latency() as i64
                        })
                        && plan.stinger.lock().ready(pts, due);
                    if !ready {
                        break;
                    }
                }
                let cover = self.gate(pts);
                let want_vod = control.is_some_and(|c| c.vod_outputs.load(Ordering::Acquire) != 0);
                let (mut samples, mut vod) = self.mix_tracks(out, count, want_vod);
                {
                    let mut stinger = plan.stinger.lock();
                    if let Some(vod) = &mut vod {
                        stinger.mix(pts, vod, false);
                    }
                    stinger.mix(pts, &mut samples, true);
                }
                self.meter.add(&samples);
                let samples: Arc<[f32]> = samples.into();
                // Only a mixer that evaluated exclusions can declare these
                // identical. A late subscriber must never reuse queued live
                // PCM from before it requested an alternate mix.
                let vod = want_vod.then(|| vod.map_or_else(|| samples.clone(), Arc::from));
                for outputs in &plan.outputs {
                    if now < due + MIX_DELAY {
                        if outputs.audio_recordings(&samples, pts) {
                            pending.push_back((
                                due + MIX_DELAY,
                                pts,
                                cover,
                                samples.clone(),
                                vod.clone(),
                                outputs.clone(),
                            ));
                        }
                    } else {
                        outputs.audio_to(&samples, vod.as_ref(), pts, None, cover, None);
                    }
                }
                out += count as i64;
            }
        }
    }

    /// Mix a low-latency copy of the program for live monitoring (WHEP)
    /// from session sample `from`, sending each 10 ms block to `output` as
    /// track 0's audio, until `alive` says to stop or `output` is closed.
    /// A full output skips only this monitor's block. Never used for recordings:
    /// run it on its own `Mixer`, with
    /// its own inputs, filters and meter, so it can't change their mix.
    ///
    /// A block goes out as soon as it is due and every input it depends on
    /// (sidechains and filter lookahead included) has arrived; a late one
    /// gets [`MONITOR_DELAY`] of capture slack in addition to that input's
    /// filter lookahead before missing input becomes silence.
    /// The recording mix retains its separate [`MIX_DELAY`]. Never waits on `output`.
    pub(super) fn run_monitor<P: Platform>(
        &mut self,
        platform: &P,
        epoch: Time,
        from: i64,
        control: &SessionControl,
        output: SyncSender<Packet<F>>,
        mut alive: impl FnMut() -> bool,
    ) {
        // The next session sample to mix.
        let mut out = from;
        while alive() {
            match self.packets.recv_timeout(Duration::from_millis(5)) {
                Ok(Packet::Audio {
                    track,
                    samples,
                    pts,
                    mic_cut,
                    ..
                }) => {
                    if let Some(input) = self.inputs.get_mut(track) {
                        input.push_raw(&samples, pts.ticks_since(epoch, SAMPLE_RATE), mic_cut);
                    }
                }
                Ok(Packet::Video { .. } | Packet::Skipped { .. } | Packet::AudioGap { .. })
                | Err(RecvTimeoutError::Timeout) => {}
                // Every source has stopped: mix silence until told to stop.
                Err(RecvTimeoutError::Disconnected) => {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            self.law = control.pan_law();
            for input in &mut self.inputs {
                if let Some(settings) = control.audio_settings(&input.id) {
                    input.settings = settings;
                }
            }
            self.update_filters();
            if !self.monitor_due(platform.now(), epoch, &mut out, &output) {
                break;
            }
        }
    }

    /// Mix and send the monitor's blocks from session sample `out` that
    /// are ready at `now` (see [`Mixer::run_monitor`]), advancing `out`.
    /// False once `output` is closed; full queues lose monitor audio only.
    fn monitor_due(
        &mut self,
        now: Time,
        epoch: Time,
        out: &mut i64,
        output: &SyncSender<Packet<F>>,
    ) -> bool {
        let block = AUDIO_CHUNK as i64;
        let first = *out;
        let mut cover = self.gate(epoch.add_ticks(first as u64, SAMPLE_RATE));
        let mut waits = monitor_waits_for(&self.inputs);
        let lookahead = self
            .inputs
            .iter()
            .zip(&waits)
            .filter(|(_, waits)| **waits)
            .map(|(input, _)| input.chain.latency() as i64)
            .max()
            .unwrap_or(0);
        // After a stall of more than MONITOR_DELAY past the late-input
        // allowance AND required lookahead, skip ahead. Normal filter latency
        // is not a stall and must not discard otherwise timely capture.
        let behind = now.ticks_since(epoch, SAMPLE_RATE) - MONITOR_DELAY_SAMPLES - lookahead;
        if *out < behind - MONITOR_DELAY_SAMPLES {
            *out += (behind - *out) / block * block;
            for input in &mut self.inputs {
                input.release(*out);
            }
        }
        for _ in 0..MONITOR_BURST {
            let until = *out + block;
            let due = epoch.add_ticks(until as u64, SAMPLE_RATE);
            // Never mix ahead of the clock.
            if now < due {
                return true;
            }
            if *out != first {
                cover = self.gate(epoch.add_ticks(*out as u64, SAMPLE_RATE));
                waits = monitor_waits_for(&self.inputs);
            }
            if self.inputs.iter().zip(&waits).any(|(input, waits)| {
                let needed = until + input.chain.latency() as i64;
                *waits
                    && input.start + (input.frames.len() as i64) < needed
                    && now < epoch.add_ticks(needed as u64, SAMPLE_RATE) + MONITOR_DELAY
            }) {
                return true;
            }
            let pts = epoch.add_ticks(*out as u64, SAMPLE_RATE);
            let plan = self.program.at(pts);
            if now < due + MONITOR_DELAY && !plan.stinger.lock().ready(pts, due) {
                return true;
            }
            let mut samples = self.mix(*out, block as usize);
            plan.stinger.lock().mix(pts, &mut samples, false);
            let packet = Packet::Audio {
                cover,
                mic_cut: None,
                track: 0,
                samples: samples.into(),
                vod: None,
                pts,
            };
            *out = until;
            match output.try_send(packet) {
                Ok(()) | Err(TrySendError::Full(_)) => {}
                Err(TrySendError::Disconnected(_)) => return false,
            }
        }
        true
    }

    /// `count` stereo frames of the mix from session sample `at`.
    fn mix(&mut self, at: i64, count: usize) -> Vec<f32> {
        self.mix_tracks(at, count, false).0
    }

    /// Run DSP and sidechains once. Fork at the first audible exclusion,
    /// preserving summation order (and avoiding cancellation by subtraction).
    /// No alternate buffer means the two mixes are identical.
    fn mix_tracks(
        &mut self,
        at: i64,
        count: usize,
        want_vod: bool,
    ) -> (Vec<f32>, Option<Vec<f32>>) {
        self.filter(at, count);
        let mut mixed = vec![0.0f32; count * 2];
        let mut vod = None;
        for input in &mut self.inputs {
            // Sources monitored only, or only heard as sidechains, are not
            // mixed.
            let gains = match input.mixed && !input.off_air && input.settings.in_program() {
                true => input.settings.gains(self.law),
                false => [0.0; 2],
            };
            if gains != [0.0; 2] {
                let archive = if want_vod && input.settings.leave_out_of_vod {
                    vod.get_or_insert_with(|| mixed.clone());
                    None
                } else {
                    vod.as_deref_mut()
                };
                let mut archive = archive.map(|samples| samples.as_chunks_mut::<2>().0);
                for (i, frame) in mixed.as_chunks_mut::<2>().0.iter_mut().enumerate() {
                    let index = at + i as i64 - input.start;
                    if let Some([left, right]) = usize::try_from(index)
                        .ok()
                        .and_then(|index| input.frames.get(index))
                    {
                        let (left, right) = if input.settings.mono {
                            let mono = (left + right) * 0.5;
                            (mono, mono)
                        } else {
                            (*left, *right)
                        };
                        // Ramp only real samples of this reader, after DSP.
                        // A late join must not spend its fade on missing PCM.
                        let mut ramp = 1.0;
                        if input.fade_in > 0 {
                            ramp = 1.0 - input.fade_in as f32 / FADE_SAMPLES as f32;
                            input.fade_in -= 1;
                        }
                        if input.track.is_none() {
                            let remaining = input.frames.len() - index as usize - 1;
                            ramp *= remaining.min(FADE_SAMPLES) as f32 / FADE_SAMPLES as f32;
                        }
                        let (left, right) = (left * gains[0] * ramp, right * gains[1] * ramp);
                        frame[0] += left;
                        frame[1] += right;
                        if let Some(other) = &mut archive {
                            other[i][0] += left;
                            other[i][1] += right;
                        }
                    }
                }
            }
            input.release(at + count as i64);
        }
        self.inputs
            .retain(|input| input.track.is_some() || !input.frames.is_empty());
        (mixed, vod)
    }

    /// Run every input's filters on its `count` frames from session sample
    /// `at` (see [`Input::filter`]). Sidechains hear their source after its
    /// own filters, so those go first; where sidechains form a loop, one
    /// hears its source unfiltered.
    fn filter(&mut self, at: i64, count: usize) {
        if self.inputs.iter().all(|input| input.chain.is_empty()) {
            return;
        }
        let ids: Vec<String> = self.inputs.iter().map(|input| input.id.clone()).collect();
        let index = |id: &str| ids.iter().position(|other| other == id);
        // The sound sidechains hear, by input.
        let mut keys: Vec<Option<Vec<f32>>> = vec![None; self.inputs.len()];
        for input in &self.inputs {
            for j in input.chain.sidechains().filter_map(index) {
                keys[j] = self.inputs[j].sound(at, count);
            }
        }
        let mut done = vec![false; self.inputs.len()];
        let ready = |i: usize, done: &[bool], inputs: &[Input]| {
            !done[i]
                && inputs[i]
                    .chain
                    .sidechains()
                    .all(|id| index(id).is_none_or(|j| done[j] || j == i))
        };
        while let Some(i) = (0..done.len())
            .find(|&i| ready(i, &done, &self.inputs))
            .or_else(|| done.iter().position(|done| !done))
        {
            done[i] = true;
            let key = |id: &str| index(id).and_then(|j| keys[j].as_deref());
            self.inputs[i].filter(at, count, &key);
            if keys[i].is_some() {
                keys[i] = self.inputs[i].sound(at, count);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::sync_channel;

    use isocast_protocol::Transition;

    use super::*;

    fn mixer(inputs: Vec<(String, u32, AudioSettings)>) -> Mixer<()> {
        let (_, rx) = sync_channel(1);
        Mixer::new(
            inputs,
            PanLaw::default(),
            rx,
            Arc::default(),
            Arc::default(),
        )
    }

    #[test]
    fn a_late_join_and_removal_keep_the_other_reader_sample_exact() {
        let music: Vec<f32> = (0..2400).map(|i| (i % 97) as f32 / 512.0).collect();
        let mut mix = mixer(vec![("music".into(), 1, AudioSettings::default())]);
        mix.inputs[0].push(&music, 0);
        // Change summation order while the old mix is still buffered.
        mix.edit_inputs(MixEdit {
            at: 480,
            inputs: vec![(1, "new".into(), 1, true), (0, "music".into(), 1, true)],
        });
        mix.inputs[0].settings.leave_out_of_vod = true;
        mix.inputs[0].push(&[0.5; 480], 0); // stale pre-roll
        let mut live = mix.mix(0, 960);
        mix.inputs[0].push(&[0.5; 1200], 1050);
        let (joined, archive) = mix.mix_tracks(960, 480, true);
        assert_eq!(
            archive.unwrap()[..],
            music[960..1440]
                .iter()
                .flat_map(|&s| [s, s])
                .collect::<Vec<_>>()
        );
        live.extend(joined);
        mix.edit_inputs(MixEdit {
            at: 1920,
            inputs: vec![(0, "music".into(), 1, true)],
        });
        live.extend(mix.mix(1440, 960));
        assert_eq!(live.len(), 2 * music.len());
        for (at, (&sample, frame)) in music.iter().zip(live.as_chunks::<2>().0).enumerate() {
            let fade = at
                .saturating_sub(1050)
                .min(1919usize.saturating_sub(at))
                .min(FADE_SAMPLES);
            let expected = sample + 0.5 * (fade as f32 / FADE_SAMPLES as f32);
            assert!(
                (frame[0] - expected).abs() < 1e-7 && frame[0] == frame[1],
                "sample {at}: {frame:?} vs {expected}"
            );
        }
    }

    #[test]
    fn inputs_are_mixed_with_gain_and_mute_mono_in_both_channels() {
        let half = AudioSettings {
            gain_db: -6.0,
            ..AudioSettings::default()
        };
        let muted = AudioSettings {
            muted: true,
            ..AudioSettings::default()
        };
        let mut mixer = mixer(vec![
            ("mono".into(), 1, half),
            ("stereo".into(), 2, AudioSettings::default()),
            ("off".into(), 2, muted),
        ]);
        mixer.inputs[0].push(&[1.0; 480], 0);
        mixer.inputs[1].push(&[0.25, -0.25].repeat(480), 0);
        mixer.inputs[2].push(&[1.0; 960], 0);
        let mixed = mixer.mix(0, 480);
        let gain = half.factor();
        assert!((gain - 0.501).abs() < 0.001);
        for frame in mixed.chunks(2) {
            assert!((frame[0] - (gain + 0.25)).abs() < 1e-6, "{frame:?}");
            assert!((frame[1] - (gain - 0.25)).abs() < 1e-6, "{frame:?}");
        }
    }

    #[test]
    fn balance_lowers_the_far_side_under_the_pan_law() {
        let at = |balance| AudioSettings {
            balance,
            ..AudioSettings::default()
        };
        let mut mixer = mixer(vec![
            ("right".into(), 1, at(0.5)),
            ("left".into(), 2, at(-1.0)),
        ]);
        mixer.law = PanLaw::Linear;
        mixer.inputs[0].push(&[0.5; 480], 0);
        mixer.inputs[1].push(&[0.0, 0.25].repeat(480), 0);
        // The mono source at half right: left at half (linear), right as
        // is; the stereo one fully left: its right side gone.
        for frame in mixer.mix(0, 480).chunks(2) {
            assert_eq!(frame, [0.25, 0.5]);
        }
    }

    #[test]
    fn gaps_are_silent_and_mixed_audio_is_released() {
        let mut mixer = mixer(vec![("m".into(), 1, AudioSettings::default())]);
        mixer.inputs[0].push(&[1.0; 480], 0);
        mixer.inputs[0].push(&[1.0; 480], 960);
        assert_eq!(mixer.mix(0, 480), vec![1.0; 960]);
        assert_eq!(mixer.mix(480, 480), vec![0.0; 960]);
        assert_eq!(mixer.mix(960, 480), vec![1.0; 960]);
        assert!(mixer.inputs[0].frames.is_empty());
        // Audio for a block already mixed is too late and is dropped.
        mixer.inputs[0].push(&[1.0; 480], 0);
        assert_eq!(mixer.mix(1440, 480), vec![0.0; 960]);
    }

    #[test]
    fn filters_run_before_mixing_and_sidechains_duck_without_being_mixed() {
        let setup = isocast_protocol::Setup::from_json(
            r#"{"version": 1, "name": "t", "canvas": {"width": 8, "height": 8, "fps": 30},
                "sources": [
                  {"id": "music", "kind": "tone", "audio_filters": [
                    {"kind": "gain", "gain_db": -6},
                    {"kind": "compressor", "ratio": 32, "threshold_db": -36, "attack_ms": 1,
                     "release_ms": 1, "sidechain_source": "voice"}]},
                  {"id": "voice", "kind": "tone"}],
                "recording": {"folder": ".", "program": {"encoder": {"codec": "hevc"}}}}"#,
        )
        .unwrap();
        let live = Arc::new(LiveAudioFilters::default());
        live.set(&setup);
        let mut mixer = mixer(vec![("music".into(), 1, AudioSettings::default())]);
        let voice = mixer.add_key("voice".into(), 2, AudioSettings::default());
        mixer.set_filters(live);
        // Half a second of steady music, the voice speaking in the second
        // quarter only.
        mixer.inputs[0].push(&[0.5; 24_000], 0);
        let speaking = |i: usize| (6_000..12_000).contains(&(i / 2));
        let voice_samples: Vec<f32> = (0..48_000)
            .map(|i| if speaking(i) { 0.25 } else { 0.0 })
            .collect();
        mixer.inputs[voice].push(&voice_samples, 0);
        let mixed: Vec<f32> = (0..50).flat_map(|n| mixer.mix(n * 480, 480)).collect();
        let music = 0.5 * 10f32.powf(-6.0 / 20.0);
        // The voice isn't heard; while it speaks (0.25, about 24 dB over
        // the threshold) the music goes down by the excess times 31/32.
        let excess = 20.0 * 0.25f32.log10() + 36.0;
        let ducked = music * 10f32.powf(-excess * 31.0 / 32.0 / 20.0);
        for (at, expected) in [(5_000, music), (11_000, ducked), (23_000, music)] {
            let [left, right] = [mixed[at * 2], mixed[at * 2 + 1]];
            assert!(
                (left - expected).abs() < 1e-4,
                "{at}: {left} not {expected}"
            );
            assert_eq!(left, right);
        }
    }

    #[test]
    fn vod_uses_the_same_filtered_samples_and_keeps_excluded_sidechains_live() {
        let marked = AudioSettings {
            leave_out_of_vod: true,
            ..Default::default()
        };
        let mut mix = mixer(vec![
            ("music".into(), 1, marked),
            (
                "game".into(),
                1,
                AudioSettings {
                    gain_db: -6.,
                    ..Default::default()
                },
            ),
            ("mic".into(), 1, marked),
        ]);
        let key = mix.add_key("key".into(), 1, marked);
        mix.set_filters(live_filters(
            r#"[
            {"id":"music", "kind":"tone"},
            {"id":"game", "kind":"tone", "audio_filters":[
                {"kind":"compressor", "ratio":32, "threshold_db":-36,
                 "attack_ms":1, "release_ms":1, "sidechain_source":"key"}]},
            {"id":"mic", "kind":"tone"}, {"id":"key", "kind":"tone"}
        ]"#,
        ));
        for (input, level) in mix.inputs.iter_mut().zip([0.25, 0.5, 0.125, 0.5]) {
            input.push(&[level; 4800], 0);
        }
        assert!(!mix.inputs[key].mixed);
        for block in 0..10 {
            // Off-air inputs don't leak. Switching the last mark off
            // reuses the live PCM; switching it on needs no DSP restart.
            mix.inputs[0].settings.leave_out_of_vod = block != 7;
            mix.inputs[2].off_air = block >= 6;
            let (live, vod) = mix.mix_tracks(block * 480, 480, true);
            if block == 7 {
                assert!(vod.is_none());
                assert!((0.25..0.27).contains(&live[959]));
                continue;
            }
            let vod = vod.unwrap();
            assert_eq!(live.len(), vod.len());
            let excluded = if block >= 6 { 0.25 } else { 0.375 };
            for (a, b) in live.iter().zip(&vod) {
                assert!((a - b - excluded).abs() < 1e-6);
            }
            // Without the sidechain the game would be about 0.25.
            if block >= 4 {
                assert!((0.001..0.02).contains(&vod[959]));
            }
        }
    }

    /// Every source's audio filters from `sources` (setup JSON).
    fn live_filters(sources: &str) -> Arc<LiveAudioFilters> {
        let setup = isocast_protocol::Setup::from_json(&format!(
            r#"{{"version": 1, "name": "t", "canvas": {{"width": 8, "height": 8, "fps": 30}},
                "sources": {sources},
                "recording": {{"folder": ".", "program": {{"encoder": {{"codec": "hevc"}}}}}}}}"#
        ))
        .unwrap();
        let live = Arc::new(LiveAudioFilters::default());
        live.set(&setup);
        live
    }

    const EPOCH: Time = Time::from_nanos(1_000_000_000);

    fn at_ms(ms: u64) -> Time {
        EPOCH + Duration::from_millis(ms)
    }

    #[test]
    fn stinger_retriggers_and_cuts_on_the_switch_sample_before_the_delayed_mix() {
        let control = SessionControl::default();
        let mut sting: isocast_protocol::Transition =
            serde_json::from_str(r#"{"kind":"stinger","file":"sting.mov"}"#).unwrap();
        let loaded = |audio| [("sting.mov".into(), (Duration::from_millis(12), audio))].into();
        control.set_stingers(loaded(true), EPOCH);
        control.prepare(&mut sting).unwrap();
        let id = stinger_id("sting.mov");
        let switch = |ms, transition| {
            control
                .switch_scene(at_ms(ms), "scene".into(), transition)
                .unwrap();
        };
        switch(0, Default::default());
        switch(2, sting.clone());
        control.set_stingers(loaded(true), at_ms(3));
        // A one millisecond audio lead-in, then a packet across the retrigger.
        let sound = &control.stinger_audio;
        assert!(sound.lock().push(&id, at_ms(2), at_ms(3), &[0.25; 960]));
        switch(7, sting.clone());
        assert!(!sound.lock().push(&id, at_ms(2), at_ms(13), &[1.0; 960]));
        assert!(sound.lock().push(&id, at_ms(7), at_ms(7), &[0.5; 960]));
        // Last chunk extends beyond the video's 12 ms duration.
        assert!(!sound.lock().push(&id, at_ms(7), at_ms(17), &[0.5; 960]));
        let mut monitor = vec![0.125; 20 * 96];
        let mut program = monitor.clone();
        sound.lock().mix(EPOCH, &mut monitor, false);
        sound.lock().mix(EPOCH, &mut program, true);
        assert_eq!(monitor, program);
        for (ms, samples) in program.as_chunks::<96>().0.iter().enumerate() {
            let level = match ms {
                3..7 => 0.375,
                7..19 => 0.625,
                _ => 0.125,
            };
            assert_eq!(samples, &[level; 96]);
        }
        assert_eq!(sound.lock().since(&id), None);

        switch(20, sting.clone());
        assert!(sound.lock().push(&id, at_ms(20), at_ms(20), &[0.5; 960]));
        switch(21, Default::default());
        let mut out = [0.0; 960];
        sound.lock().mix(at_ms(20), &mut out, true);
        assert_eq!(out[..96], [0.5; 96]);
        assert_eq!(out[96..], [0.0; 864]);

        switch(30, sting.clone());
        control.set_stingers(Default::default(), at_ms(31));
        assert_eq!(sound.lock().since(&id), None);
        control.set_stingers(loaded(false), at_ms(32));
        switch(33, sting);
        assert_eq!(sound.lock().since(&id), None);
        assert!(sound.lock().ready(at_ms(33), at_ms(43)));
    }

    /// The monitor's blocks sent so far, as (pts, samples).
    fn sent(rx: &Receiver<Packet<()>>) -> Vec<(Time, Vec<f32>)> {
        rx.try_iter()
            .map(|packet| match packet {
                Packet::Audio {
                    track,
                    samples,
                    pts,
                    ..
                } => {
                    assert_eq!(track, 0);
                    (pts, samples.to_vec())
                }
                _ => panic!("the monitor sends only audio"),
            })
            .collect()
    }

    #[test]
    fn a_cover_mutes_microphones_by_when_they_heard_it_and_nothing_else() {
        let setup = Setup::from_json(
            r#"{
            "version": 1, "name": "t", "canvas": {"width": 64, "height": 64, "fps": 30},
            "sources": [
                {"id": "mic", "kind": "microphone"},
                {"id": "late", "kind": "microphone", "audio": {"offset_ms": 20}},
                {"id": "desktop", "kind": "system_audio"},
                {"id": "clip", "kind": "system_audio", "audio": {"follow_scene": true}},
                {"id": "jingle", "kind": "system_audio", "audio": {"follow_scene": true}}
            ],
            "scenes": [
                {"id": "live", "items": [{"source": "clip"}]},
                {"id": "brb", "items": [{"source": "jingle"}]}
            ],
            "cover": {"scene": "brb"},
            "recording": {"folder": ".", "program": {"encoder": {"codec": "hevc"},
                "audio": ["mic", "late", "desktop", "clip", "jingle"]}}
        }"#,
        )
        .unwrap();
        let mut mixer = mixer(
            setup
                .sources
                .iter()
                .map(|s| (s.id.clone(), 1, s.audio))
                .collect(),
        );
        let cover = Arc::new(Cover::default());
        let clock = Arc::new(SessionControl::default().with_cover(cover.clone()));
        clock.set_audio(&setup);
        let old = Some(cover.last_mute());
        for (i, value) in [0.125, 0.25, 0.5, 1.0, 2.0].into_iter().enumerate() {
            mixer.inputs[i].push_raw(&[value; 8 * 480], 0, if i < 2 { old } else { None });
        }
        clock
            .switch_scene(EPOCH, "live".into(), Transition::default())
            .unwrap();
        mixer
            .program
            .publish(&setup, clock.clone(), Vec::new(), EPOCH);
        // Covered from 20 to 40 ms, all of it mixed only later.
        cover.on(at_ms(20), true);
        assert!(clock.audio_settings("mic").unwrap().muted);
        assert!(!clock.audio_settings("desktop").unwrap().muted);
        let (tx, rx) = sync_channel(8);
        let mut out = 0;
        assert!(mixer.monitor_due(at_ms(20), EPOCH, &mut out, &tx));
        cover.off(at_ms(40));
        let new = Some(cover.last_mute());
        mixer.inputs[0].push_raw(&[0.125; 4 * 480], 4 * 480, new);
        mixer.inputs[1].push_raw(&[0.25; 2 * 480], 6 * 480, new);
        // A pre-cut packet delivered after Off must neither play nor evict
        // the fresh audio. Changing the live offset cannot redate either.
        mixer.inputs[1].settings.offset_ms = 0;
        mixer.inputs[1].push_raw(&[0.75; 4 * 480], 4 * 480, old);
        assert!(mixer.monitor_due(at_ms(80), EPOCH, &mut out, &tx));
        let levels: Vec<f32> = sent(&rx).iter().map(|(_, samples)| samples[0]).collect();
        // Blocks from before the call, mixed after it, are covered too. Off
        // at 40 ms: the microphone is back at once, and the one placed 20 ms
        // later 20 ms later, for it heard the blocks between while covered.
        assert_eq!(
            levels,
            [2.5, 2.5, 2.5, 2.5, 1.625, 1.625, 1.875, 1.875],
            "desktop and the cover's sound, then the scene's, the mic, the late mic"
        );
    }

    #[test]
    fn a_mute_between_blocks_discards_microphone_filter_history() {
        for kind in ["equalizer", "noise_suppression"] {
            let mut mixer = mixer(vec![("mic".into(), 1, AudioSettings::default())]);
            mixer.set_filters(live_filters(&format!(
                r#"[{{"id":"mic","kind":"tone","audio_filters":[{{"kind":"{kind}"}}]}}]"#
            )));
            let cover = mixer.program.at(EPOCH).cover.clone();
            let old = Some(cover.last_mute());
            mixer.inputs[0].push_raw(&[0.5; 4800], 0, old);
            mixer.gate(EPOCH);
            mixer.mix(0, 480);
            cover.on(at_ms(10), true);
            cover.off(at_ms(11));
            // The next input arrives before the next mix. It overlaps
            // pre-cut sound already fed to the filter's lookahead.
            mixer.inputs[0].push_raw(&[0.0; 2400], 960, Some(cover.last_mute()));
            mixer.gate(at_ms(20));
            let block = mixer.mix(960, 480);
            assert!(block.iter().all(|s| *s == 0.0), "{kind}");
        }
    }

    #[test]
    fn scene_audio_uses_block_time_for_switches_transitions_and_edits() {
        let mut setup = Setup::from_json(
            r#"{
            "version": 1, "name": "t", "canvas": {"width": 64, "height": 64, "fps": 30},
            "sources": [
                {"id": "global", "kind": "tone"},
                {"id": "voice", "kind": "tone", "audio": {"follow_scene": true}},
                {"id": "music", "kind": "tone", "audio": {"follow_scene": true}}
            ],
            "scenes": [
                {"id": "one", "items": [{"source": "voice"}, {"source": "voice", "id": "copy"}]},
                {"id": "two", "items": [{"source": "voice"}, {"source": "music"}]},
                {"id": "blank"}
            ],
            "recording": {"folder": ".", "program": {"encoder": {"codec": "hevc"},
                "audio": ["global", "voice", "music"]}}
        }"#,
        )
        .unwrap();
        let mut mixer = mixer(
            setup
                .sources
                .iter()
                .map(|s| (s.id.clone(), 1, s.audio))
                .collect(),
        );
        for (input, value) in mixer.inputs.iter_mut().zip([0.125, 0.25, 0.5]) {
            input.push(&[value; 5 * 480], 0);
        }
        let clock = Arc::new(SessionControl::default());
        clock
            .switch_scene(EPOCH, "one".into(), Transition::default())
            .unwrap();
        clock
            .switch_scene(at_ms(10), "two".into(), Transition::fade(10))
            .unwrap();
        clock
            .switch_scene(at_ms(30), "blank".into(), Transition::fade(10))
            .unwrap();
        mixer
            .program
            .publish(&setup, clock.clone(), Vec::new(), EPOCH);
        setup.scenes[1].items[0].visible = false;
        mixer.program.publish(&setup, clock, Vec::new(), at_ms(20));
        let (tx, rx) = sync_channel(5);
        let mut out = 0;
        assert!(mixer.monitor_due(at_ms(50), EPOCH, &mut out, &tx));
        // Two placements and both sides of a fade still mix voice once.
        // The edit applies at 20 ms. Music remains until the fade out
        // finishes, then the blank scene keeps just the global audio.
        let blocks = sent(&rx);
        assert_eq!(blocks.len(), 5);
        for ((_, samples), expected) in blocks.iter().zip([0.375, 0.875, 0.625, 0.625, 0.125]) {
            assert!(samples.iter().all(|s| *s == expected));
        }
    }

    #[test]
    fn monitor_sends_a_block_once_it_is_due_and_every_input_has_it() {
        let mut mixer = mixer(vec![
            ("a".into(), 1, AudioSettings::default()),
            ("b".into(), 1, AudioSettings::default()),
        ]);
        let (tx, rx) = sync_channel(MONITOR_BURST);
        let mut out = 0;
        mixer.inputs[0].push(&[0.25; 960], 0);
        // Due, but "b" hasn't arrived: it waits.
        assert!(mixer.monitor_due(at_ms(10), EPOCH, &mut out, &tx));
        assert!(sent(&rx).is_empty());
        assert_eq!(out, 0);
        mixer.inputs[1].push(&[0.5; 960], 0);
        // Both have 20 ms, but at 15 ms only the first block is due: the
        // monitor never mixes ahead of the clock.
        assert!(mixer.monitor_due(at_ms(15), EPOCH, &mut out, &tx));
        let blocks = sent(&rx);
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].0, EPOCH);
        assert_eq!(blocks[0].1, vec![0.75; 960]);
        assert_eq!(out, 480);
        assert!(mixer.monitor_due(at_ms(20), EPOCH, &mut out, &tx));
        let blocks = sent(&rx);
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].0, at_ms(10));
        assert_eq!(out, 960);
    }

    #[test]
    fn monitor_drops_late_input_after_its_own_short_allowance() {
        let mut mixer = mixer(vec![
            ("on time".into(), 1, AudioSettings::default()),
            ("late".into(), 1, AudioSettings::default()),
        ]);
        let (tx, rx) = sync_channel(MONITOR_BURST);
        let mut out = 0;
        mixer.inputs[0].push(&[0.25; 960], 0);
        let deadline = at_ms(10) + MONITOR_DELAY;
        assert!(mixer.monitor_due(deadline - Duration::from_nanos(1), EPOCH, &mut out, &tx));
        assert!(sent(&rx).is_empty());
        assert!(mixer.monitor_due(deadline, EPOCH, &mut out, &tx));
        let blocks = sent(&rx);
        // Only the first block's allowance is over.
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].1, vec![0.25; 960]);
        // What arrives for it afterwards is too late; the next block mixes
        // as soon as it has everything.
        mixer.inputs[1].push(&[0.5; 960], 0);
        assert!(mixer.monitor_due(deadline, EPOCH, &mut out, &tx));
        let blocks = sent(&rx);
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].0, at_ms(10));
        assert_eq!(blocks[0].1, vec![0.75; 960]);
    }

    #[test]
    fn monitor_does_not_wait_for_sources_it_does_not_hear() {
        let muted = AudioSettings {
            muted: true,
            ..AudioSettings::default()
        };
        let monitored = AudioSettings {
            monitor: isocast_protocol::Monitoring::MonitorOnly,
            ..AudioSettings::default()
        };
        let mut mixer = mixer(vec![
            ("heard".into(), 1, AudioSettings::default()),
            ("muted".into(), 1, muted),
            ("monitored".into(), 1, monitored),
        ]);
        let (tx, rx) = sync_channel(MONITOR_BURST);
        let mut out = 0;
        mixer.inputs[0].push(&[0.25; 480], 0);
        assert!(mixer.monitor_due(at_ms(10), EPOCH, &mut out, &tx));
        assert_eq!(sent(&rx), vec![(EPOCH, vec![0.25; 960])]);
    }

    #[test]
    fn monitor_waits_for_filter_lookahead_and_sidechain_keys() {
        // Noise suppression works 20 ms (960 samples) behind.
        let live = live_filters(
            r#"[{"id": "mic", "kind": "tone", "audio_filters": [{"kind": "noise_suppression"}]},
                {"id": "music", "kind": "tone", "audio_filters": [
                  {"kind": "compressor", "sidechain_source": "voice"}]},
                {"id": "voice", "kind": "tone"}]"#,
        );
        let mut mixer = mixer(vec![
            ("mic".into(), 1, AudioSettings::default()),
            ("music".into(), 1, AudioSettings::default()),
        ]);
        let voice = mixer.add_key("voice".into(), 1, AudioSettings::default());
        mixer.set_filters(live);
        assert_eq!(mixer.inputs[0].chain.latency(), 960);
        let (tx, rx) = sync_channel(MONITOR_BURST);
        let mut out = 0;
        let now = at_ms(10);
        mixer.inputs[0].push(&[0.1; 480], 0);
        mixer.inputs[1].push(&[0.1; 480], 0);
        assert!(mixer.monitor_due(now, EPOCH, &mut out, &tx));
        assert!(sent(&rx).is_empty(), "waits for the mic's lookahead");
        mixer.inputs[0].push(&[0.1; 960], 480);
        assert!(mixer.monitor_due(now, EPOCH, &mut out, &tx));
        assert!(sent(&rx).is_empty(), "waits for the music's sidechain");
        mixer.inputs[voice].push(&[0.1; 480], 0);
        assert!(mixer.monitor_due(now, EPOCH, &mut out, &tx));
        assert_eq!(sent(&rx).len(), 1);
        // A muted key isn't heard, so it isn't waited for.
        mixer.inputs[voice].settings.muted = true;
        mixer.inputs[0].push(&[0.1; 480], 1440);
        mixer.inputs[1].push(&[0.1; 480], 480);
        assert!(mixer.monitor_due(at_ms(20), EPOCH, &mut out, &tx));
        assert_eq!(sent(&rx).len(), 1);
    }

    #[test]
    fn monitor_keeps_lookahead_audio_with_thirty_ms_capture_delay() {
        // One denoiser needs 20 ms; three also exercise lookahead longer
        // than the monitor's 40 ms capture budget / original stall window.
        for count in [1, 3] {
            let filters = vec![r#"{"kind":"noise_suppression"}"#; count].join(",");
            let live = live_filters(&format!(
                r#"[{{"id":"mic","kind":"tone","audio_filters":[{filters}]}}]"#
            ));
            let make = || {
                let mut mix = mixer(vec![("mic".into(), 1, AudioSettings::default())]);
                mix.set_filters(live.clone());
                mix
            };
            let (mut monitor, mut reference) = (make(), make());
            let latency = monitor.inputs[0].chain.latency();
            assert_eq!(latency, count * 960);
            let mut seed = 17_u32;
            let samples: Vec<_> = (0..57_600)
                .map(|_| {
                    seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    (seed >> 8) as f32 / (1 << 24) as f32 - 0.5
                })
                .collect();
            reference.inputs[0].push(&samples, 0);
            let (tx, rx) = sync_channel(MONITOR_BURST);
            let (mut out, mut next, mut blocks, mut audible) = (0, 0, 0, false);
            for ms in (0..=1000).step_by(5) {
                while (next + 480) / 48 + 30 <= ms {
                    monitor.inputs[0].push(&samples[next..next + 480], next as i64);
                    next += 480;
                }
                assert!(monitor.monitor_due(at_ms(ms as u64), EPOCH, &mut out, &tx));
                for (pts, actual) in sent(&rx) {
                    let at = pts.ticks_since(EPOCH, SAMPLE_RATE);
                    assert_eq!(at, blocks * 480, "no valid capture blocks skipped");
                    assert!(
                        at_ms(ms as u64)
                            >= pts.add_ticks((480 + latency) as u64, SAMPLE_RATE)
                                + Duration::from_millis(30),
                        "lookahead was committed before capture arrived"
                    );
                    let expected = reference.mix(at, 480);
                    assert_eq!(
                        actual.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
                        expected.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
                    );
                    audible |= actual.iter().any(|v| v.abs() > 1e-8);
                    blocks += 1;
                }
            }
            assert!(
                blocks >= 90 && audible,
                "the comparison must include real filtered audio"
            );
            // Longer lookahead must not overflow the fixed output queue
            // when a worker catches up: leave remaining blocks for next pass.
            let mut stalled = make();
            stalled.inputs[0].push(&samples, 0);
            let mut out = 0;
            assert!(stalled.monitor_due(at_ms(200), EPOCH, &mut out, &tx));
            let batch = sent(&rx);
            assert!(!batch.is_empty() && batch.len() <= MONITOR_BURST);
            assert_eq!(
                out,
                batch.last().unwrap().0.ticks_since(EPOCH, SAMPLE_RATE) + 480
            );
        }
    }

    #[test]
    fn monitor_does_not_extend_plain_capture_for_another_chains_lookahead() {
        let mut monitor = mixer(vec![
            ("mic".into(), 1, AudioSettings::default()),
            ("late".into(), 1, AudioSettings::default()),
        ]);
        monitor.set_filters(live_filters(
            r#"[{"id":"mic","kind":"tone","audio_filters":[{"kind":"noise_suppression"}]}]"#,
        ));
        monitor.inputs[0].push(&[0.25; 4800], 0);
        let (tx, rx) = sync_channel(MONITOR_BURST);
        let mut out = 0;
        assert!(monitor.monitor_due(at_ms(50), EPOCH, &mut out, &tx));
        let batch = sent(&rx);
        assert_eq!(batch.len(), 1, "unfiltered input still expires after 40 ms");
        assert_eq!(batch[0].0, EPOCH);
    }

    #[test]
    fn monitor_skips_ahead_after_a_stall_instead_of_bursting() {
        let mut mixer = mixer(vec![("m".into(), 1, AudioSettings::default())]);
        let (tx, rx) = sync_channel(MONITOR_BURST);
        let mut out = 0;
        mixer.inputs[0].push(&[0.25; 48_000], 0);
        // A second without running: what is more than MONITOR_DELAY behind
        // its own allowance is dropped, and what's left fits the channel.
        assert!(mixer.monitor_due(at_ms(1000), EPOCH, &mut out, &tx));
        let blocks = sent(&rx);
        assert!(
            !blocks.is_empty() && blocks.len() <= MONITOR_BURST,
            "{}",
            blocks.len()
        );
        assert!(blocks[0].0 >= at_ms(1000) - MONITOR_DELAY - Duration::from_millis(10));
        assert_eq!(out, 48_000);
        assert!(
            blocks
                .iter()
                .all(|(_, samples)| *samples == vec![0.25; 960])
        );
        // The longest hold within the allowance fits as well.
        let mut mixer = self::mixer(vec![("m".into(), 1, AudioSettings::default())]);
        let mut out = 0;
        mixer.inputs[0].push(&[0.25; 48_000], 0);
        assert!(mixer.monitor_due(at_ms(80), EPOCH, &mut out, &tx));
        assert_eq!(sent(&rx).len(), MONITOR_BURST - 1);
    }

    #[test]
    fn monitor_skips_full_output_but_stops_when_closed() {
        let mut mixer = mixer(vec![("m".into(), 1, AudioSettings::default())]);
        mixer.inputs[0].push(&[0.25; 4800], 0);
        let (tx, rx) = sync_channel(1);
        let mut out = 0;
        assert!(mixer.monitor_due(at_ms(20), EPOCH, &mut out, &tx));
        assert_eq!(sent(&rx).len(), 1);
        assert!(mixer.monitor_due(at_ms(30), EPOCH, &mut out, &tx));
        assert_eq!(sent(&rx)[0].0, at_ms(20));
        drop(rx);
        assert!(!mixer.monitor_due(at_ms(40), EPOCH, &mut out, &tx));
    }

    /// The program mix of a session with filters (lookahead, sidechain),
    /// late and out-of-order capture and a gain change, mixed as the
    /// recording mixer does (each block at its deadline), keeps every
    /// sample bit for bit while an early monitor mix of the same capture
    /// runs beside it. They share filter definitions, not filter instances
    /// or input buffers; feeding the same immutable capture trace catches
    /// hidden global DSP state that could otherwise couple their output.
    #[test]
    fn an_early_monitor_mix_leaves_the_program_mix_bit_for_bit() {
        let live = live_filters(
            r#"[{"id": "mic", "kind": "tone", "audio_filters": [
                  {"kind": "gain", "gain_db": -3}, {"kind": "noise_suppression"}]},
                {"id": "music", "kind": "tone", "audio_filters": [
                  {"kind": "compressor", "ratio": 8, "threshold_db": -30, "attack_ms": 1,
                   "release_ms": 20, "sidechain_source": "voice"}]},
                {"id": "voice", "kind": "tone"}]"#,
        );
        let make = |meter: Arc<StereoMeter>| {
            let (_, rx) = sync_channel(1);
            let mut mixer: Mixer<()> = Mixer::new(
                vec![
                    ("mic".into(), 1, AudioSettings::default()),
                    ("music".into(), 2, AudioSettings::default()),
                ],
                PanLaw::default(),
                rx,
                meter,
                Arc::default(),
            );
            mixer.add_key("voice".into(), 2, AudioSettings::default());
            mixer.set_filters(live.clone());
            mixer
        };
        let (reference_meter, program_meter) = (Arc::default(), Arc::default());
        let mut reference = make(Arc::clone(&reference_meter));
        let mut program = make(Arc::clone(&program_meter));
        let mut monitor = make(Arc::default());
        // Deterministic noise, shared as capture is.
        let mut seed = 0x2545_f491_u32;
        let mut noise = |n: usize| -> Arc<[f32]> {
            (0..n)
                .map(|_| {
                    seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    (seed >> 8) as f32 / (1 << 24) as f32 - 0.5
                })
                .collect()
        };
        // (input, session sample, samples, delivered at session sample):
        // the mic in odd-sized chunks, the voice 30 ms late with a stretch
        // 300 ms late (past the allowance), the music on time.
        let mut capture = Vec::new();
        for j in 0..150 {
            let at = j * 336;
            capture.push((0, at, noise(336), at + 336));
        }
        for j in 0..100 {
            let at = j * 480;
            let late = if (40..60).contains(&j) { 14_400 } else { 1440 };
            capture.push((2, at, noise(960), at + 480 + late));
            capture.push((1, at, noise(960), at + 480));
        }
        capture.sort_by_key(|(_, _, _, delivered)| *delivered);
        let (tx, rx) = sync_channel(10_000);
        let (mut out, mut mixed, mut early) = (0, 0, 0);
        let (mut reference_blocks, mut program_blocks) = (Vec::new(), Vec::new());
        let mut next = 0;
        for now in (0..60_000).step_by(96) {
            while capture
                .get(next)
                .is_some_and(|(_, _, _, delivered)| *delivered <= now)
            {
                let (input, at, samples, _) = &capture[next];
                for mixer in [&mut reference, &mut program, &mut monitor] {
                    mixer.inputs[*input].push(samples, *at);
                }
                next += 1;
            }
            if now == 24_000 {
                for mixer in [&mut reference, &mut program, &mut monitor] {
                    mixer.inputs[0].settings.gain_db = -10.0;
                    mixer.law = PanLaw::Linear;
                }
            }
            let time = EPOCH.add_ticks(now as u64, SAMPLE_RATE);
            assert!(monitor.monitor_due(time, EPOCH, &mut out, &tx));
            for (pts, _) in sent(&rx) {
                let due = pts.add_ticks(480, SAMPLE_RATE) + MIX_DELAY;
                early += usize::from(time < due);
            }
            // The recording mixer's schedule: each block at its deadline.
            while EPOCH.add_ticks(mixed as u64 + 480, SAMPLE_RATE) + MIX_DELAY <= time {
                reference_blocks.push(reference.mix(mixed, 480));
                program_blocks.push(program.mix(mixed, 480));
                program.meter.add(program_blocks.last().unwrap());
                reference.meter.add(reference_blocks.last().unwrap());
                mixed += 480;
            }
        }
        assert!(program_blocks.len() > 100, "{}", program_blocks.len());
        assert!(early > 50, "the monitor mixed early only {early} times");
        let bits = |blocks: &[Vec<f32>]| -> Vec<u32> {
            blocks
                .iter()
                .flatten()
                .map(|sample| sample.to_bits())
                .collect()
        };
        assert_eq!(bits(&program_blocks), bits(&reference_blocks));
        assert!(bits(&program_blocks).iter().any(|&b| b != 0));
        let ((peak, rms), each) = program_meter.take().unwrap();
        let ((ref_peak, ref_rms), ref_each) = reference_meter.take().unwrap();
        assert_eq!(
            [peak, rms, each[0].0, each[0].1, each[1].0, each[1].1].map(f64::to_bits),
            [
                ref_peak,
                ref_rms,
                ref_each[0].0,
                ref_each[0].1,
                ref_each[1].0,
                ref_each[1].1
            ]
            .map(f64::to_bits)
        );
        for (program, reference) in program.inputs.iter().zip(&reference.inputs) {
            assert_eq!(
                (program.start, program.fed),
                (reference.start, reference.fed)
            );
            let frames = |input: &Input| -> Vec<u32> {
                input.frames.iter().flatten().map(|s| s.to_bits()).collect()
            };
            assert_eq!(frames(program), frames(reference));
        }
    }

    #[test]
    fn meters_report_peak_and_rms_in_dbfs() {
        let meter = Meter::default();
        assert_eq!(meter.take(), None);
        meter.add(&[0.5, -0.5, 0.5, -0.5]);
        let (peak, rms, count) = meter.take().unwrap();
        assert_eq!(count, 4);
        assert!(
            (peak + 6.02).abs() < 0.01 && (rms + 6.02).abs() < 0.01,
            "{peak} {rms}"
        );
        assert_eq!(meter.take(), None);
        meter.add(&[0.0; 480]);
        assert_eq!(meter.take(), Some((-120.0, -120.0, 480)));
    }

    #[test]
    fn stereo_meter_reports_each_channel_and_both() {
        let meter = StereoMeter::default();
        meter.add(&[0.5, 0.0, -0.5, 0.0]);
        let ((peak, rms), [left, right]) = meter.take().unwrap();
        assert!((peak - -6.02).abs() < 0.01);
        assert!((rms - -9.03).abs() < 0.01);
        assert!((left.0 - -6.02).abs() < 0.01 && (left.1 - -6.02).abs() < 0.01);
        assert_eq!(right, (-120.0, -120.0));
        assert_eq!(meter.take(), None);
        let extra = StereoMeter::peak_only();
        assert_eq!(extra.take_peak(), None);
        extra.add(&[0.0; 2]);
        assert_eq!(extra.take_peak(), Some(-120.0));
        assert_eq!(extra.take_peak(), None);
    }

    #[test]
    fn meters_never_report_non_finite_or_impossible_levels() {
        let meter = Meter::default();
        meter.add(&[f32::NAN, f32::INFINITY, f32::NEG_INFINITY]);
        let (peak, rms, _) = meter.take().unwrap();
        assert_eq!((peak, rms), (MIN_METER_DB, MIN_METER_DB));

        // Non-finite samples must not poison valid samples in the same window.
        meter.add(&[0.5, f32::NAN, -0.5, f32::INFINITY]);
        let (peak, rms, _) = meter.take().unwrap();
        assert!(peak.is_finite() && rms.is_finite(), "{peak} {rms}");
        assert!((peak - -6.02).abs() < 0.01, "{peak}");
        assert!(rms <= peak && rms > -12.0, "{rms}");

        // Absurd magnitudes are clamped to a finite ceiling, never +739 dB.
        meter.add(&[9.16e36, -f32::MAX]);
        let (peak, rms, _) = meter.take().unwrap();
        assert!(peak.is_finite() && peak <= MAX_METER_DB, "{peak}");
        assert!(rms.is_finite() && rms <= MAX_METER_DB, "{rms}");

        let stereo = StereoMeter::default();
        stereo.add(&[f32::NAN, f32::INFINITY, 9.16e36, -9.16e36]);
        let ((both_p, both_r), [l, r]) = stereo.take().unwrap();
        for db in [both_p, both_r, l.0, l.1, r.0, r.1] {
            assert!(
                db.is_finite() && (MIN_METER_DB..=MAX_METER_DB).contains(&db),
                "out-of-bounds meter value: {db}"
            );
        }
    }

    #[test]
    fn mix_silences_non_finite_and_absurd_samples_without_touching_clean_audio() {
        let mut mixer = mixer(vec![("src".into(), 2, AudioSettings::default())]);
        let mut chunk = vec![0.25_f32, -0.25_f32];
        chunk.extend_from_slice(&[f32::NAN, f32::INFINITY]);
        chunk.extend_from_slice(&[9.16e36, -20.0]);
        chunk.extend_from_slice(&[10.0, -10.0]); // +20 dBFS, below +24 dBFS limit
        mixer.inputs[0].push(&chunk, 0);
        let mixed = mixer.mix(0, 4);
        assert_eq!(mixed, [0.25, -0.25, 0.0, 0.0, 0.0, 0.0, 10.0, -10.0]);

        // Uniquely owned Arc<[f32]> is sanitized in place without reallocating.
        let mut buf: Arc<[f32]> = Arc::from([0.5, f32::NAN, 1e37, -0.5]);
        let ptr_before = buf.as_ptr();
        assert!(sanitize_source_samples(&mut buf));
        assert_eq!(buf.as_ptr(), ptr_before);
        assert_eq!(&*buf, &[0.5, 0.0, 0.0, -0.5]);

        // Clean buffer is untouched and reports false.
        let mut clean: Arc<[f32]> = Arc::from([0.25, -0.25, 15.0, -15.0]);
        assert!(!sanitize_source_samples(&mut clean));
    }
}
