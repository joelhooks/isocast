//! Opening sources. Each kind's opener starts what produces it (a device
//! capture, or a generator thread) delivering video frames into a
//! [`FrameSlot`] and audio into an [`AudioFeed`], stamped on the host
//! clock. Recordings, the program and snapshots all read from there.
//!
//! To add a kind: give it settings in `isocast_protocol::source`, then an
//! arm in [`open`] (and a [`Platform`] method if it needs the OS).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, sync_channel};
use std::sync::{Arc, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use isocast_protocol::platform_text as wording;
use isocast_protocol::{
    CameraSource, ChatSource, MediaSource, Setup, SlideshowSource, Source, SourceKind,
    TestPatternSource, TextSource, ToneSource,
};
use parking_lot::{Condvar, Mutex};

use crate::data::DataStore;
use crate::device_match::{self, DeviceClaim, DeviceClaims};
use crate::picture::{self, Picture};
use crate::record::{StingerAudio, expand_home};
use crate::synthetic::{TestPattern, Tone};
use crate::{
    AudioSink, BrowserControl, BrowserPage, CameraMetadataReader, CameraRequest, CaptureFormat,
    FramePool, MediaInfo, MediaPart, MediaReader, OwnPage, PageLocation, Platform, SAMPLE_RATE,
    ScreenTarget, SourceOpenBudget, Time, VideoSink,
};
use crate::{chat, text};

/// A source cannot open because the OS has not granted its privacy permission
/// yet (e.g. macOS camera access is `NotDetermined`).
#[derive(Debug)]
pub(crate) struct PermissionNeeded {
    pub(crate) label: &'static str,
    pub(crate) detail: String,
}

impl std::fmt::Display for PermissionNeeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for PermissionNeeded {}

/// Audio is delivered in 10 ms chunks by generators, like a capture device.
pub(crate) const AUDIO_CHUNK: u64 = SAMPLE_RATE as u64 / 100;
/// Audio chunks a source may queue before its reader takes them.
const AUDIO_QUEUE: usize = 1000;

/// How long a browser source with `shutdown_when_hidden` stays loaded after
/// every consumer stops showing it, so quick scene flips don't stutter.
const BROWSER_IDLE_GRACE: Duration = Duration::from_secs(3);

/// A non-program consumer that keeps sources active (for example, so a browser
/// source with `shutdown_when_hidden` stays loaded while shown there).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ActiveConsumer {
    /// Studio mode preview on a canvas (`Main`, `Vertical`, or an extra canvas).
    Preview(isocast_protocol::CanvasId),
    /// Multiview tiles and scene projectors (`scene:ID`, `vertical-scene:ID`, …)
    /// drawn by a canvas's [`crate::record::scene_feeds::SceneFeeds`].
    SceneFeeds(isocast_protocol::CanvasId),
    /// Virtual camera composing a scene directly (non-monitor backend).
    VirtualCameraScene,
    /// Active ISO recording targets (video, audio, and their masks).
    IsoRecording,
}

/// The session's timeline: when it starts (generators line their frames
/// and beeps up with it; frames before it don't count as captured), and
/// which sources the program and other active consumers show.
#[derive(Default)]
pub(crate) struct Timeline {
    pub(crate) clocks: Arc<crate::pacing::Clocks>,
    start: Arc<OnceLock<Time>>,
    /// Source ids on air in the program and when each came on air; `None`
    /// when there is no program, so every source counts as on air from the
    /// start.
    on_air: Mutex<Option<HashMap<String, (Time, u64)>>>,
    /// Which bit of an on-air entry each canvas has (#84), main first.
    canvas_bits: Mutex<Vec<isocast_protocol::CanvasId>>,
    /// The program has said what it shows at least once.
    published: AtomicBool,
    /// Sources currently needed by non-program consumers.
    consumers: Mutex<HashMap<ActiveConsumer, HashSet<String>>>,
    /// Direct source monitors (source projectors, source previews, virtual
    /// camera `target = source`), kept active until each deadline.
    leased_sources: Mutex<HashMap<String, Instant>>,
    /// Incremented whenever on-air or active-consumer membership changes, to
    /// wake browser watchers immediately without polling lag.
    air_seq: Mutex<u64>,
    air_changed: Condvar,
}

impl Timeline {
    pub(crate) fn set_start(&self, at: Time) {
        let _ = self.start.set(at);
    }

    pub(crate) fn start(&self) -> Option<Time> {
        self.start.get().copied()
    }

    pub(crate) fn epoch(&self) -> Arc<OnceLock<Time>> {
        self.start.clone()
    }

    fn notify_air(&self) {
        let mut seq = self.air_seq.lock();
        *seq = seq.wrapping_add(1);
        drop(seq);
        self.air_changed.notify_all();
    }

    fn air_seq(&self) -> u64 {
        *self.air_seq.lock()
    }

    fn wait_air_change(&self, seq: u64, timeout: Duration, stop: &AtomicBool) {
        if timeout.is_zero() || stop.load(Ordering::SeqCst) {
            return;
        }
        let mut guard = self.air_seq.lock();
        if *guard == seq && !stop.load(Ordering::SeqCst) {
            self.air_changed.wait_for(&mut guard, timeout);
        }
    }

    /// Wait for the timeline to start, unless `stop` is set first.
    fn wait(&self, stop: &AtomicBool) -> Option<Time> {
        loop {
            if stop.load(Ordering::SeqCst) {
                return None;
            }
            if let Some(at) = self.start() {
                return Some(at);
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// Start tracking which sources the program has on air.
    pub(crate) fn track_on_air(&self) {
        self.on_air.lock().get_or_insert_with(HashMap::new);
    }

    /// A canvas shows `sources` from `at`. A source stays on air while
    /// either canvas shows it, so switching one cannot stop the other's media.
    pub(crate) fn set_on_air<'a>(
        &self,
        canvas: isocast_protocol::CanvasId,
        sources: impl IntoIterator<Item = &'a str>,
        at: Time,
    ) {
        {
            let mut on_air = self.on_air.lock();
            let Some(on_air) = on_air.as_mut() else {
                return;
            };
            let now: HashSet<&str> = sources.into_iter().collect();
            let bit = {
                let mut bits = self.canvas_bits.lock();
                if bits.is_empty() {
                    bits.extend([
                        isocast_protocol::CanvasId::Main,
                        isocast_protocol::CanvasId::Vertical,
                    ]);
                }
                let index = match bits.iter().position(|c| *c == canvas) {
                    Some(index) => index,
                    None => {
                        bits.push(canvas);
                        bits.len() - 1
                    }
                };
                // An engine has at most 17 canvases in its life; past 64 they
                // share the last bit, which only keeps a source on air longer.
                1u64 << index.min(63)
            };
            on_air.retain(|id, (_, shown)| {
                if !now.contains(id.as_str()) {
                    *shown &= !bit;
                }
                *shown != 0
            });
            for id in now {
                on_air.entry(id.to_string()).or_insert((at, 0)).1 |= bit;
            }
            self.published.store(true, Ordering::SeqCst);
        }
        self.notify_air();
    }

    /// Replace the sources kept active by non-program consumer `consumer`.
    pub(crate) fn set_consumer<'a>(
        &self,
        consumer: ActiveConsumer,
        sources: impl IntoIterator<Item = &'a str>,
    ) {
        let next: HashSet<String> = sources.into_iter().map(str::to_owned).collect();
        let changed = {
            let mut consumers = self.consumers.lock();
            if next.is_empty() {
                consumers.remove(&consumer).is_some()
            } else if consumers.get(&consumer) == Some(&next) {
                false
            } else {
                consumers.insert(consumer, next);
                true
            }
        };
        if changed {
            self.notify_air();
        }
    }

    /// Clear all sources kept active by `consumer`.
    pub(crate) fn clear_consumer(&self, consumer: ActiveConsumer) {
        let changed = self.consumers.lock().remove(&consumer).is_some();
        if changed {
            self.notify_air();
        }
    }

    /// Fast path for refreshing an already-live direct-source lease without
    /// heap allocation or condvar wakeups. Returns `true` when `id` already had
    /// an unexpired lease.
    pub(crate) fn refresh_source_lease(&self, id: &str, now: Instant, until: Instant) -> bool {
        let mut leases = self.leased_sources.lock();
        if let Some(existing) = leases.get_mut(id)
            && *existing > now
        {
            *existing = (*existing).max(until);
            return true;
        }
        false
    }

    /// Keep direct source `id` active until `until`.
    pub(crate) fn want_source_until(&self, id: &str, now: Instant, until: Instant) {
        let woke = {
            let mut leases = self.leased_sources.lock();
            leases.retain(|_, expiry| *expiry > now);
            let was_active = leases.get(id).is_some_and(|&expiry| expiry > now);
            leases
                .entry(id.to_owned())
                .and_modify(|expiry| *expiry = (*expiry).max(until))
                .or_insert(until);
            !was_active
        };
        if woke {
            self.notify_air();
        }
    }

    /// Whether `id` is currently needed by any active consumer: any program
    /// canvas (`on_air`), any non-program consumer (`Preview`, `SceneFeeds`,
    /// `VirtualCameraScene`, `IsoRecording`), or an unexpired direct-source
    /// lease. When program tracking is off, every source counts as active.
    pub(crate) fn is_source_active_at(&self, id: &str, now: Instant) -> bool {
        {
            let on_air = self.on_air.lock();
            match on_air.as_ref() {
                None => return true,
                Some(sources) if sources.contains_key(id) => return true,
                Some(_) => {}
            }
        }
        {
            let consumers = self.consumers.lock();
            if consumers.values().any(|sources| sources.contains(id)) {
                return true;
            }
        }
        self.leased_sources
            .lock()
            .get(id)
            .is_some_and(|&until| now < until)
    }

    /// Whether what's on air is known yet: with a program, once it has
    /// drawn its first frame.
    fn on_air_known(&self) -> bool {
        self.on_air.lock().is_none() || self.published.load(Ordering::SeqCst)
    }

    /// Whether a recorded program currently uses this source. Preview and
    /// unrecorded programs also keep captures open, but don't lose take slots.
    pub(crate) fn on_recorded_canvas(
        &self,
        id: &str,
        recorded: &[isocast_protocol::CanvasId],
    ) -> bool {
        let air = self.on_air.lock();
        let Some((_, shown)) = air.as_ref().and_then(|sources| sources.get(id)) else {
            return false;
        };
        self.canvas_bits
            .lock()
            .iter()
            .enumerate()
            .any(|(i, canvas)| shown & (1u64 << i.min(63)) != 0 && recorded.contains(canvas))
    }

    /// Since when source `id` has been on air, if it is; with no program,
    /// since the start.
    pub(crate) fn on_air_since(&self, id: &str) -> Option<Time> {
        match self.on_air.lock().as_ref() {
            Some(on_air) => on_air.get(id).map(|(since, _)| *since),
            None => self.start(),
        }
    }
}

/// The latest frames from a source, for frame clocks to choose from.
pub(crate) struct FrameSlot<F> {
    frames: Mutex<VecDeque<(F, Time)>>,
    pub(crate) cover: Option<Arc<crate::cover::Cover>>,
    generation: AtomicU64,
    /// First delivered picture of this capture instance (not its open time).
    pub(crate) first_picture: OnceLock<Time>,
    /// Media's decoded next pictures. Timed readers can select them without
    /// waiting for the producer's delivery wake; untimed readers cannot.
    ahead: Option<Mutex<VecDeque<(F, Time)>>>,
    /// The most frames kept.
    capacity: usize,
    /// Signalled when a frame arrives.
    arrived: Condvar,
    stopped: Mutex<Option<String>>,
    /// Some only for an actual screen/window/application capture, even
    /// while an ISO pins it across an edit. A compiled scene may outlive
    /// its capture. Running alone says nothing about the pixels' freshness.
    pub(crate) screen_running: Option<AtomicBool>,
    screen_time_confirmed: fn(&F) -> bool,
    pub(crate) screen_edge: OnceLock<Mutex<ScreenEdge>>,
    /// Frames received since the timeline started.
    pub(crate) captured: AtomicU64,
    /// Total frames ever delivered into this slot (before or after timeline start).
    delivered: AtomicU64,
    /// When the last second's frames arrived, to measure the rate.
    arrivals: Mutex<VecDeque<Instant>>,
    timeline: Arc<Timeline>,
}

pub(crate) struct ScreenEdge {
    pub reason: String,
    pub detected: Time,
    pub first: Option<Time>,
    pub ended: bool,
    pub retry_at: Option<Time>,
}

impl<F: Clone> FrameSlot<F> {
    /// The compositor's newest frame and the ISO clock's half-frame older
    /// selection, plus one arriving frame. Capture (notably SCK's eight
    /// surfaces) needs the rest back rather than a six-frame history.
    const CAPACITY: usize = 3;

    pub(crate) fn new(timeline: Arc<Timeline>) -> Self {
        Self::with_capacity(timeline, Self::CAPACITY)
    }

    /// A slot keeping at most `capacity` frames: for frames only ever read
    /// newest first, like the program's canvases.
    pub(crate) fn with_capacity(timeline: Arc<Timeline>, capacity: usize) -> Self {
        Self {
            frames: Mutex::new(VecDeque::with_capacity(capacity)),
            cover: None,
            generation: AtomicU64::new(u64::MAX),
            first_picture: OnceLock::new(),
            ahead: None,
            capacity: capacity.max(1),
            arrived: Condvar::new(),
            stopped: Mutex::new(None),
            screen_running: None,
            screen_time_confirmed: |_| true,
            screen_edge: OnceLock::new(),
            captured: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            arrivals: Mutex::new(VecDeque::new()),
            timeline,
        }
    }

    /// Program slots contain exactly one picture. Its generation is
    /// published under the same frames lock as its pixels. Recording
    /// routes are independent: they still receive every completed tick.
    pub(crate) fn program(timeline: Arc<Timeline>, cover: &Arc<crate::cover::Cover>) -> Self {
        let mut slot = Self::with_capacity(timeline, 1);
        slot.cover = Some(cover.clone());
        slot
    }

    pub(crate) fn current(&self) -> bool {
        self.cover
            .as_ref()
            .is_none_or(|gate| gate.times() == self.generation.load(Ordering::SeqCst))
    }

    pub(crate) fn push(&self, frame: F, at: Time) {
        self.push_program(frame, at, 0);
    }

    pub(crate) fn push_program(&self, frame: F, at: Time, generation: u64) {
        self.first_picture.get_or_init(|| at);
        self.delivered.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let mut arrivals = self.arrivals.lock();
        while arrivals
            .front()
            .is_some_and(|t| now - *t > Duration::from_secs(1))
            || arrivals.len() >= 1000
        {
            arrivals.pop_front();
        }
        arrivals.push_back(now);
        drop(arrivals);
        if self.timeline.start().is_some_and(|start| at >= start) {
            self.captured.fetch_add(1, Ordering::Relaxed);
        }
        let mut frames = self.frames.lock();
        if let Some(gate) = &self.cover {
            if generation != gate.times() {
                return;
            }
            self.generation.store(generation, Ordering::SeqCst);
        }
        while frames.len() >= self.capacity {
            frames.pop_front();
        }
        frames.push_back((frame, at));
        drop(frames);
        self.arrived.notify_all();
    }

    /// The newest decoded media frame whose timestamp is in the reader's
    /// presentation window. Readers share the buffers without copying pixels.
    fn ahead_until(&self, limit: Time) -> Option<(F, Time)> {
        self.ahead
            .as_ref()?
            .lock()
            .iter()
            .rev()
            .find(|(_, at)| *at <= limit)
            .cloned()
    }

    /// The newest frame captured at or after `from`, and when, waiting up
    /// to `timeout` for one to arrive; leaves it for the frame clock.
    pub(crate) fn wait_from(&self, from: Time, timeout: Duration) -> Option<(F, Time)> {
        let mut frames = self.frames.lock();
        self.arrived.wait_while_for(
            &mut frames,
            |frames| !self.current() || frames.back().is_none_or(|(_, at)| *at < from),
            timeout,
        );
        frames
            .back()
            .filter(|(_, at)| *at >= from && self.current())
            .cloned()
    }

    /// The newest frame and when it was captured, waiting up to `timeout`
    /// for one if the slot is empty; leaves it for the frame clock.
    pub(crate) fn wait_any(&self, timeout: Duration) -> Option<(F, Time)> {
        self.wait_from(Time::from_nanos(i64::MIN), timeout)
    }

    /// The newest frame captured no later than `limit`. Other readers may
    /// still be drawing an earlier tick, so only the producer trims history.
    pub(crate) fn newest_until(&self, limit: Time) -> Option<F> {
        self.peek_until_timed(limit).map(|(frame, _)| frame)
    }

    /// The newest frame captured no later than `limit`, and when (which
    /// tells it from the frame before), leaving it (and older ones) for the
    /// frame clock.
    pub(crate) fn peek_until_timed(&self, limit: Time) -> Option<(F, Time)> {
        if let Some(frame) = self.ahead_until(limit) {
            return Some(frame);
        }
        let frames = self.frames.lock();
        let (frame, at) = frames.iter().rev().find(|(_, at)| *at <= limit)?;
        Some((frame.clone(), *at))
    }

    /// The newest frame captured from `from` to `until`, and when, leaving
    /// it for the frame clock.
    pub(crate) fn peek_between(&self, from: Time, until: Time) -> Option<(F, Time)> {
        if let Some(frame) = self.ahead_until(until).filter(|(_, at)| *at >= from) {
            return Some(frame);
        }
        let frames = self.frames.lock();
        let (frame, at) = frames
            .iter()
            .rev()
            .find(|(_, at)| *at >= from && *at <= until)?;
        Some((frame.clone(), *at))
    }

    /// Frames received per second over the last second; 0 if fewer than
    /// two came, or none for half a second.
    pub(crate) fn received_fps(&self) -> f64 {
        let now = Instant::now();
        let arrivals = self.arrivals.lock();
        let recent = arrivals
            .iter()
            .filter(|t| now - **t <= Duration::from_secs(1));
        let (first, last, count) = recent.fold((None, None, 0u32), |(first, _, n), t| {
            (first.or(Some(*t)), Some(*t), n + 1)
        });
        match (first, last) {
            (Some(first), Some(last)) if count >= 2 && now - last <= Duration::from_millis(500) => {
                f64::from(count - 1) / (last - first).as_secs_f64()
            }
            _ => 0.0,
        }
    }

    /// Forget every frame.
    pub(crate) fn clear(&self) {
        // Same lock order as media delivery: invalidation and promotion
        // of a pending picture must not leave either store selectable.
        let mut ahead = self.ahead.as_ref().map(|ahead| ahead.lock());
        let mut frames = self.frames.lock();
        self.generation.store(u64::MAX, Ordering::SeqCst);
        frames.clear();
        if let Some(ahead) = ahead.as_mut() {
            ahead.clear();
        }
    }

    /// A stinger starts a new play only after every canvas let it go.
    /// Hold the on-air lock through invalidation so a concurrent canvas
    /// cannot activate the shared source between the check and the clear.
    pub(crate) fn clear_if_inactive(&self, id: &str) {
        let on_air = self.timeline.on_air.lock();
        if on_air
            .as_ref()
            .is_none_or(|sources| !sources.contains_key(id))
        {
            self.clear();
        }
    }

    /// The newest frame and when it was captured, leaving it for the frame
    /// clock.
    pub(crate) fn newest_timed(&self) -> Option<(F, Time)> {
        self.frames
            .lock()
            .back()
            .filter(|_| self.current())
            .cloned()
    }

    /// A composited input (`limit`) or direct camera input (newest).
    /// MAX leaves staged and named previews available while covered.
    /// A screen may have changed just before Off. Require actual pixels
    /// captured since then, even if the next sample takes minutes.
    pub(crate) fn viewer_frame(&self, limit: Option<Time>, from: Time) -> Option<(F, Time)> {
        if self.screen_running.is_none() || from == Time::MAX || from.as_nanos() == i64::MIN {
            return match limit {
                Some(limit) => self.peek_until_timed(limit),
                None => self.newest_timed(),
            };
        }
        let frames = self.frames.lock();
        if self.inactive_screen() {
            return None;
        }
        self.screen_picture(&frames, from, limit.unwrap_or(Time::MAX))
            .cloned()
    }

    fn screen_picture<'a>(
        &self,
        frames: &'a VecDeque<(F, Time)>,
        from: Time,
        limit: Time,
    ) -> Option<&'a (F, Time)> {
        frames
            .iter()
            .rev()
            .find(|(frame, at)| (from..=limit).contains(at) && (self.screen_time_confirmed)(frame))
    }

    pub(crate) fn inactive_screen(&self) -> bool {
        self.screen_running
            .as_ref()
            .is_some_and(|running| !running.load(Ordering::Acquire))
    }

    /// A frame already queued for a later tick cannot fill this draw.
    /// On contention keep drawing the cover, never wait on a producer.
    pub(crate) fn waiting_for_screen(&self, from: Time, limit: Time) -> bool {
        self.screen_running.is_some()
            && from != Time::MAX
            && from.as_nanos() != i64::MIN
            && (self.inactive_screen()
                || self
                    .frames
                    .try_lock()
                    .is_none_or(|frames| self.screen_picture(&frames, from, limit).is_none()))
    }

    /// The newest frame, leaving it for the frame clock.
    pub(crate) fn newest(&self) -> Option<F> {
        self.newest_timed().map(|(frame, _)| frame)
    }

    pub(crate) fn has_frame(&self) -> bool {
        !self.frames.lock().is_empty()
    }

    pub(crate) fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed)
    }

    pub(crate) fn stop(&self, reason: String) {
        let mut stopped = self.stopped.lock();
        if let Some(running) = &self.screen_running {
            running.store(false, Ordering::Release);
        }
        stopped.get_or_insert(reason);
    }

    /// Housekeeping already takes state before stopped. Serialize with
    /// stop so an unpause cannot revive a failed capture. Draws only load.
    pub(crate) fn set_screen_paused(&self, paused: bool) {
        if let Some(running) = &self.screen_running {
            let stopped = self.stopped.lock();
            running.store(!paused && stopped.is_none(), Ordering::Release);
        }
    }

    pub(crate) fn stopped(&self) -> Option<String> {
        self.stopped.lock().clone()
    }

    /// Update a stopped output's reason without briefly making it healthy.
    pub(crate) fn replace_stop(&self, reason: String) {
        *self.stopped.lock() = Some(reason);
    }

    /// Forget why it stopped: something feeds it again (a new compositor
    /// for a canvas whose last one failed).
    pub(crate) fn resume(&self) {
        self.stopped.lock().take();
    }
}

/// State shared between an audio source and its reader.
#[derive(Default)]
pub(crate) struct AudioFeed {
    /// The source has delivered audio (or is ready to).
    pub(crate) started: AtomicBool,
    pub(crate) stopped: Mutex<Option<String>>,
    pub(crate) gap: OnceLock<GapCallback>,
}

pub(crate) type GapCallback = Box<dyn Fn(Time, Duration) + Send + Sync>;

/// Interleaved audio chunks and when their first sample was captured.
pub(crate) type AudioChunks = Receiver<(Arc<[f32]>, Time)>;

pub(crate) struct Video<F> {
    pub(crate) slot: Arc<FrameSlot<F>>,
    pub(crate) width: u32,
    pub(crate) height: u32,
    /// The rate files recording it run at.
    pub(crate) fps: u32,
}

impl<F> Drop for Video<F> {
    fn drop(&mut self) {
        // Reopening replaces the video before the compositor necessarily
        // adopts the new slots. Do not revive the retired slot.
        if let Some(running) = &self.slot.screen_running {
            running.store(false, Ordering::Release);
        }
    }
}

pub(crate) struct Audio {
    pub(crate) feed: Arc<AudioFeed>,
    pub(crate) chunks: AudioChunks,
    pub(crate) channels: u32,
}

/// An opened source: what it delivers. Dropping it stops it.
pub(crate) struct Opened<P: Platform> {
    pub(crate) video: Option<Video<P::Frame>>,
    pub(crate) audio: Option<Audio>,
    /// Non-fatal note about how the source opened (e.g. USB port fallback).
    pub(crate) warning: Option<String>,
    _running: Running<P>,
}

/// Keeps a source running until dropped.
enum Running<P: Platform> {
    Capture {
        _capture: P::Capture,
        /// Request at most once per uncover, across all canvases.
        requested_after: Option<Time>,
        /// A camera's metadata reader, from [`Platform::camera_metadata`].
        camera: Option<CameraMetadataReader>,
        /// Releases this source's claimed physical camera/microphone id when
        /// the capture closes.
        _claim: Option<DeviceClaim>,
        /// For a microphone set to `"default"`, the `(id, name)` it opened,
        /// so default-input changes warn without switching automatically.
        default_microphone: Option<(String, String)>,
    },
    Generator {
        _generator: Generator,
    },
    /// A still picture: its frame stays in the slot.
    Still,
    /// Several generators, like a media file's video and audio.
    Generators {
        _generators: Vec<Generator>,
    },
    /// A web page, and what reloads it as it comes on and off air (which
    /// stops before the page closes).
    Browser {
        _watcher: Option<Generator>,
        control: Arc<dyn BrowserControl>,
        _capture: P::Capture,
    },
    /// A chat's page, its file, and what it has said.
    Chat {
        control: Arc<dyn BrowserControl>,
        _capture: P::Capture,
        _page: chat::Page,
        said: Arc<chat::Said>,
    },
}

impl<P: Platform> Opened<P> {
    pub(crate) fn refresh_screen(&mut self, platform: &P, slot: &FrameSlot<P::Frame>, from: Time) {
        if let Running::Capture {
            _capture,
            requested_after,
            ..
        } = &mut self._running
            && slot.screen_running.is_some()
            && !slot.inactive_screen()
            && *requested_after != Some(from)
        {
            *requested_after = Some(from);
            if slot.waiting_for_screen(from, Time::MAX) {
                platform.request_screen_frame(_capture);
            }
        }
    }

    pub(crate) fn paused(&self) -> bool {
        matches!(&self._running, Running::Capture { _capture, .. } if P::capture_paused(_capture))
    }
    pub(crate) fn failure(&self) -> Option<String> {
        let get = |g: &Generator| g.failure.lock().clone();
        match &self._running {
            Running::Generator { _generator } => get(_generator),
            Running::Generators { _generators } => _generators.iter().find_map(get),
            Running::Browser { _watcher, .. } => _watcher.as_ref().and_then(get),
            _ => None,
        }
    }
    /// What a camera source's capture has observed, if its platform says.
    pub(crate) fn camera_metadata(&self) -> Option<CameraMetadataReader> {
        match &self._running {
            Running::Capture { camera, .. } => camera.clone(),
            _ => None,
        }
    }
    /// The page of a browser source.
    pub(crate) fn browser(&self) -> Option<Arc<dyn BrowserControl>> {
        match &self._running {
            Running::Browser { control, .. } | Running::Chat { control, .. } => {
                Some(control.clone())
            }
            _ => None,
        }
    }
    /// What isn't right with a source that still runs.
    pub(crate) fn warning(&self, platform: &P) -> Option<String> {
        match &self._running {
            Running::Chat { said, .. } => said.warning(),
            Running::Capture {
                default_microphone: Some((opened_id, opened_name)),
                ..
            } => platform
                .default_microphone()
                .and_then(|(current_id, current_name)| {
                    (current_id != *opened_id).then(|| {
                        format!(
                            "still using {opened_name}; the default is now {current_name}; turn \
                             the source off and on to switch"
                        )
                    })
                }),
            Running::Generator { _generator } => _generator.warning.lock().clone(),
            _ => None,
        }
    }
}

/// A thread producing a synthetic source, stopped when dropped.
struct Generator {
    failure: Arc<Mutex<Option<String>>>,
    warning: Arc<Mutex<Option<String>>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Generator {
    fn spawn(run: impl FnOnce(&AtomicBool) + Send + 'static) -> Self {
        Self::spawn_with_warning(Arc::new(Mutex::new(None)), run)
    }

    fn spawn_with_warning(
        warning: Arc<Mutex<Option<String>>>,
        run: impl FnOnce(&AtomicBool) + Send + 'static,
    ) -> Self {
        let failure = Arc::new(Mutex::new(None));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = thread::spawn({
            let stop = stop.clone();
            let failure = failure.clone();
            move || {
                if let Err(message) =
                    isocast_diagnostics::contain("source generator", || run(&stop))
                {
                    isocast_diagnostics::emit(
                        "error",
                        "source",
                        "source worker failed",
                        serde_json::json!({"error":message}),
                    );
                    *failure.lock() = Some(message);
                }
            }
        });
        Self {
            failure,
            warning,
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Generator {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// How long opening a source may take before it is given up on.
const OPEN_TIMEOUT: Duration = Duration::from_secs(8);
/// Given-up opens of one source that may still be stuck in macOS at once.
/// A native call can't be cancelled, so each holds its thread until macOS
/// returns (a driver that stops answering made Core Audio wait 11 minutes,
/// #82); a retry still starts a fresh open, since the device may answer
/// again, but no more than this many pile up.
const STUCK_PER_SOURCE: usize = 2;
/// Opens, stuck or not, of all sources at once.
const OPENS_AT_MOST: usize = 32;

/// What the user can do about a source that doesn't answer.
pub(crate) struct OpenHelp {
    /// What is opened, for messages: `microphone "Studio Audio"`.
    what: String,
    /// Waiting for this permission's prompt, if one may be up.
    permission: Option<String>,
    /// A device with a driver of its own (a camera or microphone).
    device: bool,
}

impl OpenHelp {
    fn context(&self) -> String {
        match (&self.permission, self.device) {
            (Some(p), _) => format!(
                "waiting for permission: {p}; {}",
                wording::select_linux(
                    "check the macOS permission prompt or Privacy & Security",
                    "check Windows Settings › Privacy & security (Privacy on Windows 10); Camera and Microphone must allow desktop apps (isocastd.exe)",
                    "check that the device exists and isn't held by another app, and that PipeWire and the desktop's screen-sharing portal are running"
                )
            ),
            (None, true) => format!(
                "its driver, or the app that provides it, isn't answering {}: \
                 quit and reopen that app or unplug and replug the device (or choose another \
                 device), then start again",
                wording::OS
            ),
            (None, false) => "check its file/device, then start again".into(),
        }
    }
}

/// Run a native open on its own thread for the platform's bounded timeout,
/// including time spent behind macOS prompts. `slot` names what is opened
/// (a source and its device): a timed-out open is given up on and the next
/// one starts afresh, while at most [`STUCK_PER_SOURCE`] given-up opens of
/// one slot may still be running.
fn bounded_open<T: Send + 'static>(
    slot: String,
    help: OpenHelp,
    timeout: Duration,
    run: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    /// The opens still running, by slot: each one's token and when it
    /// began; notified as each returns.
    type Running = (Mutex<HashMap<String, Vec<(u64, Instant)>>>, Condvar);
    static PENDING: OnceLock<Running> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let pending = PENDING.get_or_init(Default::default);
    let context = help.context();
    let what = &help.what;
    let token = NEXT.fetch_add(1, Ordering::Relaxed);
    let deadline = Instant::now() + timeout;
    {
        let mut slots = pending.0.lock();
        // With too many stuck, wait (within the same time) for one to
        // return: a device that answers again opens at once.
        loop {
            let running = slots.get(&slot).map_or(&[][..], Vec::as_slice);
            if running.len() < STUCK_PER_SOURCE {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                let oldest = running.iter().map(|(_, began)| began.elapsed()).max();
                bail!(
                    "{what} is not answering: {} earlier opens are still waiting on {os} \
                     (the oldest for {} s); {context}",
                    running.len(),
                    oldest.unwrap_or_default().as_secs(),
                    os = wording::OS
                );
            }
            pending.1.wait_for(&mut slots, deadline - now);
        }
        if slots.values().map(Vec::len).sum::<usize>() >= OPENS_AT_MOST {
            bail!(
                "too many sources are opening at once (at most {OPENS_AT_MOST}); check \
                 permissions and devices"
            );
        }
        slots
            .entry(slot.clone())
            .or_default()
            .push((token, Instant::now()));
    }
    // Frees the slot when the native call returns, however late, and says
    // how a given-up open ended (devices that wake up again, or fail).
    struct Pending {
        pending: &'static Running,
        slot: String,
        what: String,
        token: u64,
        abandoned: Arc<AtomicBool>,
        outcome: Option<String>,
    }
    impl Drop for Pending {
        fn drop(&mut self) {
            let mut slots = self.pending.0.lock();
            let mut began = None;
            if let Some(running) = slots.get_mut(&self.slot) {
                if let Some(at) = running.iter().position(|(t, _)| *t == self.token) {
                    began = Some(running.remove(at).1);
                }
                if running.is_empty() {
                    slots.remove(&self.slot);
                }
            }
            drop(slots);
            self.pending.1.notify_all();
            if self.abandoned.load(Ordering::SeqCst) {
                isocast_diagnostics::emit(
                    "warn",
                    "source",
                    "given-up source open returned",
                    serde_json::json!({
                        "source": self.what,
                        "seconds": began.map(|b| b.elapsed().as_secs_f64()),
                        "outcome": self.outcome.as_deref().unwrap_or("crashed"),
                    }),
                );
            }
        }
    }
    let abandoned = Arc::new(AtomicBool::new(false));
    let mut guard = Pending {
        pending,
        slot,
        what: what.clone(),
        token,
        abandoned: abandoned.clone(),
        outcome: None,
    };
    let (tx, rx) = sync_channel(1);
    thread::spawn(move || {
        let result = isocast_diagnostics::contain("native source open", run)
            .map_err(anyhow::Error::msg)
            .and_then(|r| r);
        guard.outcome = Some(match &result {
            Ok(_) => "opened, then closed".into(),
            Err(err) => format!("failed: {err:#}"),
        });
        // A given-up open's capture is dropped (closed) here, unused.
        let _ = tx.send(result);
        drop(guard);
    });
    match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(result) => result,
        Err(RecvTimeoutError::Timeout) => {
            abandoned.store(true, Ordering::SeqCst);
            // It may have finished just now: then use it after all.
            if let Ok(result) = rx.try_recv() {
                abandoned.store(false, Ordering::SeqCst);
                return result;
            }
            isocast_diagnostics::emit(
                "warn",
                "source",
                "source open given up",
                serde_json::json!({"source": what, "seconds": timeout.as_secs()}),
            );
            bail!(
                "{what} did not open within {} s; {context}",
                timeout.as_secs()
            )
        }
        Err(RecvTimeoutError::Disconnected) => bail!("opening {what} crashed"),
    }
}

/// Reserve an actual open before publishing its pending status.
pub(crate) fn begin_open<P: Platform>(platform: &P, setup: &Setup, id: &str) -> SourceOpenBudget {
    setup.source(id).map_or(
        SourceOpenBudget {
            timeout: OPEN_TIMEOUT,
            wait_for_picture: None,
        },
        |s| platform.begin_source_open(&s.kind),
    )
}

/// Open the setup's source `id`, on the timeline that starts at `timeline`;
/// text showing a data key shows `data`'s value.
pub(crate) fn open<P: Platform>(
    platform: &P,
    setup: &Setup,
    id: &str,
    timeline: &Arc<Timeline>,
    data: &Arc<DataStore>,
    budget: SourceOpenBudget,
) -> Result<Opened<P>> {
    open_with_claims(platform, setup, id, timeline, data, budget, None)
}

pub(crate) fn open_with_claims<P: Platform>(
    platform: &P,
    setup: &Setup,
    id: &str,
    timeline: &Arc<Timeline>,
    data: &Arc<DataStore>,
    budget: SourceOpenBudget,
    claims: Option<Arc<Mutex<DeviceClaims>>>,
) -> Result<Opened<P>> {
    let kind = setup.source(id).map(|s| &s.kind);
    let permission = kind.and_then(|kind| platform.source_permission(kind));
    // Opens are told apart by source and device, so choosing another
    // device opens at once even while the old one is stuck.
    let slot = format!(
        "source {id:?} {}",
        kind.and_then(|k| serde_json::to_string(k).ok())
            .unwrap_or_default()
    );
    let help = match kind {
        Some(SourceKind::Microphone(m)) => OpenHelp {
            what: format!("microphone {:?}", m.device),
            permission,
            device: true,
        },
        Some(SourceKind::Camera(c)) => OpenHelp {
            what: format!("camera {:?}", c.device),
            permission,
            device: true,
        },
        _ => OpenHelp {
            what: "the source".into(),
            permission,
            device: false,
        },
    };
    let (platform, setup, id, timeline, data) = (
        platform.clone(),
        setup.clone(),
        id.to_string(),
        timeline.clone(),
        data.clone(),
    );
    let (key, began) = (format!("source {id:?}"), std::time::Instant::now());
    let timeout = budget.timeout;
    if let Some(notice) = budget.wait_for_picture {
        isocast_diagnostics::diagnostic!("info"; "{key}: {notice} (up to {} s)", timeout.as_secs());
    }
    let opened = bounded_open(slot, help, timeout, move || {
        open_native(&platform, &setup, &id, &timeline, &data, claims.as_ref())
    })
    .and_then(|opened| {
        if let Some(detail) = budget.wait_for_picture {
            let opened_at = Instant::now();
            let video = opened.video.as_ref().context("expected a video source")?;
            await_open_picture(&video.slot, began, timeout, detail)?;
            isocast_diagnostics::diagnostic!("info"; "{key}: first picture {} ms after native open", opened_at.elapsed().as_millis());
        }
        Ok(opened)
    });
    isocast_diagnostics::debug!(
        "capture: {key} {} after {:?}",
        if opened.is_ok() { "opened" } else { "failed" },
        began.elapsed()
    );
    opened
}

/// Use the rest of the original open budget, not another full timeout after
/// the helper says ready. The ISO preflight keeps its 3 s limit for running sources.
fn await_open_picture<F: Clone>(
    slot: &FrameSlot<F>,
    began: Instant,
    timeout: Duration,
    detail: &str,
) -> Result<()> {
    let deadline = began + timeout;
    loop {
        if let Some(reason) = slot.stopped() {
            bail!("stopped before its first picture: {reason}");
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if slot.wait_any(left.min(Duration::from_millis(50))).is_some() {
            return Ok(());
        }
        if left.is_zero() {
            bail!(
                "no first picture within {} s of {detail}",
                timeout.as_secs()
            );
        }
    }
}

#[test]
fn an_open_without_a_picture_does_not_restart_its_deadline() {
    let slot = FrameSlot::new(Arc::new(Timeline::default()));
    let budget = Duration::from_secs(35);
    let began = Instant::now() - budget;
    let detail = "starting the web engine";
    let err = await_open_picture(&slot, began, budget, detail).unwrap_err();
    assert_eq!(
        err.to_string(),
        "no first picture within 35 s of starting the web engine"
    );
    slot.push((), Time::from_nanos(1));
    assert!(await_open_picture(&slot, began, budget, detail).is_ok());
}

fn open_native<P: Platform>(
    platform: &P,
    setup: &Setup,
    id: &str,
    timeline: &Arc<Timeline>,
    data: &Arc<DataStore>,
    claims: Option<&Arc<Mutex<DeviceClaims>>>,
) -> Result<Opened<P>> {
    let Some(source) = setup.source(id) else {
        let ids: Vec<&str> = setup.sources.iter().map(|s| s.id.as_str()).collect();
        bail!("no source {id:?}; sources: {}", ids.join(", "));
    };
    match &source.kind {
        SourceKind::Display(display) => screen(
            platform,
            setup,
            source,
            timeline,
            ScreenTarget::Display {
                display: &display.display,
                source: id,
            },
            display.cursor,
        ),
        SourceKind::Window(window) => screen(
            platform,
            setup,
            source,
            timeline,
            ScreenTarget::Window {
                app: &window.app,
                title: window.title.as_deref(),
                source: &source.id,
            },
            window.cursor,
        ),
        SourceKind::Application(application) => screen(
            platform,
            setup,
            source,
            timeline,
            ScreenTarget::Application {
                app: &application.app,
                display: &application.display,
            },
            application.cursor,
        ),
        SourceKind::Camera(camera) => {
            if let Ok(report) = platform.permissions()
                && !matches!(
                    report.permissions.camera,
                    isocast_protocol::devices::Permission::Granted
                        | isocast_protocol::devices::Permission::Unknown
                )
            {
                let state = report.permissions.camera;
                let step = report
                    .details
                    .iter()
                    .find(|d| d.permission == isocast_protocol::devices::PermissionKind::Camera)
                    .and_then(|d| d.next_step.as_deref());
                let detail = match step {
                    Some(step) => format!("camera permission is {}: {step}", state.label()),
                    None => format!("camera permission is {}", state.label()),
                };
                return Err(anyhow::Error::new(PermissionNeeded {
                    label: "Camera",
                    detail,
                }));
            }
            // Hosted Windows has no capture hardware. Only substitute the
            // producer in this isolated debug fixture; admission still sees
            // an actual Camera source definition, not a restartable pattern.
            #[cfg(all(windows, debug_assertions))]
            if camera.device == "isocast-e2e-camera"
                && std::env::var("ISOCAST_TEST_TAKE_GPU").as_deref() == Ok("developer-off")
                && let Some(setup_path) =
                    std::env::var_os("ISOCAST_SETUP").map(std::path::PathBuf::from)
                && setup_path.is_absolute()
                && std::env::var_os("ISOCAST_SOCKET").map(std::path::PathBuf::from)
                    == Some(setup_path.with_file_name("d.sock"))
            {
                return test_pattern(
                    platform,
                    id,
                    &TestPatternSource {
                        width: setup.canvas.width,
                        height: setup.canvas.height,
                        fps: setup.canvas.fps,
                    },
                    timeline,
                );
            }
            let CameraSource {
                width, height, fps, ..
            } = camera;
            let (resolved_device, warning, claim) = match platform.camera_identities() {
                Ok(candidates) => {
                    device_match::resolve_camera_and_claim(id, camera, &candidates, setup, claims)?
                }
                Err(_) => (camera.device.clone(), None, None),
            };
            let slot = Arc::new(FrameSlot::new(timeline.clone()));
            let request = CameraRequest {
                size: width.zip(*height),
                fps: *fps,
            };
            let sink = slot_sink(&slot);
            let (capture, format) =
                platform.capture_camera(&resolved_device, request, &setup.canvas, sink)?;
            let camera = platform.camera_metadata(&capture);
            let mut opened = captured_video(slot, capture, format, camera);
            opened.warning = warning;
            if let Running::Capture { _claim, .. } = &mut opened._running {
                *_claim = claim;
            }
            Ok(opened)
        }
        SourceKind::Microphone(microphone) => {
            let (resolved_device, warning, claim) = match platform.microphone_identities() {
                Ok(candidates) => device_match::resolve_microphone_and_claim(
                    id,
                    microphone,
                    &candidates,
                    setup,
                    claims,
                )?,
                Err(_) => (microphone.device.clone(), None, None),
            };
            let (feed, sink, chunks) = audio_feed(id);
            let (capture, channels) = platform.capture_microphone(
                &resolved_device,
                microphone.channels.as_deref(),
                sink,
            )?;
            let default_microphone = (microphone.device == "default")
                .then(|| {
                    platform
                        .microphone_device(&capture)
                        .or_else(|| platform.default_microphone())
                })
                .flatten();
            let mut opened = captured_audio(feed, chunks, capture, channels);
            opened.warning = warning;
            if let Running::Capture {
                _claim,
                default_microphone: opened_default,
                ..
            } = &mut opened._running
            {
                *_claim = claim;
                *opened_default = default_microphone;
            }
            Ok(opened)
        }
        SourceKind::SystemAudio(system) => {
            let (feed, sink, chunks) = audio_feed(id);
            // What monitoring plays would otherwise be recorded again.
            let (capture, channels) =
                platform.capture_system_audio(&system.exclude, sink, setup.monitors())?;
            Ok(captured_audio(feed, chunks, capture, channels))
        }
        SourceKind::ApplicationAudio(application) => {
            let (feed, sink, chunks) = audio_feed(id);
            let (capture, channels) = platform.capture_application_audio(&application.app, sink)?;
            Ok(captured_audio(feed, chunks, capture, channels))
        }
        SourceKind::TestPattern(pattern) => test_pattern(platform, id, pattern, timeline),
        SourceKind::Color(color) => {
            let [r, g, b, a] = color.color.rgba().context("not a colour")?;
            let byte = |v: f32| (v * 255.0).round() as u8;
            let (width, height) = (
                color.width.unwrap_or(setup.canvas.width),
                color.height.unwrap_or(setup.canvas.height),
            );
            let picture = Picture {
                width,
                height,
                rgba: [byte(r), byte(g), byte(b), byte(a)].repeat((width * height) as usize),
            };
            still(platform, timeline, &picture, setup.canvas.fps)
        }
        SourceKind::Image(image) => {
            let path = expand_home(&image.path);
            let mut loaded = picture::load(&path, image.width.zip(image.height))?;
            let mut opened = if loaded.frames.len() == 1 {
                let (picture, _) = loaded.frames.remove(0);
                still(platform, timeline, &picture, setup.canvas.fps)?
            } else {
                animation(platform, id, timeline, loaded.frames, setup.canvas.fps)?
            };
            opened.warning = loaded.warning;
            Ok(opened)
        }
        SourceKind::Slideshow(slideshow) => {
            slideshow_generator(platform, id, slideshow, setup, timeline)
        }
        SourceKind::Text(settings) if settings.countdown_seconds.is_some() => {
            text_countdown(platform, id, settings, timeline, setup.canvas.fps)
        }
        SourceKind::Text(settings) => match (&settings.file, &settings.data) {
            (Some(file), _) => text_file(
                platform,
                settings,
                expand_home(file),
                timeline,
                setup.canvas.fps,
            ),
            (None, Some(key)) => {
                text_data(platform, settings, key, data, timeline, setup.canvas.fps)
            }
            (None, None) => {
                let rendered =
                    text::render_checked(settings, settings.text.as_deref().unwrap_or(""));
                let mut opened = still(platform, timeline, &rendered.picture, setup.canvas.fps)?;
                opened.warning = rendered.warning;
                Ok(opened)
            }
        },
        SourceKind::Tone(tone) => Ok(tone_generator(platform, id, tone, timeline)),
        SourceKind::Media(settings) => media(platform, id, settings, setup, timeline, None),
        SourceKind::Browser(browser) => {
            let file = browser.file.as_deref().map(expand_home);
            let location = match (&browser.url, &file) {
                (Some(url), _) => PageLocation::Url(url),
                (None, Some(file)) => PageLocation::File(file),
                (None, None) => bail!("give the page's url or file"),
            };
            let page = BrowserPage {
                location,
                width: browser.width,
                height: browser.height,
                fps: browser.fps,
                css: &browser.css,
                epoch: Some(timeline.epoch()),
                own: None,
            };
            let slot = Arc::new(FrameSlot::new(timeline.clone()));
            let (audio, audio_sink) = match browser.control_audio {
                true => {
                    let (feed, sink, chunks) = audio_feed(id);
                    // A page may stay silent; sessions needn't wait for it.
                    feed.started.store(true, Ordering::SeqCst);
                    let audio = Audio {
                        feed,
                        chunks,
                        channels: 2,
                    };
                    (Some(audio), Some(sink))
                }
                false => (None, None),
            };
            let (capture, format, control) =
                platform.capture_browser(&page, slot_sink(&slot), audio_sink)?;
            let watcher = (browser.shutdown_when_hidden || browser.refresh_when_shown).then(|| {
                let (id, timeline, control) = (id.to_string(), timeline.clone(), control.clone());
                let (shutdown, refresh) =
                    (browser.shutdown_when_hidden, browser.refresh_when_shown);
                Generator::spawn(move |stop| {
                    follow_air(&id, &timeline, &*control, shutdown, refresh, stop)
                })
            });
            Ok(Opened {
                video: Some(Video {
                    slot,
                    width: format.width,
                    height: format.height,
                    // Files recording it follow the canvas.
                    fps: setup.canvas.fps,
                }),
                audio,
                warning: None,
                _running: Running::Browser {
                    _watcher: watcher,
                    control,
                    _capture: capture,
                },
            })
        }
        SourceKind::Chat(settings) => chat_page(platform, settings, timeline, setup.canvas.fps),
    }
}

/// A chat: Isocast's own page, opened once it has joined the channel (or
/// can't yet, which is a warning). A channel that doesn't exist fails.
fn chat_page<P: Platform>(
    platform: &P,
    settings: &ChatSource,
    timeline: &Arc<Timeline>,
    fps: u32,
) -> Result<Opened<P>> {
    let file = chat::Page::write(settings)?;
    let path = file.path();
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    let said = Arc::new(chat::Said::default());
    let page = BrowserPage {
        location: PageLocation::File(&path),
        width: settings.width,
        height: settings.height,
        fps: ChatSource::FPS,
        css: "",
        epoch: Some(timeline.epoch()),
        own: Some(OwnPage(Arc::new({
            let (slot, said) = (slot.clone(), said.clone());
            move |message| {
                if let Some(why) = said.hear(message) {
                    slot.stop(why);
                }
            }
        }))),
    };
    let (capture, format, control) = platform.capture_browser(&page, slot_sink(&slot), None)?;
    said.wait_joined()?;
    Ok(Opened {
        warning: None,
        video: Some(Video {
            slot,
            width: format.width,
            height: format.height,
            fps,
        }),
        audio: None,
        _running: Running::Chat {
            control,
            _capture: capture,
            _page: file,
            said,
        },
    })
}

/// A screen capture: the same pixels a recording of the setup gets.
fn screen<P: Platform>(
    platform: &P,
    setup: &Setup,
    source: &Source,
    timeline: &Arc<Timeline>,
    target: ScreenTarget<'_>,
    cursor: bool,
) -> Result<Opened<P>> {
    let slot = Arc::new(FrameSlot {
        screen_running: Some(AtomicBool::new(true)),
        screen_time_confirmed: P::screen_time_confirmed,
        ..FrameSlot::new(timeline.clone())
    });
    // Its depth follows its ISO file (`IsoRecording::captures_ten_bit`).
    let ten_bit = setup.recording.iso.captures_ten_bit(source);
    // Screens have no frame rate of their own; they follow the canvas.
    let sink = slot_sink(&slot);
    let video = VideoSink {
        frame: Box::new({
            let slot = slot.clone();
            move |frame, at| {
                if let Some(edge) = slot.screen_edge.get() {
                    let mut edge = edge.lock();
                    if edge.ended || at < edge.detected {
                        return;
                    }
                    (sink.frame)(frame, at);
                    edge.first.get_or_insert(at);
                    return;
                }
                (sink.frame)(frame, at);
            }
        }),
        stopped: sink.stopped,
    };
    let interruption = Box::new({
        let slot = slot.clone();
        let platform = platform.clone();
        move |reason: String, ended| {
            let detected = platform.now();
            let edge = slot.screen_edge.get_or_init(|| {
                Mutex::new(ScreenEdge {
                    reason: reason.clone(),
                    detected,
                    first: None,
                    ended,
                    retry_at: None,
                })
            });
            let mut edge = edge.lock();
            if edge.first.is_some() {
                edge.detected = detected;
                edge.retry_at = None;
            }
            if !ended {
                edge.retry_at = Some(detected);
            }
            edge.first = None;
            edge.ended = ended;
            edge.reason.clone_from(&reason);
            slot.clear();
            if ended {
                slot.stop(reason);
            }
        }
    });
    let (capture, format) = platform.capture_pinned_screen(
        target,
        setup.canvas.fps,
        ten_bit,
        cursor,
        crate::ScreenSink {
            video,
            interruption,
        },
    )?;
    Ok(captured_video(slot, capture, format, None))
}

/// Unload a browser source's page while no active consumer shows or records it
/// (`shutdown`, after [`BROWSER_IDLE_GRACE`]) and reload it when a program
/// canvas shows it again (`refresh`), until `stop`.
fn follow_air(
    id: &str,
    timeline: &Timeline,
    control: &dyn BrowserControl,
    shutdown: bool,
    refresh: bool,
    stop: &AtomicBool,
) {
    follow_air_with_grace(
        id,
        timeline,
        control,
        shutdown,
        refresh,
        BROWSER_IDLE_GRACE,
        stop,
    );
}

fn follow_air_with_grace(
    id: &str,
    timeline: &Timeline,
    control: &dyn BrowserControl,
    shutdown: bool,
    refresh: bool,
    grace: Duration,
    stop: &AtomicBool,
) {
    if timeline.wait(stop).is_none() {
        return;
    }
    while !timeline.on_air_known() {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        thread::sleep(Duration::from_millis(5));
    }
    // The page loaded when the source opened.
    let mut loaded = true;
    let mut last_on_air = None;
    let mut first = true;
    let mut inactive_since: Option<Instant> = None;
    while !stop.load(Ordering::SeqCst) {
        let seq = timeline.air_seq();
        let now = Instant::now();
        let active = timeline.is_source_active_at(id, now);
        let since = timeline.on_air_since(id);
        let mut just_loaded = false;
        if active {
            inactive_since = None;
            if shutdown && !loaded {
                control.set_loaded(true);
                loaded = true;
                just_loaded = true;
            }
        } else if shutdown && loaded {
            let started = *inactive_since.get_or_insert(now);
            if now.saturating_duration_since(started) >= grace {
                control.set_loaded(false);
                loaded = false;
            }
        }
        if refresh && !first && !just_loaded && since.is_some() && since != last_on_air {
            control.refresh();
        }
        last_on_air = since;
        first = false;
        let wait = if shutdown
            && loaded
            && let Some(started) = inactive_since
        {
            grace
                .saturating_sub(now.saturating_duration_since(started))
                .min(Duration::from_millis(20))
        } else {
            Duration::from_millis(20)
        };
        timeline.wait_air_change(seq, wait, stop);
    }
}

fn captured_video<P: Platform>(
    slot: Arc<FrameSlot<P::Frame>>,
    capture: P::Capture,
    format: CaptureFormat,
    camera: Option<CameraMetadataReader>,
) -> Opened<P> {
    Opened {
        video: Some(Video {
            slot,
            width: format.width,
            height: format.height,
            fps: format.fps,
        }),
        audio: None,
        warning: None,
        _running: Running::Capture {
            _capture: capture,
            requested_after: None,
            camera,
            _claim: None,
            default_microphone: None,
        },
    }
}

fn captured_audio<P: Platform>(
    feed: Arc<AudioFeed>,
    chunks: AudioChunks,
    capture: P::Capture,
    channels: u32,
) -> Opened<P> {
    Opened {
        video: None,
        audio: Some(Audio {
            feed,
            chunks,
            channels,
        }),
        warning: None,
        _running: Running::Capture {
            _capture: capture,
            requested_after: None,
            camera: None,
            _claim: None,
            default_microphone: None,
        },
    }
}

/// A sink that feeds a capture's frames into `slot`.
fn slot_sink<F: Clone + Send + 'static>(slot: &Arc<FrameSlot<F>>) -> VideoSink<F> {
    VideoSink {
        frame: Box::new({
            let slot = slot.clone();
            move |frame, at| slot.push(frame, at)
        }),
        stopped: Box::new({
            let slot = slot.clone();
            move |reason| slot.stop(reason)
        }),
    }
}

/// A feed for an audio capture, and the sink it delivers into.
fn audio_feed(id: &str) -> (Arc<AudioFeed>, AudioSink, AudioChunks) {
    let feed = Arc::new(AudioFeed::default());
    let (tx, rx) = sync_channel(AUDIO_QUEUE);
    let sink = AudioSink {
        report_gap: Box::new({
            let (id, feed) = (id.to_owned(), feed.clone());
            move |until, duration| {
                isocast_diagnostics::diagnostic!("warn";
                    "audio source {id:?} reported a {:.2} ms gap", duration.as_secs_f64() * 1000.0
                );
                if let Some(report) = feed.gap.get() {
                    report(until, duration);
                }
            }
        }),
        samples: Box::new({
            let feed = feed.clone();
            move |samples, at| {
                feed.started.store(true, Ordering::SeqCst);
                let _ = tx.try_send((samples.into(), at));
            }
        }),
        stopped: Box::new({
            let feed = feed.clone();
            move |reason| {
                feed.stopped.lock().get_or_insert(reason);
            }
        }),
    };
    (feed, sink, rx)
}

/// The test pattern: a first frame at once, then one frame per tick of the
/// timeline, so its flashes fall exactly on whole seconds.
fn test_pattern<P: Platform>(
    platform: &P,
    id: &str,
    settings: &TestPatternSource,
    timeline: &Arc<Timeline>,
) -> Result<Opened<P>> {
    let &TestPatternSource { width, height, fps } = settings;
    let pattern = TestPattern::new(id, width, height, fps);
    // Opt-in fault exercise for an isolated developer-mode engine: e.g.
    // ISOCAST_TEST_PATTERN_FAIL_AFTER=bars=5 stops that synthetic capture
    // five seconds into the live clock. Real capture sources are unaffected.
    let fail_after = std::env::var("ISOCAST_TEST_PATTERN_FAIL_AFTER")
        .ok()
        .and_then(|value| {
            let (source, seconds) = value.split_once('=')?;
            let seconds: f64 = seconds.parse().ok()?;
            (source == id && seconds.is_finite() && seconds >= 0.0)
                .then(|| Duration::try_from_secs_f64(seconds).ok())
                .flatten()
        });
    let mut clock = timeline
        .clocks
        .start(format!("source:{id}:video"), Duration::from_secs(1) / fps);
    let mut pool = platform.frame_pool(width, height)?;
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    if let Some(frame) =
        pool.draw(&mut |pixels, stride| pattern.draw(0, Duration::ZERO, pixels, stride))?
    {
        slot.push(frame, platform.now());
    }
    let generator = Generator::spawn({
        let (platform, slot, timeline) = (platform.clone(), slot.clone(), timeline.clone());
        move |stop| {
            // On time like a device's frames (#78): at the default QoS its
            // wakes ran up to 100 ms late, showing a pulse frames late.
            platform.real_time_thread();
            let Some(start) = timeline.wait(stop) else {
                return;
            };
            // A generator that falls behind drops frames, like a real device
            // would, instead of drifting late.
            let late = Duration::from_secs(2) / fps;
            let mut pool = Some(pool);
            for n in 0.. {
                let pts = start.add_ticks(n, fps);
                if !sleep_until(&platform, &mut clock, pts, stop) {
                    return;
                }
                if platform.retiring_video() {
                    pool.take();
                    slot.clear();
                    continue;
                }
                if platform.now() > pts + late {
                    continue;
                }
                let since_start = pts.saturating_since(start);
                if fail_after.is_some_and(|after| since_start >= after) && crate::trace::on() {
                    slot.stop("test_pattern: injected capture failure (developer mode)".into());
                    return;
                }
                if pool.is_none() {
                    match platform.frame_pool(width, height) {
                        Ok(new) => pool = Some(new),
                        Err(err) => {
                            slot.stop(format!("{err:#}"));
                            return;
                        }
                    }
                }
                match pool
                    .as_mut()
                    .unwrap()
                    .draw(&mut |pixels, stride| pattern.draw(n, since_start, pixels, stride))
                {
                    Ok(Some(frame)) => slot.push(frame, pts),
                    Ok(None) => {}
                    Err(_) if platform.recording_device_failed() => {}
                    Err(err) => {
                        slot.stop(format!("{err:#}"));
                        return;
                    }
                }
            }
        }
    });
    Ok(Opened {
        video: Some(Video {
            slot,
            width,
            height,
            fps,
        }),
        audio: None,
        warning: None,
        _running: Running::Generator {
            _generator: generator,
        },
    })
}

/// The tone: 10 ms chunks on the timeline, each delivered once all of it
/// has "happened", like a capture device.
fn tone_generator<P: Platform>(
    platform: &P,
    id: &str,
    settings: &ToneSource,
    timeline: &Arc<Timeline>,
) -> Opened<P> {
    let feed = Arc::new(AudioFeed::default());
    // Synthetic audio is ready at once.
    feed.started.store(true, Ordering::SeqCst);
    let (tx, chunks) = sync_channel::<(Arc<[f32]>, Time)>(AUDIO_QUEUE);
    let tone = Tone::new(settings.frequency);
    let mut clock = timeline
        .clocks
        .start(format!("source:{id}:audio"), Duration::from_millis(10));
    let generator = Generator::spawn({
        let (platform, timeline) = (platform.clone(), timeline.clone());
        move |stop| {
            let Some(start) = timeline.wait(stop) else {
                return;
            };
            let channels = Tone::CHANNELS as usize;
            for n in 0.. {
                let first = n * AUDIO_CHUNK;
                if !sleep_until(
                    &platform,
                    &mut clock,
                    start.add_ticks(first + AUDIO_CHUNK, SAMPLE_RATE),
                    stop,
                ) {
                    return;
                }
                let mut samples = vec![0.0; AUDIO_CHUNK as usize * channels];
                tone.fill(first, &mut samples);
                let pts = start.add_ticks(first, SAMPLE_RATE);
                let _ = tx.try_send((samples.into(), pts));
            }
        }
    });
    Opened {
        video: None,
        audio: Some(Audio {
            feed,
            chunks,
            channels: Tone::CHANNELS,
        }),
        warning: None,
        _running: Running::Generator {
            _generator: generator,
        },
    }
}

/// A picture that never changes: one frame, kept in the slot and repeated
/// by the frame clock.
fn still<P: Platform>(
    platform: &P,
    timeline: &Arc<Timeline>,
    picture: &Picture,
    fps: u32,
) -> Result<Opened<P>> {
    let mut pool = platform.frame_pool(picture.width, picture.height)?;
    let frame = pool
        .draw(&mut |pixels, stride| picture.write_bgra(pixels, stride))?
        .context("could not draw the picture")?;
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    slot.push(frame, platform.now());
    Ok(Opened {
        video: Some(Video {
            slot,
            width: picture.width,
            height: picture.height,
            fps,
        }),
        audio: None,
        warning: None,
        _running: Running::Still,
    })
}

/// An animated GIF, looping on the timeline.
fn animation<P: Platform>(
    platform: &P,
    id: &str,
    timeline: &Arc<Timeline>,
    frames: Vec<(Picture, Duration)>,
    fps: u32,
) -> Result<Opened<P>> {
    let (width, height) = (frames[0].0.width, frames[0].0.height);
    let mut clock = timeline
        .clocks
        .start(format!("source:{id}:video"), Duration::from_secs(1) / fps);
    let mut pool = platform.frame_pool(width, height)?;
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    if let Some(frame) = pool.draw(&mut |pixels, stride| frames[0].0.write_bgra(pixels, stride))? {
        slot.push(frame, platform.now());
    }
    let generator = Generator::spawn({
        let (platform, slot, timeline) = (platform.clone(), slot.clone(), timeline.clone());
        move |stop| {
            let Some(start) = timeline.wait(stop) else {
                return;
            };
            let mut at = start;
            for (picture, delay) in frames.iter().cycle() {
                if !sleep_until(&platform, &mut clock, at, stop) {
                    return;
                }
                if let Ok(Some(frame)) =
                    pool.draw(&mut |pixels, stride| picture.write_bgra(pixels, stride))
                {
                    slot.push(frame, at);
                }
                at = at + *delay;
            }
        }
    });
    Ok(Opened {
        video: Some(Video {
            slot,
            width,
            height,
            fps,
        }),
        audio: None,
        warning: None,
        _running: Running::Generator {
            _generator: generator,
        },
    })
}

/// Frames drawn per second while a slide show fades between images.
const FADE_FPS: u32 = 30;

/// A slide show: each image for `slide_ms`, fading into the next over the
/// end of it; images are decoded as they come up.
fn slideshow_generator<P: Platform>(
    platform: &P,
    id: &str,
    settings: &SlideshowSource,
    setup: &Setup,
    timeline: &Arc<Timeline>,
) -> Result<Opened<P>> {
    let mut files: Vec<std::path::PathBuf> =
        settings.files.iter().map(|f| expand_home(f)).collect();
    if settings.shuffle {
        // A cheap shuffle seeded by the clock; the order needn't be secure.
        let mut seed = platform.now().as_nanos() as u64 | 1;
        for i in (1..files.len()).rev() {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            files.swap(i, (seed % (i as u64 + 1)) as usize);
        }
    }
    let (first, first_warning) = first_picture(&files[0])?;
    let (width, height) = settings
        .width
        .zip(settings.height)
        .map(|(w, h)| {
            (
                w.clamp(1, isocast_protocol::MAX_PICTURE_DIMENSION),
                h.clamp(1, isocast_protocol::MAX_PICTURE_DIMENSION),
            )
        })
        .unwrap_or((first.width, first.height));
    let first = first.fit(width, height);
    let warning = Arc::new(Mutex::new(first_warning));
    let mut pool = platform.frame_pool(width, height)?;
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    if let Some(frame) = pool.draw(&mut |pixels, stride| first.write_bgra(pixels, stride))? {
        slot.push(frame, platform.now());
    }
    let slide = Duration::from_millis(settings.slide_ms.into());
    let fade = if settings.transition.is_cut() {
        Duration::ZERO
    } else {
        Duration::from_millis(settings.transition.duration_ms.into())
    };
    let repeat = settings.repeat;
    let mut clock = timeline.clocks.start(
        format!("source:{id}:video"),
        Duration::from_secs(1) / FADE_FPS,
    );
    let generator = Generator::spawn_with_warning(warning.clone(), {
        let (platform, slot, timeline) = (platform.clone(), slot.clone(), timeline.clone());
        move |stop| {
            let Some(start) = timeline.wait(stop) else {
                return;
            };
            // An image that can't be read shows as transparent.
            let load = |index: usize| match first_picture(&files[index % files.len()]) {
                Ok((p, warn)) => {
                    if warn.is_some() {
                        *warning.lock() = warn;
                    }
                    p.fit(width, height)
                }
                Err(_) => Picture {
                    width,
                    height,
                    rgba: vec![0; (width * height * 4) as usize],
                },
            };
            let mut show = |picture: &Picture, at: Time| {
                if let Ok(Some(frame)) =
                    pool.draw(&mut |pixels, stride| picture.write_bgra(pixels, stride))
                {
                    slot.push(frame, at);
                }
            };
            let mut current = first;
            for index in 0..u32::MAX {
                let begins = start + slide * index;
                if !sleep_until(&platform, &mut clock, begins, stop) {
                    return;
                }
                show(&current, begins);
                if index as usize + 1 >= files.len() && !repeat {
                    return;
                }
                let next = load(index as usize + 1);
                let fade_from = begins + slide - fade;
                let steps = (fade.as_secs_f64() * f64::from(FADE_FPS)).round() as u32;
                for step in 1..steps {
                    let at = fade_from + fade * step / steps;
                    if !sleep_until(&platform, &mut clock, at, stop) {
                        return;
                    }
                    show(&current.blend(&next, step as f32 / steps as f32), at);
                }
                current = next;
            }
        }
    });
    Ok(Opened {
        video: Some(Video {
            slot,
            width,
            height,
            fps: setup.canvas.fps,
        }),
        audio: None,
        warning: None,
        _running: Running::Generator {
            _generator: generator,
        },
    })
}

/// How often a text file is checked for changes.
const TEXT_FILE_POLL: Duration = Duration::from_millis(500);

/// Text read from a file, drawn again whenever the file changes, at one
/// size: the settings' or the first text's.
fn text_file<P: Platform>(
    platform: &P,
    settings: &TextSource,
    path: std::path::PathBuf,
    timeline: &Arc<Timeline>,
    fps: u32,
) -> Result<Opened<P>> {
    let read = |path: &std::path::Path| {
        let modified = std::fs::metadata(path).and_then(|m| m.modified()).ok();
        text::read_file_bounded(path).map(|(text, truncated)| (text, truncated, modified))
    };
    let (contents, file_truncated, mut modified) =
        read(&path).with_context(|| format!("could not read {}", path.display()))?;
    let render_file = |settings: &TextSource, contents: &str, file_truncated: bool| {
        let mut rendered = text::render_checked(settings, contents.trim_end());
        if file_truncated
            && rendered
                .warning
                .as_deref()
                .is_none_or(|w| !w.contains("truncated"))
        {
            let note = format!(
                "text file exceeded the {} character limit; truncated for drawing",
                isocast_protocol::MAX_TEXT_CHARS
            );
            rendered.warning = Some(match rendered.warning {
                Some(other) => format!("{note}; {other}"),
                None => note,
            });
        }
        rendered
    };
    let first_rendered = render_file(settings, &contents, file_truncated);
    let first = first_rendered.picture;
    let warning = Arc::new(Mutex::new(first_rendered.warning));
    let mut settings = settings.clone();
    settings.width = Some(first.width);
    settings.height = Some(first.height);
    let mut pool = platform.frame_pool(first.width, first.height)?;
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    if let Some(frame) = pool.draw(&mut |pixels, stride| first.write_bgra(pixels, stride))? {
        slot.push(frame, platform.now());
    }
    let generator = Generator::spawn_with_warning(warning.clone(), {
        let (platform, slot) = (platform.clone(), slot.clone());
        move |stop| {
            while !stop.load(Ordering::SeqCst) {
                thread::sleep(TEXT_FILE_POLL);
                let Ok((contents, file_truncated, now_modified)) = read(&path) else {
                    continue;
                };
                if now_modified == modified {
                    continue;
                }
                modified = now_modified;
                let rendered = render_file(&settings, &contents, file_truncated);
                *warning.lock() = rendered.warning;
                if let Ok(Some(frame)) =
                    pool.draw(&mut |pixels, stride| rendered.picture.write_bgra(pixels, stride))
                {
                    slot.push(frame, platform.now());
                }
            }
        }
    });
    Ok(Opened {
        video: Some(Video {
            slot,
            width: first.width,
            height: first.height,
            fps,
        }),
        audio: None,
        warning: None,
        _running: Running::Generator {
            _generator: generator,
        },
    })
}

/// How long a text showing a data key waits for a change before looking
/// whether it should stop.
const TEXT_DATA_WAIT: Duration = Duration::from_millis(50);

/// Text showing data key `key`'s value, drawn again whenever the value
/// changes (at most once a canvas frame however often it changes), at the
/// settings' fixed size or its own: set `width` and `height` for text
/// that changes, so it keeps one size (its ISO file has the first's, and
/// is scaled to fit).
fn text_data<P: Platform>(
    platform: &P,
    settings: &TextSource,
    key: &str,
    data: &Arc<DataStore>,
    timeline: &Arc<Timeline>,
    fps: u32,
) -> Result<Opened<P>> {
    let first_text = data.text(key);
    let first_rendered = text::render_checked(settings, &first_text);
    let first = first_rendered.picture;
    let warning = Arc::new(Mutex::new(first_rendered.warning));
    let (width, height) = (first.width, first.height);
    let mut pool = platform.frame_pool(width, height)?;
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    if let Some(frame) = pool.draw(&mut |pixels, stride| first.write_bgra(pixels, stride))? {
        slot.push(frame, platform.now());
    }
    // Set when the key changes.
    let changed = Arc::new((Mutex::new(false), Condvar::new()));
    let key: Arc<str> = key.into();
    let listening = data.listen({
        let (changed, key) = (changed.clone(), key.clone());
        Arc::new(move |keys: &[Arc<str>]| {
            if keys.contains(&key) {
                *changed.0.lock() = true;
                changed.1.notify_all();
            }
        })
    });
    let generator = Generator::spawn_with_warning(warning.clone(), {
        let (platform, slot, data, settings) = (
            platform.clone(),
            slot.clone(),
            data.clone(),
            settings.clone(),
        );
        move |stop| {
            let _listening = listening;
            let interval = Duration::from_secs(1) / fps.max(1);
            let mut shown = first_text;
            let mut size = (width, height);
            let mut drawn: Option<Instant> = None;
            while !stop.load(Ordering::SeqCst) {
                {
                    let (flag, wake) = &*changed;
                    let mut flag = flag.lock();
                    while !*flag {
                        wake.wait_for(&mut flag, TEXT_DATA_WAIT);
                        if stop.load(Ordering::SeqCst) {
                            return;
                        }
                    }
                    *flag = false;
                }
                // At most once a canvas frame: later changes wait, and the
                // newest value is drawn.
                if let Some(since) = drawn.map(|at| at.elapsed())
                    && since < interval
                {
                    thread::sleep(interval - since);
                }
                let text = data.text(&key);
                if text == shown {
                    continue;
                }
                let rendered = text::render_checked(&settings, &text);
                *warning.lock() = rendered.warning;
                let picture = rendered.picture;
                if (picture.width, picture.height) != size {
                    match platform.frame_pool(picture.width, picture.height) {
                        Ok(new) => {
                            pool = new;
                            size = (picture.width, picture.height);
                        }
                        Err(_) => continue,
                    }
                }
                if let Ok(Some(frame)) =
                    pool.draw(&mut |pixels, stride| picture.write_bgra(pixels, stride))
                {
                    slot.push(frame, platform.now());
                }
                shown = text;
                drawn = Some(Instant::now());
            }
        }
    });
    Ok(Opened {
        video: Some(Video {
            slot,
            width,
            height,
            fps,
        }),
        audio: None,
        warning: None,
        _running: Running::Generator {
            _generator: generator,
        },
    })
}

/// What a countdown with `left` to go shows: `M:SS`, or `H:MM:SS` from an
/// hour, and nothing once it has run out.
fn countdown_text(left: Duration) -> String {
    // Counted in whole seconds that have begun: 5:00 shows for one second.
    let seconds = left.as_nanos().div_ceil(1_000_000_000) as u64;
    match (seconds / 3600, seconds / 60 % 60, seconds % 60) {
        (0, 0, 0) => String::new(),
        (0, m, s) => format!("{m}:{s:02}"),
        (h, m, s) => format!("{h}:{m:02}:{s:02}"),
    }
}

#[test]
fn a_countdown_shows_whole_seconds_and_then_nothing() {
    let text = |ms| countdown_text(Duration::from_millis(ms));
    assert_eq!(text(300_000), "5:00");
    assert_eq!(text(299_999), "5:00");
    assert_eq!(text(299_000), "4:59");
    assert_eq!(text(1), "0:01");
    assert_eq!(text(0), "");
    assert_eq!(text(3_725_000), "1:02:05");
}

/// How often a countdown looks whether the program shows it.
const COUNTDOWN_POLL: Duration = Duration::from_millis(50);

/// A countdown that starts each time the program shows it (whole, while it
/// doesn't), drawn once a second at one size: the settings', or that of its
/// first text.
fn text_countdown<P: Platform>(
    platform: &P,
    id: &str,
    settings: &TextSource,
    timeline: &Arc<Timeline>,
    fps: u32,
) -> Result<Opened<P>> {
    let whole = Duration::from_secs(settings.countdown_seconds.unwrap_or_default().into());
    let mut shown = countdown_text(whole);
    let first_rendered = text::render_checked(settings, &shown);
    let first = first_rendered.picture;
    let warning = Arc::new(Mutex::new(first_rendered.warning));
    let mut settings = settings.clone();
    settings.width = Some(first.width);
    settings.height = Some(first.height);
    let mut pool = platform.frame_pool(first.width, first.height)?;
    let slot = Arc::new(FrameSlot::new(timeline.clone()));
    if let Some(frame) = pool.draw(&mut |pixels, stride| first.write_bgra(pixels, stride))? {
        slot.push(frame, platform.now());
    }
    let generator = Generator::spawn_with_warning(warning.clone(), {
        let (platform, slot) = (platform.clone(), slot.clone());
        let (id, timeline) = (id.to_string(), timeline.clone());
        move |stop| {
            while !stop.load(Ordering::SeqCst) {
                let seq = timeline.air_seq();
                let left = match timeline.on_air_since(&id) {
                    Some(since) => whole.saturating_sub(platform.now().saturating_since(since)),
                    None => whole,
                };
                let text = countdown_text(left);
                if text != shown {
                    let rendered = text::render_checked(&settings, &text);
                    if rendered.warning.is_some() {
                        *warning.lock() = rendered.warning;
                    }
                    if let Ok(Some(frame)) =
                        pool.draw(&mut |pixels, stride| rendered.picture.write_bgra(pixels, stride))
                    {
                        slot.push(frame, platform.now());
                        shown = text;
                    }
                }
                timeline.wait_air_change(seq, COUNTDOWN_POLL, stop);
            }
        }
    });
    Ok(Opened {
        warning: None,
        video: Some(Video {
            slot,
            width: first.width,
            height: first.height,
            fps,
        }),
        audio: None,
        _running: Running::Generator {
            _generator: generator,
        },
    })
}

/// Video and audio files played on the timeline: each file starts where
/// the one before ended (at the playback speed), the playlist repeating if
/// it loops. Video and audio are read by separate generators on the same
/// schedule, so they stay in step. A stinger sends sound straight to
/// the program's transition track, never to a source audio feed.
fn media<P: Platform>(
    platform: &P,
    id: &str,
    settings: &MediaSource,
    setup: &Setup,
    timeline: &Arc<Timeline>,
    stinger: Option<(MediaInfo, Arc<Mutex<StingerAudio>>)>,
) -> Result<Opened<P>> {
    let files: Vec<std::path::PathBuf> = settings.files.iter().map(|f| expand_home(f)).collect();
    // Every file is checked now, so a missing one fails before recording.
    // Reuse the stinger probe that supplies the switch duration and
    // decides whether the program writer needs an audio track.
    let (infos, stinger) = match stinger {
        Some((info, sound)) => (vec![info], Some(sound)),
        None => (
            files
                .iter()
                .map(|file| platform.media_info(file))
                .collect::<Result<_>>()?,
            None,
        ),
    };
    let speed = f64::from(settings.speed);
    let has_video = infos.iter().any(|info| info.video.is_some());
    // Sound alone is on air while a scene on air has an item for it, as in
    // OBS; with no item anywhere it can never come on air, so it plays all
    // along.
    let in_a_scene = setup
        .scenes
        .iter()
        .any(|scene| scene.any_sources().contains(&id));
    let mut playlist = Playlist {
        id: id.to_string(),
        files: files.into_iter().zip(infos.iter().copied()).collect(),
        speed,
        repeat: settings.repeat,
        restart: settings.restart_on_activate && (has_video || in_a_scene),
        stinger,
        opened_at: platform.now(),
        fps: setup.canvas.fps,
    };
    let mut generators = Vec::new();

    let video = match infos.iter().find_map(|info| info.video) {
        None => None,
        Some((width, height)) => {
            let mut clock = timeline.clocks.start(
                format!("source:{id}:video"),
                Duration::from_secs(1) / setup.canvas.fps,
            );
            // Canvases may draw up to three ticks late, independently of
            // the ISOs. Five delivered pictures cover that window at up to
            // 1.5 times the canvas cadence; with two decoded next pictures
            // this holds at most seven of macOS's base eight production
            // buffers. A decoder adds its own reorder depth to that budget.
            let mut slot = FrameSlot::with_capacity(timeline.clone(), 5);
            slot.ahead = Some(Mutex::new(VecDeque::with_capacity(2)));
            let slot = Arc::new(slot);
            // The first frame now, so the source is ready at once.
            let first = playlist
                .files
                .iter()
                .find(|(_, info)| info.video.is_some())
                .map(|(file, _)| file)
                .expect("found");
            if let Some((frame, _)) = platform.open_media(first, MediaPart::Video)?.next_video()? {
                slot.push(frame, platform.now());
            }
            // Share one post-prime timestamp between video and audio so a
            // source opened or reopened while already on air starts now in
            // sync rather than bursting from an earlier activation time.
            playlist.opened_at = platform.now();
            generators.push(Generator::spawn({
                let (platform, slot, timeline, playlist) = (
                    platform.clone(),
                    slot.clone(),
                    timeline.clone(),
                    playlist.clone(),
                );
                move |stop| {
                    // Decode the following frame promptly too (#126).
                    platform.real_time_thread();
                    // Reported like a capture that stopped, so the engine
                    // says so and opens it again once the file is back.
                    let failed = |err: anyhow::Error| slot.stop(format!("{err:#}"));
                    playlist.run(
                        &platform,
                        &timeline,
                        MediaPart::Video,
                        stop,
                        &failed,
                        |reader, base, on| {
                            let ahead = slot.ahead.as_ref().expect("media slot");
                            let mut ended = false;
                            loop {
                                if stop.load(Ordering::SeqCst) || !on() {
                                    ahead.lock().clear();
                                    return Ok(false);
                                }
                                // Keep two pictures decoded before pacing
                                // delivery. A transient decoder stall must
                                // not hide the next presentation's picture.
                                if !ended && ahead.lock().len() < 2 {
                                    let Some((frame, at)) = reader.next_video()? else {
                                        // On a looping playlist, open the
                                        // next file while this one's last
                                        // picture is still queued. Reorder
                                        // priming must not start at its first
                                        // presentation deadline.
                                        if playlist.repeat {
                                            return Ok(true);
                                        }
                                        ended = true;
                                        continue;
                                    };
                                    if !on() {
                                        ahead.lock().clear();
                                        return Ok(false);
                                    }
                                    let pts = base + at.div_f64(speed);
                                    ahead.lock().push_back((frame, pts));
                                    continue;
                                }
                                let Some(pts) = ahead.lock().front().map(|(_, at)| *at) else {
                                    if ended {
                                        return Ok(true);
                                    }
                                    continue;
                                };
                                loop {
                                    if stop.load(Ordering::SeqCst) || !on() {
                                        ahead.lock().clear();
                                        return Ok(false);
                                    }
                                    let now = platform.now();
                                    if now >= pts {
                                        break;
                                    }
                                    // A restart cancels its pending frame
                                    // even in a low-frame-rate file.
                                    let until = if playlist.restart {
                                        pts.min(now + Duration::from_millis(5))
                                    } else {
                                        pts
                                    };
                                    if !sleep_until(&platform, &mut clock, until, stop) {
                                        ahead.lock().clear();
                                        return Ok(false);
                                    }
                                }
                                let mut pending = ahead.lock();
                                let Some((frame, pts)) = pending.pop_front() else {
                                    // A second canvas can clear the shared
                                    // slot without ending this activation.
                                    // Discard only this picture; on() above
                                    // decides whether the play has ended.
                                    continue;
                                };
                                slot.push(frame, pts);
                            }
                        },
                    );
                }
            }));
            Some(Video {
                slot,
                width,
                height,
                fps: setup.canvas.fps,
            })
        }
    };

    let audio = if !infos.iter().any(|info| info.audio) {
        None
    } else if let Some(sound) = playlist.stinger.clone() {
        let mut clock = timeline
            .clocks
            .start(format!("source:{id}:audio"), Duration::from_millis(10));
        let platform = platform.clone();
        let timeline = timeline.clone();
        generators.push(Generator::spawn(move |stop| {
            playlist.run(
                &platform,
                &timeline,
                MediaPart::Audio,
                stop,
                &|err| {
                    isocast_diagnostics::diagnostic!("warn"; "could not play {} audio: {err:#}", playlist.id);
                },
                |reader, began, on| {
                    while !stop.load(Ordering::SeqCst) && on() {
                        let Some((samples, at)) = reader.next_audio()? else {
                            break;
                        };
                        if at >= playlist.files[0].1.duration {
                            break;
                        }
                        // A reader can return a large PCM buffer. Queue it in
                        // short blocks, a little ahead of presentation, so a
                        // switch can cancel even a long silent lead-in.
                        for (i, chunk) in samples.chunks(2 * AUDIO_CHUNK as usize).enumerate() {
                            let pts = (began + at).add_ticks(i as u64 * AUDIO_CHUNK, SAMPLE_RATE);
                            loop {
                                if stop.load(Ordering::SeqCst) || !on() {
                                    return Ok(false);
                                }
                                let now = platform.now();
                                if pts <= now + Duration::from_millis(40) {
                                    break;
                                }
                                clock.sleep_until(&platform, now + Duration::from_millis(10));
                            }
                            if !sound.lock().push(&playlist.id, began, pts, chunk) {
                                return Ok(false);
                            }
                        }
                    }
                    Ok(true)
                },
            );
        }));
        None
    } else {
        let mut clock = timeline
            .clocks
            .start(format!("source:{id}:audio"), Duration::from_millis(10));
        let feed = Arc::new(AudioFeed::default());
        // Files are ready at once.
        feed.started.store(true, Ordering::SeqCst);
        let (tx, chunks) = sync_channel::<(Arc<[f32]>, Time)>(AUDIO_QUEUE);
        generators.push(Generator::spawn({
            let (platform, timeline, playlist, feed) = (
                platform.clone(),
                timeline.clone(),
                playlist.clone(),
                feed.clone(),
            );
            move |stop| {
                let failed = |err: anyhow::Error| {
                    feed.stopped.lock().get_or_insert(format!("{err:#}"));
                };
                playlist.run(
                    &platform,
                    &timeline,
                    MediaPart::Audio,
                    stop,
                    &failed,
                    |reader, base, on| {
                        while let Some((samples, at)) = reader.next_audio()? {
                            if !on() {
                                return Ok(false);
                            }
                            let samples = resample(&samples, 2, speed);
                            let pts = base + at.div_f64(speed);
                            let frames = (samples.len() / 2) as u64;
                            // Deliver each chunk once all of it has "happened".
                            if !sleep_until(
                                &platform,
                                &mut clock,
                                pts.add_ticks(frames, SAMPLE_RATE),
                                stop,
                            ) {
                                return Ok(false);
                            }
                            let _ = tx.try_send((samples.into(), pts));
                        }
                        Ok(true)
                    },
                );
            }
        }));
        Some(Audio {
            feed,
            chunks,
            channels: 2,
        })
    };

    Ok(Opened {
        video,
        audio,
        warning: None,
        _running: Running::Generators {
            _generators: generators,
        },
    })
}

pub(crate) struct Stinger<P: Platform> {
    pub(crate) opened: Opened<P>,
    pub(crate) duration: Duration,
    pub(crate) audio: bool,
}

/// Cue the picture and optional sound of a non-looping transition.
pub(crate) fn stinger<P: Platform>(
    platform: &P,
    setup: &Setup,
    id: &str,
    file: &str,
    timeline: &Arc<Timeline>,
    sound: &Arc<Mutex<StingerAudio>>,
) -> Result<Stinger<P>> {
    let kind = SourceKind::Media(MediaSource {
        files: vec![file.to_string()],
        repeat: false,
        speed: 1.0,
        restart_on_activate: true,
    });
    let permission = platform.source_permission(&kind);
    let timeout = platform.source_open_timeout(&kind);
    let (platform, setup, id, file, timeline) = (
        platform.clone(),
        setup.clone(),
        id.to_string(),
        file.to_string(),
        timeline.clone(),
    );
    let help = OpenHelp {
        what: format!("the stinger video {file:?}"),
        permission,
        device: false,
    };
    let sound = sound.clone();
    bounded_open(
        format!("stinger {id:?} {file:?}"),
        help,
        timeout,
        move || stinger_native(&platform, &setup, &id, &file, &timeline, sound),
    )
}

fn stinger_native<P: Platform>(
    platform: &P,
    setup: &Setup,
    id: &str,
    file: &str,
    timeline: &Arc<Timeline>,
    sound: Arc<Mutex<StingerAudio>>,
) -> Result<Stinger<P>> {
    let info = platform.media_info(&expand_home(file))?;
    if info.video.is_none() {
        bail!("{file} has no video");
    }
    let settings = MediaSource {
        files: vec![file.to_string()],
        repeat: false,
        speed: 1.0,
        restart_on_activate: true,
    };
    let opened = media(
        platform,
        id,
        &settings,
        setup,
        timeline,
        Some((info, sound)),
    )?;
    Ok(Stinger {
        opened,
        duration: info.duration,
        audio: info.audio,
    })
}

/// A media source's files and how they play.
#[derive(Clone)]
struct Playlist {
    /// The source's id, to know when it is on air.
    id: String,
    files: Vec<(std::path::PathBuf, MediaInfo)>,
    speed: f64,
    repeat: bool,
    /// Play from the start each time it comes on air, and only then.
    restart: bool,
    stinger: Option<Arc<Mutex<StingerAudio>>>,
    /// When this source instance opened, so reopening while already on air
    /// starts from now in A/V sync instead of replaying past time.
    opened_at: Time,
    /// The canvas's frame rate: playback starts on its frame grid.
    fps: u32,
}

impl Playlist {
    /// Where to play from for a start at `since`. A file that was only just
    /// opening then plays from it. One that opened later (a source that came
    /// back, or was added on air) plays from the next frame after it opened.
    fn starts(&self, since: Time) -> Time {
        if self.opened_at <= since + Duration::from_secs(1) {
            return since;
        }
        let ticks = self.opened_at.ticks_since(since, self.fps).max(0) as u64;
        since.add_ticks(ticks + 1, self.fps)
    }

    /// Play `part` on the timeline: from its start, or (restarting on
    /// activation) from each moment it comes on air until it goes off air.
    /// Restarting, the first file waits opened with its first sample read,
    /// so a play starts at once. A file that can't be read (it was deleted,
    /// say) ends that play and is passed to `failed`.
    fn run<P: Platform>(
        &self,
        platform: &P,
        timeline: &Timeline,
        part: MediaPart,
        stop: &AtomicBool,
        failed: &dyn Fn(anyhow::Error),
        mut read: impl FnMut(&mut Cued<P::Media>, Time, &dyn Fn() -> bool) -> Result<bool>,
    ) {
        let Some(start) = timeline.wait(stop) else {
            return;
        };
        if !self.restart {
            let start = self.starts(start);
            let played = self.play(platform, start, part, stop, None, |reader, base| {
                read(reader, base, &|| true)
            });
            if let Err(err) = played {
                failed(err);
            }
            return;
        }
        let mut played = None;
        let mut cued = None;
        let activation = || {
            // Stinger pictures are cued a frame early (and shared across
            // canvases). Sound starts at the switch itself, just as the
            // compositor maps the first picture to the switch time.
            if part == MediaPart::Audio
                && let Some(sound) = &self.stinger
            {
                return sound.lock().since(&self.id);
            }
            timeline.on_air_since(&self.id)
        };
        while !stop.load(Ordering::SeqCst) {
            if cued.is_none() {
                cued = self.cue(platform, part);
            }
            let since = activation();
            if since.is_none() || since == played {
                thread::sleep(Duration::from_millis(5));
                continue;
            }
            played = since;
            let since = since.expect("checked");
            let on = || activation() == Some(since);
            let play_start = if self.stinger.is_some() {
                since
            } else {
                self.starts(since)
            };
            let played = self.play(
                platform,
                play_start,
                part,
                stop,
                cued.take(),
                |reader, base| read(reader, base, &on),
            );
            // The next time it comes on air it tries again.
            if let Err(err) = played {
                failed(err);
            }
        }
    }

    /// The first file's `part` opened and its first sample read, if it
    /// has that part.
    fn cue<P: Platform>(&self, platform: &P, part: MediaPart) -> Option<Cued<P::Media>> {
        let (file, info) = self.files.first()?;
        let has = match part {
            MediaPart::Video => info.video.is_some(),
            MediaPart::Audio => info.audio,
        };
        if !has {
            return None;
        }
        let mut cued = Cued {
            reader: platform.open_media(file, part).ok()?,
            video: None,
            audio: None,
        };
        match part {
            MediaPart::Video => cued.video = cued.reader.next_video().ok()?,
            MediaPart::Audio => cued.audio = cued.reader.next_audio().ok()?,
        }
        Some(cued)
    }

    /// Open each file's `part` in turn on the timeline from `start` (the
    /// first file `cued` if given), and let `read` play it from its start
    /// time; `read` returns false to stop. Files without that part only
    /// take up their time. An error if a file can't be opened or read.
    fn play<P: Platform>(
        &self,
        platform: &P,
        start: Time,
        part: MediaPart,
        stop: &AtomicBool,
        mut cued: Option<Cued<P::Media>>,
        mut read: impl FnMut(&mut Cued<P::Media>, Time) -> Result<bool>,
    ) -> Result<()> {
        let mut base = start;
        loop {
            for (file, info) in &self.files {
                let has = match part {
                    MediaPart::Video => info.video.is_some(),
                    MediaPart::Audio => info.audio,
                };
                if has {
                    let mut reader = match cued.take() {
                        Some(cued) => cued,
                        None => Cued {
                            reader: platform.open_media(file, part)?,
                            video: None,
                            audio: None,
                        },
                    };
                    if !read(&mut reader, base)? {
                        return Ok(());
                    }
                }
                base = base + info.duration.div_f64(self.speed);
                if stop.load(Ordering::SeqCst) {
                    return Ok(());
                }
            }
            if !self.repeat {
                return Ok(());
            }
        }
    }
}

/// A media reader whose first sample may have been read ahead.
struct Cued<M: MediaReader> {
    reader: M,
    video: Option<(M::Frame, Duration)>,
    audio: Option<(Vec<f32>, Duration)>,
}

impl<M: MediaReader> Cued<M> {
    fn next_video(&mut self) -> Result<Option<(M::Frame, Duration)>> {
        match self.video.take() {
            Some(frame) => Ok(Some(frame)),
            None => self.reader.next_video(),
        }
    }

    fn next_audio(&mut self) -> Result<Option<(Vec<f32>, Duration)>> {
        match self.audio.take() {
            Some(samples) => Ok(Some(samples)),
            None => self.reader.next_audio(),
        }
    }
}

/// Interleaved `samples` played `speed` times as fast (and higher), by
/// linear interpolation.
fn resample(samples: &[f32], channels: usize, speed: f64) -> Vec<f32> {
    if speed == 1.0 {
        return samples.to_vec();
    }
    let frames = samples.len() / channels;
    let out_frames = (frames as f64 / speed).floor() as usize;
    let mut out = Vec::with_capacity(out_frames * channels);
    for i in 0..out_frames {
        let at = i as f64 * speed;
        let (index, t) = (at as usize, at.fract() as f32);
        let next = (index + 1).min(frames - 1);
        for c in 0..channels {
            let a = samples[index * channels + c];
            let b = samples[next * channels + c];
            out.push(a + (b - a) * t);
        }
    }
    out
}

/// The first frame of an image file, with any scaling warning.
fn first_picture(path: &std::path::Path) -> Result<(Picture, Option<String>)> {
    let mut loaded = picture::load(path, None)?;
    Ok((loaded.frames.remove(0).0, loaded.warning))
}

/// Sleep until `at` on the host clock, in steps so `stop` is noticed.
/// Returns false if stopped.
fn sleep_until<P: Platform>(
    platform: &P,
    clock: &mut crate::pacing::MediaClock,
    at: Time,
    stop: &AtomicBool,
) -> bool {
    loop {
        if stop.load(Ordering::SeqCst) {
            return false;
        }
        let now = platform.now();
        if now >= at {
            return true;
        }
        clock.sleep_until(platform, at.min(now + Duration::from_millis(20)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use isocast_protocol::CanvasId;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Action {
        Loaded(bool),
        Refresh,
    }

    #[derive(Default)]
    struct SpyBrowser {
        actions: Mutex<Vec<Action>>,
        changed: Condvar,
    }

    impl SpyBrowser {
        fn actions(&self) -> Vec<Action> {
            self.actions.lock().clone()
        }

        fn wait_for_len(&self, want: usize, timeout: Duration) -> Vec<Action> {
            let deadline = Instant::now() + timeout;
            let mut guard = self.actions.lock();
            while guard.len() < want {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    break;
                }
                self.changed.wait_for(&mut guard, left);
            }
            guard.clone()
        }
    }

    impl BrowserControl for SpyBrowser {
        fn refresh(&self) {
            self.actions.lock().push(Action::Refresh);
            self.changed.notify_all();
        }

        fn set_loaded(&self, loaded: bool) {
            self.actions.lock().push(Action::Loaded(loaded));
            self.changed.notify_all();
        }
    }

    fn started_timeline() -> Arc<Timeline> {
        let timeline = Arc::new(Timeline::default());
        timeline.set_start(Time::from_nanos(0));
        timeline.track_on_air();
        timeline.set_on_air(CanvasId::Main, ["other"], Time::from_nanos(1));
        timeline
    }

    #[test]
    fn uncover_holds_the_whole_scene_until_the_screen_is_current() {
        let screen = FrameSlot {
            screen_running: Some(AtomicBool::new(true)),
            screen_time_confirmed: |frame| *frame != "undated",
            ..FrameSlot::new(started_timeline())
        };
        let card = FrameSlot::new(started_timeline());
        let at = |ms: i64| Time::from_nanos(ms * 1_000_000);
        let cover = crate::cover::Cover::default();
        card.push("still", at(1));
        cover.on(at(10), true);
        screen.push("private", at(20));
        cover.off(at(30));
        let from = cover.until();
        assert!(!card.waiting_for_screen(from, at(31)));
        assert_eq!(card.viewer_frame(Some(at(31)), from).unwrap().0, "still");
        // A window closed just before Off. At one capture per second the
        // slot is still running and still shows it 600 ms later.
        for elapsed in [0, 499, 500, 600, 900, 60_000] {
            let limit = at(30 + elapsed + 16);
            assert_eq!(screen.viewer_frame(Some(limit), from), None, "{elapsed} ms");
            assert_eq!(screen.viewer_frame(None, from), None, "direct camera");
            assert!(screen.waiting_for_screen(from, limit));
        }
        // A capture that really is still can deliver an identical picture.
        screen.push("private", at(60_032));
        assert!(!screen.waiting_for_screen(from, at(60_033)));
        assert_eq!(
            screen.viewer_frame(None, from),
            Some(("private", at(60_032)))
        );
        // A second uncover gets its own wait. Don't switch to a scene
        // with a hole just because a later tick's frame is in the queue.
        cover.on(at(61_000), true);
        screen.push("private", at(61_010));
        cover.off(at(61_100));
        let from = cover.until();
        assert_eq!(screen.newest(), Some("private"), "raw ISO");
        // A response to a previous refresh can arrive after another Off.
        screen.push("late", at(61_030));
        screen.push("undated", at(61_110));
        assert_eq!(
            screen.newest(),
            Some("undated"),
            "ISO keeps estimated times"
        );
        assert!(screen.waiting_for_screen(from, at(61_200)));
        assert_eq!(screen.viewer_frame(None, from), None);
        screen.push("fresh", at(61_120));
        assert!(screen.waiting_for_screen(from, at(61_116)));
        assert_eq!(screen.viewer_frame(Some(at(61_116)), from), None);
        let tick = at(61_120);
        assert!(!screen.waiting_for_screen(from, tick));
        assert_eq!(screen.viewer_frame(Some(tick), from).unwrap().0, "fresh");
        assert_eq!(screen.viewer_frame(None, from).unwrap().0, "fresh");
        // Even on a late draw, wait for the replacement's presentation
        // window. Never draw the private frame behind it.
        let from = at(62_000);
        screen.push("replacement", at(62_520));
        assert!(screen.waiting_for_screen(from, at(62_516)));
        assert_eq!(screen.viewer_frame(Some(at(62_516)), from), None);
        assert_eq!(screen.viewer_frame(None, from).unwrap().0, "replacement");
    }

    #[test]
    fn uncover_never_falls_back_to_a_failed_paused_or_retired_screen() {
        let from = Time::from_nanos(100);
        let tick = from + Duration::from_secs(2);
        for state in ["failed", "paused", "reopening"] {
            let slot = Arc::new(FrameSlot {
                screen_running: Some(AtomicBool::new(true)),
                ..FrameSlot::new(started_timeline())
            });
            let video = Video {
                slot: slot.clone(),
                width: 32,
                height: 32,
                fps: 30,
            };
            slot.push("last", Time::from_nanos(50));
            match state {
                "failed" => {
                    slot.stop("lost capture".into());
                    slot.set_screen_paused(false);
                }
                "paused" => slot.set_screen_paused(true),
                _ => drop(video),
            }
            assert!(slot.waiting_for_screen(from, tick));
            assert_eq!(slot.viewer_frame(Some(tick), from), None, "{state}");
            assert_eq!(slot.viewer_frame(None, from), None, "{state}");
            assert_eq!(slot.newest(), Some("last"), "raw ISO");
        }
    }

    #[test]
    fn browser_stays_active_when_shown_only_in_non_program_consumers() {
        let timeline = started_timeline();
        let spy = Arc::new(SpyBrowser::default());
        let stop = Arc::new(AtomicBool::new(false));
        let grace = Duration::from_millis(40);

        // Shown ONLY in preview (never on main program).
        timeline.set_consumer(ActiveConsumer::Preview(CanvasId::Main), ["web"]);
        let handle = {
            let (timeline, spy, stop) = (timeline.clone(), spy.clone(), stop.clone());
            thread::spawn(move || {
                follow_air_with_grace("web", &timeline, &*spy, true, false, grace, &stop);
            })
        };

        thread::sleep(Duration::from_millis(90));
        assert!(
            spy.actions().is_empty(),
            "preview must keep browser active: {:?}",
            spy.actions()
        );

        // Hand off from preview -> vertical canvas program.
        timeline.set_on_air(CanvasId::Vertical, ["web"], Time::from_nanos(2));
        timeline.clear_consumer(ActiveConsumer::Preview(CanvasId::Main));
        thread::sleep(Duration::from_millis(90));
        assert!(
            spy.actions().is_empty(),
            "vertical canvas must keep browser active: {:?}",
            spy.actions()
        );

        // Hand off from vertical -> multiview / scene projector (SceneFeeds).
        timeline.set_consumer(ActiveConsumer::SceneFeeds(CanvasId::Main), ["web"]);
        timeline.set_on_air(CanvasId::Vertical, std::iter::empty(), Time::from_nanos(3));
        thread::sleep(Duration::from_millis(90));
        assert!(
            spy.actions().is_empty(),
            "scene feeds must keep browser active: {:?}",
            spy.actions()
        );

        // Hand off from scene feeds -> direct source projector lease.
        let now = Instant::now();
        timeline.want_source_until("web", now, now + Duration::from_secs(2));
        timeline.clear_consumer(ActiveConsumer::SceneFeeds(CanvasId::Main));
        thread::sleep(Duration::from_millis(90));
        assert!(
            spy.actions().is_empty(),
            "direct source projector lease must keep browser active: {:?}",
            spy.actions()
        );

        // Hand off -> active ISO-only recording target (not in any scene).
        timeline.set_consumer(ActiveConsumer::IsoRecording, ["web"]);
        let expired = Instant::now();
        timeline.leased_sources.lock().clear();
        assert!(timeline.is_source_active_at("web", expired));
        thread::sleep(Duration::from_millis(90));
        assert!(
            spy.actions().is_empty(),
            "ISO recording must keep browser active: {:?}",
            spy.actions()
        );

        // Hand off -> virtual camera scene target.
        timeline.set_consumer(ActiveConsumer::VirtualCameraScene, ["web"]);
        timeline.clear_consumer(ActiveConsumer::IsoRecording);
        thread::sleep(Duration::from_millis(90));
        assert!(
            spy.actions().is_empty(),
            "virtual camera scene must keep browser active: {:?}",
            spy.actions()
        );

        stop.store(true, Ordering::SeqCst);
        handle.join().unwrap();
    }

    #[test]
    fn browser_unloads_after_grace_and_wakes_immediately_when_shown_again() {
        let timeline = started_timeline();
        let spy = Arc::new(SpyBrowser::default());
        let stop = Arc::new(AtomicBool::new(false));
        // Keep a wide margin between the brief flip and grace so shared CI VM
        // scheduling stalls (easily >80 ms) cannot turn a short flip into an unload.
        let grace = Duration::from_millis(400);

        timeline.set_on_air(CanvasId::Main, ["web"], Time::from_nanos(10));
        let handle = {
            let (timeline, spy, stop) = (timeline.clone(), spy.clone(), stop.clone());
            thread::spawn(move || {
                follow_air_with_grace("web", &timeline, &*spy, true, false, grace, &stop);
            })
        };

        // Brief scene flip shorter than grace must not unload.
        timeline.set_on_air(CanvasId::Main, ["other"], Time::from_nanos(20));
        thread::sleep(Duration::from_millis(25));
        timeline.set_on_air(CanvasId::Main, ["web"], Time::from_nanos(30));
        thread::sleep(Duration::from_millis(450));
        assert!(
            spy.actions().is_empty(),
            "brief flip within grace must not unload: {:?}",
            spy.actions()
        );

        // Inactive across ALL consumers longer than grace -> transitions to hidden.
        timeline.set_on_air(CanvasId::Main, ["other"], Time::from_nanos(40));
        let actions = spy.wait_for_len(1, Duration::from_secs(2));
        assert_eq!(actions, vec![Action::Loaded(false)]);

        // Becoming active again (e.g. via preview) wakes immediately.
        let wake_started = Instant::now();
        timeline.set_consumer(ActiveConsumer::Preview(CanvasId::Main), ["web"]);
        let actions = spy.wait_for_len(2, Duration::from_secs(2));
        let wake_latency = wake_started.elapsed();
        assert_eq!(actions, vec![Action::Loaded(false), Action::Loaded(true)]);
        assert!(
            wake_latency < Duration::from_millis(500),
            "expected immediate wake, took {wake_latency:?}"
        );

        stop.store(true, Ordering::SeqCst);
        handle.join().unwrap();
    }

    #[test]
    fn browser_without_shutdown_preserves_loaded_state_while_hidden() {
        let timeline = started_timeline();
        let spy = Arc::new(SpyBrowser::default());
        let stop = Arc::new(AtomicBool::new(false));
        let grace = Duration::from_millis(30);

        let handle = {
            let (timeline, spy, stop) = (timeline.clone(), spy.clone(), stop.clone());
            thread::spawn(move || {
                follow_air_with_grace("web", &timeline, &*spy, false, true, grace, &stop);
            })
        };

        // Hidden for well beyond grace: must never call set_loaded(false).
        thread::sleep(Duration::from_millis(100));
        assert!(spy.actions().is_empty());

        // Returning to program with refresh_when_shown triggers refresh only.
        timeline.set_on_air(CanvasId::Main, ["web"], Time::from_nanos(50));
        let actions = spy.wait_for_len(1, Duration::from_secs(1));
        assert_eq!(actions, vec![Action::Refresh]);

        stop.store(true, Ordering::SeqCst);
        handle.join().unwrap();
    }
}
