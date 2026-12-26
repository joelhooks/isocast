//! Recording sessions: start the sources a setup needs, write one file per
//! ISO source on the shared clock, and stop cleanly.

use std::any::Any;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Local, SecondsFormat};
use isocast_protocol::manifest::{
    AudioStop, CoverSpan, MANIFEST_VERSION, ManifestAudio, ManifestEncoder, ManifestFile, Marker,
    SceneChange, SessionManifest, SessionStatus, ZoomSpan,
};
use isocast_protocol::{
    AudioSettings, CanvasId, Container, Filter, PROGRAM, PanLaw, Setup, SourceKind, Transition,
    TransitionKind,
};

pub use isocast_protocol::api::{
    AudioLevel, CaptureReport, DiskReport, FileReport, LiveFile, LiveStatus, Report,
};

use crate::audio_filter::LiveAudioFilters;
use crate::cover::Cover;
use crate::zoom::Zooms;

mod disk;
mod engine;
mod file;
mod frame_stream;
mod iso_frames;
mod mix;
mod monitor;
mod opus_stream;
mod pause;
mod pointer_log;
pub mod pressure;
mod program;
#[cfg(windows)]
pub(crate) use program::CanvasPasses;
pub mod recovery;
mod scene_feeds;
mod scenes;
mod shared_frames;
mod tap;
mod timings;
mod virtual_camera;
pub use virtual_camera::{CameraSink, OnCameraChange, VirtualCamera};

pub use engine::{Engine, EngineEvent, JpegFrame, OnEngineEvent, ProgramTap};
pub(crate) use engine::{ProgramTapSource, any_recording, canvas_off};
pub use engine::{compositor_canvas, compositor_worker, needed_source_ids};
pub use frame_stream::{FeedRate, FrameFeed};
pub use iso_frames::ProgramScaler;
pub use mix::MicFrame;
pub(crate) use mix::StingerAudio;
pub use opus_stream::{OpusFeed, OpusPacket};
pub use shared_frames::{DEFAULT_SLOTS, SharedControl, SharedEvent, SharedFeed};

use crate::source::{AUDIO_CHUNK, FrameSlot};
use crate::{
    AudioTrackSpec, BrowserControl, CameraMetadataReader, FileWriter, Platform, SAMPLE_RATE, Time,
    VideoTrackSpec, WriterRequest, WriterSpec,
};

/// How far ahead of "now" the session clock starts, so every source and
/// writer is running when the first frame is due.
const START_DELAY: Duration = Duration::from_millis(200);
/// How long to wait for every capture's first frame before the session
/// clock starts. Cameras can take a moment to warm up; waiting lets every
/// file start together.
const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(3);
/// How long a recording waits for each program to draw a picture before
/// choosing its epoch, on platforms that don't require one (#150). Past it
/// the recording starts anyway, and the program's late head counts as
/// dropped.
const PROGRAM_WARM_TIMEOUT: Duration = Duration::from_secs(1);
/// The shortest a recording stopped just after it started gets, so every
/// file it announced holds something.
const MIN_TAKE: Duration = Duration::from_secs(1);
/// How much faster than the estimated data rate a disk should test, so it
/// keeps up when its speed dips.
const SPEED_MARGIN: f64 = 2.0;
/// How far ahead a split is scheduled, so the next take's files exist in
/// time.
const SPLIT_LEAD: Duration = Duration::from_millis(500);
/// How long a switch waits for a stinger video the setup only just gained
/// to load.
const STINGER_WAIT: Duration = Duration::from_secs(2);
/// How long, in capture time, a file a split ended stays open for its last
/// audio, which can arrive after the next take's first frame.
const SPLIT_AUDIO_WAIT: Duration = Duration::from_millis(500);
/// How long, in capture time, a file a split ended stays open even once its
/// audio is complete, so that its encoder sessions are not torn down while
/// the next take's sessions start (they start one after another over the
/// first ~100 ms of the take). VideoToolbox places a new hardware session
/// by what the encode engines are doing at that moment; a session torn
/// down just then left the new ones badly placed, every ISO of the take
/// then dropping about half its pictures (one split in three on an M4 Max;
/// GitHub #41).
const SPLIT_FINISH_DELAY: Duration = Duration::from_millis(200);
/// How often live status is reported.
const STATUS_INTERVAL: Duration = Duration::from_secs(1);
/// How overdue a frame must be before live status counts it as dropped
/// even though no newer frame has arrived.
const STALL_AFTER: Duration = Duration::from_secs(1);
/// Give a busy ISO time to recover in the same file. Explicit errors
/// and the deadlines for Split, Pause and Stop do not use this grace.
const ISO_STALL_TIMEOUT: Duration = Duration::from_secs(10);
/// How often free space is checked while recording.
const SPACE_CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// A recording stops cleanly when free space falls below
/// `recording.keep_free_gb`, or below this many seconds of its files at
/// their highest likely data rate (and [`MIN_FREE_BYTES`]) if that is more,
/// so that a reserve of 0 still leaves room to finish every file.
const MIN_FREE_SECONDS: f64 = 10.0;
const MIN_FREE_BYTES: f64 = 64e6;
/// Picture slots per file writer, separate from queued sound.
const QUEUE_DEPTH: usize = 64;
/// Audio chunks the program mixer may hold before its sources drop for it.
const MIX_QUEUE_DEPTH: usize = 512;
/// Audio timestamps within this many samples (2 ms) of where the track
/// already is are treated as continuous; beyond it, gaps are filled with
/// silence and overlaps are trimmed.
const AUDIO_JITTER: i64 = SAMPLE_RATE as i64 / 500;
/// How long after the session ends audio captures keep delivering, so the
/// last chunks before the end still arrive.
const AUDIO_TAIL: Duration = Duration::from_millis(150);
/// Audio held for a file that has not received its first frame yet.
const MAX_PENDING_AUDIO: usize = 500;
/// How long after a pause cut a crash-safe file waits for the last inputs
/// before the cut before committing anyway (a stalled track must not hold
/// the pause reply).
const COMMIT_WAIT: Duration = Duration::from_millis(500);
/// How long the pause reply waits for every file's commit, at most.
const COMMIT_TIMEOUT: Duration = Duration::from_secs(3);

pub struct RecordOptions<'a> {
    /// At a device loss, refuse an active live consumer or release idle snapshot graphics.
    pub check_recording_only: Arc<dyn crate::RecordingOnly>,
    /// Write files here instead of `recording.folder`.
    pub folder: Option<PathBuf>,
    /// Stop after this long. Without it, record until `stop` is set.
    pub duration: Option<Duration>,
    /// Set to stop recording (for example on Ctrl-C).
    pub stop: Arc<AtomicBool>,
    /// Called once every file is created and the sources are starting,
    /// with the paths being written.
    pub on_start: Option<OnStart<'a>>,
    /// The split was committed at this host-clock boundary. Called on the
    /// coordinator before the reply, even if the caller has gone away.
    pub on_split: Option<OnSplit<'a>>,
    /// Called about once a second while recording, with live counters.
    pub on_status: Option<OnStatus<'a>>,
    /// Called as each take finishes (a split's take once its files are
    /// finished, the last at the end), with its final manifest once written.
    /// Normally in take order; a failed publication retried at Stop can arrive
    /// after a later take. Use the supplied take number, not arrival order.
    pub on_take: Option<OnTake<'a>>,
    /// Markers, scene switches and live settings from another thread.
    pub control: Option<Arc<SessionControl>>,
}

/// Non-poisoning `std::sync::Mutex` for hot recording locks, avoiding
/// `parking_lot`'s priority-inversion wait path while preserving recovery
/// after a contained panic.
#[derive(Default)]
pub(crate) struct Lock<T>(std::sync::Mutex<T>);

impl<T> Lock<T> {
    pub(crate) const fn new(value: T) -> Self {
        Self(std::sync::Mutex::new(value))
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, T> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Markers and scene switches for a running session, from another thread.
/// Times are on the host clock; the manifest places them on the session
/// timeline and is rewritten as they come in. Also gives other threads the
/// session's newest frames.
#[derive(Default)]
pub struct SessionControl {
    state: Lock<ControlState>,
    /// Final manifests waiting on external readers/permissions. Kept separate
    /// from live controls: retrying publication must never hold their lock.
    metadata_pending: Lock<BTreeMap<PathBuf, String>>,
    #[cfg(windows)]
    metadata_shutdown: AtomicBool,
    #[cfg(windows)]
    recording_wake: std::sync::Condvar,
    /// While a recording stops or pauses, complete mix blocks through its
    /// boundary may bypass the live jitter delay. Zero keeps normal pacing.
    mix_drain_until: AtomicI64,
    /// Program mixers to wake on `mix_drain_until` or stinger audio cues.
    mix_wakers: mix::MixWakers,
    frames: Lock<Frames>,
    /// Each audio source's mix settings, which can change while recording,
    /// and whether it is a microphone.
    audio: Lock<BTreeMap<String, (AudioSettings, bool)>>,
    /// Live Twitch outputs that reserved an archive track at stream start.
    pub(crate) vod_outputs: AtomicU32,
    pub(crate) vod_requested: AtomicBool,
    /// How balance pans sources, which can change while recording.
    pan_law: Lock<PanLaw>,
    /// The browser sources' pages, by source id.
    browsers: Lock<BTreeMap<String, Arc<dyn BrowserControl>>>,
    /// Each source's filters, which can change while recording.
    filters: SourceFilters,
    /// Each source's audio filters, which can change while recording.
    audio_filters: Arc<LiveAudioFilters>,
    /// How long each loaded stinger plays and whether it has sound, by file.
    stingers: Lock<HashMap<String, (Duration, bool)>>,
    stinger_audio: Arc<Lock<mix::StingerAudio>>,
    /// Stinger videos the setup gained that are still being loaded, by
    /// file: a switch to one waits a moment for it.
    loading_stingers: Lock<Vec<String>>,
    /// Why stinger videos of the setup couldn't be loaded, by file.
    failed_stingers: Lock<HashMap<String, String>>,
    /// The highest rate anyone asked to see the program at since the
    /// program last looked (0: nobody): it is drawn at least that often
    /// while asked, and at every canvas frame while outputs take them.
    program_wanted: AtomicU32,
    /// The data store text shows keys of (`data = "key"`): the daemon's,
    /// or one of its own.
    data: Arc<crate::data::DataStore>,
    /// Whether viewers see the cover instead of what is on air: the
    /// daemon's, shared by every canvas and by each engine it starts.
    cover: Arc<Cover>,
    /// Which screens are zoomed to the mouse: likewise the daemon's.
    zooms: Arc<Zooms>,
}

/// The rate a client's monitor is taken to show the program or studio
/// mode's preview at when it doesn't say (JPEG monitors fetch at most 30 a
/// second).
pub(crate) const MONITOR_FPS: u32 = 30;

/// How long a request for the program's picture waits for the program to
/// draw one when it was idle (it starts at its next frame).
const FRESH_FRAME_WAIT: Duration = Duration::from_millis(300);

/// The newest frame of `slot` and its time, waiting up to
/// [`FRESH_FRAME_WAIT`] for one if it has none.
pub(crate) fn wait_for_frame<F: Clone>(slot: &FrameSlot<F>) -> Option<(F, Time)> {
    let deadline = std::time::Instant::now() + FRESH_FRAME_WAIT;
    loop {
        if let Some(newest) = slot.newest_timed() {
            return Some(newest);
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(2));
    }
}

/// Why a wait for a source's first picture ended without one.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NoPicture {
    /// The recording was asked to stop.
    Stopped,
    /// The capture failed; a cached picture no longer means it is running.
    SourceStopped(String),
    /// Nothing arrived within the bound.
    TimedOut,
}

/// How often a wait for a first picture looks at the stop request.
const STOP_CHECK: Duration = Duration::from_millis(50);

/// The newest frame of `slot` and its time, waiting up to `limit` for one
/// (a camera that just started can take a moment: a debug build decodes a
/// 1080p MJPEG picture in about 330 ms). Stop waiting if the recording
/// is cancelled or the capture reports a failure.
pub(crate) fn wait_for_first_picture<F: Clone>(
    slot: &FrameSlot<F>,
    limit: Duration,
    stop: &AtomicBool,
) -> Result<(F, Time), NoPicture> {
    let deadline = std::time::Instant::now() + limit;
    loop {
        if stop.load(Ordering::SeqCst) {
            return Err(NoPicture::Stopped);
        }
        if let Some(reason) = slot.stopped() {
            return Err(NoPicture::SourceStopped(reason));
        }
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if let Some(newest) = slot.wait_any(left.min(STOP_CHECK)) {
            return Ok(newest);
        }
        if left.is_zero() {
            return Err(NoPicture::TimedOut);
        }
    }
}

/// The filters of the sources that have any, by source id, shared with the
/// program so changes show at once.
pub(crate) type SourceFilters = Arc<Lock<HashMap<String, Arc<[Filter]>>>>;

/// `setup`'s sources' filters.
fn source_filters(setup: &Setup) -> HashMap<String, Arc<[Filter]>> {
    setup
        .sources
        .iter()
        .filter(|source| !source.filters.is_empty())
        .map(|source| (source.id.clone(), source.filters.as_slice().into()))
        .collect()
}

/// The session's capture slots, by source id. Their frame type depends on
/// the platform, so they are kept type-erased.
#[derive(Default)]
struct Frames {
    ids: Vec<String>,
    slots: Option<Box<dyn Any + Send + Sync>>,
}

#[derive(Default)]
struct ControlState {
    /// The session timeline's zero, once known.
    epoch: Option<Time>,
    /// When each take starts; the first at `epoch`.
    takes: Vec<Time>,
    /// Take starts whose final manifest has already captured the timeline.
    /// A later take can finish first if an earlier writer is still draining.
    sealed_takes: BTreeSet<Time>,
    markers: Vec<(Time, String)>,
    /// Scene switches: when, to which scene, how.
    scenes: Vec<(Time, Arc<str>, Transition)>,
    /// When the recording ends, once known (a time limit, a stop, a full
    /// disk): markers and switches after it aren't on its timeline.
    end: Option<Time>,
    /// Something was added since the manifest was last written.
    changed: bool,
    /// A request to split into a new take, answered with its files.
    split: Option<mpsc::Sender<SplitReply>>,
    /// The recording has ended (or never ran): splits are refused at once.
    finished: bool,
    clock: Option<Arc<pause::RecordingClock>>,
    splitting: bool,
    pause_generation: u64,
    saved_pause_generation: u64,
    manifest_error: Option<String>,
    /// What the commit barrier of the latest pause established, for its
    /// reply: the generation, the recoverable seconds (if every file
    /// confirmed) and the files' commit errors.
    pause_outcome: Option<(u64, Option<f64>, Vec<String>)>,
}

/// A marker and the exact host times used to place it in the manifest.
#[derive(Debug)]
pub struct PlacedMarker {
    pub placed: Time,
    pub target: Time,
    pub take: u32,
    pub seconds: f64,
}

#[derive(Debug)]
pub enum MarkerRefused {
    Ended(u32, f64),
}

/// The take a split began.
#[derive(Debug, Clone)]
pub struct SplitTake {
    /// Its number in the session, from 1.
    pub take: u32,
    pub files: Vec<PathBuf>,
    /// Its session manifest.
    pub manifest: PathBuf,
    /// When its files begin (local time), and how long after the split was
    /// answered: frames and audio before then go to the take before.
    pub begins_at: DateTime<Local>,
    pub begins_in: Duration,
    /// Things to know about its files, like one whose source has
    /// delivered no frames (it is written only once one arrives).
    pub notes: Vec<String>,
}

/// Why a split didn't happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitRefused {
    /// The recording is ending (stopping, at its time limit, or the disk
    /// filling) or has ended, so no new take can begin in it.
    pub ending: bool,
    /// Another split still owns the handover; retry once its files are ready.
    pub busy: bool,
    pub message: String,
}

/// What a split is answered with.
pub type SplitReply = Result<SplitTake, SplitRefused>;

impl ControlState {
    /// The take `at` falls in (1 for the first) and its time on that
    /// take's timeline; before the first take, 0 in take 1.
    fn place(&self, at: Time) -> Option<(u32, f64)> {
        let first = *self.takes.first()?;
        let i = self
            .takes
            .iter()
            .rposition(|start| *start <= at)
            .unwrap_or(0);
        let from = self.takes[i].max(first);
        let seconds = match &self.clock {
            Some(clock) => {
                let cuts = clock.state.read();
                cuts.map(at).saturating_since(cuts.map(from)).as_secs_f64()
            }
            None => at.saturating_since(from).as_secs_f64(),
        };
        Some((i as u32 + 1, seconds))
    }

    /// An error with where the recording ended (take and time) if it ended
    /// before `at`.
    fn check_end(&self, at: Time) -> Result<(), (u32, f64)> {
        match self.end {
            Some(end) if at >= end => Err(self.place(end).unwrap_or((1, 0.0))),
            _ => Ok(()),
        }
    }
}

impl SessionControl {
    /// Publication failures still being retried by the recording worker.
    /// Media is already finished; the session must not report completion yet.
    pub fn metadata_pending(&self) -> Vec<String> {
        self.metadata_pending.lock().values().cloned().collect()
    }

    /// A stopped session waiting for metadata, not an earlier split take.
    /// Clients must still offer Stop while the next take is recording.
    pub fn metadata_finalizing(&self) -> bool {
        self.state.lock().finished && !self.metadata_pending.lock().is_empty()
    }

    /// Stop waiting for external readers after saving a durable final sidecar.
    /// This is engine shutdown, not an ordinary Stop request.
    #[cfg(windows)]
    pub fn shutdown_metadata(&self) {
        self.metadata_shutdown.store(true, Ordering::SeqCst);
    }

    #[cfg(windows)]
    fn metadata_result(&self, path: &Path, error: Option<&anyhow::Error>) {
        if let Some(error) = error {
            let message = format!(
                "{}: final metadata publication is pending: {error:#}; retrying in the background; \
                 close applications holding the manifest open or restore folder write permission; \
                 keep Isocast running to allow publication retries",
                path.display()
            );
            let changed = {
                let mut pending = self.metadata_pending.lock();
                if pending.get(path) == Some(&message) {
                    false
                } else {
                    pending.insert(path.to_owned(), message.clone());
                    true
                }
            };
            if changed {
                isocast_diagnostics::diagnostic!("warn"; "{message}");
            }
        } else {
            let removed = self.metadata_pending.lock().remove(path).is_some();
            if removed {
                isocast_diagnostics::diagnostic!("info"; "metadata publication no longer pending: {}", path.display());
            }
        }
    }

    /// Wake the coordinator after its caller sets the recording's stop flag.
    /// The same lock guards entering the wait, so the notification cannot be
    /// lost between checking the atomic flag and sleeping.
    #[cfg(windows)]
    pub fn wake_recording(&self) {
        let _state = self.state.lock();
        self.recording_wake.notify_all();
    }

    #[cfg(windows)]
    fn wait_recording(&self, stop: &AtomicBool, observed_stop: bool) {
        let state = self.state.lock();
        let interval = Duration::from_millis(10);
        if observed_stop {
            // An early Stop still respects the minimum take duration. Don't
            // spin while waiting for that already-scheduled future boundary.
            drop(self.recording_wake.wait_timeout(state, interval));
        } else {
            drop(
                self.recording_wake
                    .wait_timeout_while(state, interval, |_| !stop.load(Ordering::SeqCst)),
            );
        }
    }

    /// Schedule a shared recording cut. Hotkeys: `recording.pause`
    /// calls this with true, `recording.resume` with false; the
    /// `recording.pause_toggle` action chooses the opposite of `pause_status`.
    /// The daemon uses this same path for the Pause/Resume methods.
    pub fn set_paused(&self, paused: bool, now: Time, epoch: Time) -> Result<(Time, u64), String> {
        let mut state = self.state.lock();
        if state.epoch != Some(epoch) {
            return Err(
                "recording: the recording changed before pause/resume; retry on the current take"
                    .into(),
            );
        }
        if state.finished || state.end.is_some_and(|end| now >= end) {
            return Err("recording: stopping or idle; valid action: start".into());
        }
        if Self::busy(&state, now) {
            return Err(
                "recording: a take is starting or the previous take is finishing; retry \
                 pause/resume after the handover"
                    .into(),
            );
        }
        let clock = state
            .clock
            .as_ref()
            .ok_or("recording: still starting; wait for its first take")?;
        let at = clock.change(paused, now, state.end)?;
        state.manifest_error = None;
        state.changed = true;
        state.pause_generation += 1;
        Ok((at, state.pause_generation))
    }

    /// Identify the recording while a caller releases its own state lock.
    pub fn recording_epoch(&self) -> Option<Time> {
        self.state.lock().epoch
    }

    /// The final host-clock boundary set by the recording coordinator.
    pub fn recording_end(&self) -> Option<Time> {
        self.state.lock().end
    }

    /// When take `take` (1-based) starts on the host clock, if known.
    pub fn take_start(&self, take: u32) -> Option<Time> {
        take.checked_sub(1)
            .and_then(|i| self.state.lock().takes.get(i as usize).copied())
    }

    /// A pause reply waits for its manifest checkpoint as well as its cut.
    pub fn pause_saved(&self, generation: u64) -> Result<bool, String> {
        let state = self.state.lock();
        if state.saved_pause_generation >= generation {
            return Ok(true);
        }
        if let Some(error) = &state.manifest_error {
            return Err(format!(
                "recording.pauses: the cut was applied, but its manifest could not be saved: {error}"
            ));
        }
        if state.finished {
            return Err(
                "recording.pauses: the recording stopped before its manifest checkpoint was saved"
                    .into(),
            );
        }
        Ok(false)
    }

    /// A split's handover is under way (see `LiveStatus::handover`).
    pub fn handover(&self, now: Time) -> bool {
        Self::busy(&self.state.lock(), now)
    }

    fn busy(state: &ControlState, now: Time) -> bool {
        state.splitting || (state.takes.len() > 1 && state.takes.last().is_some_and(|at| *at > now))
    }

    pub fn pause_status(&self, now: Time) -> Option<isocast_protocol::api::RecordingPause> {
        let state = self.state.lock();
        let clock = state.clock.as_ref()?;
        Some(
            clock
                .state
                .read()
                .status(now.min(state.end.unwrap_or(Time::MAX))),
        )
    }

    /// The commit barrier's outcome for pause `generation`: the seconds
    /// every file is on disk up to, and the files' commit errors.
    pub fn pause_outcome(&self, generation: u64) -> Option<(Option<f64>, Vec<String>)> {
        let state = self.state.lock();
        state
            .pause_outcome
            .as_ref()
            .filter(|(g, ..)| *g == generation)
            .map(|(_, recoverable, errors)| (*recoverable, errors.clone()))
    }

    fn recording_time(&self, at: Time) -> Time {
        let state = self.state.lock();
        state
            .clock
            .as_ref()
            .map_or(at, |clock| clock.state.read().map(at))
    }

    /// A control whose engine shows `data`'s values in bound text.
    pub fn with_data(data: Arc<crate::data::DataStore>) -> Self {
        Self {
            data,
            ..Self::default()
        }
    }

    /// This control, covered whenever `cover` is.
    pub fn with_cover(mut self, cover: Arc<Cover>) -> Self {
        self.cover = cover;
        self
    }

    pub(crate) fn cover(&self) -> &Arc<Cover> {
        &self.cover
    }

    /// This control, its screens zoomed to the mouse as `zooms` says.
    pub fn with_zooms(mut self, zooms: Arc<Zooms>) -> Self {
        self.zooms = zooms;
        self
    }

    pub(crate) fn zooms(&self) -> &Arc<Zooms> {
        &self.zooms
    }

    /// Something outside this control that a take keeps has changed: its
    /// manifest is written again at once.
    pub fn note_changed(&self) {
        self.state.lock().changed = true;
    }

    /// The data store bound text reads.
    pub fn data(&self) -> &Arc<crate::data::DataStore> {
        &self.data
    }

    /// Add a marker at `at`. Returns the take it falls in (1 for the first)
    /// and its time on that take's timeline, or `None` before the session
    /// clock has started (it then counts as 0 in take 1). A marker after
    /// the recording's end isn't added: the error is where it ended.
    pub fn marker(&self, at: Time, label: String) -> Result<Option<(u32, f64)>, (u32, f64)> {
        let mut state = self.state.lock();
        state.check_end(at)?;
        if state.finished {
            return Err(state.place(at).unwrap_or((1, 0.0)));
        }
        state.markers.push((at, label));
        state.changed = true;
        Ok(state.place(at))
    }

    /// Stamp and insert under the same timeline lock as split and finalization.
    /// Honor the original time until that take's final snapshot. Afterward
    /// keep the marker at the start of the take on air when it was placed.
    pub fn marker_now(
        &self,
        now: impl FnOnce() -> Time,
        back: Duration,
        label: String,
    ) -> Result<PlacedMarker, MarkerRefused> {
        let mut state = self.state.lock();
        let placed = now();
        if let Err((take, seconds)) = state.check_end(placed) {
            return Err(MarkerRefused::Ended(take, seconds));
        }
        if state.finished {
            let (take, seconds) = state.place(placed).unwrap_or((1, 0.0));
            return Err(MarkerRefused::Ended(take, seconds));
        }
        let mut target = placed - back;
        if let Some(&first) = state.takes.first() {
            target = target.max(first);
            if let Some(start) = state.takes.iter().rev().find(|&&t| t <= target)
                && state.sealed_takes.contains(start)
            {
                target = state
                    .takes
                    .iter()
                    .rev()
                    .find(|&&t| t <= placed)
                    .copied()
                    .unwrap_or(first);
            }
        }
        let (take, seconds) = state.place(target).unwrap_or((1, 0.0));
        state.markers.push((target, label));
        state.changed = true;
        Ok(PlacedMarker {
            placed,
            target,
            take,
            seconds,
        })
    }

    /// Record that `scene` went on air at `at` with `transition`; see
    /// [`SessionControl::marker`]. A switch after the recording's end
    /// still changes the program, but isn't on the recording's timeline.
    pub fn switch_scene(
        &self,
        at: Time,
        scene: String,
        transition: Transition,
    ) -> Result<Option<(u32, f64)>, (u32, f64)> {
        let mut state = self.state.lock();
        // Only the main control owns loaded stingers. A following canvas
        // reads its cue once per mix. It must not retrigger the sound, nor an
        // independent canvas interrupt the main program's transition.
        let stingers = self.stingers.lock();
        let sound = if let TransitionKind::Stinger(stinger) = &transition.kind
            && !self.cover.is_on()
            && !state.scenes.is_empty()
            && stingers.get(&stinger.file).is_some_and(|(_, audio)| *audio)
        {
            Some((
                stinger.file.as_str(),
                Duration::from_millis(transition.duration_ms.into()),
            ))
        } else {
            None
        };
        let has_sound = sound.is_some();
        self.stinger_audio.lock().switch(at, sound);
        drop(stingers);
        state.scenes.push((at, scene.into(), transition));
        state.changed = true;
        if has_sound {
            self.wake_mixers();
        }
        state.check_end(at)?;
        Ok(state.place(at))
    }

    fn watch_mix(&self, wake: &Arc<mix::MixWake>) {
        self.mix_wakers.watch(wake);
    }

    fn wake_mixers(&self) {
        self.mix_wakers.notify();
    }

    /// The recording ends at `at`, or sooner if it was already going to.
    fn end_recording(&self, at: Time) {
        let mut state = self.state.lock();
        state.end = Some(state.end.map_or(at, |end| end.min(at)));
        if let Some(clock) = &state.clock {
            clock.recovery.stop_at(at);
        }
    }

    /// Make `transition` ready to run in this session: a stinger lasts as
    /// long as its video, which the session must have loaded (from the
    /// setup's transitions). One the setup only just gained is waited for,
    /// up to [`STINGER_WAIT`].
    pub fn prepare(&self, transition: &mut Transition) -> Result<(), String> {
        let TransitionKind::Stinger(stinger) = &transition.kind else {
            return Ok(());
        };
        let waiting_since = std::time::Instant::now();
        loop {
            let stingers = self.stingers.lock();
            if let Some((length, _)) = stingers.get(&stinger.file) {
                transition.duration_ms = length.as_millis().clamp(1, u128::from(u32::MAX)) as u32;
                return Ok(());
            }
            let loading = self.loading_stingers.lock().contains(&stinger.file);
            if loading && waiting_since.elapsed() < STINGER_WAIT {
                drop(stingers);
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            if loading {
                return Err(format!(
                    "transition.file: {:?} is still loading; try again in a moment",
                    stinger.file
                ));
            }
            if let Some(reason) = self.failed_stingers.lock().get(&stinger.file) {
                return Err(format!(
                    "transition.file: the stinger video {:?} couldn't be loaded ({reason}); fix \
                     the file, or switch with another transition",
                    stinger.file
                ));
            }
            let loaded: Vec<&str> = stingers.keys().map(String::as_str).collect();
            return Err(format!(
                "transition.file: {:?} isn't loaded; a stinger's video must be in the live \
                 setup's transitions (transition, scenes[].transition or scenes[].transition_from), \
                 which loads it; \
                 loaded: {}",
                stinger.file,
                if loaded.is_empty() {
                    "none".to_string()
                } else {
                    loaded.join(", ")
                }
            ));
        }
    }

    /// Replace the cues atomically with respect to a switch. A setup edit
    /// keeps a play in progress unless it removes that file's sound.
    fn set_stingers(&self, loaded: HashMap<String, (Duration, bool)>, at: Time) {
        let mut previous = self.stingers.lock();
        for file in previous
            .keys()
            .filter(|file| !matches!(loaded.get(*file), Some((_, true))))
        {
            let mut sound = self.stinger_audio.lock();
            if sound.since(&crate::transition::stinger_id(file)).is_some() {
                sound.switch(at, None);
                break;
            }
        }
        *previous = loaded;
    }

    /// Note the stinger videos `files` as being loaded (see
    /// [`SessionControl::prepare`]).
    pub(crate) fn loading_stingers(&self, files: &[String]) {
        let mut loading = self.loading_stingers.lock();
        for file in files {
            if !loading.contains(file) {
                loading.push(file.clone());
            }
        }
    }

    /// The stinger videos `files` have loaded, or failed to (`failed`,
    /// with why); those not in `wanted` (the setup's) aren't loading any
    /// more either.
    pub(crate) fn loaded_stingers(
        &self,
        files: &[String],
        failed: HashMap<String, String>,
        wanted: &[String],
    ) {
        self.loading_stingers
            .lock()
            .retain(|file| !files.contains(file) && wanted.contains(file));
        let mut failures = self.failed_stingers.lock();
        failures.retain(|file, _| !files.contains(file) && wanted.contains(file));
        failures.extend(failed);
    }

    /// Ask the session to split into a new take (at the next whole second
    /// of the session clock at least half a second away: whole seconds lie
    /// on every file's frame grid), without stopping any source. The receiver gets the new take, or why it
    /// couldn't split; it is always answered, at once once the recording
    /// has ended.
    pub fn split(&self) -> mpsc::Receiver<SplitReply> {
        let (tx, rx) = mpsc::channel();
        let mut state = self.state.lock();
        if state.finished {
            let _ = tx.send(Err(SplitRefused {
                ending: true,
                busy: false,
                message: "the recording has stopped".into(),
            }));
        } else if state
            .clock
            .as_ref()
            .is_some_and(|clock| clock.state.read().requested_pause())
        {
            let _ = tx.send(Err(SplitRefused {
                ending: false,
                busy: false,
                message: "recording.paused: resume before split".into(),
            }));
        } else if state.splitting {
            let _ = tx.send(Err(SplitRefused {
                ending: false,
                busy: true,
                message: "recording.split: the previous split is still starting its files or \
                          finishing the old take; retry once it has finished; recording continues"
                    .into(),
            }));
        } else {
            state.splitting = true;
            state.split = Some(tx);
        }
        rx
    }

    fn take_split(&self) -> Option<mpsc::Sender<SplitReply>> {
        let mut state = self.state.lock();
        let reply = state.split.take()?;
        if state
            .clock
            .as_ref()
            .is_some_and(|c| c.recovery.reopening_output())
        {
            state.splitting = false;
            let _ = reply.send(Err(SplitRefused {ending:false, busy:true, message:"split refused while a recording encoder is recovering; retry after its boundary".into()}));
            return None;
        }
        Some(reply)
    }

    /// The recording has ended: a split still waiting is refused, and so is
    /// any asked for from now on (until the next recording begins).
    fn finish_recording(&self) {
        let mut state = self.state.lock();
        state.finished = true;
        state.splitting = false;
        if let Some(reply) = state.split.take() {
            let _ = reply.send(Err(SplitRefused {
                ending: true,
                busy: false,
                message: "the recording stopped before it could split".into(),
            }));
        }
    }

    /// Take the gain, mute, balance and audio filters of `setup`'s audio
    /// sources, and its pan law, for the program mix (and filtered ISO
    /// audio) from now on. Sync offsets apply from the next recording.
    pub fn set_audio(&self, setup: &Setup) {
        self.set_audio_from(setup, &[]);
    }

    /// [`SessionControl::set_audio`], with the sources that capture a
    /// microphone now whatever `setup` says they are (one whose kind
    /// changed runs as it was until it reopens).
    fn set_audio_from(&self, setup: &Setup, microphones: &[String]) {
        let mut audio = self.audio.lock();
        for source in setup.sources.iter().filter(|s| s.kind.has_audio()) {
            audio.insert(
                source.id.clone(),
                (
                    source.audio,
                    source.kind.is_microphone() || microphones.contains(&source.id),
                ),
            );
        }
        drop(audio);
        self.vod_requested
            .store(setup.wants_vod_audio(), Ordering::Release);
        *self.pan_law.lock() = setup.audio.pan_law;
        self.audio_filters.set(setup);
    }

    /// Take `setup`'s sources' filters, for the program from its next frame.
    pub fn set_filters(&self, setup: &Setup) {
        *self.filters.lock() = source_filters(setup);
    }

    /// Reload browser source `id`'s page, bypassing the cache. Errors list
    /// the session's browser sources.
    pub fn refresh_browser(&self, id: &str) -> Result<(), String> {
        let browsers = self.browsers.lock();
        match browsers.get(id) {
            Some(page) => {
                page.refresh();
                Ok(())
            }
            None if browsers.is_empty() => Err("the recording has no browser sources".to_string()),
            None => Err(format!(
                "{id:?} is not a browser source of the recording; browser sources: {}",
                browsers.keys().cloned().collect::<Vec<_>>().join(", ")
            )),
        }
    }

    fn audio_settings(&self, id: &str) -> Option<AudioSettings> {
        let (mut settings, microphone) = self.audio.lock().get(id).copied()?;
        settings.muted |= microphone && self.cover.is_muting();
        Some(settings)
    }

    fn pan_law(&self) -> PanLaw {
        *self.pan_law.lock()
    }

    /// Ids of the video sources the session captures from devices.
    pub fn captured(&self) -> Vec<String> {
        self.frames.lock().ids.clone()
    }

    /// The newest frame the session captured from source `id`, without
    /// taking it from the recording. `F` is the platform's frame type. The
    /// program draws only while something wants its picture, so asking for
    /// it ([`PROGRAM`]) when it has none waits a moment for a fresh one.
    pub fn newest_frame<F: Clone + Send + 'static>(&self, id: &str) -> Option<F> {
        let slot = {
            let frames = self.frames.lock();
            let slots = frames.slots.as_ref()?.downcast_ref::<Slots<F>>()?;
            let (_, slot) = slots.iter().find(|(source, _)| source == id)?;
            slot.clone()
        };
        if id != PROGRAM {
            return slot.newest();
        }
        self.want_program(MONITOR_FPS);
        wait_for_frame(&slot).map(|(frame, _)| frame)
    }

    /// Someone shows the program at `fps`: it is drawn at least that often
    /// (on the canvas's frame grid) for a while.
    pub(crate) fn want_program(&self, fps: u32) {
        self.program_wanted.fetch_max(fps.max(1), Ordering::SeqCst);
    }

    /// The highest rate the program was asked for since this was last
    /// called; 0 if nobody asked.
    pub(crate) fn take_program_wanted(&self) -> u32 {
        self.program_wanted.swap(0, Ordering::SeqCst)
    }

    fn set_frames<F: Clone + Send + 'static>(&self, slots: Slots<F>) {
        let mut frames = self.frames.lock();
        frames.ids = slots.iter().map(|(id, _)| id.clone()).collect();
        frames.slots = Some(Box::new(slots));
    }

    /// A recording starts at `epoch`: its first take, with no markers yet.
    fn begin_recording(&self, epoch: Time, clock: Arc<pause::RecordingClock>) {
        let mut state = self.state.lock();
        state.epoch = Some(epoch);
        state.takes = vec![epoch];
        state.sealed_takes.clear();
        state.markers.clear();
        state.end = None;
        if let Some(reply) = state.split.take() {
            let _ = reply.send(Err(SplitRefused {
                ending: true,
                busy: false,
                message: "the recording changed before it could split".into(),
            }));
        }
        state.finished = false;
        state.clock = Some(clock);
        state.splitting = false;
        state.pause_generation = 0;
        state.saved_pause_generation = 0;
        state.manifest_error = None;
        state.pause_outcome = None;
    }

    /// What the program shows at `at`: the scene of the last switch at or
    /// before it (or the first scene put on air), and the transition from
    /// the scene before still under way, if any.
    fn on_air(&self, at: Time) -> Option<OnAir> {
        let state = self.state.lock();
        self.on_air_locked(&state, at)
    }

    /// [`Self::on_air`] at two instants under one lock acquisition.
    fn on_air_pair(&self, at: Time, ahead: Time) -> (Option<OnAir>, Option<OnAir>) {
        let state = self.state.lock();
        (
            self.on_air_locked(&state, at),
            self.on_air_locked(&state, ahead),
        )
    }

    fn on_air_locked(&self, state: &ControlState, at: Time) -> Option<OnAir> {
        let index = state
            .scenes
            .iter()
            .rposition(|(switched, ..)| *switched <= at)
            .unwrap_or(0);
        let (switched, scene, transition) = state.scenes.get(index)?;
        let mut on_air = OnAir {
            scene: scene.clone(),
            from: None,
        };
        if index > 0
            && !transition.is_cut()
            && at >= *switched
            && transition.duration_ms > 0
            && self.cover.lets_finish(*switched)
        {
            let duration = Duration::from_millis(transition.duration_ms.into());
            let progress = at.saturating_since(*switched).as_secs_f64() / duration.as_secs_f64();
            if progress < 1.0 {
                let (then, previous, prior) = &state.scenes[index - 1];
                on_air.from = Some(Changing {
                    scene: previous.clone(),
                    interrupted: index > 1
                        && !prior.is_cut()
                        && self.cover.lets_finish(*then)
                        && switched.saturating_since(*then)
                            < Duration::from_millis(prior.duration_ms.into()),
                    transition: transition.clone(),
                    progress: progress as f32,
                    began: *switched,
                });
            }
        }
        Some(on_air)
    }

    fn begin_take(&self, at: Time) {
        let mut state = self.state.lock();
        state.takes.push(at);
    }

    fn take_changed(&self) -> Option<u64> {
        let mut state = self.state.lock();
        std::mem::take(&mut state.changed).then_some(state.pause_generation)
    }

    /// When the take running from `from` until `until` was covered, on its
    /// timeline.
    fn covers(&self, from: Time, until: Time) -> Vec<CoverSpan> {
        let clock = self.state.lock().clock.clone();
        let cuts = clock.as_ref().map(|clock| clock.state.read());
        let seconds = |at: Time| match &cuts {
            Some(cuts) => cuts.map(at).saturating_since(cuts.map(from)).as_secs_f64(),
            None => at.saturating_since(from).as_secs_f64(),
        };
        self.cover
            .spans(from, until)
            .into_iter()
            .map(|(start, end)| CoverSpan {
                start_seconds: seconds(start),
                end_seconds: end.map(seconds),
            })
            .collect()
    }

    /// When screens were zoomed to the mouse in the take running from
    /// `from` until `until`, on its timeline.
    fn zoom_spans(&self, from: Time, until: Time) -> Vec<ZoomSpan> {
        let clock = self.state.lock().clock.clone();
        let cuts = clock.as_ref().map(|clock| clock.state.read());
        // Rounded as the pointer's path is: where the pointer was as a zoom
        // began must not read as after it.
        self.zooms.spans(from, until, |at| {
            pointer_log::round(match &cuts {
                Some(cuts) => cuts.map(at).saturating_since(cuts.map(from)).as_secs_f64(),
                None => at.saturating_since(from).as_secs_f64(),
            })
        })
    }

    /// Markers and scene switches of the take running from `from` until
    /// `until`, on its timeline. The scene on air when it starts is at 0.
    fn timeline(&self, from: Time, until: Time, seal: bool) -> (Vec<Marker>, Vec<SceneChange>) {
        let mut state = self.state.lock();
        if seal {
            state.sealed_takes.insert(from);
        }
        let cuts = state.clock.as_ref().map(|clock| clock.state.read());
        let seconds = |at: Time| match &cuts {
            Some(cuts) => cuts.map(at).saturating_since(cuts.map(from)).as_secs_f64(),
            None => at.saturating_since(from).as_secs_f64(),
        };
        let markers = state
            .markers
            .iter()
            .filter(|(at, _)| *at < until && (*at >= from || from == state.epoch.unwrap_or(from)))
            .map(|(at, label)| Marker {
                time_seconds: seconds(*at),
                label: label.clone(),
            })
            .collect();
        let on_air = state.scenes.iter().rposition(|(at, ..)| *at <= from);
        let scenes = state
            .scenes
            .iter()
            .enumerate()
            .filter(|(i, (at, ..))| Some(*i) == on_air || (*at > from && *at < until))
            .map(|(_, (at, scene, transition))| SceneChange {
                time_seconds: seconds(*at),
                scene: scene.to_string(),
                transition: (!transition.is_cut()).then(|| transition.clone()),
            })
            .collect();
        (markers, scenes)
    }
}

/// What the program shows at one moment.
pub(super) struct OnAir {
    pub scene: Arc<str>,
    /// The transition to it still under way, if any.
    pub from: Option<Changing>,
}

/// A transition under way.
pub(super) struct Changing {
    /// The scene it changes from.
    pub scene: Arc<str>,
    /// The prior switch was still running, possibly between frame ticks.
    pub interrupted: bool,
    pub transition: Transition,
    /// How far it has got, 0 to 1.
    pub progress: f32,
    /// When it began (the switch).
    pub began: Time,
}

/// Called with live counters while recording.
pub type OnStatus<'a> = &'a (dyn Fn(&LiveStatus) + Sync);

/// Called with the paths of the files a session is writing, its first
/// take's manifest, and notes about how its files were opened (like the
/// platform's encoder admission; empty where there is nothing to say).
pub type OnStart<'a> = &'a (dyn Fn(&[PathBuf], &Path, &[String]) + Sync);

pub type OnSplit<'a> = &'a (dyn Fn(u32, Time, &Path) + Sync);

/// Called with a finished take's number (from 1), its manifest's path and
/// the manifest as written.
pub type OnTake<'a> = &'a (dyn Fn(u32, &Path, &SessionManifest) + Sync);

struct FilePlan {
    parts: Lock<Vec<recovery::PhysicalPart>>,
    /// The recording this file belongs to (see `next_recording`).
    recording: u64,
    /// The take this file belongs to, from 1.
    take: u32,
    /// The take's timeline zero, once it is known.
    epoch: AtomicI64,
    source: String,
    /// The source's kind, for the manifest.
    kind: &'static str,
    /// First frame on the saved timeline (pauses already removed), published
    /// by the writer; `i64::MIN` until then.
    start: AtomicI64,
    /// Live counters, published by the file's writer: frames written, and
    /// the time of the newest frame the writer has handled (written or not).
    frames: AtomicU64,
    newest: AtomicI64,
    audio_dropouts: AtomicU64,
    /// Native backend selection: -1 unknown, 0 software, 1 hardware.
    hardware_accelerated: AtomicI64,
    /// First encoded packet written: -1 unknown, 0 waiting, 1 active.
    output_active: AtomicI64,
    audio: Vec<String>,
    /// Source timing policy for each audio track (the program is continuous).
    audio_timing: Vec<file::AudioTiming>,
    spec: WriterSpec,
    /// Crash-safe writers only (see `FileWriter::crash_safe`): how much of
    /// the file, from its start, is on disk (nanoseconds; -1 unknown), and
    /// the commit barrier a pause asks for: the generation requested and
    /// the cut it must cover, then the generation the writer answered.
    crash_safe: AtomicBool,
    committed: AtomicI64,
    commit_requested: AtomicU64,
    commit_at: AtomicI64,
    commit_done: AtomicU64,
    /// A terminal error ends only this take's file. It also answers any
    /// pending or later pause commit for that file.
    stopped: std::sync::OnceLock<String>,
    /// A stall ends this movie, but its worker can retry at the next cut.
    /// Published before `stopped` so even an ISO-only session stays live.
    stalled: AtomicBool,
    /// A finalized movie can be playable even when its source failed. Keep
    /// its actual duration and tail repeats instead of inferring them later.
    failed_report: Lock<Option<FileReport>>,
    /// How the platform admitted its encoder, once it has been created.
    encoder: Lock<Option<ManifestEncoder>>,
    /// How often the file was put back after someone deleted it, and where
    /// it is since (see `FileWriter::keep`).
    back: Lock<(u32, Option<PathBuf>)>,
}

impl FilePlan {
    /// Where the file is: where it was made, unless it had to be put back
    /// beside something else.
    fn path(&self) -> PathBuf {
        let back = self.back.lock();
        back.1.as_ref().unwrap_or(&self.spec.path).clone()
    }

    /// Seconds of the take's saved timeline up to which this file is on
    /// disk, if its writer says so.
    fn recoverable(&self, epoch: Time, cuts: &pause::Cuts) -> Option<f64> {
        let committed = self.committed.load(Ordering::Relaxed);
        let start = self.start.load(Ordering::SeqCst);
        if committed < 0 || start == i64::MIN {
            return None;
        }
        let offset = Time::from_nanos(start).saturating_since(cuts.map(epoch));
        Some(offset.as_secs_f64() + committed as f64 / 1e9)
    }
}

/// Where a source sends packets for one file or output.
type Output<F> = SyncSender<Packet<F>>;

/// A frame or a chunk of audio on the session clock, on its way to a file
/// or another output.
pub enum Packet<F> {
    /// A capture-reported hole on a file's audio track (host clock).
    AudioGap {
        track: usize,
        from: Time,
        until: Time,
    },
    Video {
        frame: F,
        pts: Time,
        /// Cover generation sampled before drawing the program (zero for ISO).
        cover: u64,
    },
    Audio {
        /// Cover generation sampled before mixing the program (zero for raw PCM).
        cover: u64,
        /// Raw microphone PCM only: the last mute before capture admission.
        /// A picture-only cover leaves this stamp alone.
        mic_cut: Option<i64>,
        track: usize,
        samples: Arc<[f32]>,
        /// Twitch archive PCM on the same clock, sharing the live buffer
        /// when identical. A lost chunk costs both mixes together.
        vod: Option<Arc<[f32]>>,
        pts: Time,
    },
    /// An ISO file's frame for `pts` that encoder admission left out
    /// before it was drawn (see [`pressure::IsoCredit`]): the file counts
    /// the tick as a refused frame.
    Skipped { pts: Time },
}

/// What the session's opened sources deliver: video size and rate, and
/// audio channels, by source id.
struct Formats {
    video: BTreeMap<String, (u32, u32, u32)>,
    audio: BTreeMap<String, u32>,
    /// A transition can be the only thing heard on the program track.
    stinger_audio: bool,
    /// Metadata readers of the cameras open when the session started, read
    /// only when a manifest is written. A device opened later (a changed
    /// source) isn't one of them, so its counters never mix in.
    cameras: BTreeMap<String, CameraMetadataReader>,
    /// This recording's identity, shared by all its takes.
    recording: u64,
}

/// A process-unique identity for one recording (all its takes): a split's
/// files are told apart from another recording's by it, never by names.
fn next_recording() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Frame slots by source id.
type Slots<F> = Vec<(String, Arc<FrameSlot<F>>)>;

/// State shared by every thread of a session.
struct Shared {
    epoch: Time,
    /// When the session ends; `Time::MAX` until known.
    end: AtomicI64,
    mix_wakers: mix::MixWakers,
}

impl Shared {
    fn new(epoch: Time) -> Self {
        Self {
            epoch,
            end: AtomicI64::new(Time::MAX.as_nanos()),
            mix_wakers: mix::MixWakers::default(),
        }
    }

    #[cfg(test)]
    fn with_end(epoch: Time, end: Time) -> Self {
        Self {
            epoch,
            end: AtomicI64::new(end.as_nanos()),
            mix_wakers: mix::MixWakers::default(),
        }
    }

    fn watch_mix(&self, wake: &Arc<mix::MixWake>) {
        self.mix_wakers.watch(wake);
    }

    fn end(&self) -> Time {
        Time::from_nanos(self.end.load(Ordering::SeqCst))
    }

    fn stop_at(&self, at: Time) {
        self.end.fetch_min(at.as_nanos(), Ordering::SeqCst);
        self.mix_wakers.notify();
    }
}

/// Record a session described by `setup`, blocking until it ends: its
/// sources start, the recording runs, and they stop. Every source must
/// start, or nothing is recorded.
pub fn record<P: Platform>(platform: &P, setup: &Setup, options: &RecordOptions) -> Result<Report> {
    let iso = &setup.recording.iso;
    if !(iso.enabled && !iso.sources.is_empty())
        && !setup.recording.program.enabled
        && !setup.extra_canvas_ids().into_iter().any(|canvas| {
            setup
                .for_canvas(canvas)
                .is_some_and(|s| s.recording.program.enabled)
        })
    {
        bail!(
            "nothing to record: set recording.program.enabled = true, or set \
             recording.iso.enabled = true and list video sources in recording.iso.sources"
        );
    }
    let engine = Engine::start(platform, setup, options.control.clone(), None)?;
    if let Some((_, error)) = engine.first_failure() {
        engine.stop();
        bail!("{error}");
    }
    let report = engine.record(options);
    engine.stop();
    report
}

/// One take: a file per ISO source and a manifest, on a timeline starting
/// at `epoch`.
struct Take {
    epoch: Time,
    started_at: DateTime<Local>,
    manifest_path: PathBuf,
    plans: Vec<Arc<FilePlan>>,
    /// Each file's outcome, once it is finished.
    results: Vec<Option<Result<FileReport>>>,
    /// When the take ends: a split, or the end of the session.
    end: Option<Time>,
    /// Its final manifest has been written.
    finalized: bool,
    // A non-contention failure must be reported, not replayed every tick (or
    // replayed after a successful publication whose final flush failed).
    metadata_error: Option<String>,
    #[cfg(windows)]
    metadata_retry_at: Option<std::time::Instant>,
    /// The final manifest, once made (for [`OnTake`]).
    manifest: Option<SessionManifest>,
    /// The audio-stop errors its final manifest was made with.
    audio_errors: Vec<String>,
    /// The file its pointer's path is in, once it has one.
    pointer: Option<String>,
    /// Per-source `FrameSlot::captured` counts when this take started.
    captured_start: BTreeMap<String, u64>,
    /// Per-source captured frame deltas frozen when this take ended.
    captured: BTreeMap<String, u64>,
}

/// A take's files and manifest name, before it begins.
struct TakePlan {
    plans: Vec<Arc<FilePlan>>,
    manifest_path: PathBuf,
}

impl Take {
    fn begin(plan: TakePlan, epoch: Time, started_at: DateTime<Local>) -> Self {
        for file in &plan.plans {
            file.epoch.store(epoch.as_nanos(), Ordering::SeqCst);
        }
        Self {
            epoch,
            started_at,
            manifest_path: plan.manifest_path,
            results: plan.plans.iter().map(|_| None).collect(),
            plans: plan.plans,
            end: None,
            finalized: false,
            metadata_error: None,
            #[cfg(windows)]
            metadata_retry_at: None,
            manifest: None,
            audio_errors: Vec::new(),
            pointer: None,
            captured_start: BTreeMap::new(),
            captured: BTreeMap::new(),
        }
    }

    /// The initial manifest wants every file's start. A handover can also
    /// release once the previous ISO file has closed, even if its next
    /// picture is still missing.
    fn files_ready(&self, previous: Option<&Self>) -> bool {
        self.plans.iter().enumerate().all(|(i, plan)| {
            plan.start.load(Ordering::SeqCst) != i64::MIN
                || plan.stopped.get().is_some()
                || self.results[i].is_some()
                || (!is_program(plan) && previous.is_some_and(|t| t.results[i].is_some()))
        })
    }

    fn freeze_captures(&mut self, end: &BTreeMap<String, u64>) {
        if !self.captured.is_empty() {
            return;
        }
        for (source, &before) in &self.captured_start {
            if let Some(&after) = end.get(source) {
                self.captured
                    .insert(source.clone(), after.saturating_sub(before));
            }
        }
    }

    fn errors(&self) -> Vec<String> {
        let mut errors: Vec<_> = self
            .results
            .iter()
            .flatten()
            .filter_map(|r| r.as_ref().err().map(|err| format!("{err:#}")))
            .collect();
        for plan in &self.plans {
            errors.extend(
                plan.parts
                    .lock()
                    .iter()
                    .filter_map(|p| p.finish_error.clone()),
            );
        }
        errors
    }

    fn status(&self, errors: &[String]) -> SessionStatus {
        if errors.iter().any(|e| {
            e.starts_with("recording interrupted:")
                || e.starts_with("recording coordinator panicked:")
        }) {
            SessionStatus::Interrupted
        } else if errors.is_empty() {
            SessionStatus::Complete
        } else {
            SessionStatus::Failed
        }
    }
}

/// The files of take `number`, named for the current time.
fn plan_take(setup: &Setup, formats: &Formats, folder: &Path, number: u32) -> Result<TakePlan> {
    let iso = &setup.recording.iso;
    let program = &setup.recording.program;
    // The program has one track: the stereo mix of its audio sources.
    let program_audio: Vec<String> = if program.audio.is_empty() && !formats.stinger_audio {
        Vec::new()
    } else {
        vec![PROGRAM.to_string()]
    };
    let audio_tracks = |ids: &[String]| -> Vec<AudioTrackSpec> {
        ids.iter()
            .map(|id| match id.as_str() {
                PROGRAM => AudioTrackSpec { channels: 2 },
                id => AudioTrackSpec {
                    channels: formats.audio[id],
                },
            })
            .collect()
    };
    let extension = |container| match container {
        Container::Mov => "mov",
        Container::Mp4 => "mp4",
    };
    let now = Local::now();
    // Each file: its source, kind, size and rate, encoder and audio.
    let mut files = Vec::new();
    if iso.enabled {
        for id in &iso.sources {
            let Some(&(width, height, fps)) = formats.video.get(id) else {
                bail!(
                    "recording.iso.sources: source {id:?} has no video track (or is no longer \
                     running); remove it from recording.iso.sources"
                );
            };
            if fps == 0 {
                bail!(
                    "recording.iso.sources: source {id:?} reported 0 fps; set a positive frame \
                     rate or remove it from recording.iso.sources"
                );
            }
            files.push((
                file_name(&iso.filename, id, &now),
                id.clone(),
                setup.source(id).expect("validated").kind.label(),
                (width, height, fps),
                iso.encoder_for(setup.source(id).expect("validated")),
                {
                    let mut audio = iso.audio_for(
                        setup.source(id).expect("validated"),
                        formats.audio.contains_key(id),
                    );
                    // A listed source with no audio track (a media file
                    // without sound) gets no track; the start warns (#75).
                    audio.retain(|id| formats.audio.contains_key(id));
                    audio
                },
            ));
        }
    }
    if program.enabled {
        // Drawn at the canvas size; the encoder scales it to the file's.
        let (width, height) = program.size(&setup.canvas);
        files.push((
            file_name(&program.filename, PROGRAM, &now),
            PROGRAM.to_string(),
            PROGRAM,
            (width, height, setup.canvas.fps),
            program.encoder.clone(),
            program_audio.clone(),
        ));
    }
    // Every recorded extra canvas's program (`[vertical]`, `[[canvases]]`).
    let extras: Vec<(CanvasId, Setup)> = setup
        .extra_canvas_ids()
        .into_iter()
        .filter_map(|canvas| Some((canvas, setup.for_canvas(canvas)?)))
        .collect();
    for (canvas, extra) in &extras {
        let program = &extra.recording.program;
        if program.enabled {
            let (width, height) = program.size(&extra.canvas);
            files.push((
                file_name(&program.filename, &canvas.program(), &now),
                canvas.program().to_string(),
                PROGRAM,
                (width, height, extra.canvas.fps),
                program.encoder.clone(),
                program_audio.clone(),
            ));
        }
    }
    let names: Vec<(String, &str)> = files
        .iter()
        .map(|(stem, _, _, _, encoder, _)| (stem.clone(), extension(encoder.container)))
        .collect();
    let (paths, manifest_path) =
        unique_paths(folder, &names, &file_name("{date} {time}", "", &now))?;
    let plans = files
        .into_iter()
        .zip(paths)
        .map(
            |((_, source, kind, (width, height, fps), encoder, audio), path)| {
                Arc::new(FilePlan {
                    parts: Default::default(),
                    recording: formats.recording,
                    take: number,
                    epoch: AtomicI64::new(i64::MIN),
                    source,
                    kind,
                    start: AtomicI64::new(i64::MIN),
                    frames: AtomicU64::new(0),
                    newest: AtomicI64::new(i64::MIN),
                    audio_dropouts: AtomicU64::new(0),
                    hardware_accelerated: AtomicI64::new(-1),
                    output_active: AtomicI64::new(-1),
                    crash_safe: AtomicBool::new(false),
                    committed: AtomicI64::new(-1),
                    commit_requested: AtomicU64::new(0),
                    commit_at: AtomicI64::new(i64::MIN),
                    commit_done: AtomicU64::new(0),
                    stopped: Default::default(),
                    stalled: AtomicBool::new(false),
                    failed_report: Lock::new(None),
                    encoder: Lock::new(None),
                    back: Default::default(),
                    audio: audio.clone(),
                    audio_timing: audio
                        .iter()
                        .map(|id| file::AudioTiming::new(setup.source(id)))
                        .collect(),
                    spec: WriterSpec {
                        path,
                        container: encoder.container,
                        video: VideoTrackSpec {
                            width,
                            height,
                            fps,
                            encoder,
                        },
                        audio: audio_tracks(&audio),
                        created: now.into(),
                    },
                })
            },
        )
        .collect();
    Ok(TakePlan {
        plans,
        manifest_path,
    })
}

/// The sources the program mix's audio filters duck by that it doesn't
/// play itself.
fn sidechain_sources(setup: &Setup) -> Vec<&str> {
    let mix = &setup.recording.program.audio;
    let mut out = Vec::new();
    for id in mix {
        let filters = setup.source(id).map_or(&[][..], |s| &s.audio_filters[..]);
        for key in filters.iter().filter_map(|filter| filter.sidechain()) {
            if !mix.iter().any(|m| m == key) && !out.contains(&key) {
                out.push(key);
            }
        }
    }
    out
}

/// The slots of the ISO sources whose files take their frames as captured,
/// by source id, for writers that must see one before they open (see
/// [`Platform::create_writer_for_frame`]).
type WriterInputs<F> = BTreeMap<String, Arc<FrameSlot<F>>>;

/// Waits for an input's first frame, when the platform asks for it.
type FirstFrame<'a, F> = Box<dyn Fn() -> Result<F> + 'a>;

/// A writer for each file, or none if any can't be created, and notes on
/// how the platform admitted them. A file whose source is in `inputs` waits
/// briefly for that source's first frame.
fn create_writers<P: Platform>(
    platform: &P,
    plans: &[Arc<FilePlan>],
    inputs: &WriterInputs<P::Frame>,
) -> Result<(Vec<P::Writer>, Vec<String>)> {
    // Each input waits for its source's first frame only when the platform
    // asks for it, so the default keeps the per-file order.
    let waits: Vec<Option<FirstFrame<'_, P::Frame>>> = plans
        .iter()
        .map(|plan| {
            inputs.get(&plan.source).map(|slot| {
                let source = &plan.source;
                Box::new(move || {
                    wait_for_frame(slot)
                        .with_context(|| format!("{source:?} sent no frame to record"))
                        .map(|(frame, _)| frame)
                }) as FirstFrame<'_, P::Frame>
            })
        })
        .collect();
    let requests: Vec<WriterRequest<'_, P::Frame>> = plans
        .iter()
        .zip(&waits)
        .map(|(plan, wait)| WriterRequest {
            spec: &plan.spec,
            recording: plan.recording,
            take: plan.take,
            output: format!(
                "{}/{}",
                if is_program(plan) { "program" } else { "iso" },
                plan.source
            ),
            iso: !is_program(plan),
            input: wait.as_deref(),
        })
        .collect();
    let (mut writers, admission) = platform.create_writer_batch(&requests)?;
    if writers.len() != plans.len() {
        let opened = writers.len();
        writers.into_iter().for_each(FileWriter::cancel);
        bail!(
            "the platform opened {opened} writers for {} files; none were kept",
            plans.len()
        );
    }
    let mut notes = Vec::new();
    if let Some(admission) = &admission {
        let summary = admission_note(admission);
        isocast_diagnostics::emit(
            "info",
            "recording",
            &summary,
            serde_json::to_value(admission).unwrap_or_default(),
        );
        notes.push(summary);
        for plan in plans {
            let output = admission
                .outputs
                .iter()
                .find(|output| output.take == plan.take && output.path == plan.spec.path);
            *plan.encoder.lock() = output.map(|output| ManifestEncoder {
                admission: admission.mode.to_string(),
                source: admission.source.map(str::to_string),
                calibrated: admission.calibrated,
                key: admission.key.clone(),
                planned_preset: output.planned_preset,
                applied_preset: output.applied_preset,
                backend: output.backend.clone(),
                estimated_load: admission.estimated_load,
                reason: match (&output.fallback, &admission.reason) {
                    (Some(fallback), Some(admission)) => Some(format!("{fallback}; {admission}")),
                    (fallback, admission) => fallback.as_ref().or(admission.as_ref()).cloned(),
                },
            });
        }
    }
    for (plan, writer) in plans.iter().zip(&mut writers) {
        plan.crash_safe
            .store(writer.crash_safe(), Ordering::Release);
        plan.hardware_accelerated.store(
            writer.hardware_accelerated().map_or(-1, i64::from),
            Ordering::Relaxed,
        );
        if let Some(canvas) = program_canvas(plan) {
            // Preserve the id for per-canvas pins; native admission
            // still puts every non-main canvas in the secondary class.
            writer.prioritize_video(canvas);
        }
    }
    Ok((writers, notes))
}

/// One line saying how a take's encoders were admitted: the mode, the
/// figures' source and key, the load, each file's planned and applied
/// preset, and why measured figures were not applied.
fn admission_note(admission: &crate::EncoderAdmission) -> String {
    let mut note = format!("encoder admission: {}", admission.mode);
    if let Some(source) = admission.source {
        note.push_str(&format!(
            " with {source} figures{}",
            if admission.calibrated {
                " (measured)"
            } else {
                " (estimates, not measurements)"
            }
        ));
    }
    if let Some(key) = &admission.key {
        note.push_str(&format!(", adapter {key}"));
    }
    if let Some(load) = admission.estimated_load {
        note.push_str(&format!(", estimated load {:.0}%", load * 100.0));
    }
    if admission.accounted_sessions > 0 || admission.handed_over_sessions > 0 {
        note.push_str(&format!(
            " ({} charged at fixed presets, {} handed over at the split)",
            isocast_protocol::counted(admission.accounted_sessions, "open session"),
            admission.handed_over_sessions
        ));
    }
    let files: Vec<String> = admission
        .outputs
        .iter()
        .map(|output| {
            let preset = |preset: Option<u32>| preset.map_or("-".to_string(), |p| format!("P{p}"));
            format!(
                "{} planned {} applied {} ({}){}",
                output.output,
                preset(output.planned_preset),
                preset(output.applied_preset),
                output.backend,
                output
                    .fallback
                    .as_ref()
                    .map_or(String::new(), |why| format!("; {why}"))
            )
        })
        .collect();
    if !files.is_empty() {
        note.push_str(&format!(": {}", files.join(", ")));
    }
    if let Some(reason) = &admission.reason {
        note.push_str(&format!("; {reason}"));
    }
    note
}

/// Whether `plan` writes a canvas's program (not an ISO source).
fn is_program(plan: &FilePlan) -> bool {
    plan.kind == PROGRAM
}

/// Frame slots between a take's `epoch` and its program file's first
/// picture at `start`: ticks the program skipped (drawn too late, or never
/// drawn while it warmed up), so dropped (#150). An ISO file whose source
/// had no picture yet keeps its start offset instead: nothing was lost.
///
/// Only whole slots count: an extra canvas at its own rate ticks on the
/// engine's grid while the take's epoch is on the main canvas's, so its
/// first picture can come half a slot after the epoch without any lost.
fn head_dropped(plan: &FilePlan, epoch: Time, start: Time) -> u64 {
    if !is_program(plan) || start <= epoch {
        return 0;
    }
    let fps = plan.spec.video.fps;
    let mut slots = start.ticks_since(epoch, fps).max(0) as u64;
    // Truncated tick arithmetic: a slot reached from the epoch may lie 1 ns
    // past a picture on it (see `file::file_end`).
    if slots > 0
        && epoch.add_ticks(slots, fps).as_nanos() > start.as_nanos() + file::TICK_ROUNDING_NS
    {
        slots -= 1;
    }
    slots
}

/// The canvas whose program `plan` writes, if it writes one.
fn program_canvas(plan: &FilePlan) -> Option<CanvasId> {
    if !is_program(plan) {
        return None;
    }
    match plan.source.as_str() {
        PROGRAM => Some(CanvasId::Main),
        source => CanvasId::parse(source.strip_suffix("-program")?).ok(),
    }
}

/// Live counters for every file. A frame counts as dropped once a newer
/// one has reached the file, or once it is [`STALL_AFTER`] overdue (so a
/// file that stops receiving frames shows up too).
fn live_status(
    plans: &[Arc<FilePlan>],
    levels: Vec<AudioLevel>,
    shared: &Shared,
    now: Time,
    clock: &pause::RecordingClock,
) -> LiveStatus {
    let cuts = clock.state.read();
    let overdue = cuts.map((now - STALL_AFTER).min(shared.end()));
    let status = cuts.status(now.min(shared.end()));
    LiveStatus {
        levels,
        video_recovery: plans.first().map(|p| {
            clock.recovery.snapshot(
                &cuts,
                Time::from_nanos(p.epoch.load(Ordering::Acquire)),
                now.min(shared.end()),
            )
        }),
        monitor: None,
        elapsed_seconds: status.elapsed_seconds,
        paused: status.paused,
        paused_seconds: status.paused_seconds,
        handover: false,
        disk: None,
        files: plans
            .iter()
            .map(|plan| {
                // The newest frame first: the count is at least up to it.
                let newest = Time::from_nanos(plan.newest.load(Ordering::Acquire));
                let frames = plan.frames.load(Ordering::Relaxed);
                let start = plan.start.load(Ordering::SeqCst);
                let start = (start != i64::MIN).then_some(Time::from_nanos(start));
                let epoch = plan.epoch.load(Ordering::SeqCst);
                let fps = plan.spec.video.fps;
                // Until a picture arrives, count only whole overdue program
                // slots, just as the manifest will for the actual start (#150).
                let head = if epoch == i64::MIN {
                    0
                } else {
                    head_dropped(
                        plan,
                        cuts.map(Time::from_nanos(epoch)),
                        start.unwrap_or(overdue),
                    )
                };
                let due = start.map_or(0, |start| {
                    let seen = newest.ticks_since(start, fps) + 1;
                    seen.max(overdue.ticks_since(start, fps)).max(0) as u64
                });
                let committed = plan.committed.load(Ordering::Relaxed);
                LiveFile {
                    source: plan.source.clone(),
                    encoder: plan.encoder.lock().clone(),
                    codec: Some(plan.spec.video.encoder.codec),
                    hardware_accelerated: match plan.hardware_accelerated.load(Ordering::Relaxed) {
                        0 => Some(false),
                        1 => Some(true),
                        _ => None,
                    },
                    output_active: match plan.output_active.load(Ordering::Acquire) {
                        0 => Some(false),
                        1 => Some(plan.stopped.get().is_none()),
                        _ => None,
                    },
                    frames,
                    dropped_frames: head + due.saturating_sub(frames),
                    audio_dropouts: plan.audio_dropouts.load(Ordering::Relaxed),
                    committed_seconds: (committed >= 0).then_some(committed as f64 / 1e9),
                }
            })
            .collect(),
    }
}

/// Read the final movie header first. Only the native writer's fragment
/// format can say what reached disk before finalization.
fn recorded_duration(_platform: &impl Platform, path: &Path) -> Result<Duration> {
    #[cfg(any(windows, target_os = "linux"))]
    {
        mux_recorded_duration(path)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        anyhow::ensure!(file.metadata()?.is_file(), "not a regular recording file");
        if let Some(duration) = isocast_protocol::mp4_edits::movie_duration(&mut file) {
            return Ok(duration);
        }
        // AVFoundation reads the committed moofs of an unfinished Mac movie;
        // its initial mvhd has zero duration even when those samples exist.
        _platform.media_info(path).map(|info| info.duration)
    }
}

#[cfg(any(windows, target_os = "linux"))]
fn mux_recorded_duration(path: &Path) -> Result<Duration> {
    let mut file = isocast_mux::file::open_for_read(
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
        path.file_name().context("missing recording file name")?,
    )?;
    if let Some(duration) = isocast_protocol::mp4_edits::movie_duration(&mut file) {
        return Ok(duration);
    }
    if let Some(seconds) = isocast_mux::mp4::inspect(&file)?.and_then(|i| i.media.longest()) {
        return Ok(Duration::try_from_secs_f64(seconds)?);
    }
    bail!("no finalized movie duration or verified media")
}

/// A take's manifest as it stands: files that haven't finished have no
/// duration or counts yet.
#[allow(clippy::too_many_arguments)]
fn take_manifest<P: Platform>(
    platform: &P,
    setup: &Setup,
    take: &Take,
    status: SessionStatus,
    errors: &[String],
    stops: &[AudioStopped],
    control: Option<&SessionControl>,
    canvas_controls: &[(CanvasId, &SessionControl)],
    cameras: &BTreeMap<String, CameraMetadataReader>,
) -> SessionManifest {
    let finished = status != SessionStatus::Recording;
    let mapped = |at| control.map_or(at, |c| c.recording_time(at));
    let plans = &take.plans;
    // A file that failed has no report; its counters say what it holds and
    // what it lost up to the take's end.
    let failed = |plan: &FilePlan| {
        if let Some(mut report) = plan.failed_report.lock().clone() {
            // Keep the finalized media duration, but account for the frames
            // missing through this take's actual end, including its tail.
            let start = plan.start.load(Ordering::SeqCst);
            if let Some(end) = take.end
                && start != i64::MIN
            {
                let start = Time::from_nanos(start);
                let fps = plan.spec.video.fps;
                let end = file::file_end(start, mapped(end).max(start), fps);
                let expected = end.ticks_since(start, fps).max(0) as u64
                    + head_dropped(plan, mapped(take.epoch), start);
                report.dropped_frames = report.dropped_frames.max(
                    expected.saturating_sub(report.frames.saturating_sub(report.repeated_frames)),
                );
            }
            return Some(report);
        }
        let start = plan.start.load(Ordering::SeqCst);
        let end = take.end?;
        // A failed writer may have closed long before the take ended. Read
        // the finalized/durable media instead of inventing the missing tail.
        let durable = recorded_duration(platform, &plan.path()).ok();
        (start != i64::MIN).then(|| {
            let start = Time::from_nanos(start);
            let fps = plan.spec.video.fps;
            // Unreadable media: through its newest handled frame, never the
            // take's end.
            let newest = plan.newest.load(Ordering::SeqCst);
            let duration = durable.unwrap_or_else(|| {
                if newest == i64::MIN {
                    Duration::ZERO
                } else {
                    Time::from_nanos(newest)
                        .add_ticks(1, fps)
                        .saturating_since(start)
                }
            });
            let end = file::file_end(start, mapped(end).max(start), fps);
            let frames = plan.frames.load(Ordering::SeqCst);
            FileReport {
                path: plan.path(),
                take: plan.take,
                source: plan.source.clone(),
                audio: plan.audio.clone(),
                start_offset_seconds: start.saturating_since(mapped(take.epoch)).as_secs_f64(),
                duration_seconds: duration.as_secs_f64(),
                frames,
                repeated_frames: 0,
                dropped_frames: (end.ticks_since(start, fps).max(0) as u64
                    + head_dropped(plan, mapped(take.epoch), start))
                .saturating_sub(frames),
                audio_dropouts: plan.audio_dropouts.load(Ordering::Relaxed),
                audio_stops: Vec::new(),
            }
        })
    };
    let results: Vec<Option<Cow<FileReport>>> = take
        .results
        .iter()
        .zip(plans)
        .map(|(r, plan)| match r {
            Some(Ok(report)) => Some(Cow::Borrowed(report)),
            Some(Err(_)) => failed(plan).map(Cow::Owned),
            None => None,
        })
        .collect();
    let (markers, scenes) = control.map_or_else(Default::default, |control| {
        control.timeline(take.epoch, take.end.unwrap_or(Time::MAX), finished)
    });
    let mut manifest = SessionManifest {
        version: MANIFEST_VERSION,
        video_recovery: control.and_then(|control| {
            let (clock, end) = {
                let state = control.state.lock();
                (state.clock.clone()?, state.end)
            };
            let until = take
                .end
                .unwrap_or_else(|| platform.now())
                .min(end.unwrap_or(Time::MAX));
            Some(
                clock
                    .recovery
                    .snapshot(&clock.state.read(), take.epoch, until),
            )
        }),
        setup: setup.name.clone(),
        status,
        started_at: take
            .started_at
            .to_rfc3339_opts(SecondsFormat::Millis, false),
        host_time_ns: take.epoch.as_nanos(),
        duration_seconds: finished
            .then(|| {
                results
                    .iter()
                    .flatten()
                    .map(|r| r.start_offset_seconds + r.duration_seconds)
                    .reduce(f64::max)
            })
            .flatten(),
        markers,
        scenes,
        vertical_scenes: canvas_controls
            .iter()
            .find(|(canvas, _)| canvas.is_vertical())
            .map_or_else(Vec::new, |(_, control)| {
                control
                    .timeline(take.epoch, take.end.unwrap_or(Time::MAX), false)
                    .1
            }),
        canvas_scenes: canvas_controls
            .iter()
            .filter(|(canvas, _)| !canvas.is_main() && !canvas.is_vertical())
            .map(|(canvas, control)| {
                (
                    canvas.to_string(),
                    control
                        .timeline(take.epoch, take.end.unwrap_or(Time::MAX), false)
                        .1,
                )
            })
            .collect(),
        covers: control.map_or_else(Vec::new, |c| {
            c.covers(take.epoch, take.end.unwrap_or(Time::MAX))
        }),
        zooms: control.map_or_else(Vec::new, |c| {
            c.zoom_spans(take.epoch, take.end.unwrap_or(Time::MAX))
        }),
        pointer: take.pointer.clone(),
        pauses: control.map_or_else(Vec::new, |c| {
            let clock = c.state.lock().clock.clone();
            clock.as_ref().map_or_else(Vec::new, |clock| {
                clock
                    .state
                    .read()
                    .manifest(take.epoch, take.end.unwrap_or(Time::MAX))
            })
        }),
        files: plans
            .iter()
            .zip(results)
            .enumerate()
            .filter(|(index, (plan, _))| {
                // A failed handoff has no file. Keep its error in the take,
                // not a phantom path in the file list returned to clients.
                plan.start.load(Ordering::SeqCst) != i64::MIN
                    || !matches!(&take.results[*index], Some(Err(_)))
            })
            .flat_map(|(_, (plan, result))| {
                let start = plan.start.load(Ordering::SeqCst);
                let file = ManifestFile {
                    part: None,
                    path: plan
                        .path()
                        .file_name()
                        .map(|name| name.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                    source: plan.source.clone(),
                    kind: plan.kind.to_string(),
                    width: plan.spec.video.width,
                    height: plan.spec.video.height,
                    fps: plan.spec.video.fps,
                    audio: plan
                        .audio
                        .iter()
                        .zip(&plan.spec.audio)
                        .map(|(source, track)| ManifestAudio {
                            source: source.clone(),
                            channels: track.channels,
                        })
                        .collect(),
                    start_offset_seconds: (start != i64::MIN).then(|| {
                        Time::from_nanos(start)
                            .saturating_since(mapped(take.epoch))
                            .as_secs_f64()
                    }),
                    duration_seconds: result.as_ref().map(|r| r.duration_seconds),
                    frames: result.as_ref().map(|r| r.frames),
                    frames_captured: finished
                        .then(|| take.captured.get(&plan.source).copied())
                        .flatten(),
                    repeated_frames: result.as_ref().map(|r| r.repeated_frames),
                    dropped_frames: result.as_ref().map(|r| r.dropped_frames),
                    audio_dropouts: result.as_ref().map(|r| r.audio_dropouts),
                    audio_stops: file_audio_stops(setup, take, plan, stops, mapped),
                    encoder: plan.encoder.lock().clone(),
                };
                let parts = plan.parts.lock();
                if parts.is_empty() {
                    return vec![file];
                }
                parts
                    .iter()
                    .enumerate()
                    .map(|(i, p)| {
                        let f = p.facts.as_ref();
                        let loss_end = parts
                            .get(i + 1)
                            .map(|next| next.audio_loss_base)
                            .or(file.audio_dropouts);
                        let until = parts
                            .get(i + 1)
                            .map(|next| next.offset)
                            .or_else(|| f.map(|f| p.offset + f.duration.as_secs_f64()))
                            .unwrap_or(f64::INFINITY);
                        let audio_stops = file
                            .audio_stops
                            .iter()
                            .filter(|s| {
                                s.time_seconds < until
                                    && s.resumed_seconds.is_none_or(|r| r > p.offset)
                            })
                            .map(|s| AudioStop {
                                time_seconds: s.time_seconds.max(p.offset),
                                resumed_seconds: s.resumed_seconds.filter(|t| *t < until),
                                ..s.clone()
                            })
                            .collect();
                        ManifestFile {
                            audio_stops,
                            encoder: if i == 0 {
                                file.encoder.clone()
                            } else {
                                p.encoder.clone()
                            },
                            path: p.path.clone(),
                            part: Some(isocast_protocol::manifest::MoviePart {
                                finish_error: p.finish_error.clone(),
                                number: i as u32 + 1,
                                video_duration_seconds: f.map(|v| v.video.as_secs_f64()),
                            }),
                            start_offset_seconds: Some(p.offset),
                            duration_seconds: f.map(|v| v.duration.as_secs_f64()),
                            frames: f.map(|v| v.frames),
                            frames_captured: None,
                            repeated_frames: f.map(|v| v.repeated),
                            dropped_frames: f.map(|v| {
                                v.dropped
                                    + if i == 0 {
                                        head_dropped(
                                            plan,
                                            mapped(take.epoch),
                                            Time::from_nanos(start),
                                        )
                                    } else {
                                        0
                                    }
                            }),
                            audio_dropouts: f.and_then(|_| {
                                loss_end.map(|n| n.saturating_sub(p.audio_loss_base))
                            }),
                            ..file.clone()
                        }
                    })
                    .collect()
            })
            .collect(),
        warnings: Vec::new(),
        errors: errors.to_vec(),
        // Frozen once the take's final manifest is made, so restating it
        // later never adds what the cameras saw after the take ended.
        cameras: match &take.manifest {
            Some(manifest) => manifest.cameras.clone(),
            None => cameras
                .iter()
                .map(|(id, read)| (id.clone(), read()))
                .collect(),
        },
    };
    if !finished {
        for message in plans.iter().filter_map(|p| p.stopped.get()) {
            if !manifest.errors.contains(message) {
                manifest.errors.push(message.clone());
            }
        }
    }
    if finished && manifest.files.iter().any(|f| f.part.is_some()) {
        manifest.duration_seconds = manifest
            .files
            .iter()
            .filter_map(|f| Some(f.start_offset_seconds? + f.duration_seconds?))
            .reduce(f64::max);
    }
    manifest.warnings = match &take.manifest {
        Some(saved) => saved.warnings.clone(),
        None if finished => low_camera_rate_warnings(setup, &manifest, &take.captured),
        None => Vec::new(),
    };
    manifest
}

/// Minimum take length before warning about a low camera frame rate, so brief
/// starts or split boundaries do not trigger false positives.
const MIN_CAMERA_RATE_WARN_SECONDS: f64 = 2.0;

/// Ignore rational-rate rounding (e.g. 59.94 vs 60, 29.97 vs 30) and 1–2 frame
/// jitter; warn only when a camera delivers both > 10% and > 2 fps below the
/// recorded rate. Displays, windows and images only deliver on change and are
/// not checked here.
fn is_low_camera_rate(captured: u64, duration_seconds: f64, fps: u32) -> bool {
    if duration_seconds < MIN_CAMERA_RATE_WARN_SECONDS || fps == 0 {
        return false;
    }
    let rate = captured as f64 / duration_seconds;
    let nominal = f64::from(fps);
    rate < nominal * 0.9 && rate < nominal - 2.0
}

fn low_camera_rate_warnings(
    setup: &Setup,
    manifest: &SessionManifest,
    captured: &BTreeMap<String, u64>,
) -> Vec<String> {
    let mut warnings = Vec::new();
    let mut iso_cameras: BTreeMap<&str, (f64, u32)> = BTreeMap::new();
    for file in &manifest.files {
        if file.kind != "camera" {
            continue;
        }
        let Some(dur) = file.duration_seconds else {
            continue;
        };
        let entry = iso_cameras.entry(&file.source).or_insert((0.0, file.fps));
        entry.0 += dur;
        entry.1 = entry.1.max(file.fps);
    }
    for (source, (duration, fps)) in &iso_cameras {
        if let Some(&count) = captured.get(*source)
            && is_low_camera_rate(count, *duration, *fps)
        {
            let rate = count as f64 / *duration;
            warnings.push(format!(
                "{source}: captured {} frames in {duration:.1} s ({rate:.1} fps); file is {fps} fps (intermediate frames were repeated)",
                engine::thousands(count)
            ));
        }
    }
    if manifest.files.iter().any(|f| f.source == PROGRAM)
        && let Some(duration) = manifest.duration_seconds
    {
        for source in &setup.sources {
            if !matches!(source.kind, SourceKind::Camera(_))
                || iso_cameras.contains_key(source.id.as_str())
            {
                continue;
            }
            let shown = manifest.scenes.iter().any(|change| {
                setup
                    .scenes
                    .iter()
                    .find(|scene| scene.id == change.scene)
                    .is_some_and(|scene| {
                        scene
                            .video_sources(&setup.scenes)
                            .contains(&source.id.as_str())
                    })
            });
            if shown
                && let Some(&count) = captured.get(&source.id)
                && is_low_camera_rate(count, duration, setup.canvas.fps)
            {
                let rate = count as f64 / duration;
                warnings.push(format!(
                    "{}: captured {} frames in {duration:.1} s ({rate:.1} fps); canvas is {} fps (intermediate frames were repeated)",
                    source.id,
                    engine::thousands(count),
                    setup.canvas.fps
                ));
            }
        }
    }
    warnings
}

/// An audio source that stopped while recording (a microphone unplugged, a
/// picked input gone, an app's audio tap ended), and when the engine had it
/// back, if it opened it again.
#[derive(Debug, Clone)]
pub(crate) struct AudioStopped {
    pub source: String,
    /// The end of the last audio it delivered, on the session clock (where
    /// the files' tracks lose it).
    pub at: Time,
    pub reason: String,
    /// The start of the first audio it delivered once reopened.
    pub resumed: Option<Time>,
}

/// How an audio stop's reason starts in a take that began after it.
const STOPPED_BEFORE: &str = "it stopped before this take began: ";

/// The stops of `stops` that `plan`'s file (in `take`) carries: one per
/// track holding the stopped source's audio, its own or the program mix
/// it was mixed into, timed on the take's timeline. `mapped` takes a time
/// on the session clock to the saved recording clock (pauses cut out).
fn file_audio_stops(
    setup: &Setup,
    take: &Take,
    plan: &FilePlan,
    stops: &[AudioStopped],
    mapped: impl Fn(Time) -> Time,
) -> Vec<AudioStop> {
    let end = take.end.unwrap_or(Time::MAX);
    let mix = &setup.recording.program.audio;
    let seconds = |at: Time| {
        mapped(at)
            .saturating_since(mapped(take.epoch))
            .as_secs_f64()
    };
    let mut out = Vec::new();
    for stop in stops.iter().filter(|stop| stop.at < end) {
        for (track, id) in plan.audio.iter().enumerate() {
            let program = id == PROGRAM && mix.contains(&stop.source);
            if !program && *id != stop.source {
                continue;
            }
            // Only the program mix takes a reopened source back: the ISO
            // files' routes are fixed for the recording. Once an ISO track
            // has lost a source, later stops of its reopened capture cannot
            // affect that already-ended ISO track again.
            let resumed = stop.resumed.filter(|_| program);
            if !program
                && out.iter().any(|prior: &AudioStop| {
                    prior.track == track as u32
                        && prior.source == stop.source
                        && prior.resumed_seconds.is_none()
                })
            {
                continue;
            }
            if resumed.is_some_and(|at| at <= take.epoch) {
                continue;
            }
            let before = stop.at <= take.epoch;
            out.push(AudioStop {
                source: stop.source.clone(),
                track: track as u32,
                time_seconds: if before { 0.0 } else { seconds(stop.at) },
                resumed_seconds: resumed.filter(|at| *at < end).map(seconds),
                reason: if before {
                    format!("{STOPPED_BEFORE}{}", stop.reason)
                } else {
                    stop.reason.clone()
                },
            });
        }
    }
    out
}

/// A take's errors for the audio sources that stopped in it (or before it
/// and stayed stopped), naming the files that lost their audio.
fn audio_stop_errors(
    setup: &Setup,
    take: &Take,
    stops: &[AudioStopped],
    control: Option<&SessionControl>,
) -> Vec<String> {
    let mapped = |at| control.map_or(at, |c| c.recording_time(at));
    // One line per stop, with every file it is missing from.
    let mut lines: Vec<(AudioStop, Vec<String>)> = Vec::new();
    for plan in &take.plans {
        let name = plan
            .spec
            .path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        for stop in file_audio_stops(setup, take, plan, stops, mapped) {
            let same = |(line, _): &&mut (AudioStop, Vec<String>)| {
                (&line.source, line.time_seconds, line.resumed_seconds)
                    == (&stop.source, stop.time_seconds, stop.resumed_seconds)
            };
            match lines.iter_mut().find(same) {
                Some((_, files)) => {
                    if !files.contains(&name) {
                        files.push(name.clone());
                    }
                }
                None => lines.push((stop, vec![name.clone()])),
            }
        }
    }
    lines
        .into_iter()
        .map(|(stop, files)| {
            let AudioStop {
                source,
                time_seconds: time,
                resumed_seconds: resumed,
                reason,
                ..
            } = stop;
            let until = match resumed {
                Some(r) => format!(" until {r:.3} s"),
                None => String::new(),
            };
            let files_are = format!(
                "{} {}",
                files.join(", "),
                if files.len() == 1 { "is" } else { "are" }
            );
            match reason.strip_prefix(STOPPED_BEFORE) {
                Some(reason) => format!(
                    "{source}: its audio stopped before this take began, so {files_are} \
                     missing it from the start{until}: {reason}"
                ),
                None => format!(
                    "{source}: its audio stopped at {time:.3} s, so {files_are} missing it \
                     from there{until}: {reason}"
                ),
            }
        })
        .collect()
}

/// Write the manifest so that a reader (or a crash) never sees half of it.
/// The `.partial` is made new (`O_EXCL | O_NOFOLLOW`), never written
/// through whatever was at its name (a link a plugin put there, say).
#[cfg(not(windows))]
fn write_manifest(path: &Path, manifest: &SessionManifest) -> Result<()> {
    write_manifest_with(path, manifest, false)
}

/// Write the manifest and flush it (and its folder entry) through to the
/// disk: for the checkpoint a pause reply vouches for.
#[cfg(not(windows))]
fn write_manifest_durable(path: &Path, manifest: &SessionManifest) -> Result<()> {
    write_manifest_with(path, manifest, true)
}

#[cfg(not(windows))]
const MAX_MANIFEST_BYTES: usize = 4 << 20;

#[cfg(not(windows))]
fn manifest_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

#[cfg(unix)]
fn unsupported_errno(err: &std::io::Error) -> bool {
    err.raw_os_error()
        .is_some_and(|code| [libc::ENOTSUP, libc::EOPNOTSUPP].contains(&code))
}

#[cfg(unix)]
fn sync_dir(dir: &std::fs::File) -> std::io::Result<()> {
    match dir.sync_all() {
        Ok(()) => Ok(()),
        // exFAT and some SMB mounts reject fsync on directory descriptors.
        Err(err) if unsupported_errno(&err) || err.raw_os_error() == Some(libc::EINVAL) => Ok(()),
        Err(err) => Err(err),
    }
}

#[cfg(unix)]
fn open_directory(folder: &Path) -> std::io::Result<std::fs::File> {
    open_directory_with(folder, false)
}

#[cfg(unix)]
fn open_directory_with(folder: &Path, nofollow: bool) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let flags = libc::O_DIRECTORY | libc::O_CLOEXEC | if nofollow { libc::O_NOFOLLOW } else { 0 };
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(flags)
        .open(folder)
}

/// The path the OS currently associates with an open directory descriptor.
#[cfg(target_vendor = "apple")]
fn open_dir_path(dir: &std::fs::File) -> Option<PathBuf> {
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStringExt;
    let mut path = vec![0u8; libc::PATH_MAX as usize];
    // SAFETY: `dir` is open and `F_GETPATH` writes a NUL-terminated path of at
    // most `PATH_MAX` bytes into `path`.
    if unsafe { libc::fcntl(dir.as_raw_fd(), libc::F_GETPATH, path.as_mut_ptr()) } != 0 {
        return None;
    }
    path.truncate(path.iter().position(|b| *b == 0)?);
    Some(std::ffi::OsString::from_vec(path).into())
}

#[cfg(all(unix, not(target_vendor = "apple")))]
fn open_dir_path(dir: &std::fs::File) -> Option<PathBuf> {
    use std::os::fd::AsRawFd;
    // On Linux an unlinked directory's link ends in " (deleted)".
    std::fs::read_link(format!("/proc/self/fd/{}", dir.as_raw_fd())).ok()
}

#[cfg(unix)]
fn hard_links_possible_fd(file: &std::fs::File) -> bool {
    use std::os::fd::AsRawFd;
    // SAFETY: `file` remains open for the duration of the call.
    !matches!(
        unsafe { libc::fpathconf(file.as_raw_fd(), libc::_PC_LINK_MAX) },
        0 | 1
    )
}

#[cfg(unix)]
fn write_manifest_in_dir(
    dir: &std::fs::File,
    name: &std::ffi::OsStr,
    display: &Path,
    manifest: &SessionManifest,
    durable: bool,
) -> Result<()> {
    use std::ffi::CString;
    use std::io::Write;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;

    let mut bytes = serde_json::to_vec_pretty(manifest)?;
    bytes.push(b'\n');
    if bytes.len() > MAX_MANIFEST_BYTES {
        bail!("manifest {} exceeds 4 MiB", display.display());
    }
    let target = CString::new(name.as_bytes())
        .map_err(|_| anyhow::anyhow!("manifest name contains NUL: {}", display.display()))?;
    let temp = crate::space::owned_temp_name(Path::new(""), ".isocast-manifest");
    let mut temp_name = temp
        .file_name()
        .context("temporary manifest name")?
        .as_bytes()
        .to_vec();
    temp_name.extend_from_slice(b".partial");
    let partial = CString::new(temp_name).expect("ASCII temporary name");
    let dir_fd = dir.as_raw_fd();
    let write = || -> std::io::Result<()> {
        let flags = libc::O_WRONLY
            | libc::O_CREAT
            | libc::O_EXCL
            | libc::O_NOFOLLOW
            | libc::O_NONBLOCK
            | libc::O_CLOEXEC;
        // SAFETY: `dir` is open and `partial` is a NUL-terminated single component.
        let fd = unsafe { libc::openat(dir_fd, partial.as_ptr(), flags, 0o666) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: `openat` returned a fresh descriptor owned solely by `file`.
        let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
        let finished = (|| -> std::io::Result<()> {
            file.write_all(&bytes)?;
            if durable {
                file.sync_all()?;
            }
            drop(file);
            // SAFETY: `dir` is open; `partial` and `target` are NUL-terminated leaf names.
            if unsafe { libc::renameat(dir_fd, partial.as_ptr(), dir_fd, target.as_ptr()) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        })();
        if finished.is_err() {
            // SAFETY: `dir` is open and `partial` is the file created above.
            unsafe {
                libc::unlinkat(dir_fd, partial.as_ptr(), 0);
            }
            return finished;
        }
        if durable {
            sync_dir(dir)?;
        }
        Ok(())
    };
    write().with_context(|| format!("could not write {}", display.display()))
}

#[cfg(not(windows))]
fn write_manifest_with(path: &Path, manifest: &SessionManifest, durable: bool) -> Result<()> {
    #[cfg(unix)]
    {
        let name = path.file_name().context("manifest has no file name")?;
        let dir = open_directory(manifest_parent(path))
            .with_context(|| format!("could not write {}", path.display()))?;
        write_manifest_in_dir(&dir, name, path, manifest, durable)
    }
    #[cfg(not(unix))]
    {
        use std::io::Write;
        let mut bytes = serde_json::to_vec_pretty(manifest)?;
        bytes.push(b'\n');
        if bytes.len() > MAX_MANIFEST_BYTES {
            bail!("manifest {} exceeds 4 MiB", path.display());
        }
        let parent = manifest_parent(path);
        let partial =
            crate::space::owned_temp_name(parent, ".isocast-manifest").with_extension("partial");
        let write = || -> std::io::Result<()> {
            let mut file = std::fs::File::create_new(&partial)?;
            let finished = (|| -> std::io::Result<()> {
                file.write_all(&bytes)?;
                if durable {
                    file.sync_all()?;
                }
                drop(file);
                std::fs::rename(&partial, path)
            })();
            if finished.is_err() {
                let _ = std::fs::remove_file(&partial);
                return finished;
            }
            if durable {
                std::fs::File::open(parent)?.sync_all()?;
            }
            Ok(())
        };
        write().with_context(|| format!("could not write {}", path.display()))
    }
}

/// The file recordings in a folder lock (shared) while they write there, so
/// a manifest a killed or crashed recording left saying "recording" can be
/// told from one still being written.
#[cfg(not(windows))]
const FOLDER_LOCK: &str = ".isocast.lock";

/// What an interrupted session's manifest says about it.
#[cfg(not(any(windows, target_os = "linux")))]
const INTERRUPTED: &str = "the recording ended without finishing: the process recording it \
                           (isocastd or `isocast record`) was stopped or crashed; only completed \
                           fragments may be playable, and a file with no completed fragment may \
                           not open. Recoverable durations and frame counts are unknown; inspect \
                           every file's video and audio tracks";
/// The same, for files a crash-safe writer left and recovery finished.
#[cfg(not(any(windows, target_os = "linux")))]
const INTERRUPTED_RECOVERED: &str = "the recording ended without finishing: the process recording it (isocastd or `isocast \
     record`) was stopped or crashed. Its files were finished from the fragments that had \
     reached the disk; the durations here are what was recovered, and frame counts are \
     included where recovered";

/// A recording's pinned folder descriptor and shared lock, released when dropped.
#[cfg(not(windows))]
pub(crate) struct FolderLock {
    #[cfg(unix)]
    dir: std::fs::File,
    _file: Option<std::fs::File>,
}

#[cfg(not(windows))]
impl FolderLock {
    /// Pin `folder` and hold its lock alongside other recordings there.
    /// Lockless filesystems (`ENOTSUP`/`EOPNOTSUPP`, such as some network
    /// shares) still keep the pinned directory; returns `None` if the
    /// folder cannot be opened or its lock stays held exclusively.
    pub(crate) fn hold(folder: &Path) -> Option<Self> {
        Self::hold_with(folder, false)
    }

    /// Re-pin and re-lock a recreated `folder` after the previous directory
    /// was unlinked, refusing a symlink planted at the final path component.
    pub(crate) fn reopen(folder: &Path) -> Option<Self> {
        Self::hold_with(folder, true)
    }

    fn hold_with(folder: &Path, nofollow: bool) -> Option<Self> {
        #[cfg(unix)]
        {
            let dir = open_directory_with(folder, nofollow).ok()?;
            let file = open_lock_in(&dir, true).ok()?;
            let deadline = std::time::Instant::now() + Duration::from_millis(500);
            let locked = loop {
                match file.try_lock_shared() {
                    Ok(()) => break Some(file),
                    Err(std::fs::TryLockError::WouldBlock)
                        if std::time::Instant::now() < deadline =>
                    {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(std::fs::TryLockError::Error(err)) if unsupported_errno(&err) => {
                        break None;
                    }
                    Err(_) => return None,
                }
            };
            Some(Self { dir, _file: locked })
        }
        #[cfg(not(unix))]
        {
            let _ = nofollow;
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(folder.join(FOLDER_LOCK))
                .ok()?;
            file.try_lock_shared().ok()?;
            Some(Self { _file: Some(file) })
        }
    }

    /// Whether the pinned directory was removed (for example while recording,
    /// before a writer recreated the folder at its original path).
    pub(crate) fn is_unlinked(&self) -> bool {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let Ok(open) = self.dir.metadata() else {
                return false;
            };
            if open.nlink() == 0 {
                return true;
            }
            // macOS APFS reports `st_nlink == 2` (synthesized `2 + children`)
            // even after `rmdir`, while `openat(..., O_CREAT)` fails with
            // `ENOENT`. Check whether the OS's current path for this fd still
            // points to the same `(dev, ino)`: a renamed directory does, a
            // deleted (or deleted-and-recreated) one does not.
            let Some(current) = open_dir_path(&self.dir) else {
                return false;
            };
            match current.symlink_metadata() {
                Ok(there) => (there.dev(), there.ino()) != (open.dev(), open.ino()),
                Err(err) => matches!(
                    err.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ),
            }
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    /// Write `manifest` inside the pinned directory so a renamed folder still
    /// receives its checkpoints and final manifest; falls back to `path`
    /// (without following a symlink leaf) only if the pinned directory was
    /// unlinked.
    pub(crate) fn write(
        &self,
        path: &Path,
        manifest: &SessionManifest,
        durable: bool,
    ) -> Result<()> {
        #[cfg(unix)]
        {
            let name = path.file_name().context("manifest has no file name")?;
            if !self.is_unlinked() {
                match write_manifest_in_dir(&self.dir, name, path, manifest, durable) {
                    // Creating a single-component leaf with `openat(..., O_CREAT)`
                    // returns `ENOENT` only when `dir` itself was unlinked.
                    Err(err) if is_not_found(&err) || self.is_unlinked() => {}
                    result => return result,
                }
            }
            let dir = open_directory_with(manifest_parent(path), true)
                .with_context(|| format!("could not write {}", path.display()))?;
            write_manifest_in_dir(&dir, name, path, manifest, durable)
        }
        #[cfg(not(unix))]
        {
            write_manifest_with(path, manifest, durable)
        }
    }
}

#[cfg(windows)]
pub(crate) struct FolderLock {
    directory: isocast_mux::file::Directory,
}

#[cfg(windows)]
impl FolderLock {
    pub(crate) fn hold(folder: &Path) -> Result<Self> {
        Ok(Self {
            directory: isocast_mux::file::Directory::for_recording(folder).with_context(|| {
                format!(
                    "could not acquire recording ownership of {}",
                    folder.display()
                )
            })?,
        })
    }

    pub(crate) fn write(
        &self,
        path: &Path,
        manifest: &SessionManifest,
        durable: bool,
    ) -> Result<()> {
        isocast_mux::recovery::write_manifest_in(
            &self.directory,
            path.file_name().context("manifest has no file name")?,
            manifest,
            durable,
        )
    }

    /// Already on the recording's background finalizer, after its writers have
    /// joined. Retain this pinned folder lease and the exact final counts until
    /// publication succeeds. Shutdown/the deadline leaves a durable sidecar
    /// when possible; if that is blocked too, try the primary before returning.
    pub(crate) fn finish(
        &self,
        path: &Path,
        manifest: &SessionManifest,
        control: &SessionControl,
    ) -> Result<()> {
        self.finish_until(
            path,
            manifest,
            control,
            std::time::Instant::now() + Duration::from_secs(300),
        )
    }

    pub(crate) fn save_final(&self, path: &Path, manifest: &SessionManifest) -> Result<()> {
        isocast_mux::recovery::save_final_in(
            &self.directory,
            path.file_name().context("manifest has no file name")?,
            manifest,
        )
    }

    fn finish_until(
        &self,
        path: &Path,
        manifest: &SessionManifest,
        control: &SessionControl,
        deadline: std::time::Instant,
    ) -> Result<()> {
        let mut final_saved = false;
        let mut delay = Duration::from_millis(500);
        loop {
            let result = (|| {
                if !final_saved {
                    self.save_final(path, manifest)?;
                    final_saved = true;
                }
                self.write(path, manifest, true)
            })();
            match result {
                Ok(()) => {
                    control.metadata_result(path, None);
                    return Ok(());
                }
                Err(error) if isocast_mux::file::metadata_blocked(&error) => {
                    control.metadata_result(path, Some(&error));
                    if control.metadata_shutdown.load(Ordering::SeqCst)
                        || std::time::Instant::now() >= deadline
                    {
                        control.metadata_result(path, None);
                        if !final_saved {
                            // A held sidecar must not prevent a last attempt at
                            // the primary when shutdown/deadline stops retries.
                            return self.write(path, manifest, true).with_context(|| format!(
                                "could not save final metadata sidecar for {}: {error:#}; primary publication also failed",
                                path.display()
                            ));
                        }
                        return Err(error).with_context(|| format!(
                            "final metadata saved durably in {}.final; publication stopped at shutdown or the five-minute retry limit; recovery adopts it if the primary is still recording",
                            path.display()
                        ));
                    }
                    thread::sleep(
                        delay.min(deadline.saturating_duration_since(std::time::Instant::now())),
                    );
                    delay = (delay * 2).min(Duration::from_secs(5));
                }
                Err(error) => {
                    control.metadata_result(path, None);
                    return Err(error);
                }
            }
        }
    }
}

#[cfg(unix)]
fn open_lock_in(dir: &std::fs::File, create: bool) -> std::io::Result<std::fs::File> {
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::fs::MetadataExt;

    let name = CString::new(FOLDER_LOCK).expect("no NUL in lock name");
    let access = if create {
        libc::O_RDWR | libc::O_CREAT
    } else {
        libc::O_RDONLY
    };
    let flags = access | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC;
    // SAFETY: `dir` is open and `name` is a NUL-terminated single component.
    let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags, 0o600) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `openat` returned a fresh descriptor owned solely by `file`.
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    let meta = file.metadata()?;
    if !meta.is_file() || (meta.nlink() != 1 && hard_links_possible_fd(&file)) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "folder lock must be a regular file with one link",
        ));
    }
    Ok(file)
}

#[cfg(not(any(windows, target_os = "linux")))]
fn read_manifest_in_dir(dir: &std::fs::File, name: &std::ffi::OsStr) -> Result<SessionManifest> {
    use std::ffi::CString;
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;

    let leaf = CString::new(name.as_bytes()).context("manifest name contains NUL")?;
    let flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC;
    // SAFETY: `dir` is open and `leaf` is a NUL-terminated single component.
    let fd = unsafe { libc::openat(dir.as_raw_fd(), leaf.as_ptr(), flags) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: `openat` returned a fresh descriptor owned solely by `file`.
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    let meta = file.metadata()?;
    if !meta.is_file() {
        bail!("manifest is not a regular file");
    }
    if meta.len() > MAX_MANIFEST_BYTES as u64 {
        bail!("manifest exceeds 4 MiB");
    }
    let mut bytes = Vec::new();
    file.take(MAX_MANIFEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_MANIFEST_BYTES {
        bail!("manifest exceeds 4 MiB");
    }
    Ok(serde_json::from_slice(&bytes)?)
}

/// Session manifests in `folder` that still say "recording" although
/// nothing records there: their recording was killed or crashed. Empty
/// while a recording writes in the folder (it holds the lock), or if the
/// folder can't be read or locked. With `mark`, each is rewritten as interrupted,
/// saying so.
#[cfg(any(windows, target_os = "linux"))]
pub fn interrupted_sessions(folder: &Path, mark: bool) -> Vec<PathBuf> {
    match isocast_mux::recovery::interrupted_sessions(folder, mark) {
        Ok(found) => found,
        Err(error) => {
            if !error.chain().any(|e| {
                e.downcast_ref::<std::io::Error>().is_some_and(|io| {
                    matches!(
                        io.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::NotFound
                    )
                })
            }) {
                isocast_diagnostics::diagnostic!("warn"; "interrupted session scan: {}: {error:#}", folder.display());
            }
            Vec::new()
        }
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
pub fn interrupted_sessions(folder: &Path, mark: bool) -> Vec<PathBuf> {
    let Ok(dir) = open_directory(folder) else {
        return Vec::new();
    };
    // Exclusive while scanning, so no recording starts writing meanwhile.
    // Read-only scans (`!mark`) must not create `.isocast.lock`.
    let _lock = match open_lock_in(&dir, mark) {
        Ok(lock) => match lock.try_lock() {
            Ok(()) => Some(lock),
            Err(std::fs::TryLockError::WouldBlock) => return Vec::new(),
            Err(std::fs::TryLockError::Error(err)) if unsupported_errno(&err) => None,
            Err(std::fs::TryLockError::Error(err)) => {
                isocast_diagnostics::diagnostic!("warn"; "interrupted session scan: {}: {err}", folder.display());
                return Vec::new();
            }
        },
        Err(err) if !mark && err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            isocast_diagnostics::diagnostic!("warn"; "interrupted session scan: {}: {err}", folder.display());
            return Vec::new();
        }
    };
    let Ok(entries) = std::fs::read_dir(folder) else {
        return Vec::new();
    };
    let mut found: Vec<PathBuf> = entries
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".session.json") && !name.starts_with('.'))
        })
        .filter_map(|path| {
            let name = path.file_name()?;
            let mut manifest = read_manifest_in_dir(&dir, name).ok()?;
            if manifest.status != SessionStatus::Recording {
                return None;
            }
            if mark {
                manifest.status = SessionStatus::Interrupted;
                manifest.errors.push(INTERRUPTED.to_string());
                annotate_interrupted_pauses(&mut manifest);
                if let Err(err) = write_manifest_in_dir(&dir, name, &path, &manifest, true) {
                    isocast_diagnostics::diagnostic!("warn"; "could not mark interrupted recording {}: {err:#}", path.display());
                }
            }
            Some(path)
        })
        .collect();
    found.sort();
    found
}

/// What to tell the user about `interrupted` sessions (see
/// [`interrupted_sessions`]), marked or not.
#[cfg(any(windows, target_os = "linux"))]
pub fn interrupted_note(interrupted: &[PathBuf], marked: bool) -> Option<String> {
    if interrupted.is_empty() {
        return None;
    }
    Some(format!(
        "earlier recordings {}: {}; inspect each manifest for verified media, unknown counts and any persistence errors",
        if marked {
            "were inspected for recovery"
        } else {
            "may have been interrupted"
        },
        interrupted
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(", "),
    ))
}

#[cfg(not(any(windows, target_os = "linux")))]
pub fn interrupted_note(interrupted: &[PathBuf], marked: bool) -> Option<String> {
    let list = interrupted
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let (what, its, manifest, says, it) = match interrupted.len() {
        0 => return None,
        1 => (
            "an earlier recording was".to_string(),
            "its",
            "manifest",
            "says",
            "it",
        ),
        n => (
            format!("{n} earlier recordings were"),
            "their",
            "manifests",
            "say",
            "them",
        ),
    };
    let what = format!(
        "{what} interrupted (killed or crashed): {list}; recoverable duration is unknown. \
         Only completed fragments may play; files with no completed fragment may not open. \
         Inspect each file's audio/video tracks; pause/resume replies do not confirm durability"
    );
    Some(match marked {
        true => format!("{what}, and {its} {manifest} now {says} so (status \"interrupted\")"),
        false => format!(
            "{what}, but {its} {manifest} still {says} \"recording\" until the next recording \
             in this folder marks {it} as failed"
        ),
    })
}

/// Both launch-time and recording-start recovery use the pause policy. An
/// open pause stays open: the crash time cannot be reconstructed from its cut.
#[cfg(not(any(windows, target_os = "linux")))]
fn annotate_interrupted_pauses(manifest: &mut SessionManifest) {
    if manifest.pauses.is_empty() {
        return;
    }
    if let Some(open) = manifest.pauses.last().filter(|p| p.end_seconds.is_none()) {
        manifest
            .errors
            .push(match open.recoverable_seconds_at_pause {
                Some(seconds) => format!(
                    "this take was interrupted while paused; every file was on disk up to \
                 {seconds:.3} s of its timeline when the pause was answered"
                ),
                None => {
                    "this take was interrupted while paused; recoverable duration unknown".into()
                }
            });
    }
    // Crash-safe files' pause replies do state committed media.
    if manifest
        .pauses
        .iter()
        .all(|p| p.recoverable_seconds_at_pause.is_some())
    {
        return;
    }
    manifest.errors.push(
        "this take contains pauses: pause/resume replies checkpoint the cut \
         clock and manifest, not committed media. Pre-pause samples may still \
         be queued or in an unfinished fragment, including after resume; \
         recovered and lost durations cannot be inferred from the pause times"
            .into(),
    );
}

#[cfg(any(windows, target_os = "linux"))]
pub use isocast_mux::recovery::recover_directory;

/// Repair orphaned manifests only under the recording folder's exclusive
/// lock. Probe durable media for duration; never infer frame/drop counts.
#[cfg(any(windows, target_os = "linux"))]
pub fn recover_interrupted<P: Platform>(
    _platform: &P,
    folder: &Path,
) -> Vec<isocast_protocol::manifest::InterruptedRecording> {
    match isocast_mux::recovery::recover_directory(folder) {
        Ok(recovery) => {
            for warning in recovery.warnings {
                isocast_diagnostics::diagnostic!("warn"; "recording recovery: {}: {warning}", folder.display());
            }
            recovery.sessions
        }
        Err(error) => {
            // A live recording owns a shared lease; leave it alone. All other
            // failures remain visible, rather than pretending repair succeeded.
            if !error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
            {
                isocast_diagnostics::diagnostic!("warn"; "recording recovery: {}: {error:#}", folder.display());
            }
            Vec::new()
        }
    }
}

#[cfg(unix)]
fn is_not_found(err: &anyhow::Error) -> bool {
    err.chain().any(|e| {
        e.downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
    })
}

#[cfg(not(any(windows, target_os = "linux")))]
fn manifest_sort_key(path: &Path) -> (String, u64) {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy())
        .unwrap_or_default();
    let stem = name.strip_suffix(".session.json").unwrap_or(&name);
    if let Some((base, suffix)) = stem.rsplit_once(' ')
        && let Ok(number) = suffix.parse::<u64>()
    {
        return (base.to_string(), number);
    }
    (stem.to_string(), 1)
}

#[cfg(not(any(windows, target_os = "linux")))]
pub fn recover_interrupted<P: Platform>(
    platform: &P,
    folder: &Path,
) -> Vec<isocast_protocol::manifest::InterruptedRecording> {
    let Ok(dir) = open_directory(folder) else {
        return Vec::new();
    };
    let _lock = match open_lock_in(&dir, true) {
        Ok(lock) => match lock.try_lock() {
            Ok(()) => Some(lock),
            Err(std::fs::TryLockError::WouldBlock) => return Vec::new(),
            Err(std::fs::TryLockError::Error(err)) => {
                isocast_diagnostics::diagnostic!("warn"; "recording recovery: {}: {err}", folder.display());
                return Vec::new();
            }
        },
        Err(err) => {
            isocast_diagnostics::diagnostic!("warn"; "recording recovery: {}: {err}", folder.display());
            return Vec::new();
        }
    };
    let mut recovered = Vec::new();
    let mut paths = std::fs::read_dir(folder)
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name().is_some_and(|n| {
                n.to_string_lossy().ends_with(".session.json")
                    && !n.to_string_lossy().starts_with('.')
            })
        })
        .collect::<Vec<_>>();
    paths.sort_by_key(|p| manifest_sort_key(p));
    // Always inspect every `Recording` manifest even when more than 100
    // manifests sit in one folder; cap only re-checks of older ended ones.
    let mut ended_checked = 0usize;
    for path in paths.into_iter().rev() {
        let Some(manifest_name) = path.file_name() else {
            continue;
        };
        let Ok(mut manifest) = read_manifest_in_dir(&dir, manifest_name) else {
            continue;
        };
        // A manifest still saying "recording" is a crash; one saying
        // "failed" or "interrupted" may still hold a file a crash-safe
        // writer could not finish (a write error, or a repair that failed
        // last time): every such file is finished from its fragments now.
        // Files that are movies already are left alone.
        let newly_detected = manifest.status == SessionStatus::Recording;
        if !newly_detected {
            if !matches!(
                manifest.status,
                SessionStatus::Interrupted | SessionStatus::Failed
            ) || ended_checked >= 100
            {
                continue;
            }
            ended_checked += 1;
        }
        let mut changed = newly_detected;
        let mut repaired = false;
        let mut all_repaired = !manifest.files.is_empty();
        let mut probed_changed = false;
        if newly_detected {
            manifest.status = SessionStatus::Interrupted;
            manifest.errors.push(INTERRUPTED.into());
            annotate_interrupted_pauses(&mut manifest);
        }
        for file in &mut manifest.files {
            // A file name in this folder, nothing else: recovery repairs
            // only regular files here (the platform refuses links), under
            // this folder's lock, which is held for the whole pass.
            let relative = Path::new(&file.path);
            let mut components = relative.components();
            let Some(std::path::Component::Normal(name)) = components.next() else {
                all_repaired = false;
                continue;
            };
            if components.next().is_some() {
                all_repaired = false;
                continue;
            }
            let missing_duration =
                manifest.status == SessionStatus::Interrupted && file.duration_seconds.is_none();
            let full = folder.join(name);
            let recovered = platform.recover_file(folder, name);
            let probe = match recovered {
                Ok(Some(recovered)) => {
                    repaired = true;
                    // The movie's own contents replace counters that only
                    // described what the writer had accepted.
                    if let Some(frames) = recovered.frames {
                        file.frames = Some(frames);
                        file.repeated_frames = None;
                        file.dropped_frames = None;
                    }
                    manifest.errors.push(match recovered.frames {
                        Some(_) => format!(
                            "{}: finished at launch from the {} crash-safe fragments that \
                             reached the disk before the interruption: {}",
                            file.path, recovered.fragments, recovered.summary
                        ),
                        None => format!(
                            "{}: its final header was completed at launch (the recording was \
                             interrupted while finishing it)",
                            file.path
                        ),
                    });
                    true
                }
                Ok(None) => {
                    all_repaired = false;
                    newly_detected || missing_duration
                }
                Err(err) => {
                    all_repaired = false;
                    if !newly_detected && is_not_found(&err) {
                        false
                    } else {
                        let note = format!(
                            "{}: could not be finished from its fragments: {err:#}",
                            file.path
                        );
                        if !manifest.errors.contains(&note) {
                            manifest.errors.push(note);
                            changed = true;
                        }
                        newly_detected || missing_duration
                    }
                }
            };
            if probe {
                match recorded_duration(platform, &full) {
                    Ok(duration) => {
                        let seconds = duration.as_secs_f64();
                        if file.duration_seconds != Some(seconds) {
                            file.duration_seconds = Some(seconds);
                            probed_changed = true;
                        }
                    }
                    Err(err) if !newly_detected && is_not_found(&err) => {}
                    Err(err) => {
                        let note =
                            format!("{}: durable media could not be probed: {err:#}", file.path);
                        if !manifest.errors.contains(&note) {
                            manifest.errors.push(note);
                            changed = true;
                        }
                    }
                }
            }
        }
        if repaired
            && all_repaired
            && let Some(note) = manifest.errors.iter_mut().find(|e| *e == INTERRUPTED)
        {
            *note = INTERRUPTED_RECOVERED.into();
        }
        if newly_detected || repaired || probed_changed {
            manifest.duration_seconds = manifest
                .files
                .iter()
                .filter_map(|f| {
                    f.duration_seconds
                        .map(|d| d + f.start_offset_seconds.unwrap_or(0.0))
                })
                .reduce(f64::max);
        }
        if (changed || repaired || probed_changed)
            && let Err(err) = write_manifest_in_dir(&dir, manifest_name, &path, &manifest, true)
        {
            manifest
                .errors
                .push(format!("could not persist interrupted marker: {err:#}"));
        }
        if manifest.status == SessionStatus::Interrupted || repaired {
            recovered.push(isocast_protocol::manifest::InterruptedRecording {
                newly_detected: newly_detected || repaired,
                manifest: path,
                recording: manifest,
            });
        }
    }
    recovered
}

/// A controlled emergency stop finished the media normally, but the take
/// was interrupted by a critical-state failure, not ended by the operator.
#[cfg(any(windows, target_os = "linux"))]
pub fn mark_interrupted(report: &Report, why: &str) {
    for path in &report.takes {
        if let Err(error) = isocast_mux::recovery::mark_interrupted(path, why) {
            isocast_diagnostics::diagnostic!("warn"; "could not mark emergency recording {}: {error:#}", path.display());
        }
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
pub fn mark_interrupted(report: &Report, why: &str) {
    for path in &report.takes {
        let result = (|| -> Result<()> {
            let name = path.file_name().context("manifest has no file name")?;
            let dir = open_directory(manifest_parent(path))?;
            let lock = open_lock_in(&dir, true)?;
            // Non-blocking: emergency shutdown must never hang on a busy lock.
            let _lock = match lock.try_lock() {
                Ok(()) => Some(lock),
                Err(std::fs::TryLockError::Error(err)) if unsupported_errno(&err) => None,
                Err(std::fs::TryLockError::WouldBlock) => {
                    bail!("recording folder is locked by another writer");
                }
                Err(std::fs::TryLockError::Error(err)) => return Err(err.into()),
            };
            let mut manifest = read_manifest_in_dir(&dir, name)?;
            manifest.status = SessionStatus::Interrupted;
            manifest.errors.push(why.into());
            write_manifest_in_dir(&dir, name, path, &manifest, true)
        })();
        if let Err(error) = result {
            isocast_diagnostics::diagnostic!("warn"; "could not mark emergency recording {}: {error:#}", path.display());
        }
    }
}

/// Fill in a file name template: {SOURCE}, {source}, {date}, {time}.
fn file_name(template: &str, source: &str, now: &DateTime<Local>) -> String {
    template
        .replace("{SOURCE}", &source.to_uppercase())
        .replace("{source}", source)
        .replace("{date}", &now.format("%Y-%m-%d").to_string())
        .replace("{time}", &now.format("%H-%M-%S").to_string())
}

fn validate_leaf(name: &str) -> Result<()> {
    if name.is_empty()
        || name.contains(['/', '\\', ':', '\0'])
        || name.chars().any(|c| (c as u32) < 32)
    {
        bail!(
            "recording filename {name:?} must be a single file name without '/', '\\', ':' or \
             control characters"
        );
    }
    let mut components = Path::new(name).components();
    if !matches!(components.next(), Some(std::path::Component::Normal(_)))
        || components.next().is_some()
    {
        bail!("recording filename {name:?} must be a single file name inside the recording folder");
    }
    Ok(())
}

/// Paths for every file of a session and its manifest, validated as single
/// leaf names, deduplicated ignoring case, and numbered so none overwrites
/// an existing entry. Only `NotFound` counts as free.
fn unique_paths(
    folder: &Path,
    names: &[(String, &str)],
    manifest_stem: &str,
) -> Result<(Vec<PathBuf>, PathBuf)> {
    let mut seen = BTreeSet::new();
    let mut deduped: Vec<(String, &str)> = Vec::with_capacity(names.len());
    for (stem, extension) in names {
        let mut candidate = stem.clone();
        let mut copy = 2u32;
        loop {
            let leaf = format!("{candidate}.{extension}");
            validate_leaf(&leaf)?;
            if seen.insert(leaf.to_lowercase()) {
                deduped.push((candidate, *extension));
                break;
            }
            candidate = format!("{stem} ({copy})");
            copy += 1;
        }
    }
    validate_leaf(&format!("{manifest_stem}.session.json"))?;
    for n in 1u32..=100_000 {
        let suffix = if n == 1 {
            String::new()
        } else {
            format!(" {n}")
        };
        let mut files = Vec::with_capacity(deduped.len());
        for (stem, extension) in &deduped {
            let leaf = format!("{stem}{suffix}.{extension}");
            validate_leaf(&leaf)?;
            files.push(folder.join(leaf));
        }
        let manifest_leaf = format!("{manifest_stem}{suffix}.session.json");
        validate_leaf(&manifest_leaf)?;
        let manifest = folder.join(manifest_leaf);
        // Any entry at a name takes it, a dangling link included (a link
        // followed would write the file wherever it points).
        let mut free = true;
        for path in std::iter::once(&manifest).chain(&files) {
            match path.symlink_metadata() {
                Ok(_) => {
                    free = false;
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(err).with_context(|| format!("could not check {}", path.display()));
                }
            }
        }
        if free {
            return Ok((files, manifest));
        }
    }
    bail!(
        "could not find a free recording file name in {}",
        folder.display()
    )
}

pub fn expand_home(folder: &str) -> PathBuf {
    #[cfg(windows)]
    let home =
        Some(isocast_protocol::api::home_folder()).filter(|home| !home.as_os_str().is_empty());
    #[cfg(not(windows))]
    let home = std::env::var_os("HOME").map(PathBuf::from);
    match (folder.strip_prefix('~'), home) {
        (Some(rest), Some(home))
            if rest.is_empty()
                || rest.starts_with('/')
                || (cfg!(windows) && rest.starts_with('\\')) =>
        {
            let rest = rest.trim_start_matches(|c| c == '/' || (cfg!(windows) && c == '\\'));
            if cfg!(windows) {
                // `~/Videos/Isocast` is the Videos known folder on Windows,
                // wherever it was moved (another drive, OneDrive).
                isocast_protocol::api::home_join(rest)
            } else {
                home.join(rest)
            }
        }
        _ => PathBuf::from(folder),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::Timeline;
    use std::time::Instant;

    #[cfg(any(windows, target_os = "linux"))]
    #[test]
    fn recorded_duration_counts_committed_media_before_and_after_finish() {
        use isocast_mux::mp4::{FragmentTrack, Track, TrackKind, Writer, aac_sample_entry};
        use std::time::SystemTime;
        let root =
            std::env::temp_dir().join(format!("isocast-mux-duration-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("take.mov");
        let mut writer = Writer::create(&path, Container::Mov, SystemTime::now()).unwrap();
        assert!(mux_recorded_duration(&path).is_err()); // reservation, not a zero-length take
        writer
            .set_tracks(vec![Track {
                kind: TrackKind::Audio {
                    channels: 2,
                    sample_rate: SAMPLE_RATE,
                },
                timescale: SAMPLE_RATE,
                skip: 0,
                fragment_shift: 0,
                sample_entry: aac_sample_entry(Container::Mov, 2, SAMPLE_RATE).unwrap(),
            }])
            .unwrap();
        writer
            .write_fragment(&[FragmentTrack {
                samples: &[(1, 0, 24_000, true)],
                data: &[0],
            }])
            .unwrap();
        assert_eq!(
            mux_recorded_duration(&path).unwrap(),
            Duration::from_millis(500)
        );
        writer.finish().unwrap();
        assert_eq!(
            mux_recorded_duration(&path).unwrap(),
            Duration::from_millis(500)
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    fn slot() -> Arc<FrameSlot<u32>> {
        Arc::new(FrameSlot::new(Arc::new(Timeline::default())))
    }

    #[test]
    fn program_snapshot_never_returns_an_old_or_late_gpu_frame() {
        let cover = Arc::new(Cover::default());
        let slot = FrameSlot::program(Arc::new(Timeline::default()), &cover);
        let t = Time::from_nanos(1);
        slot.push_program(42, t, 0);
        assert_eq!(wait_for_frame(&slot), Some((42, t)));
        cover.on(t, true);
        assert!(slot.newest_timed().is_none());
        assert!(slot.wait_from(t, Duration::ZERO).is_none());
        assert!(slot.wait_any(Duration::ZERO).is_none());
        slot.push_program(0, t, 1);
        slot.push_program(43, t, 0);
        assert_eq!(wait_for_frame(&slot), Some((0, t)));
        cover.off(t);
        cover.on(t, true);
        assert!(slot.newest_timed().is_none());
    }

    #[test]
    fn first_picture_arrives_late() {
        let slot = slot();
        let pusher = {
            let slot = slot.clone();
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(400));
                slot.push(7, Time::from_nanos(1));
            })
        };
        let started = Instant::now();
        let got = wait_for_first_picture(&slot, Duration::from_secs(3), &AtomicBool::new(false));
        pusher.join().expect("the pushing thread panicked");
        assert_eq!(got, Ok((7, Time::from_nanos(1))));
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_millis(400) && waited < Duration::from_secs(3),
            "returned after {waited:?}"
        );
    }

    #[test]
    fn first_picture_times_out() {
        let started = Instant::now();
        let got =
            wait_for_first_picture(&slot(), Duration::from_millis(200), &AtomicBool::new(false));
        let waited = started.elapsed();
        assert_eq!(got, Err(NoPicture::TimedOut));
        assert!(
            waited >= Duration::from_millis(200) && waited < Duration::from_secs(2),
            "timed out after {waited:?}"
        );
    }

    #[test]
    fn first_picture_stops() {
        let stop = Arc::new(AtomicBool::new(false));
        let stopper = {
            let stop = stop.clone();
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(100));
                stop.store(true, Ordering::SeqCst);
            })
        };
        let started = Instant::now();
        let got = wait_for_first_picture(&slot(), Duration::from_secs(3), &stop);
        stopper.join().expect("the stopping thread panicked");
        let waited = started.elapsed();
        assert_eq!(got, Err(NoPicture::Stopped));
        // Stopped 100 ms in; a wait that ignored it would take the full 3 s.
        assert!(waited < Duration::from_secs(1), "stopped after {waited:?}");
    }

    #[test]
    fn first_picture_reports_a_stopped_capture_without_waiting() {
        let slot = slot();
        let stop = AtomicBool::new(false);
        let wait = || wait_for_first_picture(&slot, FIRST_FRAME_TIMEOUT, &stop);
        slot.stop("camera disconnected".into());
        let started = Instant::now();
        let got = wait();
        assert_eq!(
            got,
            Err(NoPicture::SourceStopped("camera disconnected".into()))
        );
        assert!(started.elapsed() < Duration::from_secs(1));

        // A late callback cannot revive the failed capture.
        slot.push(3, Time::from_nanos(5));
        assert_eq!(wait(), got);
        stop.store(true, Ordering::SeqCst);
        assert_eq!(wait(), Err(NoPicture::Stopped));
    }

    #[test]
    fn first_picture_already_there() {
        let slot = slot();
        slot.push(3, Time::from_nanos(5));
        let started = Instant::now();
        let got = wait_for_first_picture(&slot, Duration::from_secs(3), &AtomicBool::new(false));
        assert_eq!(got, Ok((3, Time::from_nanos(5))));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "a waiting picture must return at once"
        );
    }

    #[test]
    fn backdating_cannot_write_an_already_closed_manifest() {
        let control = SessionControl::default();
        let t = |s: i64| Time::from_nanos(s * 1_000_000_000);
        control.begin_recording(
            t(10),
            Arc::new(pause::RecordingClock::new(t(10), [30].into_iter())),
        );
        control.begin_take(t(30));
        let mark =
            |now, back| control.marker_now(|| t(now), Duration::from_secs(back), "here".into());
        assert_eq!(mark(20, 15).unwrap().target, t(10));
        assert_eq!(mark(29, 1).unwrap().take, 1);
        // Still draining: take 1 can capture the original time.
        let late = mark(30, 1).unwrap();
        assert_eq!((late.take, late.seconds), (1, 19.0));
        let sealed = control.timeline(t(10), t(30), true).0;
        assert_eq!(sealed.len(), 3);
        assert_eq!(mark(32, 2).unwrap().take, 2);
        // Even when another split is scheduled, use the take on air now.
        control.begin_take(t(34));
        let moved = mark(33, 10).unwrap();
        assert_eq!((moved.take, moved.seconds, moved.target), (2, 0.0, t(30)));
        assert_eq!(control.timeline(t(10), t(30), false).0, sealed);
        assert_eq!(control.timeline(t(30), t(34), true).0.len(), 2);
        control.end_recording(t(35));
        assert!(matches!(mark(36, 3), Err(MarkerRefused::Ended(3, _))));
    }

    #[test]
    fn manifest_timeline_records_resolved_transition_across_all_precedence_levels() {
        let setup = Setup::from_toml(
            r##"
version = 1
name = "t"
transition = { kind = "fade", duration_ms = 200 }
[canvas]
width = 1920
height = 1080
fps = 60
[[scenes]]
id = "a"
items = []
[[scenes]]
id = "b"
transition = { kind = "slide", direction = "left", duration_ms = 400 }
transition_from = { a = { kind = "keyframes", exit = "slide-out-left", enter = "slide-in-right", duration_ms = 600 } }
items = []
[[scenes]]
id = "c"
items = []
[recording]
folder = "."
[recording.program]
enabled = false
encoder = { codec = "hevc", quality = 70 }
"##,
        )
        .unwrap();
        let t0 = Time::from_nanos(1_000_000_000);
        let control = SessionControl::default();
        control.begin_take(t0);
        // Initial scene "a".
        let _ = control.switch_scene(t0, "a".into(), Transition::default());
        // Switch 1 (a -> c): setup default (fade 200ms).
        let tr1 = setup.resolve_transition(Some("a"), "c", None);
        let _ = control.switch_scene(t0 + Duration::from_secs(1), "c".into(), tr1.clone());
        // Switch 2 (c -> b): scene.transition (slide 400ms).
        let tr2 = setup.resolve_transition(Some("c"), "b", None);
        let _ = control.switch_scene(t0 + Duration::from_secs(2), "b".into(), tr2.clone());
        // Switch 3 (b -> a -> b via a): first cut to a, then a -> b uses transition_from.a (keyframes 600ms).
        let _ = control.switch_scene(
            t0 + Duration::from_secs(3),
            "a".into(),
            Transition::default(),
        );
        let tr3 = setup.resolve_transition(Some("a"), "b", None);
        let _ = control.switch_scene(t0 + Duration::from_secs(4), "b".into(), tr3.clone());
        // Switch 4 (b -> a with explicit override): explicit wins over everything.
        let explicit = Transition::fade(950);
        let tr4 = setup.resolve_transition(Some("b"), "a", Some(&explicit));
        let _ = control.switch_scene(t0 + Duration::from_secs(5), "a".into(), tr4.clone());

        let (_, scenes) = control.timeline(t0, t0 + Duration::from_secs(10), false);
        assert_eq!(scenes.len(), 6);
        assert_eq!(scenes[0].transition, None);
        assert_eq!(scenes[1].transition, Some(tr1));
        assert_eq!(scenes[2].transition, Some(tr2));
        assert_eq!(scenes[3].transition, None);
        assert_eq!(scenes[4].transition, Some(tr3));
        assert_eq!(scenes[5].transition, Some(tr4));
    }

    #[test]
    fn low_camera_rate_warns_only_for_materially_slow_cameras() {
        assert!(!is_low_camera_rate(1798, 30.0, 60)); // 59.93 fps (NTSC)
        assert!(!is_low_camera_rate(899, 30.0, 30)); // 29.97 fps (NTSC)
        assert!(!is_low_camera_rate(20, 1.0, 60)); // shorter than 2 s
        assert!(is_low_camera_rate(756, 30.0, 60)); // 25.2 fps in 60 fps
        assert!(is_low_camera_rate(750, 30.0, 30)); // 25.0 fps in 30 fps
        assert!(is_low_camera_rate(0, 5.0, 60));

        let setup = Setup::from_toml(
            r#"
version = 1
name = "Test"
[canvas]
width = 1920
height = 1080
fps = 60
[recording]
folder = "recordings"
program = { encoder = { codec = "hevc" } }
iso = { enabled = true, sources = ["cam", "screen"], encoder = { codec = "hevc" } }
[[sources]]
id = "cam"
name = "Camera"
kind = "camera"
device = "Elgato"
[[sources]]
id = "screen"
name = "Screen"
kind = "display"
display = "main"
[[scenes]]
id = "main"
name = "Main"
[[scenes.items]]
source = "cam"
rect = { x = 0, y = 0, width = 1920, height = 1080 }
"#,
        )
        .unwrap();

        let make_file = |source: &str, kind: &str, dur: f64| ManifestFile {
            path: format!("{source}.mov"),
            part: None,
            source: source.into(),
            kind: kind.into(),
            width: 1920,
            height: 1080,
            fps: 60,
            audio: Vec::new(),
            start_offset_seconds: Some(0.0),
            duration_seconds: Some(dur),
            frames: Some((dur * 60.0) as u64),
            frames_captured: None,
            repeated_frames: Some(0),
            dropped_frames: Some(0),
            audio_dropouts: Some(0),
            audio_stops: Vec::new(),
            encoder: None,
        };
        let mut manifest = SessionManifest {
            version: MANIFEST_VERSION,
            setup: "Test".into(),
            status: SessionStatus::Complete,
            started_at: "2026-12-21T09:20:15.000-05:00".into(),
            host_time_ns: 0,
            duration_seconds: Some(30.0),
            files: vec![
                make_file("cam", "camera", 30.0),
                make_file("screen", "display", 30.0),
            ],
            video_recovery: None,
            markers: Vec::new(),
            scenes: vec![SceneChange {
                time_seconds: 0.0,
                scene: "main".into(),
                transition: Some(Transition::default()),
            }],
            vertical_scenes: Vec::new(),
            canvas_scenes: BTreeMap::new(),
            covers: Vec::new(),
            zooms: Vec::new(),
            pointer: None,
            pauses: Vec::new(),
            warnings: Vec::new(),
            errors: Vec::new(),
            cameras: BTreeMap::new(),
        };
        let mut captured = BTreeMap::new();
        captured.insert("cam".into(), 756);
        captured.insert("screen".into(), 10);

        let w = low_camera_rate_warnings(&setup, &manifest, &captured);
        assert_eq!(w.len(), 1, "{w:?}");
        assert!(w[0].contains("cam: captured 756 frames in 30.0 s (25.2 fps); file is 60 fps"));

        // Program-only camera (no ISO file) still warns against the canvas fps.
        manifest.files = vec![make_file(PROGRAM, "program", 30.0)];
        let w_pgm = low_camera_rate_warnings(&setup, &manifest, &captured);
        assert_eq!(w_pgm.len(), 1, "{w_pgm:?}");
        assert!(
            w_pgm[0].contains("cam: captured 756 frames in 30.0 s (25.2 fps); canvas is 60 fps")
        );

        // Healthy camera rate produces no warnings.
        captured.insert("cam".into(), 1798);
        assert!(low_camera_rate_warnings(&setup, &manifest, &captured).is_empty());

        // Empty warnings and None frames_captured are omitted on serialization.
        let json = serde_json::to_value(&manifest).unwrap();
        assert!(json.get("warnings").is_none());
        assert!(json["files"][0].get("frames_captured").is_none());
        // Legacy JSON without warnings or frames_captured still deserializes.
        let legacy: SessionManifest = serde_json::from_value(json).unwrap();
        assert!(legacy.warnings.is_empty());
        assert_eq!(legacy.files[0].frames_captured, None);
    }

    #[test]
    fn file_audio_stops_resumes_program_only_and_does_not_duplicate_ended_iso_stops() {
        let setup = Setup::from_toml(
            r##"
version = 1
name = "t"
[canvas]
width = 64
height = 64
fps = 30
[[sources]]
id = "bars"
kind = "test_pattern"
[[sources]]
id = "cam"
kind = "tone"
[[scenes]]
id = "main"
items = [{ source = "bars", rect = { x = 0, y = 0, width = 64, height = 64 } }]
[recording]
folder = "/nonexistent/isocast-engine-test"
[recording.program]
audio = ["cam"]
encoder = { codec = "hevc", quality = 70 }
[recording.iso]
enabled = true
sources = ["bars"]
audio = ["cam"]
encoder = { codec = "hevc", quality = 70 }
"##,
        )
        .unwrap();

        let formats = Formats {
            video: BTreeMap::from([("bars".into(), (64, 64, 30))]),
            audio: BTreeMap::from([("cam".into(), 2)]),
            stinger_audio: false,
            cameras: BTreeMap::new(),
            recording: 1,
        };
        let planned = plan_take(&setup, &formats, Path::new("/tmp/test-stops"), 1).unwrap();
        let epoch = Time::from_nanos(10_000_000_000);
        let mut take = Take::begin(planned, epoch, Local::now());
        take.end = Some(epoch + Duration::from_secs(25));

        let stops = vec![
            AudioStopped {
                source: "cam".into(),
                at: epoch + Duration::from_secs(5),
                reason: "first disconnect".into(),
                resumed: Some(epoch + Duration::from_secs(9)),
            },
            AudioStopped {
                source: "cam".into(),
                at: epoch + Duration::from_secs(15),
                reason: "second disconnect".into(),
                resumed: Some(epoch + Duration::from_secs(19)),
            },
        ];

        let program_plan = take.plans.iter().find(|p| p.source == PROGRAM).unwrap();
        let iso_plan = take.plans.iter().find(|p| p.source == "bars").unwrap();

        let pgm_stops = file_audio_stops(&setup, &take, program_plan, &stops, |t| t);
        assert_eq!(pgm_stops.len(), 2, "{pgm_stops:?}");
        assert_eq!(pgm_stops[0].time_seconds, 5.0);
        assert_eq!(pgm_stops[0].resumed_seconds, Some(9.0));
        assert_eq!(pgm_stops[1].time_seconds, 15.0);
        assert_eq!(pgm_stops[1].resumed_seconds, Some(19.0));

        let iso_stops = file_audio_stops(&setup, &take, iso_plan, &stops, |t| t);
        assert_eq!(iso_stops.len(), 1, "{iso_stops:?}");
        assert_eq!(iso_stops[0].time_seconds, 5.0);
        assert_eq!(iso_stops[0].resumed_seconds, None);

        let errors = audio_stop_errors(&setup, &take, &stops, None);
        assert_eq!(errors.len(), 3, "{errors:?}");
        assert!(
            errors
                .iter()
                .any(|e| e.contains("from there: first disconnect"))
        );
        assert!(
            errors
                .iter()
                .any(|e| e.contains("from there until 9.000 s: first disconnect"))
        );
        assert!(
            errors
                .iter()
                .any(|e| e.contains("from there until 19.000 s: second disconnect"))
        );
    }

    #[test]
    fn pause_saved_and_split_lifecycle_handle_finish_and_restart() {
        let control = SessionControl::default();
        let t = |s: i64| Time::from_nanos(s * 1_000_000_000);
        let clock = |s: i64| Arc::new(pause::RecordingClock::new(t(s), [30].into_iter()));
        control.begin_recording(t(10), clock(10));
        let (at, g1) = control.set_paused(true, t(11), t(10)).unwrap();
        assert_eq!(control.pause_saved(g1), Ok(false));
        control.state.lock().manifest_error = Some("disk full".into());
        assert!(control.pause_saved(g1).is_err());

        let (_, g2) = control
            .set_paused(false, at + Duration::from_secs(1), t(10))
            .unwrap();
        assert_eq!(control.pause_saved(g2), Ok(false));
        control.state.lock().saved_pause_generation = g1;
        assert_eq!(control.pause_saved(g1), Ok(true));

        let split_rx = control.split();
        assert!(control.handover(at + Duration::from_secs(2)));
        control.finish_recording();
        assert!(!control.handover(at + Duration::from_secs(2)));
        assert!(split_rx.recv().unwrap().is_err());
        assert!(control.pause_saved(g2).is_err());
        assert_eq!(control.pause_saved(g1), Ok(true));
        assert!(control.marker(t(12), "late".into()).is_err());

        control.begin_recording(t(20), clock(20));
        let pending = control.split();
        control.begin_recording(t(30), clock(30));
        assert!(pending.recv().unwrap().is_err());
    }

    #[test]
    fn unique_paths_validates_leaves_dedups_case_and_checks_not_found() {
        let dir = tempfile::tempdir().unwrap();
        for bad in ["../evil", "..\\evil", "C:evil", "a\0b", "a\nb"] {
            assert!(
                unique_paths(
                    dir.path(),
                    &[(bad.to_string(), "mp4")],
                    "2026-12-23 10-00-00"
                )
                .is_err(),
                "accepted {bad:?}"
            );
        }
        let names = vec![
            ("Cam".to_string(), "mov"),
            ("cam".to_string(), "mov"),
            ("CAM".to_string(), "mov"),
        ];
        let (paths, manifest) = unique_paths(dir.path(), &names, "2026-12-23 10-00-00").unwrap();
        assert_eq!(
            paths,
            vec![
                dir.path().join("Cam.mov"),
                dir.path().join("cam (2).mov"),
                dir.path().join("CAM (3).mov"),
            ]
        );
        assert_eq!(
            manifest,
            dir.path().join("2026-12-23 10-00-00.session.json")
        );

        std::fs::write(&paths[0], b"x").unwrap();
        let (next, next_manifest) = unique_paths(
            dir.path(),
            &[("Cam".to_string(), "mov")],
            "2026-12-23 10-00-00",
        )
        .unwrap();
        assert_eq!(next, vec![dir.path().join("Cam 2.mov")]);
        assert_eq!(
            next_manifest,
            dir.path().join("2026-12-23 10-00-00 2.session.json")
        );

        #[cfg(unix)]
        assert!(
            unique_paths(
                &paths[0],
                &[("Cam".to_string(), "mov")],
                "2026-12-23 10-00-00"
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn folder_lock_writes_into_renamed_folder() {
        let root = tempfile::tempdir().unwrap();
        let orig = root.path().join("orig");
        let moved = root.path().join("moved");
        std::fs::create_dir(&orig).unwrap();
        let lock = FolderLock::hold(&orig).unwrap();
        std::fs::rename(&orig, &moved).unwrap();
        let manifest: SessionManifest = serde_json::from_value(serde_json::json!({
            "version": MANIFEST_VERSION,
            "setup": "t",
            "status": "complete",
            "started_at": "2026-12-23T00:00:00.000+00:00",
            "host_time_ns": 0,
            "duration_seconds": 1.0,
            "files": [],
            "errors": []
        }))
        .unwrap();
        assert!(!lock.is_unlinked());
        lock.write(&orig.join("take.session.json"), &manifest, true)
            .unwrap();
        assert!(moved.join("take.session.json").is_file());
        assert!(!orig.exists());
        // Even if a new directory appears at the old path, the renamed lock
        // stays pinned to the moved directory.
        std::fs::create_dir(&orig).unwrap();
        assert!(!lock.is_unlinked());
        lock.write(&orig.join("second.session.json"), &manifest, true)
            .unwrap();
        assert!(moved.join("second.session.json").is_file());
        assert!(!orig.join("second.session.json").exists());
    }

    #[cfg(unix)]
    #[test]
    fn folder_lock_recovers_after_remove_dir_all() {
        let root = tempfile::tempdir().unwrap();
        let rec = root.path().join("rec");
        let dir = rec.join("proj");
        std::fs::create_dir_all(&dir).unwrap();
        let lock = FolderLock::hold(&dir).unwrap();
        assert!(!lock.is_unlinked());
        let manifest: SessionManifest = serde_json::from_value(serde_json::json!({
            "version": MANIFEST_VERSION,
            "setup": "t",
            "status": "recording",
            "started_at": "2026-12-24T00:00:00.000+00:00",
            "host_time_ns": 0,
            "duration_seconds": null,
            "files": [],
            "errors": []
        }))
        .unwrap();

        std::fs::remove_dir_all(&rec).unwrap();
        assert!(lock.is_unlinked());

        std::fs::create_dir_all(&dir).unwrap();
        assert!(lock.is_unlinked());
        lock.write(&dir.join("take.session.json"), &manifest, true)
            .unwrap();
        assert!(dir.join("take.session.json").is_file());

        let reopened = FolderLock::reopen(&dir).unwrap();
        assert!(!reopened.is_unlinked());
        assert!(dir.join(FOLDER_LOCK).is_file());
        reopened
            .write(&dir.join("take.session.json"), &manifest, true)
            .unwrap();

        // A symlink planted at the deleted directory path is refused.
        let other = root.path().join("other");
        std::fs::create_dir(&other).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        std::os::unix::fs::symlink(&other, &dir).unwrap();
        assert!(FolderLock::reopen(&dir).is_none());
        assert!(
            reopened
                .write(&dir.join("take.session.json"), &manifest, false)
                .is_err()
        );
        assert!(!other.join("take.session.json").exists());
    }

    #[cfg(not(any(windows, target_os = "linux")))]
    #[test]
    fn interrupted_scan_is_read_only_and_skips_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("a.session.json");
        let json = serde_json::json!({
            "version": MANIFEST_VERSION,
            "setup": "t",
            "status": "recording",
            "started_at": "2026-12-23T00:00:00.000+00:00",
            "host_time_ns": 0,
            "duration_seconds": null,
            "files": [],
            "errors": []
        });
        std::fs::write(&real, json.to_string()).unwrap();
        std::os::unix::fs::symlink(&real, dir.path().join("link.session.json")).unwrap();
        assert_eq!(interrupted_sessions(dir.path(), false), vec![real]);
        assert!(!dir.path().join(FOLDER_LOCK).exists());
        assert!(
            manifest_sort_key(Path::new("2026-12-23 10-00-00.session.json"))
                < manifest_sort_key(Path::new("2026-12-23 10-00-00 2.session.json"))
        );
        assert!(
            manifest_sort_key(Path::new("2026-12-23 10-00-00 2.session.json"))
                < manifest_sort_key(Path::new("2026-12-23 10-00-00 10.session.json"))
        );
    }
}

#[cfg(all(test, windows))]
mod metadata_finalization {
    use super::*;
    use std::os::windows::fs::OpenOptionsExt;
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    #[test]
    fn retries_after_the_short_budget_and_keeps_final_counts() {
        for hold_sidecar in [false, true] {
            let folder = std::env::temp_dir().join(format!(
                "isocast-final-metadata-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir(&folder).unwrap();
            let lock = FolderLock::hold(&folder).unwrap();
            let path = folder.join("take.session.json");
            let mut manifest: SessionManifest = serde_json::from_value(serde_json::json!({
                "version": 1, "setup": "held reader", "status": "recording",
                "started_at": "2026-10-25T12:00:00Z", "host_time_ns": 0,
                "files": [], "errors": []
            }))
            .unwrap();
            manifest.status = SessionStatus::Complete;
            manifest.duration_seconds = Some(18.0);
            manifest.files.push(
                serde_json::from_value(serde_json::json!({
                    "path": "program.mov", "source": "program", "kind": "program",
                    "width": 320, "height": 180, "fps": 30, "audio": [],
                    "start_offset_seconds": 0.0, "duration_seconds": 18.0, "frames": 540,
                    "repeated_frames": 0, "dropped_frames": 0, "audio_dropouts": 0
                }))
                .unwrap(),
            );
            let mut initial = manifest.clone();
            initial.status = SessionStatus::Recording;
            initial.duration_seconds = None;
            initial.files[0].frames = None;
            lock.write(&path, &initial, true).unwrap();
            let held_path = if hold_sidecar {
                let mut earlier = manifest.clone();
                earlier.files[0].frames = Some(1);
                lock.save_final(&path, &earlier).unwrap();
                folder.join("take.session.json.final")
            } else {
                path.clone()
            };
            let control = SessionControl::default();
            let reader = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(3)
                .open(&held_path)
                .unwrap();
            let (pending, result) = thread::scope(|scope| {
                let worker = scope.spawn(|| lock.finish(&path, &manifest, &control));
                let deadline = Instant::now() + Duration::from_secs(10);
                while control.metadata_pending().is_empty()
                    && !worker.is_finished()
                    && Instant::now() < deadline
                {
                    thread::sleep(Duration::from_millis(10));
                }
                let pending = control.metadata_pending();
                let split_kept_controls = !control.metadata_finalizing();
                control.finish_recording();
                let was_finalizing = control.metadata_finalizing();
                let before: SessionManifest =
                    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                let was_recording = before.status == SessionStatus::Recording;
                let was_running = !worker.is_finished();
                // Always release the external blocker before asserting or joining.
                drop(reader);
                let result = worker.join().unwrap();
                assert!(
                    was_running && was_recording && split_kept_controls && was_finalizing,
                    "completion reported before publication"
                );
                (pending, result)
            });
            result.unwrap();
            assert_eq!(pending.len(), 1);
            assert!(pending[0].contains("retrying in the background"));
            assert!(control.metadata_pending().is_empty());
            assert!(!control.metadata_finalizing());
            let saved: SessionManifest =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(saved, manifest);
            // Hard links are invalid destinations, not contention to retry forever.
            std::fs::hard_link(&path, folder.join("alias")).unwrap();
            assert!(lock.finish(&path, &manifest, &control).is_err());
            assert!(control.metadata_pending().is_empty());
            drop(lock);
            std::fs::remove_dir_all(folder).unwrap();
        }
    }

    #[test]
    fn shutdown_with_a_blocked_sidecar_still_publishes_the_primary() {
        let folder = std::env::temp_dir().join(format!(
            "isocast-held-final-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&folder).unwrap();
        let path = folder.join("take.session.json");
        let lock = FolderLock::hold(&folder).unwrap();
        let mut manifest: SessionManifest = serde_json::from_value(serde_json::json!({
            "version":1,"setup":"shutdown","status":"recording",
            "started_at":"2026-10-25T12:00:00Z","host_time_ns":123,"files":[],"errors":[]
        }))
        .unwrap();
        lock.write(&path, &manifest, true).unwrap();
        manifest.status = SessionStatus::Interrupted;
        manifest.duration_seconds = Some(18.0);
        manifest
            .errors
            .push("recording interrupted: emergency stop".into());
        lock.save_final(&path, &manifest).unwrap();
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(3)
            .open(folder.join("take.session.json.final"))
            .unwrap();
        let control = SessionControl::default();
        control.shutdown_metadata();
        let began = Instant::now();
        lock.finish(&path, &manifest, &control).unwrap();
        assert!(began.elapsed() < Duration::from_secs(5));
        assert!(control.metadata_pending().is_empty());
        let saved: SessionManifest =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved, manifest);
        // If both names are held, shutdown remains bounded and reports the
        // unsaved outcome instead of claiming a durable fallback was saved.
        let primary = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(3)
            .open(&path)
            .unwrap();
        let began = Instant::now();
        let error = lock.finish(&path, &manifest, &control).unwrap_err();
        assert!(began.elapsed() < Duration::from_secs(5));
        assert!(format!("{error:#}").contains("primary publication also failed"));
        assert!(control.metadata_pending().is_empty());
        drop(primary);
        drop(reader);
        drop(lock);
        std::fs::remove_dir_all(folder).unwrap();
    }

    #[test]
    fn shutdown_and_retry_deadline_leave_an_exact_recoverable_outcome() {
        for shutdown in [true, false] {
            let folder = std::env::temp_dir().join(format!(
                "isocast-final-exit-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir(&folder).unwrap();
            let path = folder.join("take.session.json");
            let lock = FolderLock::hold(&folder).unwrap();
            let mut manifest: SessionManifest = serde_json::from_value(serde_json::json!({
                "version": 1, "setup": "shutdown", "status": "recording",
                "started_at": "2026-10-25T12:00:00Z", "host_time_ns": 123,
                "files": [{"path":"program.mov", "source":"program", "kind":"program",
                    "width":320,"height":180,"fps":30,"audio":[]}], "errors":[]
            }))
            .unwrap();
            lock.write(&path, &manifest, true).unwrap();
            manifest.status = SessionStatus::Complete;
            manifest.duration_seconds = Some(18.0);
            manifest.files[0].frames = Some(540);
            manifest.files[0].dropped_frames = Some(0);
            manifest.files[0].repeated_frames = Some(0);
            manifest.files[0].audio_dropouts = Some(0);
            manifest.files[0].duration_seconds = Some(18.0);
            let control = SessionControl::default();
            if shutdown {
                control.shutdown_metadata();
            }
            let reader = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(3)
                .open(&path)
                .unwrap();
            let began = Instant::now();
            let deadline = began
                + if shutdown {
                    Duration::from_secs(300)
                } else {
                    Duration::ZERO
                };
            let error = lock
                .finish_until(&path, &manifest, &control, deadline)
                .unwrap_err();
            assert!(
                began.elapsed() < Duration::from_secs(5),
                "shutdown/deadline did not bound retries"
            );
            assert!(format!("{error:#}").contains("saved durably"));
            assert!(control.metadata_pending().is_empty());
            drop(lock); // model the process ending; recovery obtains a new lease
            assert!(
                isocast_mux::recovery::interrupted_sessions(&folder, false)
                    .unwrap()
                    .is_empty()
            );
            let held = isocast_mux::recovery::recover_directory(&folder).unwrap();
            assert!(held.sessions.is_empty());
            assert_eq!(
                held.warnings.len(),
                1,
                "the reader still blocks publication"
            );
            drop(reader);
            assert!(
                isocast_mux::recovery::interrupted_sessions(&folder, true)
                    .unwrap()
                    .is_empty()
            );
            let saved: SessionManifest =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(
                saved, manifest,
                "recovery must not downgrade complete to interrupted or lose counts"
            );
            std::fs::remove_dir_all(folder).unwrap();
        }
    }
}
