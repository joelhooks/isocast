//! Live streaming of the program over RTMP or RTMPS.
//!
//! A stream takes the live engine's program (one frame per canvas tick, and
//! the program mix as track 0) on two threads, apart from any recording:
//!
//! - **encode**: H.264 and AAC through the platform's encoders, interleaved
//!   by time into the send queue. It never waits on the network, so the
//!   program and any recording never wait on the stream. The encoder is
//!   shared with the replay buffer when both ask for the same format (see
//!   [`encoder`]).
//! - **send**: connects (Isocast's own RTMP client), sends the queue, and
//!   reconnects after a drop, resuming with sequence headers and a fresh
//!   keyframe. When the connection can't keep up, the queue drops video
//!   (see `queue`) rather than fall behind live.
//!
//! The stream key never leaves this module: errors and status have it
//! replaced (see [`redact`]).

mod amf;
pub mod encoder;
pub(crate) mod flv;
pub(crate) mod queue;
mod rtmp;
pub mod speed;

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::{Local, SecondsFormat};
use isocast_protocol::CanvasId;
use isocast_protocol::stream::{ServerUrl, StreamService};
use parking_lot::{Condvar, Mutex};

pub use isocast_protocol::stream::{StreamSettings, StreamState, StreamStatus};

use crate::cover::CoverOutput;
use crate::record::{Engine, SessionControl};
use crate::{AudioEncoder, LiveAudioSpec, LiveVideoSpec, Platform, SAMPLE_RATE, Time};
use encoder::{EncoderSpec, Sink, Subscription};
use queue::{Kind, Media, SendQueue};

pub use rtmp::CA_FILE_ENV;

/// The Keychain service every build kept stream keys under up to 0.0.3
/// (the account is [`StreamSettings::key_account`]). Builds now keep them
/// under `<app bundle id>.stream` and move a key from here once, when they
/// may read it (#63).
pub const LEGACY_KEY_SERVICE: &str = "dev.isocast.stream";
/// For local testing: a stream key the daemon takes from its environment
/// instead of the Keychain.
pub const KEY_ENV: &str = "ISOCAST_STREAM_KEY";

/// How long connecting (TCP, TLS, handshake, publish) may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a connection must stay up before reconnecting starts afresh
/// (with all of `stream.reconnect.max_retries` or the default outage window
/// again).
const STABLE: Duration = Duration::from_secs(10);
/// Default growing reconnect backoff bounds when `stream.reconnect.delay_seconds`
/// is not set explicitly.
const DEFAULT_RECONNECT_INITIAL_MS: u64 = 2_000;
const DEFAULT_RECONNECT_MAX_MS: u64 = 30_000;
/// Default continuous outage limit when `stream.reconnect.max_retries` is not
/// set explicitly: keep retrying network failures for up to 2 hours.
const DEFAULT_OUTAGE_LIMIT: Duration = Duration::from_secs(2 * 60 * 60);
/// Active server refusals (rejected key, stream not allowed) after having been
/// live get a few tries and then fail with the server's reason.
const SERVER_REFUSAL_MAX_ATTEMPTS: u32 = 3;
/// Short-lived accept-then-drop cap when `stream.reconnect.max_retries` is not
/// set explicitly (e.g. a server silently dropping a bad key).
const DEFAULT_SHORT_LIVED_MAX: u32 = 5;
/// How long a stop waits for the connection to say goodbye before cutting
/// it: a server that stopped reading would otherwise hold a write for up
/// to the connection's write timeout.
const STOP_GRACE: Duration = Duration::from_millis(500);
/// How often the connection is checked for messages from the server.
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How often bitrates and counters are worked out.
const RATE_INTERVAL: Duration = Duration::from_secs(1);
/// Audio's bounded stall reserve, not a playout delay. Video has a separate
/// eight-picture budget and evicts stale pictures without dropping audio
/// or pinning the compositor's entire frame pool.
pub(crate) const TAP_DEPTH: usize = 96;
/// How long one stream (audio or video) waits for the other before going
/// out alone.
const INTERLEAVE_WAIT: Duration = Duration::from_secs(1);
/// Audio gaps and overlaps smaller than this (2 ms) are ignored.
const AUDIO_JITTER: i64 = SAMPLE_RATE as i64 / 500;
/// Stereo out, whatever the mix.
const CHANNELS: u32 = 2;
/// Samples per channel in an AAC frame.
const AAC_FRAME: i64 = 1024;

/// What to stream: the settings, the size sent (the encoder scales the
/// program to it) and the canvas's frame rate.
#[derive(Debug, Clone)]
pub struct StreamSpec {
    pub settings: StreamSettings,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
}

impl StreamSpec {
    /// What the stream's encoder makes.
    pub fn encoder(&self) -> EncoderSpec {
        let settings = &self.settings;
        EncoderSpec {
            video: LiveVideoSpec {
                profile: isocast_protocol::api::H264Profile::High,
                width: self.width,
                height: self.height,
                fps: self.fps,
                bitrate_kbps: settings.video_bitrate_kbps,
                constant_bitrate: settings.rate_control()
                    == isocast_protocol::stream::RateControl::Constant,
                // The engine asks for every keyframe on its grid (see
                // `encoder`); VideoToolbox's own limit is only a backstop,
                // at twice the interval. At the interval itself it added
                // keyframes of its own, a frame or two before the grid's,
                // whenever frames reached it late.
                keyframe_interval: 2 * self.fps * settings.keyframe_interval_seconds,
                low_latency: false,
            },
            audio: LiveAudioSpec {
                channels: CHANNELS,
                bitrate_kbps: settings.audio_bitrate_kbps,
            },
            keyframe_seconds: settings.keyframe_interval_seconds,
        }
    }

    /// What a stream of `settings` from `engine`'s canvas sends.
    pub fn of<P: Platform>(engine: &Engine<P>, settings: StreamSettings) -> Self {
        let canvas = engine.setup().canvas.clone();
        let (width, height) = settings.output_size((canvas.width, canvas.height));
        Self {
            settings,
            width,
            height,
            fps: canvas.fps,
        }
    }

    pub fn of_canvas<P: Platform>(
        engine: &Engine<P>,
        canvas: CanvasId,
        settings: StreamSettings,
    ) -> Result<Self> {
        if canvas == CanvasId::Main {
            return Ok(Self::of(engine, settings));
        }
        let setup = engine.setup();
        let canvas = setup
            .canvas_of(canvas)
            .ok_or_else(|| anyhow::anyhow!("{}", crate::record::canvas_off(canvas)))?;
        let (width, height) = settings.output_size((canvas.width, canvas.height));
        Ok(Self {
            settings,
            width,
            height,
            fps: canvas.fps,
        })
    }
}

/// Place the encoders of `setup`'s enabled stream destinations that don't
/// share the main destination's (their own bitrate or size), before a
/// recording's writers start: one starting mid-recording then joins a
/// placed hardware session instead of stalling the program (#68, #73).
/// The main destination's is placed by the recording itself. A failure
/// warns; the recording goes on.
pub(crate) fn warm_destinations<P: Platform>(
    engine: &Engine<P>,
    setup: &isocast_protocol::Setup,
    stop: &AtomicBool,
    warnings: &mut Vec<String>,
) -> Vec<Subscription> {
    let Some(stream) = &setup.stream else {
        return Vec::new();
    };
    let main = StreamSpec::of(engine, stream.clone()).encoder();
    let mut placed: Vec<EncoderSpec> = vec![main];
    let mut out = Vec::new();
    for destination in stream.resolve().into_iter().filter(|d| d.enabled) {
        let spec = StreamSpec::of(engine, destination.settings).encoder();
        if placed.contains(&spec) {
            continue;
        }
        placed.push(spec);
        match engine.encoders().warm(engine, &spec, stop) {
            Ok(subscription) => out.push(subscription),
            Err(error) => warnings.push(format!(
                "could not prepare stream destination {}'s encoder before recording: {error:#}",
                destination.id
            )),
        }
    }
    out
}

/// Other canvases' destinations (`[vertical]`'s, `[[canvases]]`') cannot
/// share a main-canvas encode even at equal dimensions: they contain
/// different pictures. Place each canvas's own format groups before any
/// program writer, with the same parking policy as main.
pub(crate) fn warm_vertical<P: Platform>(
    engine: &Engine<P>,
    setup: &isocast_protocol::Setup,
    stop: &AtomicBool,
    warnings: &mut Vec<String>,
) -> Vec<Subscription> {
    let mut out = Vec::new();
    for canvas in setup.extra_canvas_ids() {
        let Some(stream) = setup.stream_of(canvas) else {
            continue;
        };
        let mut placed = Vec::new();
        for destination in stream.resolve().into_iter().filter(|d| d.enabled) {
            let result = (|| {
                let spec = StreamSpec::of_canvas(engine, canvas, destination.settings)?.encoder();
                if placed.contains(&spec) {
                    return Ok(None);
                }
                placed.push(spec);
                engine
                    .canvas_encoders(canvas)?
                    .warm_canvas(engine, canvas, &spec, stop)
                    .map(Some)
            })();
            match result {
                Ok(Some(subscription)) => out.push(subscription),
                Ok(None) => {}
                Err(error) => warnings.push(match canvas {
                    CanvasId::Vertical => format!(
                        "could not prepare vertical stream destination {} before recording: \
                         {error:#}",
                        destination.id
                    ),
                    other => format!(
                        "could not prepare canvas {other:?}'s stream destination {} before \
                         recording: {error:#}",
                        destination.id
                    ),
                }),
            }
        }
    }
    out
}

/// A connection's audio layout is fixed at connect. Source routing is
/// live, so a reserved track follows the live mix if all marks are removed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Vod {
    Off,
    Sending,
    Unconfirmed,
    Refused,
    EncodeFailed,
    SendFailed,
}

impl Vod {
    fn connection(reserved: bool, support: Option<bool>) -> Self {
        match (reserved, support) {
            (false, _) => Self::Off,
            (true, Some(true)) => Self::Sending,
            (true, None) => Self::Unconfirmed,
            (true, Some(false)) => Self::Refused,
        }
    }

    fn sends(self) -> bool {
        matches!(self, Self::Sending | Self::Unconfirmed)
    }

    fn warning(self, service: StreamService) -> Option<&'static str> {
        Some(match self {
            Self::Off if service != StreamService::Twitch => {
                "leave_out_of_vod only works on Twitch. This destination gets the full live mix."
            }
            Self::Off => {
                "Music IS going into the VOD. The first exclusion takes effect at the next stream start."
            }
            Self::Sending => return None,
            Self::Unconfirmed => {
                "The server did not confirm multitrack AAC. Sending both tracks; assume music IS going into the VOD until you check the archive."
            }
            Self::Refused => {
                "Music IS going into the VOD. The server refused multitrack AAC; only the live mix is being sent."
            }
            Self::EncodeFailed => {
                "Music IS going into the VOD. The separate Twitch AAC encoder failed; only the live mix is being sent."
            }
            Self::SendFailed => {
                "The Twitch VOD track could not be sent. Assume music IS going into the VOD until the stream reconnects."
            }
        })
    }
}

/// One per connection, so reconnects repeat both sequence headers.
struct AudioPublisher {
    last: Option<(u64, Time)>,
    vod: Vod,
    sent_config: bool,
}

impl AudioPublisher {
    /// Check each write independently: the gate can close during either
    /// header, or between the live and archive payloads.
    fn send_current(
        &mut self,
        media: &Media,
        output: &CoverOutput,
        mut send: impl FnMut(Time, &[u8]) -> Result<()>,
    ) -> Result<u64> {
        let configured = self.sent_config;
        let previous_vod = self.vod;
        let mut stale = false;
        let mut last = self.last;
        let mut write = |at, body: &[u8]| -> Result<()> {
            let Some(_write) = output.begin(media.cover) else {
                stale = true;
                return Ok(());
            };
            send(at, body)?;
            last = Some((media.cover, at));
            Ok(())
        };
        // AAC decoders overlap the previous packet into the next one,
        // even across a timestamp gap. Finish that window at its original
        // time, before skipping to the first wholly protected packet.
        let mut padding = 0;
        if configured
            && let Some((generation, at)) = self.last
            && generation != media.cover
            && media.ts.ticks_since(at, SAMPLE_RATE) >= 2 * AAC_FRAME
        {
            // AAC-LC stereo: one common-window channel pair with zero
            // scale-factor bands in each channel, followed by ID_END.
            const SILENCE: &[u8] = &[0x21, 0x10, 0, 0, 0, 0x1c];
            let next = at.add_ticks(AAC_FRAME as u64, SAMPLE_RATE);
            write(next, &flv::aac_frame(SILENCE, CHANNELS))?;
            padding += SILENCE.len() as u64;
            if self.vod.sends() {
                write(next, &flv::vod_aac(false, SILENCE))?;
                padding += SILENCE.len() as u64;
            }
        }
        let bytes = self.send(media, |body| write(media.ts, body))?;
        self.last = last;
        if stale {
            self.sent_config = configured;
            self.vod = previous_vod;
            return Ok(0);
        }
        Ok(bytes + padding)
    }

    fn send(&mut self, media: &Media, mut send: impl FnMut(&[u8]) -> Result<()>) -> Result<u64> {
        if self.vod.sends() && media.vod.is_none() {
            self.vod = Vod::EncodeFailed;
        }
        let archive = media.vod.as_deref().filter(|_| self.vod.sends());
        if !self.sent_config {
            let config = flv::audio_specific_config(SAMPLE_RATE, CHANNELS);
            send(&flv::aac_sequence_header(&config, CHANNELS))?;
            if archive.is_some() {
                send(&flv::vod_aac(true, &config)).inspect_err(|_| self.vod = Vod::SendFailed)?;
            }
            self.sent_config = true;
        }
        send(&flv::aac_frame(&media.data, CHANNELS))?;
        if let Some(frame) = archive {
            send(&flv::vod_aac(false, frame)).inspect_err(|_| self.vod = Vod::SendFailed)?;
        }
        Ok((media.data.len() + archive.map_or(0, <[u8]>::len)) as u64)
    }
}

/// Called on the stream's threads whenever its state or warnings change.
pub type OnChange = Box<dyn Fn(&StreamStatus) + Send + Sync>;

/// Called once per RTMP connection when the first media packet locks timestamp 0.
pub type OnMediaBase = Box<dyn Fn(Time) + Send + Sync>;
/// Checked when a destination's first connection hits a network error: returns
/// true if another destination is currently live or connecting, so this one
/// should retry instead of failing immediately.
pub type PeerActive = Arc<dyn Fn() -> bool + Send + Sync>;

/// A running stream. Dropping it stops it.
pub struct Stream {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

struct Shared {
    control: Arc<SessionControl>,
    vod_reserved: bool,
    /// Per AAC track. Status totals the tracks this destination sends.
    audio_kbps: u32,
    stop: AtomicBool,
    queue: Mutex<SendQueue>,
    queued: Condvar,
    /// Its place on the program's encoder, until sending ends.
    subscription: Mutex<Option<Subscription>>,
    /// Mix chunks the tap lost, once the stream has left the encoder.
    tap_audio_dropped: AtomicU64,
    /// The encoder's acknowledged video bitrate, once the stream has left it.
    video_kbps: AtomicU32,
    /// Video frames and bytes (protocol included) sent, over every
    /// connection.
    frames_sent: AtomicU64,
    bytes_sent: AtomicU64,
    /// Why encoding ended, once it has.
    ended: Mutex<Option<Ended>>,
    /// The live connection's socket, for a stop to cut it.
    socket: Mutex<Option<Arc<std::net::TcpStream>>>,
    /// Scheduled next reconnect attempt (monotonic deadline and local RFC 3339
    /// timestamp) while waiting in `Reconnecting`.
    next_retry: Mutex<Option<(Instant, String)>>,
    /// Whether this stream has reached `Live` at least once.
    was_live: AtomicBool,
    /// Optional peer check for retrying an initial network failure when
    /// another destination is live or connecting.
    peer_active: Option<PeerActive>,
    status: Mutex<StreamStatus>,
    started: Instant,
    on_change: OnChange,
    /// Monotonic host time (nanoseconds) of RTMP timestamp 0 on the latest
    /// connection, or `i64::MIN` before any media has been sent.
    media_base_ns: AtomicI64,
    on_media_base: Mutex<Option<OnMediaBase>>,
}

impl Shared {
    /// The send thread owns the connection state. A settings change can
    /// make an existing warning relevant again without changing the wire.
    fn update_vod(&self, vod: Vod, requested: bool) {
        let mut status = self.status.lock();
        if !status.is_active() {
            return;
        }
        let warning = if requested {
            vod.warning(status.service)
        } else {
            None
        };
        if status.vod_track == vod.sends() && status.vod_warning.as_deref() == warning {
            return;
        }
        status.vod_track = vod.sends();
        status.target_audio_kbps = self.audio_kbps * if vod.sends() { 2 } else { 1 };
        status.vod_warning = warning.map(str::to_owned);
        if status.state == StreamState::Live {
            self.snapshot(&mut status);
            let update = status.clone();
            drop(status);
            (self.on_change)(&update);
        }
    }

    fn fail(&self, message: String) {
        self.stop.store(true, Ordering::SeqCst);
        // Only stream-private state is discarded; recording routes are separate.
        self.queue.lock().clear();
        *self.ended.lock() = Some(Ended::Failed(message.clone()));
        if let Some(socket) = self.socket.lock().as_ref() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
        self.queued.notify_all();
        self.set_state(StreamState::Failed, Some(message));
    }
    fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    fn peer_active(&self) -> bool {
        self.peer_active.as_ref().is_some_and(|check| check())
    }

    /// Ask the encoder for a keyframe; the queue starts at it.
    fn request_keyframe(&self) {
        if let Some(subscription) = self.subscription.lock().as_ref() {
            subscription.request_keyframe();
        }
    }

    /// Leave the program's encoder (it stops if nothing else uses it).
    fn leave_encoder(&self) {
        let subscription = self.subscription.lock().take();
        if let Some(subscription) = subscription {
            self.tap_audio_dropped
                .store(subscription.tap_audio_dropped(), Ordering::Relaxed);
            self.video_kbps
                .store(subscription.video_kbps(), Ordering::Relaxed);
            // Dropped outside the lock: the last output waits for the
            // encoder's thread, which may be handing this stream media.
            drop(subscription);
        }
    }

    fn tap_audio_dropped(&self) -> u64 {
        match self.subscription.lock().as_ref() {
            Some(subscription) => subscription.tap_audio_dropped(),
            None => self.tap_audio_dropped.load(Ordering::Relaxed),
        }
    }

    /// The video bitrate the shared encoder acknowledged: the settings'
    /// until the governor retunes it.
    fn video_kbps(&self) -> u32 {
        match self.subscription.lock().as_ref() {
            Some(subscription) => subscription.video_kbps(),
            None => self.video_kbps.load(Ordering::Relaxed),
        }
    }

    /// Move to `state`, telling `on_change`.
    fn set_state(&self, state: StreamState, error: Option<String>) {
        if state != StreamState::Reconnecting {
            *self.next_retry.lock() = None;
        }
        let status = {
            let mut status = self.status.lock();
            // A late connect or stop must not undo a terminal failure.
            if status.state == StreamState::Failed {
                return;
            }
            if status.state == state && error.is_none() {
                return;
            }
            // Counted up to the change (elapsed time stops once it ends).
            self.snapshot(&mut status);
            if status.state != state {
                if status.state == StreamState::Reconnecting && state == StreamState::Live {
                    status.reconnects += 1;
                }
                status.since = Some(now());
                status.state = state;
            }
            status.last_error = error;
            if state != StreamState::Live {
                status.bitrate_warning = None;
                status.vod_track = false;
                if state == StreamState::Offline {
                    status.vod_warning = None;
                }
                status.congestion = 0.0;
                status.video_kbps = 0.0;
                status.audio_kbps = 0.0;
                status.total_kbps = 0.0;
            }
            self.fill_next_retry(&mut status);
            status.clone()
        };
        (self.on_change)(&status);
    }

    fn fill_next_retry(&self, status: &mut StreamStatus) {
        if status.state == StreamState::Reconnecting {
            let next = self.next_retry.lock();
            match next.as_ref() {
                Some((instant, wall)) => {
                    status.next_retry_at = Some(wall.clone());
                    status.next_retry_in_seconds = Some(
                        instant
                            .saturating_duration_since(Instant::now())
                            .as_secs_f64(),
                    );
                }
                None => {
                    status.next_retry_at = None;
                    status.next_retry_in_seconds = None;
                }
            }
        } else {
            status.next_retry_at = None;
            status.next_retry_in_seconds = None;
        }
    }

    /// Bring the counters in `status` up to date.
    fn snapshot(&self, status: &mut StreamStatus) {
        let queue = self.queue.lock();
        status.dropped_frames = queue.dropped_frames;
        status.outage_frames = queue.outage_frames;
        let queue_audio = queue.audio_dropouts;
        drop(queue);
        status.audio_dropouts = queue_audio + self.tap_audio_dropped();
        status.frames_sent = self.frames_sent.load(Ordering::Relaxed);
        status.bytes_sent = self.bytes_sent.load(Ordering::Relaxed);
        status.target_video_kbps = self.video_kbps();
        update_elapsed(status, self.started.elapsed().as_secs_f64());
        self.fill_next_retry(status);
    }
}

/// State changes commit a snapshot, while status polls update a copy. Only
/// charge time since that snapshot, even across repeated failed attempts.
fn update_elapsed(status: &mut StreamStatus, seconds: f64) {
    if status.state == StreamState::Reconnecting {
        status.outage_seconds += seconds - status.elapsed_seconds;
    }
    if status.is_active() {
        status.elapsed_seconds = seconds;
    }
}

/// Why the encoder stopped.
#[derive(Debug, Clone)]
pub(crate) enum Ended {
    /// The stream was stopped.
    Stopped,
    /// The program stopped coming (the live engine stopped).
    Program,
    Failed(String),
}

fn now() -> String {
    Local::now().to_rfc3339_opts(SecondsFormat::Millis, false)
}

/// The stream key replaced by a placeholder, for anything shown or logged.
pub fn redact(text: &str, key: &str) -> String {
    if key.trim().is_empty() {
        text.to_string()
    } else {
        text.replace(key, "<stream key>")
    }
}

impl Stream {
    /// What a first or subsequent exclusion would mean on this running
    /// stream. Used by plan/apply before changing the setup.
    pub fn vod_note(&self) -> Option<String> {
        let status = self.shared.status.lock();
        if !status.is_active() {
            return None;
        }
        if self.shared.vod_reserved {
            status.vod_warning.clone()
        } else {
            Vod::Off.warning(status.service).map(str::to_owned)
        }
    }

    pub fn fail(&self, message: String) {
        self.shared.fail(message);
    }

    /// Observe the exact monotonic host time of RTMP timestamp 0 on each
    /// connection (called immediately too if the first media packet was
    /// already sent).
    pub fn on_media_base(&self, cb: OnMediaBase) {
        let mut slot = self.shared.on_media_base.lock();
        let already = self.shared.media_base_ns.load(Ordering::Acquire);
        if already != i64::MIN {
            cb(Time::from_nanos(already));
        }
        *slot = Some(cb);
    }
    /// Its state and counters now.
    pub fn status(&self) -> StreamStatus {
        let mut status = self.shared.status.lock().clone();
        self.shared.snapshot(&mut status);
        status
    }

    /// How backed up sending is now, 0 to 1, for the governor: read fresh
    /// from the queue without taking the peak `status` reports, so the
    /// status's congestion is unchanged.
    pub fn governor_congestion(&self) -> f64 {
        self.shared.queue.lock().congestion()
    }

    /// Lifecycle probe without cloning strings or gathering full statistics.
    pub fn governor_state(&self) -> StreamState {
        self.shared.status.lock().state
    }

    /// Whether this stream has reached `Live` at least once.
    pub fn has_been_live(&self) -> bool {
        self.shared.was_live.load(Ordering::Acquire)
    }

    /// Stop sending, close the connection and return the final status.
    pub fn stop(mut self) -> StreamStatus {
        self.halt();
        self.status()
    }

    fn halt(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        // Lock/unlock `queue` after setting `stop` so a sender about to sleep
        // in `wait_until` during a reconnect backoff cannot miss the wakeup.
        drop(self.shared.queue.lock());
        self.shared.queued.notify_all();
        let threads = std::mem::take(&mut self.threads);
        if threads.is_empty() {
            self.shared.leave_encoder();
            return;
        }
        let (finished, joined) = std::sync::mpsc::channel();
        let failed = self.shared.clone();
        let _ = isocast_diagnostics::spawn(
            "stream join",
            move || {
                for thread in threads {
                    let _ = thread.join();
                }
                let _ = finished.send(());
            },
            move |why| failed.fail(why),
        );
        if joined.recv_timeout(STOP_GRACE).is_err() {
            if let Some(socket) = self.shared.socket.lock().as_ref() {
                let _ = socket.shutdown(std::net::Shutdown::Both);
            }
            let _ = joined.recv();
        }
        self.shared.leave_encoder();
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.halt();
    }
}

/// Stream `engine`'s program with `settings`, to the server under `key`:
/// video at the canvas rate, and the mix as audio track 0. The engine
/// keeps its canvas while the stream taps it. `id` names the destination
/// in its status (`main` for the `[stream]` section's own).
pub fn start<P: Platform>(
    engine: &Engine<P>,
    id: &str,
    settings: StreamSettings,
    key: String,
    on_change: OnChange,
) -> Result<Stream> {
    start_canvas(engine, CanvasId::Main, id, settings, key, on_change)
}

pub fn start_canvas<P: Platform>(
    engine: &Engine<P>,
    canvas: CanvasId,
    id: &str,
    settings: StreamSettings,
    key: String,
    on_change: OnChange,
) -> Result<Stream> {
    start_canvas_with_peers(engine, canvas, id, settings, key, on_change, None)
}

pub fn start_canvas_with_peers<P: Platform>(
    engine: &Engine<P>,
    canvas: CanvasId,
    id: &str,
    settings: StreamSettings,
    key: String,
    on_change: OnChange,
    peer_active: Option<PeerActive>,
) -> Result<Stream> {
    let spec = StreamSpec::of_canvas(engine, canvas, settings)?;
    let server = spec
        .settings
        .server()
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    let settings = &spec.settings;
    let mut status = StreamStatus::offline(settings, true);
    status.canvas = canvas;
    status.id = id.to_string();
    status.state = StreamState::Connecting;
    (status.width, status.height, status.fps) = (spec.width, spec.height, spec.fps);
    status.since = Some(now());
    let shared = Arc::new(Shared {
        control: engine.control().clone(),
        vod_reserved: settings.service == StreamService::Twitch && engine.setup().wants_vod_audio(),
        audio_kbps: settings.audio_bitrate_kbps,
        stop: AtomicBool::new(false),
        queue: Mutex::new(SendQueue::covered_by(engine.control().cover().clone())),
        queued: Condvar::new(),
        subscription: Mutex::new(None),
        tap_audio_dropped: AtomicU64::new(0),
        video_kbps: AtomicU32::new(settings.video_bitrate_kbps),
        frames_sent: AtomicU64::new(0),
        bytes_sent: AtomicU64::new(0),
        ended: Mutex::new(None),
        socket: Mutex::new(None),
        next_retry: Mutex::new(None),
        was_live: AtomicBool::new(false),
        peer_active,
        status: Mutex::new(status.clone()),
        started: Instant::now(),
        on_change,
        media_base_ns: AtomicI64::new(i64::MIN),
        on_media_base: Mutex::new(None),
    });
    let subscription = engine.canvas_encoders(canvas)?.subscribe_canvas(
        engine,
        canvas,
        &spec.encoder(),
        "the stream",
        shared.clone(),
    )?;
    *shared.subscription.lock() = Some(subscription);
    (shared.on_change)(&status);
    // The sender keeps pace with the program, ahead of background work.
    let sending = {
        let shared = shared.clone();
        let platform = engine.platform().clone();
        thread::Builder::new()
            .name("stream send".into())
            .spawn(move || {
                platform.real_time_thread();
                let _awake = platform.keep_awake("Isocast is live");
                if shared.vod_reserved {
                    shared.control.vod_outputs.fetch_add(1, Ordering::AcqRel);
                }
                if let Err(message) = isocast_diagnostics::contain("stream sender", || {
                    send(&shared, &spec, &server, &key)
                }) {
                    shared.fail(message);
                }
                if shared.vod_reserved {
                    shared.control.vod_outputs.fetch_sub(1, Ordering::AcqRel);
                }
                // The encoder stops with the stream, unless another output
                // uses it.
                shared.leave_encoder();
            })
    };
    let sending = match sending {
        Ok(sending) => sending,
        Err(err) => {
            shared.leave_encoder();
            return Err(err.into());
        }
    };
    Ok(Stream {
        shared,
        threads: vec![sending],
    })
}

impl Sink for Shared {
    fn wants_vod(&self) -> bool {
        self.vod_reserved
    }

    fn missed(&self, frames: u64) {
        self.queue.lock().dropped(frames);
    }

    fn encoder_dropped(&self, frames: u64) {
        self.queue.lock().dropped(frames);
    }

    fn keyframe_requested(&self, at: Time, cover: u64) {
        self.queue.lock().start_at(at, cover);
    }

    fn push(&self, ready: &[Media]) {
        if self.stopping() {
            return;
        }
        let mut queue = self.queue.lock();
        for media in ready {
            queue.push(media);
        }
        drop(queue);
        self.queued.notify_all();
    }

    fn ended(&self, ended: &Ended) {
        *self.ended.lock() = Some(ended.clone());
        drop(self.queue.lock());
        self.queued.notify_all();
    }
}

/// Both AAC encoders get the same gap fill and overlap trim. Pair their
/// frames before interleaving: a send queue can only admit, discard or
/// rebase them together. Replay and single-track outputs use only `data`.
struct AudioTrack<E> {
    live: E,
    /// None while no subscriber needs it. Latch an error rather than
    /// repeatedly creating an encoder on the realtime thread.
    vod: Option<Result<E, ()>>,
    start: Option<Time>,
    fed: i64,
    frames: i64,
    /// First safe PCM sample. AAC-LC's overlapping analysis windows
    /// can reach a frame back across the cut, even after encoder delay.
    cover: u64,
    first_sample: i64,
}

impl<E: AudioEncoder> AudioTrack<E> {
    fn new(live: E) -> Self {
        Self {
            live,
            vod: None,
            start: None,
            fed: 0,
            frames: 0,
            cover: 0,
            first_sample: 0,
        }
    }

    /// A Twitch subscriber can join an encoder already serving replay or
    /// another destination. Prime just the outstanding PCM and a few AAC
    /// frames of history with silence. The next keyframe gate discards
    /// this pre-roll, and no prior live audio enters the archive.
    fn join(&self, mut encoder: E) -> Result<E> {
        anyhow::ensure!(encoder.delay() == self.live.delay(), "different AAC delays");
        let discard = self.frames.min(4);
        let samples = self.fed - (self.frames - discard) * AAC_FRAME;
        anyhow::ensure!(
            (0..=16 * AAC_FRAME).contains(&samples),
            "unexpected AAC latency"
        );
        if samples != 0 {
            let silence = vec![0.; samples as usize * CHANNELS as usize];
            let warm = encoder.encode(&silence)?;
            anyhow::ensure!(warm.len() as i64 == discard, "AAC priming mismatch");
        }
        Ok(encoder)
    }

    fn add(
        &mut self,
        mut samples: &[f32],
        mut vod: Option<&[f32]>,
        pts: Time,
        cover: u64,
        create: impl FnOnce() -> Result<E>,
        order: &mut Interleaver,
    ) -> Result<()> {
        if self.cover != cover {
            self.cover = cover;
            self.first_sample = self.fed + AAC_FRAME;
        }
        if vod.is_none() {
            self.vod = None;
        } else if self.vod.is_none() {
            self.vod = Some(create().and_then(|encoder| self.join(encoder)).map_err(|err| {
                isocast_diagnostics::diagnostic!("warn"; "could not start Twitch VOD AAC: {err:#}");
            }));
        }
        let start = *self.start.get_or_insert(pts);
        let at = pts.ticks_since(start, SAMPLE_RATE);
        if at > self.fed + AUDIO_JITTER {
            // A long encoder stall must not allocate the whole silence gap.
            let silence = [0.0; AAC_FRAME as usize * CHANNELS as usize];
            while self.fed < at {
                let frames = (at - self.fed).min(AAC_FRAME) as usize;
                let chunk = &silence[..frames * CHANNELS as usize];
                self.feed(chunk, Some(chunk), order)?;
            }
        } else if at < self.fed - AUDIO_JITTER {
            let skip = ((self.fed - at) as usize * CHANNELS as usize).min(samples.len());
            samples = &samples[skip..];
            vod = vod.map(|v| &v[skip..]);
        }
        if !samples.is_empty() {
            self.feed(samples, vod, order)?;
        }
        Ok(())
    }

    fn feed(
        &mut self,
        samples: &[f32],
        vod: Option<&[f32]>,
        order: &mut Interleaver,
    ) -> Result<()> {
        let start = self.start.expect("started");
        let live = self.live.encode(samples)?;
        let mut archive = Vec::new();
        if let (Some(Ok(encoder)), Some(vod)) = (&mut self.vod, vod) {
            match encoder.encode(vod) {
                Ok(frames)
                    if frames.len() == live.len() && frames.iter().all(|f| !f.is_empty()) =>
                {
                    archive = frames;
                }
                failure => {
                    // The sender reports the missing paired frame in status
                    // and as an event. Keep live and other subscribers going.
                    let why = failure
                        .err()
                        .map_or_else(|| "AAC frame mismatch".into(), |e| format!("{e:#}"));
                    isocast_diagnostics::diagnostic!("warn"; "Twitch VOD AAC failed: {why}");
                    self.vod = Some(Err(()));
                }
            }
        }
        let mut archive = archive.into_iter();
        for frame in live {
            // Frame n holds the audio from sample n·1024 − delay.
            let first = self.frames * AAC_FRAME - i64::from(self.live.delay());
            let ts =
                Time::from_nanos(start.as_nanos() + first * 1_000_000_000 / i64::from(SAMPLE_RATE));
            order.push(Media {
                cover: if first < self.first_sample {
                    0
                } else {
                    self.cover
                },
                ts,
                kind: Kind::Audio,
                data: frame,
                vod: archive.next().map(Into::into),
                config: None,
            });
            self.frames += 1;
        }
        self.fed += (samples.len() / CHANNELS as usize) as i64;
        Ok(())
    }
}

/// Puts audio and video in time order. The mix runs a little behind the
/// picture, so video waits for audio of the same time (up to
/// [`INTERLEAVE_WAIT`]).
#[derive(Default)]
pub(crate) struct Interleaver {
    video: VecDeque<Media>,
    audio: VecDeque<Media>,
    /// The newest time seen.
    latest: Option<Time>,
}

impl Interleaver {
    pub(crate) fn push(&mut self, media: Media) {
        self.latest = Some(self.latest.map_or(media.ts, |t| t.max(media.ts)));
        match media.kind {
            Kind::Audio => self.audio.push_back(media),
            Kind::Video { .. } => self.video.push_back(media),
        }
    }

    /// Everything that can go out now, oldest first.
    pub(crate) fn release(&mut self) -> Vec<Media> {
        let mut out = Vec::new();
        let Some(latest) = self.latest else {
            return out;
        };
        let overdue = |media: &Media| media.ts + INTERLEAVE_WAIT <= latest;
        loop {
            let video = match (self.video.front(), self.audio.front()) {
                (Some(v), Some(a)) => v.ts <= a.ts,
                (Some(v), None) if overdue(v) => true,
                (None, Some(a)) if overdue(a) => false,
                _ => break,
            };
            let queue = if video {
                &mut self.video
            } else {
                &mut self.audio
            };
            out.extend(queue.pop_front());
        }
        out
    }
}

/// Reconnect delay for 1-based `attempt`. An explicit `delay_seconds` keeps
/// its fixed spacing; otherwise gaps grow 2 s, 4 s, 8 s, 16 s, 30 s with small
/// jitter (±10%, clamped to [2 s, 30 s]).
fn reconnect_delay(
    attempt: u32,
    explicit_delay_seconds: Option<u32>,
    jitter_unit: f64,
) -> Duration {
    if let Some(seconds) = explicit_delay_seconds {
        return Duration::from_secs(seconds.into());
    }
    let exp = attempt.saturating_sub(1).min(4);
    let base_ms =
        (DEFAULT_RECONNECT_INITIAL_MS.saturating_mul(1u64 << exp)).min(DEFAULT_RECONNECT_MAX_MS);
    let delta = (base_ms as f64 * 0.10 * jitter_unit.clamp(-1.0, 1.0)).round() as i64;
    let ms = (base_ms as i64 + delta).clamp(
        DEFAULT_RECONNECT_INITIAL_MS as i64,
        DEFAULT_RECONNECT_MAX_MS as i64,
    ) as u64;
    Duration::from_millis(ms)
}

/// A fresh value in [-1.0, 1.0] for small reconnect jitter without extra
/// dependencies.
fn jitter_unit() -> f64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let hash = RandomState::new().build_hasher().finish();
    let unit = (hash as f64) / (u64::MAX as f64);
    unit * 2.0 - 1.0
}

/// Connect, send, and reconnect, until the stream stops, fails, or the
/// program ends.
fn send(shared: &Shared, spec: &StreamSpec, server: &ServerUrl, key: &str) {
    let reconnect = &spec.settings.reconnect;
    let mut was_live = false;
    // Attempts since the server last accepted the stream.
    let mut attempts = 0u32;
    // Consecutive active server refusals (rejected key, stream not allowed)
    // after having been live.
    let mut refusals = 0u32;
    // Connections in a row that dropped within `STABLE`: a server that
    // accepts the stream and drops it at once would otherwise be retried
    // forever.
    let mut short_lived = 0u32;
    // Until a connection has stayed up, a server that accepted every
    // connection (none failed) and dropped each of them (more than one) is
    // probably refusing the key; one that went away in between is not.
    let mut was_stable = false;
    let mut unreachable = false;
    // Start of the current continuous outage (reset once a connection stays
    // up for `STABLE`).
    let mut outage_started: Option<Instant> = None;
    let outcome = loop {
        if shared.stopping() {
            break Ok(());
        }
        let result = rtmp::Connection::publish(
            server,
            key,
            CONNECT_TIMEOUT,
            &shared.stop,
            shared.vod_reserved,
        )
        .with_context(|| format!("could not stream to {server}"));
        let (error, refused) = match result {
            Ok(mut connection) => {
                if shared.stopping() || program_ended(shared) {
                    break Ok(());
                }
                was_live = true;
                shared.was_live.store(true, Ordering::Release);
                shared.queue.lock().restart();
                shared.request_keyframe();
                let connected = Instant::now();
                let cut = connection.socket().ok().map(Arc::new);
                *shared.socket.lock() = cut.clone();
                attempts = 0;
                refusals = 0;
                // The cancellation handle belongs to this connection only.
                // Never take the queue, socket or stream locks in the hook.
                let output = shared.control.cover().output(
                    "the RTMP sender",
                    Some(Box::new(move || {
                        if let Some(socket) = &cut {
                            let _ = socket.shutdown(std::net::Shutdown::Both);
                        }
                    })),
                );
                let result = publish(&mut connection, shared, spec, &output);
                if output.cancelled() {
                    // A partial RTMP message cannot be abandoned in-band.
                    // Replace this connection immediately, even if automatic
                    // network retries are off; other destinations stay live.
                    *shared.socket.lock() = None;
                    shared.queue.lock().disconnect();
                    shared.set_state(
                        StreamState::Reconnecting,
                        Some("Cover interrupted a stalled write".into()),
                    );
                    continue;
                }
                if connected.elapsed() >= STABLE {
                    short_lived = 0;
                    was_stable = true;
                    outage_started = None;
                } else {
                    short_lived += 1;
                }
                if result.is_ok() {
                    connection.close(key);
                }
                *shared.socket.lock() = None;
                let msg = match result {
                    Ok(()) => break Ok(()),
                    Err(err) if !was_stable && !unreachable && short_lived >= 2 => format!(
                        "the connection to {server} dropped {:.0} s after the server accepted \
                         the stream: {err:#} (a server that drops each stream it accepts is \
                         usually refusing the stream key; check the key, `isocast stream key \
                         set`, and stream.server)",
                        connected.elapsed().as_secs_f64()
                    ),
                    Err(err) => format!("the connection to {server} dropped: {err:#}"),
                };
                (msg, false)
            }
            Err(err) => {
                let refused = rtmp::is_server_refused(&err);
                if refused {
                    refusals += 1;
                } else {
                    unreachable = true;
                    refusals = 0;
                }
                (format!("{err:#}"), refused)
            }
        };
        let error = redact(&error, key);
        // Stopped while connecting: that's not a failure.
        if shared.stopping() {
            break Ok(());
        }
        // A refused key always fails at once; a network error on the first
        // connection is retried only while another destination is live or
        // connecting.
        if !was_live && (refused || !shared.peer_active()) {
            break Err(error);
        }
        shared.queue.lock().disconnect();
        if !reconnect.enabled || reconnect.max_retries == Some(0) {
            break Err(format!(
                "{error}; not reconnecting (stream.reconnect is off)"
            ));
        }
        let outage = *outage_started.get_or_insert_with(Instant::now);
        if refused {
            let limit = reconnect
                .max_retries
                .map_or(SERVER_REFUSAL_MAX_ATTEMPTS, |max| {
                    max.min(SERVER_REFUSAL_MAX_ATTEMPTS)
                });
            if refusals >= limit {
                break Err(format!(
                    "the server refused the stream {refusals} times in a row: {error}"
                ));
            }
        }
        if let Some(max) = reconnect.max_retries {
            if attempts >= max {
                break Err(format!(
                    "gave up after {attempts} attempts to reconnect \
                     (stream.reconnect.max_retries): {error}"
                ));
            }
            if short_lived >= max {
                break Err(format!(
                    "gave up after the server dropped the stream {short_lived} times in a row \
                     within {} s of accepting it (stream.reconnect.max_retries): {error}",
                    STABLE.as_secs()
                ));
            }
        } else {
            if outage.elapsed() >= DEFAULT_OUTAGE_LIMIT {
                break Err(format!(
                    "gave up after 2 hours of continuous outage trying to reconnect: {error}"
                ));
            }
            if !unreachable && short_lived >= DEFAULT_SHORT_LIVED_MAX {
                break Err(format!(
                    "gave up after the server dropped the stream {short_lived} times in a row \
                     within {} s of accepting it: {error}",
                    STABLE.as_secs()
                ));
            }
        }
        attempts += 1;
        let delay = reconnect_delay(attempts, reconnect.delay_seconds, jitter_unit());
        let resume = Instant::now() + delay;
        let resume_wall = (Local::now() + chrono::Duration::from_std(delay).unwrap_or_default())
            .to_rfc3339_opts(SecondsFormat::Millis, false);
        *shared.next_retry.lock() = Some((resume, resume_wall));
        shared.set_state(StreamState::Reconnecting, Some(error));
        {
            let mut queue = shared.queue.lock();
            while !shared.stopping() && !program_ended(shared) {
                if shared.queued.wait_until(&mut queue, resume).timed_out() {
                    break;
                }
            }
        }
        *shared.next_retry.lock() = None;
        if shared.stopping() || program_ended(shared) {
            break Ok(());
        }
    };
    // The encoder stops with the stream.
    shared.stop.store(true, Ordering::SeqCst);
    let ended = shared.ended.lock().clone();
    match (outcome, ended) {
        (Err(error), _) => shared.set_state(StreamState::Failed, Some(error)),
        (Ok(()), Some(Ended::Failed(error))) => {
            shared.set_state(StreamState::Failed, Some(redact(&error, key)))
        }
        (Ok(()), Some(Ended::Program)) => shared.set_state(
            StreamState::Offline,
            Some("the live engine stopped, and the stream with it".into()),
        ),
        (Ok(()), _) => shared.set_state(StreamState::Offline, None),
    }
}

fn program_ended(shared: &Shared) -> bool {
    shared.ended.lock().is_some()
}

/// Send the queue over `connection` until the stream stops (`Ok`) or the
/// connection fails.
fn publish(
    connection: &mut rtmp::Connection,
    shared: &Shared,
    spec: &StreamSpec,
    output: &CoverOutput,
) -> Result<()> {
    let settings = &spec.settings;
    let mut audio = AudioPublisher {
        vod: Vod::connection(shared.vod_reserved, connection.multitrack),
        sent_config: false,
        last: None,
    };
    let mut requested = shared.control.vod_requested.load(Ordering::Acquire);
    shared.update_vod(audio.vod, requested);
    shared.set_state(StreamState::Live, None);
    connection.send_metadata(&flv::metadata(
        &flv::Metadata {
            width: spec.width,
            height: spec.height,
            fps: spec.fps,
            // What the encoder makes now; a later retune isn't re-announced.
            video_kbps: shared.video_kbps(),
            audio_kbps: settings.audio_bitrate_kbps,
            sample_rate: SAMPLE_RATE,
            channels: CHANNELS,
        },
        audio.vod.sends(),
    ))?;
    let mut base: Option<Time> = None;
    let mut sent_config: Option<Arc<Vec<u8>>> = None;
    let mut next_poll = Instant::now() + POLL_INTERVAL;
    let mut rate = Rate {
        total: Some(shared.bytes_sent.load(Ordering::Relaxed)),
        ..Rate::new()
    };
    let mut counted = connection.bytes_sent;
    loop {
        if output.cancelled() {
            return Ok(());
        }
        let media = {
            let mut queue = shared.queue.lock();
            loop {
                if shared.stopping() {
                    return Ok(());
                }
                if let Some(media) = queue.pop() {
                    break Some(media);
                }
                if queue.is_empty() && program_ended(shared) {
                    return Ok(());
                }
                let timeout = shared.queued.wait_for(&mut queue, POLL_INTERVAL);
                if timeout.timed_out() {
                    break None;
                }
            }
        };
        if let Some(media) = media {
            let first = base.is_none();
            let base = *base.get_or_insert(media.ts);
            if first {
                shared
                    .media_base_ns
                    .store(base.as_nanos(), Ordering::Release);
                if let Some(cb) = shared.on_media_base.lock().as_ref() {
                    cb(base);
                }
            }
            let timestamp = |ts: Time| {
                let ms = (ts.as_nanos() - base.as_nanos()).max(0) + 500_000;
                (ms / 1_000_000) as u32
            };
            match media.kind {
                Kind::Video { keyframe } => {
                    let timestamp = timestamp(media.ts);
                    // This frame has left the queue, but a failed header
                    // or payload write means it never made it on air.
                    let lost = |_: &anyhow::Error| {
                        if !shared.stopping() {
                            shared.queue.lock().outage_frames += 1;
                        }
                    };
                    if keyframe
                        && let Some(config) = &media.config
                        && sent_config
                            .as_ref()
                            .is_none_or(|old| !Arc::ptr_eq(old, config))
                    {
                        let Some(_write) = output.begin(media.cover) else {
                            continue;
                        };
                        connection
                            .send_video(timestamp, &flv::avc_sequence_header(config))
                            .inspect_err(lost)?;
                        sent_config = Some(config.clone());
                    }
                    // Nothing decodes before the configuration.
                    if sent_config.is_some() {
                        let body = flv::avc_frame(keyframe, 0, &media.data);
                        let Some(write) = output.begin(media.cover) else {
                            continue;
                        };
                        connection.send_video(timestamp, &body).inspect_err(lost)?;
                        write.shown();
                        rate.video += media.data.len() as u64;
                        shared.frames_sent.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Kind::Audio => {
                    let before = audio.vod;
                    let sent = audio.send_current(&media, output, |at, body| {
                        connection.send_audio(timestamp(at), body)
                    });
                    if before != audio.vod && !shared.stopping() {
                        shared.update_vod(audio.vod, requested);
                    }
                    rate.audio += sent?;
                }
            }
        }
        shared
            .bytes_sent
            .fetch_add(connection.bytes_sent - counted, Ordering::Relaxed);
        counted = connection.bytes_sent;
        if Instant::now() >= next_poll {
            next_poll = Instant::now() + POLL_INTERVAL;
            let now_requested = shared.control.vod_requested.load(Ordering::Acquire);
            if now_requested != requested {
                requested = now_requested;
                shared.update_vod(audio.vod, requested);
            }
            connection.poll()?;
        }
        if rate.since.elapsed() >= RATE_INTERVAL {
            rate.publish(shared);
        }
    }
}

/// Media sent since the last report of the bitrates.
struct Rate {
    since: Instant,
    video: u64,
    audio: u64,
    /// Everything sent (`Shared::bytes_sent`) at the last report.
    total: Option<u64>,
    /// Consecutive measured seconds above the target, reset on recovery.
    overshoot_seconds: f64,
}

impl Rate {
    fn new() -> Self {
        Self {
            since: Instant::now(),
            video: 0,
            audio: 0,
            total: None,
            overshoot_seconds: 0.0,
        }
    }

    /// Put the bitrates since the last report into the status.
    fn publish(&mut self, shared: &Shared) {
        let seconds = self.since.elapsed().as_secs_f64();
        let kbps = |bytes: u64| bytes as f64 * 8.0 / seconds / 1000.0;
        let total = shared.bytes_sent.load(Ordering::Relaxed);
        let congestion = shared.queue.lock().take_peak();
        let target = shared.video_kbps();
        let mut status = shared.status.lock();
        if status.state != StreamState::Live {
            return;
        }
        // Overshoot is measured against what the encoder was told.
        status.target_video_kbps = target;
        status.video_kbps = kbps(self.video);
        status.audio_kbps = kbps(self.audio);
        if let Some(before) = self.total {
            status.total_kbps = kbps(total - before);
        }
        status.congestion = congestion;
        if status.video_kbps > f64::from(status.target_video_kbps) * 1.3 {
            self.overshoot_seconds += seconds;
        } else {
            self.overshoot_seconds = 0.0;
        }
        let was_warning = status.bitrate_warning.is_some();
        if self.overshoot_seconds >= 5.0 {
            // Keep the message stable during this episode so clients warn once.
            status.bitrate_warning.get_or_insert_with(|| {
                String::from(
                    "the stream's sent video bitrate has exceeded 130% of its target for 5 s; \
                 reduce scene motion or stream resolution",
                )
            });
        } else {
            status.bitrate_warning = None;
        }
        let changed = was_warning != status.bitrate_warning.is_some();
        let update = changed.then(|| {
            shared.snapshot(&mut status);
            status.clone()
        });
        drop(status);
        if let Some(update) = update {
            (shared.on_change)(&update);
        }
        *self = Self {
            total: Some(total),
            overshoot_seconds: self.overshoot_seconds,
            ..Self::new()
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn media(ms: i64, kind: Kind) -> Media {
        Media {
            cover: 0,
            ts: Time::from_nanos(ms * 1_000_000),
            kind,
            data: Vec::new(),
            vod: None,
            config: None,
        }
    }

    #[test]
    fn cover_during_the_audio_header_cancels_both_payloads() {
        let gate = Arc::new(crate::cover::Cover::default());
        let output = gate.output("test stream", None);
        let mut publisher = AudioPublisher {
            vod: Vod::connection(true, Some(true)),
            sent_config: false,
            last: None,
        };
        let mut packet = media(10, Kind::Audio);
        packet.data = vec![1];
        packet.vod = Some(Arc::from([2]));
        let mut writes = 0;
        let sent = publisher
            .send_current(&packet, &output, |_, _| {
                writes += 1;
                gate.on(packet.ts, true);
                Ok(())
            })
            .unwrap();
        assert_eq!((writes, sent), (1, 0));
        assert!(!publisher.sent_config);
        packet.cover = gate.times();
        publisher
            .send_current(&packet, &output, |_, _| {
                writes += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(writes, 5);
        // The next cut leaves several AAC packets unsent. Both tracks
        // drain the decoder's overlap exactly one frame after the old mix.
        gate.off(packet.ts);
        gate.on(packet.ts, true);
        let previous = packet.ts;
        packet.ts = previous.add_ticks(5 * AAC_FRAME as u64, SAMPLE_RATE);
        packet.cover = gate.times();
        let mut payloads = Vec::new();
        publisher
            .send_current(&packet, &output, |at, body| {
                payloads.push((at.ticks_since(previous, SAMPLE_RATE), body.to_vec()));
                Ok(())
            })
            .unwrap();
        assert_eq!(payloads.len(), 4);
        assert_eq!(payloads[0].0, AAC_FRAME);
        assert_eq!(payloads[1].0, AAC_FRAME);
        assert_eq!(payloads[0].1[2..], payloads[1].1[7..]);
        assert_eq!(payloads[2], (5 * AAC_FRAME, flv::aac_frame(&[1], CHANNELS)));
        assert_eq!(payloads[3], (5 * AAC_FRAME, flv::vod_aac(false, &[2])));
    }

    #[test]
    fn vod_reconnect_repeats_both_headers_while_other_outputs_stay_byte_identical() {
        let mut packet = media(10, Kind::Audio);
        packet.data = vec![31, 32];
        packet.vod = Some(Arc::from([45, 46]));
        let publish = |reserved: bool| {
            let mut audio = AudioPublisher {
                vod: Vod::connection(reserved, Some(true)),
                sent_config: false,
                last: None,
            };
            let mut sent = Vec::new();
            for _ in 0..2 {
                let bytes = audio
                    .send(&packet, |body| {
                        sent.push(body.to_vec());
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(bytes, if reserved { 4 } else { 2 });
            }
            sent
        };
        let legacy = vec![
            vec![0xaf, 0, 0x11, 0x90],
            vec![0xaf, 1, 31, 32],
            vec![0xaf, 1, 31, 32],
        ];
        assert_eq!(publish(false), legacy);
        let both = publish(true);
        assert_eq!(both, publish(true));
        assert_eq!(both.len(), 6);
        assert_eq!(
            [&both[0], &both[2], &both[4]],
            [&legacy[0], &legacy[1], &legacy[2]]
        );
        assert_eq!(both[1], b"\x95\x00mp4a\x01\x11\x90");
        assert_eq!(both[3], b"\x95\x01mp4a\x01\x2d\x2e");
        assert_eq!(both[5], both[3]);
    }

    #[test]
    fn vod_failures_warn_and_never_substitute_live_aac_for_missing_archive_audio() {
        let warning = |vod: Vod| vod.warning(StreamService::Twitch).unwrap();
        assert!(warning(Vod::Off).contains("next stream start"));
        assert!(
            Vod::Off
                .warning(StreamService::Custom)
                .unwrap()
                .contains("only works on Twitch")
        );
        assert!(warning(Vod::connection(true, None)).contains("did not confirm"));
        let mut packet = media(10, Kind::Audio);
        packet.data = vec![7];
        for support in [Some(true), Some(false)] {
            let mut audio = AudioPublisher {
                vod: Vod::connection(true, support),
                sent_config: false,
                last: None,
            };
            let mut sent = Vec::new();
            audio
                .send(&packet, |body| {
                    sent.push(body.to_vec());
                    Ok(())
                })
                .unwrap();
            assert_eq!(sent, [vec![0xaf, 0, 0x11, 0x90], vec![0xaf, 1, 7]]);
            assert!(warning(audio.vod).contains("IS going into the VOD"));
            assert_eq!(
                audio.vod,
                if support == Some(false) {
                    Vod::Refused
                } else {
                    Vod::EncodeFailed
                }
            );
        }
        packet.vod = Some(Arc::from([9]));
        let mut audio = AudioPublisher {
            vod: Vod::Sending,
            sent_config: false,
            last: None,
        };
        assert!(
            audio
                .send(&packet, |body| {
                    anyhow::ensure!(body[0] != 0x95, "lost the VOD track");
                    Ok(())
                })
                .is_err()
        );
        assert_eq!(audio.vod, Vod::SendFailed);
        assert!(warning(audio.vod).contains("IS going into the VOD"));
    }

    #[test]
    fn vod_and_live_share_frame_boundaries_through_gaps_overlaps_and_a_late_join() {
        // Encode each stereo frame as its first channel, one byte per
        // sample, so the exact offsets and gaps are observable.
        #[derive(Default)]
        struct Pcm(VecDeque<u8>);
        impl AudioEncoder for Pcm {
            fn delay(&self) -> u32 {
                128
            }
            fn encode(&mut self, samples: &[f32]) -> Result<Vec<Vec<u8>>> {
                self.0.extend(samples.iter().step_by(2).map(|s| *s as u8));
                let mut out = Vec::new();
                while self.0.len() >= 1024 {
                    out.push(self.0.drain(..1024).collect());
                }
                Ok(out)
            }
        }
        let mut track = AudioTrack::new(Pcm::default());
        let mut order = Interleaver::default();
        let epoch = Time::from_nanos(100_000_000);
        track
            .add(
                &[1.; 2 * 6000],
                None,
                epoch,
                0,
                || panic!("unused encoder"),
                &mut order,
            )
            .unwrap();
        for (at, count, value) in [(6000, 1200, 2), (8400, 1600, 4), (9600, 1664, 6)] {
            track
                .add(
                    &vec![value as f32; 2 * count],
                    Some(&vec![(value + 1) as f32; 2 * count]),
                    epoch.add_ticks(at, SAMPLE_RATE),
                    1,
                    || Ok(Pcm::default()),
                    &mut order,
                )
                .unwrap();
        }
        assert_eq!(order.audio.len(), 11);
        for (i, packet) in order.audio.iter().enumerate() {
            // Include priming and the last AAC window overlapping the old mix.
            assert_eq!(packet.cover, u64::from(i * 1024 >= 6000 + 128 + 1024));
            assert_eq!(
                packet.ts.ticks_since(epoch, SAMPLE_RATE),
                i as i64 * 1024 - 128
            );
            if i < 5 {
                assert!(packet.vod.is_none());
                continue;
            }
            for (j, (&live, &vod)) in packet
                .data
                .iter()
                .zip(packet.vod.as_deref().unwrap())
                .enumerate()
            {
                assert_eq!(
                    (live, vod),
                    match i * 1024 + j {
                        ..6000 => (1, 0),
                        6000..7200 => (2, 3),
                        7200..8400 => (0, 0),
                        8400..10000 => (4, 5),
                        _ => (6, 7),
                    }
                );
            }
        }
    }

    #[test]
    fn outage_time_accumulates_across_attempts_and_freezes_on_stop() {
        let mut status: StreamStatus = serde_json::from_value(serde_json::json!({
            "state": "connecting", "service": "twitch", "server": "", "key_set": true
        }))
        .unwrap();
        update_elapsed(&mut status, 2.0);
        status.state = StreamState::Live;
        update_elapsed(&mut status, 10.0);
        status.state = StreamState::Reconnecting;
        update_elapsed(&mut status, 12.0);
        update_elapsed(&mut status, 15.0);
        assert_eq!(status.outage_seconds, 5.0);
        status.state = StreamState::Live;
        update_elapsed(&mut status, 30.0);
        status.state = StreamState::Reconnecting;
        update_elapsed(&mut status, 31.5);
        status.state = StreamState::Offline;
        update_elapsed(&mut status, 80.0);
        assert_eq!(status.elapsed_seconds, 31.5);
        assert_eq!(status.outage_seconds, 6.5);
    }

    #[test]
    fn video_waits_for_audio_of_the_same_time() {
        let mut order = Interleaver::default();
        for ms in [0, 33, 66, 100] {
            order.push(media(ms, Kind::Video { keyframe: ms == 0 }));
        }
        assert!(order.release().is_empty());
        order.push(media(-40, Kind::Audio));
        order.push(media(-19, Kind::Audio));
        order.push(media(2, Kind::Audio));
        order.push(media(23, Kind::Audio));
        order.push(media(45, Kind::Audio));
        let times: Vec<i64> = order
            .release()
            .iter()
            .map(|m| m.ts.as_nanos() / 1_000_000)
            .collect();
        assert_eq!(times, [-40, -19, 0, 2, 23, 33, 45]);
        // Without audio, video goes out a second late.
        order.push(media(1066, Kind::Video { keyframe: false }));
        let times: Vec<i64> = order
            .release()
            .iter()
            .map(|m| m.ts.as_nanos() / 1_000_000)
            .collect();
        assert_eq!(times, [66]);
    }

    #[test]
    fn the_key_never_shows() {
        assert_eq!(
            redact(
                "NetStream.Publish.BadName (live_123_abc in use)",
                "live_123_abc"
            ),
            "NetStream.Publish.BadName (<stream key> in use)"
        );
        assert_eq!(redact("no key here", ""), "no key here");
    }

    #[test]
    fn reconnect_delay_grows_with_jitter_and_honors_explicit_delay() {
        // Explicit delay keeps its exact meaning.
        for attempt in 1..=8 {
            assert_eq!(
                reconnect_delay(attempt, Some(7), 0.8),
                Duration::from_secs(7)
            );
        }
        // Default schedule grows 2 s -> 4 s -> 8 s -> 16 s -> 30 s with zero jitter.
        let expected = [2_000, 4_000, 8_000, 16_000, 30_000, 30_000];
        for (i, ms) in expected.iter().enumerate() {
            assert_eq!(
                reconnect_delay((i + 1) as u32, None, 0.0),
                Duration::from_millis(*ms)
            );
        }
        // Jitter stays within ±10% and clamped to [2 s, 30 s].
        assert_eq!(reconnect_delay(1, None, -1.0), Duration::from_millis(2_000));
        assert_eq!(reconnect_delay(1, None, 1.0), Duration::from_millis(2_200));
        assert_eq!(reconnect_delay(3, None, -1.0), Duration::from_millis(7_200));
        assert_eq!(reconnect_delay(3, None, 1.0), Duration::from_millis(8_800));
        assert_eq!(
            reconnect_delay(5, None, -1.0),
            Duration::from_millis(27_000)
        );
        assert_eq!(reconnect_delay(5, None, 1.0), Duration::from_millis(30_000));
    }

    #[test]
    fn server_refused_is_detected_through_anyhow_context() {
        let refused: anyhow::Error = rtmp::ServerRefused("bad key".into()).into();
        let wrapped = refused.context("could not stream to rtmp://127.0.0.1/live");
        assert!(rtmp::is_server_refused(&wrapped));
        let net = anyhow::anyhow!("connection refused").context("could not stream");
        assert!(!rtmp::is_server_refused(&net));
    }
}
