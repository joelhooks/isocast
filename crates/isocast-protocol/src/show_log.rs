//! Show log: markers while streaming or recording, post-stream summaries, and
//! YouTube-ready chapter lists across stream and recording clocks.
//!
//! A show begins with the first active output (stream or recording) and ends
//! when the last active output stops. Events are persisted to an append-only
//! `.jsonl` file beside the engine's setup state so crashes preserve the log.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::CanvasId;
use crate::stream::StreamService;

/// Default maximum number of finished/interrupted shows retained on disk before
/// older show logs are pruned. Live shows are never pruned.
pub const MAX_SAVED_SHOWS: usize = 100;

/// Default maximum shows returned by `show_list` when `limit` is omitted.
pub const DEFAULT_LIST_LIMIT: usize = 20;

/// Maximum `limit` accepted by `show_list`.
pub const MAX_LIST_LIMIT: usize = 200;

/// Default minimum chapter length in seconds (YouTube's minimum chapter rule).
pub const DEFAULT_MIN_CHAPTER_SECONDS: f64 = 10.0;

/// Outages up to this length keep one continuous VOD section (matching Twitch's
/// 90-second Disconnect Protection window); longer outages start a new section.
pub const DISCONNECT_PROTECTION_SECONDS: f64 = 90.0;

/// Lifecycle state of a show log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ShowStatus {
    /// At least one stream or recording in this show is still active.
    Live,
    /// All streams and recordings in this show stopped cleanly.
    Finished,
    /// The engine exited or crashed before the show finished; recovered on disk
    /// or closed on the next daemon start.
    Interrupted,
}

/// Parameters for `show_list`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ShowListParams {
    /// Maximum number of shows to return, newest first (1–200; default 20).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// One show in `show_list`'s response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowListItem {
    /// Unique, sortable show identifier to pass to `show_get` or `show_chapters`.
    pub id: String,
    /// Whether this show is currently live, finished cleanly, or interrupted.
    pub status: ShowStatus,
    /// Wall-clock start time (RFC 3339). Offsets inside the show use a monotonic
    /// clock and do not shift if the wall clock changes or crosses midnight.
    pub started_at: String,
    /// Wall-clock end time (RFC 3339); absent while the show is live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
    /// Elapsed length of the show in seconds (monotonic clock).
    pub duration_seconds: f64,
    /// Setup name when the show started, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<String>,
    /// Scene collection id when the show started, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    /// Stream destination clock ids active during this show (e.g. `"main"`, `"youtube"`).
    #[serde(default)]
    pub destinations: Vec<String>,
    /// Recording take clock ids recorded during this show (e.g. `"take-1"`).
    #[serde(default)]
    pub takes: Vec<String>,
    /// Number of markers placed in this show.
    pub marker_count: usize,
    /// Number of main-canvas scene switches recorded in this show.
    pub scene_change_count: usize,
    /// Total dropped video frames across streams and recording files in this show.
    pub dropped_frames: u64,
    /// Number of stream disconnect/reconnect outages observed in this show.
    pub outage_count: u32,
    /// Number of warnings recorded during this show.
    pub warning_count: usize,
}

/// Result of `show_list`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowList {
    /// Shows ordered newest first (any currently live show appears first).
    pub shows: Vec<ShowListItem>,
    /// Total shows currently available (saved on disk plus any live show).
    pub total: usize,
    /// Maximum finished/interrupted shows kept on disk before older logs are pruned.
    pub retention_limit: usize,
}

/// Parameters for `show_get`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ShowGetParams {
    /// Show id from `show_list`; omit for the live show or, when idle, the most
    /// recent show.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub show: Option<String>,
}

/// What kind of output clock a [`ShowClockInfo`] represents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ShowClockKind {
    /// A live stream destination (continuous across recording pauses).
    Stream,
    /// A recording take (excludes recording pauses).
    Take,
}

/// One output timeline within a show (a stream destination or a recording take).
/// Pass `id` as `clock` to `show_chapters` to get timestamps aligned to this output.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowClockInfo {
    /// Clock id to pass to `show_chapters { clock }` (e.g. `"main"`, `"youtube"`,
    /// `"vertical:main"`, or `"take-1"`). Destinations named like takes use
    /// a `stream/` prefix (e.g. `"stream/take-1"`).
    pub id: String,
    /// Whether this clock belongs to a stream destination or a recording take.
    pub kind: ShowClockKind,
    /// Human-readable label for this output (e.g. `"main (twitch)"` or `"Take 1"`).
    pub label: String,
    /// Which canvas this output carried (`main`, `vertical`, or a custom canvas id).
    #[serde(default, skip_serializing_if = "CanvasId::is_main")]
    pub canvas: CanvasId,
    /// When this output's clock 00:00 began relative to the show's start, in seconds.
    pub start_offset_seconds: f64,
    /// Length of this output's timeline in seconds (for takes, pauses excluded).
    pub duration_seconds: f64,
    /// Total time paused on this take clock in seconds (always 0 for streams).
    #[serde(default)]
    pub paused_seconds: f64,
    /// Streaming service for stream clocks; absent for recording takes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<StreamService>,
    /// Video frames sent over this stream; absent for recording takes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frames_sent: Option<u64>,
    /// Video frames dropped by this output.
    #[serde(default)]
    pub dropped_frames: u64,
    /// Encoded video frames discarded during stream outages (0 for takes).
    #[serde(default)]
    pub outage_frames: u64,
    /// Total seconds spent reconnecting on this stream (0 for takes).
    #[serde(default)]
    pub outage_seconds: f64,
    /// Audio dropouts reported by this output, excluding stream outages.
    #[serde(default)]
    pub audio_dropouts: u64,
    /// Successful reconnects on this stream (0 for takes).
    #[serde(default)]
    pub reconnects: u32,
    /// Path to the take's `.session.json` manifest, for recording takes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<String>,
    /// Project id recorded into, for recording takes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Error or interruption reason if this output did not finish cleanly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_reason: Option<String>,
}

/// Time spent on air in one scene during a show (main canvas).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowSceneTime {
    /// Stable scene id from the setup.
    pub scene: String,
    /// Display name of the scene (falls back to the scene id if unnamed; preserved
    /// even if the scene was deleted mid-show, and updated if renamed mid-show).
    pub name: String,
    /// Total seconds this scene spent on air during the show.
    pub seconds: f64,
    /// How many times this scene went on air (including being on air at show start).
    pub switches: u32,
}

/// A marker placed during a show.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowMarker {
    /// Marker label as recorded.
    pub label: String,
    /// Offset from the show's start, in seconds (after applying `back_seconds` and
    /// clamping to `>= 0`).
    pub time_seconds: f64,
    /// If `back_seconds` was passed when placing this marker, how many seconds back
    /// from the trigger moment it was shifted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub back_seconds: Option<f64>,
    /// Recording take number whose manifest also recorded this marker, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take: Option<u32>,
    /// Offset on that take's timeline in seconds, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take_time_seconds: Option<f64>,
    /// Offset in seconds on each active output clock (`clock_id -> seconds`).
    #[serde(default)]
    pub clocks: BTreeMap<String, f64>,
}

/// A replay clip saved during a show.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowReplay {
    /// Offset from the show's start when the replay was saved, in seconds.
    pub time_seconds: f64,
    /// Saved file path.
    pub path: String,
    /// Playable length of the saved clip, in seconds.
    pub seconds: f64,
    /// Which canvas's replay buffer saved this clip.
    #[serde(default, skip_serializing_if = "CanvasId::is_main")]
    pub canvas: CanvasId,
}

/// Aggregate frame and audio loss counters for a show.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowDrops {
    /// Total dropped video frames across streams and recording files.
    pub total: u64,
    /// Dropped video frames across stream destinations.
    pub stream: u64,
    /// Dropped video frames across recording files.
    pub recording: u64,
    /// Total audio dropouts across streams and recording files, excluding stream outages.
    pub audio_dropouts: u64,
    /// Dropped video frames broken down by output id or recorded file.
    #[serde(default)]
    pub by_output: BTreeMap<String, u64>,
}

/// One stream disconnect/reconnect outage observed during a show.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowOutage {
    /// Stream destination clock id that disconnected (e.g. `"main"`).
    pub destination: String,
    /// Offset from the show's start when the disconnect began, in seconds.
    pub started_at_seconds: f64,
    /// Disconnect start on each active output clock (`clock_id -> seconds`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub clocks: BTreeMap<String, f64>,
    /// Offset from the show's start when the stream reconnected or stopped, in seconds;
    /// absent while still reconnecting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_seconds: Option<f64>,
    /// Length of the outage in seconds.
    pub duration_seconds: f64,
    /// True if the stream reconnected and returned to live; false if it failed,
    /// stopped, or is still reconnecting.
    pub recovered: bool,
    /// Error category when the connection dropped, if any. Private server details are omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A warning logged during a show.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowWarning {
    /// Offset from the show's start when the warning occurred, in seconds.
    pub time_seconds: f64,
    /// Offset in seconds on each active output clock (`clock_id -> seconds`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub clocks: BTreeMap<String, f64>,
    /// Warning message.
    pub message: String,
}

/// A notable alert or engine event logged during a show (such as encoder overload,
/// audio alerts, cover changes, or fired cues).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowAlert {
    /// Offset from the show's start when the event occurred, in seconds.
    pub time_seconds: f64,
    /// Event kind name (e.g. `"encoder_overload"`, `"audio_alert"`, `"cover_changed"`,
    /// `"cue_fired"`).
    pub kind: String,
    /// Human-readable one-line summary of the event.
    pub summary: String,
    /// Optional structured payload associated with the event.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub data: Value,
}

/// Full post-stream (or live) summary returned by `show_get`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowSummary {
    /// Unique show identifier.
    pub id: String,
    /// Whether the show is live, finished cleanly, or interrupted.
    pub status: ShowStatus,
    /// Wall-clock start time (RFC 3339).
    pub started_at: String,
    /// Wall-clock end time (RFC 3339); absent while live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
    /// Total show length in seconds (monotonic clock).
    pub duration_seconds: f64,
    /// Setup name at show start, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<String>,
    /// Scene collection id at show start, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    /// Profile id at show start, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Available output clocks (each stream destination and recording take).
    #[serde(default)]
    pub clocks: Vec<ShowClockInfo>,
    /// Time spent on air per main-canvas scene, ordered by longest duration first.
    #[serde(default)]
    pub scenes: Vec<ShowSceneTime>,
    /// Markers placed during the show, in chronological order.
    #[serde(default)]
    pub markers: Vec<ShowMarker>,
    /// Replays saved during the show, in chronological order.
    #[serde(default)]
    pub replays: Vec<ShowReplay>,
    /// Dropped video frames and audio dropouts across outputs.
    pub dropped_frames: ShowDrops,
    /// Stream outages and reconnects observed during the show.
    #[serde(default)]
    pub outages: Vec<ShowOutage>,
    /// Warnings raised during the show.
    #[serde(default)]
    pub warnings: Vec<ShowWarning>,
    /// Notable alerts and engine events (encoder overload, audio alerts, cover, cues).
    #[serde(default)]
    pub alerts: Vec<ShowAlert>,
    /// Additional notes about the show log (for example, crash recovery or disk-write
    /// fallback).
    #[serde(default)]
    pub notes: Vec<String>,
}

/// Which timeline events contribute to `show_chapters`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChapterSource {
    /// Explicit markers placed with `marker`.
    Markers,
    /// Main-canvas scene switches (labeled with scene display names, not ids).
    Scenes,
}

/// Parameters for `show_chapters`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ShowChaptersParams {
    /// Show id from `show_list`; omit for the live show or, when idle, the most
    /// recent show.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub show: Option<String>,
    /// Output clock whose timestamps to compute: a stream destination id (such as
    /// `"main"`, `"youtube"`, or `"vertical:main"`) or a recording take (such as
    /// `"take-1"`). For a destination named like a take, use `"stream/take-1"`.
    /// Omit to pick `"main"` if present, else the first stream
    /// destination, else the first recording take.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clock: Option<String>,
    /// Which sources contribute chapters: any non-empty subset of `"markers"` and
    /// `"scenes"`. Defaults to `["markers", "scenes"]`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include: Option<Vec<ChapterSource>>,
    /// Minimum chapter length in seconds (default 10, YouTube's minimum). Shorter
    /// scenes merge into the preceding chapter. At the start, the first scene
    /// that lasts this long names the chapter at 00:00.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_seconds: Option<f64>,
}

/// One chapter entry returned by `show_chapters`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowChapter {
    /// Seconds from the start of the chosen clock (or of its VOD section after an
    /// outage longer than 90 seconds).
    pub time_seconds: f64,
    /// Sanitized single-line chapter title (scene display name or marker label).
    pub label: String,
    /// One-based VOD section index; present only when a >90 s stream outage split
    /// the stream into multiple sections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<u32>,
}

/// Result of `show_chapters`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShowChapters {
    /// Resolved show id.
    pub show: String,
    /// Resolved clock id used for the chapter timestamps.
    pub clock: String,
    /// YouTube-ready chapter text (`00:00 Label` lines). Empty when fewer than 3
    /// chapters exist (YouTube ignores lists with fewer than 3 chapters); check
    /// `notes` for the reason.
    pub text: String,
    /// Structured chapter entries in chronological order.
    pub chapters: Vec<ShowChapter>,
    /// Explanations and caveats (fewer than 3 chapters, reconnect gaps, >90 s
    /// section splits, merged short scenes, clamped retroactive markers).
    #[serde(default)]
    pub notes: Vec<String>,
}
