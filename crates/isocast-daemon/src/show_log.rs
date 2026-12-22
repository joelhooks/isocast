//! Append-only show log: markers while streaming or recording, post-stream
//! summaries (`show_get`), and YouTube-ready chapters (`show_chapters`).
//!
//! One `.jsonl` file per show lives in `<setup-root>/shows/` beside the setup
//! library and history journal. Every timestamp inside a show is stored as a
//! signed nanosecond offset from the show's monotonic origin (`Time`), so wall
//! clock adjustments, DST changes, and crossing midnight never skew offsets or
//! durations.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak, mpsc};
use std::time::Duration;

use chrono::{Local, SecondsFormat};
use isocast_engine::Time;
use isocast_protocol::api::{Event, RecordingPause, RpcError};
use isocast_protocol::manifest::{SessionManifest, SessionStatus};
use isocast_protocol::mic_watch::{AudioAlertKind, AudioAlertState};
use isocast_protocol::show_log::{
    ChapterSource, DEFAULT_LIST_LIMIT, DEFAULT_MIN_CHAPTER_SECONDS, DISCONNECT_PROTECTION_SECONDS,
    MAX_LIST_LIMIT, MAX_SAVED_SHOWS, ShowAlert, ShowChapter, ShowChapters, ShowChaptersParams,
    ShowClockInfo, ShowClockKind, ShowDrops, ShowGetParams, ShowList, ShowListItem, ShowListParams,
    ShowMarker, ShowOutage, ShowReplay, ShowSceneTime, ShowStatus, ShowSummary, ShowWarning,
};
use isocast_protocol::stream::{MAIN_DESTINATION, StreamService, StreamState, StreamStatus};
use isocast_protocol::{CanvasId, Setup};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Daemon, State, now};

/// Maximum characters kept in a sanitized YouTube chapter label.
const MAX_CHAPTER_LABEL_CHARS: usize = 100;

/// Maximum warnings stored in one show's summary to bound pathological storms.
const MAX_SHOW_WARNINGS: usize = 500;

/// Maximum notable alerts stored in one show's summary.
const MAX_SHOW_ALERTS: usize = 500;

/// Monotonic sequence counter so two shows started in the same second never collide.
static SHOW_SEQ: AtomicU64 = AtomicU64::new(1);

/// On-disk append-only record (one JSON object per line in `<show-id>.jsonl`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ShowRecord {
    ShowStart {
        version: u32,
        id: String,
        started_at: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        setup: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        collection: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        profile: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        initial_scene: Option<String>,
        #[serde(default)]
        scene_names: BTreeMap<String, String>,
    },
    Heartbeat {
        offset_ns: i64,
    },
    SceneCatalog {
        offset_ns: i64,
        scene_names: BTreeMap<String, String>,
    },
    SceneSwitched {
        offset_ns: i64,
        scene: String,
        name: String,
        #[serde(default, skip_serializing_if = "CanvasId::is_main")]
        canvas: CanvasId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        take: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        take_time_seconds: Option<f64>,
    },
    Marker {
        offset_ns: i64,
        placed_offset_ns: i64,
        label: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        back_seconds: Option<f64>,
        #[serde(default)]
        clamped: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        take: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        take_time_seconds: Option<f64>,
    },
    TakeStart {
        offset_ns: i64,
        clock_id: String,
        take: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        manifest: Option<String>,
    },
    TakePause {
        offset_ns: i64,
        paused: bool,
        elapsed_seconds: f64,
        paused_seconds: f64,
    },
    TakeEnd {
        offset_ns: i64,
        clock_id: String,
        take: u32,
        status: SessionStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_seconds: Option<f64>,
        #[serde(default)]
        dropped_frames: u64,
        #[serde(default)]
        audio_dropouts: u64,
        #[serde(default)]
        errors: Vec<String>,
        #[serde(default)]
        warnings: Vec<String>,
        #[serde(default)]
        by_file_drops: BTreeMap<String, u64>,
    },
    StreamState {
        offset_ns: i64,
        clock_id: String,
        #[serde(default, skip_serializing_if = "CanvasId::is_main")]
        canvas: CanvasId,
        state: StreamState,
        service: StreamService,
        #[serde(default)]
        generation: u64,
        #[serde(flatten)]
        counts: StreamCounts,
        #[serde(default)]
        elapsed_seconds: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    /// Progress at detach and any final count after the slot changed hands.
    /// Neither changes the current sender's state or clock.
    StreamSample {
        generation: u64,
        counts: StreamCounts,
    },
    StreamMediaBase {
        offset_ns: i64,
        clock_id: String,
        connection: u32,
    },
    ReplaySaved {
        offset_ns: i64,
        #[serde(default, skip_serializing_if = "CanvasId::is_main")]
        canvas: CanvasId,
        path: String,
        seconds: f64,
    },
    Warning {
        offset_ns: i64,
        message: String,
    },
    /// Generic notable event record so parallel lanes (`audio_alert`,
    /// `cover_changed`, `cue_fired`, `cue_skipped`, etc.) can append in one line.
    Event {
        offset_ns: i64,
        kind: String,
        summary: String,
        #[serde(default, skip_serializing_if = "Value::is_null")]
        data: Value,
    },
    RecordingStopped {
        offset_ns: i64,
    },
    LogLoss {
        count: u64,
    },
    ShowEnd {
        offset_ns: i64,
        ended_at: String,
        status: ShowStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    #[serde(other)]
    Unknown,
}

/// Bounded snapshot captured on setup changes, never on a sender callback.
#[derive(Debug, Clone, Default)]
pub(crate) struct ShowContext {
    pub setup: Option<String>,
    pub collection: Option<String>,
    pub profile: Option<String>,
    pub current_scene: Option<String>,
    pub covered: bool,
    pub cover_scene: Option<String>,
    pub scene_names: BTreeMap<String, String>,
}

impl ShowContext {
    /// Capture under the guard that installed this setup, before another
    /// revision or output can overtake it. Only copy bounded log fields.
    pub(crate) fn capture(state: &State, covered: bool) -> Self {
        let current = state.file.current();
        let (setup_name, scene_names) = match &state.setup {
            Some(setup) => (Some(small(&setup.name)), scene_name_map(setup)),
            None => (None, BTreeMap::new()),
        };
        Self {
            setup: setup_name,
            collection: current.map(|c| small(&c.collection)),
            profile: current.map(|c| small(&c.profile)),
            current_scene: state.scene.as_deref().map(small),
            covered,
            cover_scene: state
                .setup
                .as_ref()
                .and_then(Setup::cover_scene)
                .map(|s| small(&s.id)),
            scene_names,
        }
    }

    fn visible_scene(&self) -> Option<String> {
        if self.covered {
            Some(self.cover_scene.clone().unwrap_or_else(|| ":black".into()))
        } else {
            self.current_scene.clone()
        }
    }
}

fn scene_name_map(setup: &Setup) -> BTreeMap<String, String> {
    let mut budget = MAX_CATALOG_BYTES;
    setup
        .scenes
        .iter()
        .map_while(|scene| {
            let display = scene
                .name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&scene.id);
            let id = small(&scene.id);
            let display = small(display);
            budget = budget.checked_sub(id.len() + display.len() + 64)?;
            Some((id, display))
        })
        .collect()
}

// Destination ids allow lowercase letters, digits and dashes, but not '/'.
// Preserve ordinary destination clock ids, escaping only the take namespace.
fn stream_clock(slot: &str) -> String {
    if slot
        .strip_prefix("take-")
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    {
        format!("stream/{slot}")
    } else {
        slot.to_owned()
    }
}

// Transport errors can include a private RTMP path, query or server reply.
// Persist only the state category, and apply the same rule reading old logs.
fn stream_error(state: StreamState) -> String {
    match state {
        StreamState::Reconnecting => "connection_lost",
        StreamState::Failed => "stream_failed",
        _ => "stream_stopped",
    }
    .into()
}

fn wall_now() -> String {
    Local::now().to_rfc3339_opts(SecondsFormat::Millis, false)
}

fn new_show_id() -> String {
    let seq = SHOW_SEQ.fetch_add(1, Ordering::Relaxed);
    let stamp = Local::now().format("%Y-%m-%d_%H-%M-%S");
    let pid = std::process::id() & 0xffff;
    format!("{stamp}_{pid:04x}{seq:04x}")
}

fn valid_show_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn round_ms(seconds: f64) -> f64 {
    if !seconds.is_finite() {
        return 0.0;
    }
    (seconds.max(0.0) * 1000.0).round() / 1000.0
}

/// A label that can be printed on one terminal line. Use the same rules
/// before saving, publishing or quoting it in a plan or chapter.
pub(crate) fn clean_label(raw: &str) -> String {
    let mut cleaned = String::with_capacity(raw.len().min(MAX_CHAPTER_LABEL_CHARS * 4));
    let mut prev_space = true;
    for ch in raw.chars() {
        if matches!(ch, '\r' | '\n' | '\t') || ch.is_whitespace() {
            if !prev_space {
                cleaned.push(' ');
                prev_space = true;
            }
        } else if ch.is_control()
            || matches!(
                ch,
                '\u{061C}'
                    | '\u{200E}'
                    | '\u{200F}'
                    | '\u{202A}'..='\u{202E}'
                    | '\u{2066}'..='\u{2069}'
                    | '\u{FEFF}'
            )
        {
            continue;
        } else {
            cleaned.push(ch);
            prev_space = false;
        }
    }
    if cleaned.ends_with(' ') {
        cleaned.pop();
    }
    cleaned
}

/// YouTube additionally limits the length of a chapter label.
pub(crate) fn sanitize_label(raw: &str, fallback: &str) -> String {
    let trimmed = clean_label(raw);
    if trimmed.is_empty() {
        return fallback.to_string();
    }
    let count = trimmed.chars().count();
    if count <= MAX_CHAPTER_LABEL_CHARS {
        return trimmed;
    }
    let mut out: String = trimmed
        .chars()
        .take(MAX_CHAPTER_LABEL_CHARS.saturating_sub(1))
        .collect();
    while out.ends_with(char::is_whitespace) {
        out.pop();
    }
    out.push('…');
    out
}

/// Format seconds as `MM:SS` (< 1 hour) or `H:MM:SS` (>= 1 hour) per YouTube rules.
pub(crate) fn format_timestamp(seconds: f64) -> String {
    let total = seconds.max(0.0).round() as u64;
    let hours = total / 3600;
    let minutes = (total % 3600) / 60;
    let secs = total % 60;
    if hours > 0 {
        format!("{hours}:{minutes:02}:{secs:02}")
    } else {
        format!("{minutes:02}:{secs:02}")
    }
}

fn private_dir(path: &Path) -> std::io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(path)?;
    if !path.symlink_metadata()?.is_dir() {
        return Err(std::io::Error::other("show log path is not a directory"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn open_append(path: &Path) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

fn record_rows(input: impl Read) -> impl Iterator<Item = std::io::Result<ShowRecord>> {
    // Split bytes before UTF-8 decoding: a torn code point must not hide
    // the recovery row appended after it on the next launch.
    BufReader::new(input).split(b'\n').filter_map(|line| {
        let bytes = match line {
            Ok(bytes) => bytes,
            Err(err) => return Some(Err(err)),
        };
        match serde_json::from_slice::<ShowRecord>(&bytes) {
            Ok(ShowRecord::Unknown) | Err(_) => None,
            Ok(row) => Some(Ok(row)),
        }
    })
}

// Recovery retains one row at a time, even after a multi-day show. A read
// error leaves the file alone: never append an end to a partial read.
fn interrupted_at(
    path: &Path,
    takes: &BTreeMap<PathBuf, i64>,
    live: &BTreeMap<String, chrono::DateTime<chrono::FixedOffset>>,
) -> std::io::Result<Option<(i64, String)>> {
    let mut file = File::open(path)?;
    let metadata = file.metadata()?;
    let modified = metadata
        .modified()
        .ok()
        .map(chrono::DateTime::<Local>::from)
        .map(|at| at.fixed_offset());
    // Almost all saved shows are closed. Check their short end row without
    // decoding the entire archive before the writer can accept live rows.
    if metadata.len() > 4096 {
        file.seek(SeekFrom::End(-4096))?;
        for row in record_rows(&file) {
            if matches!(row?, ShowRecord::ShowEnd { .. }) {
                return Ok(None);
            }
        }
        file.rewind()?;
    }
    let mut started = None;
    let mut end_ns = 0i64;
    let mut heartbeat = false;
    let mut streams = BTreeMap::new();
    for row in record_rows(file) {
        let row = row?;
        end_ns = end_ns.max(row_offset(&row));
        match row {
            ShowRecord::ShowEnd { .. } => return Ok(None),
            ShowRecord::ShowStart { started_at, .. } => {
                started = chrono::DateTime::parse_from_rfc3339(&started_at).ok();
            }
            ShowRecord::Heartbeat { .. } => heartbeat = true,
            ShowRecord::TakeStart {
                offset_ns,
                manifest: Some(path),
                ..
            } => {
                // Only use media probed by the engine during recovery. Never
                // open a path supplied by a log, or hold a lock while reading.
                if let Some(&elapsed) = takes.get(Path::new(&path)) {
                    end_ns = end_ns.max(offset_ns.saturating_add(elapsed));
                }
            }
            ShowRecord::StreamState {
                clock_id, state, ..
            } => {
                streams.insert(clock_id, state);
            }
            _ => {}
        }
    }
    let Some(started) = started else {
        return Ok(None);
    };
    // Old quiet streams have only the engine's live-stream checkpoint.
    // Once we have monotonic heartbeats, a wall-clock jump must not extend
    // the show. A recent last write can also date a torn final row.
    if let Some(delta) = modified.and_then(|at| (at - started).num_nanoseconds())
        && delta.saturating_sub(end_ns) <= 5_000_000_000
    {
        end_ns = end_ns.max(delta);
    }
    for (slot, state) in streams {
        if state == StreamState::Live
            && let Some(&at) = live.get(&slot)
            && let Some(delta) = (at - started).num_nanoseconds()
            && (!heartbeat || delta.saturating_sub(end_ns) <= 5_000_000_000)
        {
            end_ns = end_ns.max(delta);
        }
    }
    Ok(started
        .checked_add_signed(chrono::TimeDelta::nanoseconds(end_ns))
        .map(|end| (end_ns, end.to_rfc3339_opts(SecondsFormat::Millis, false))))
}

fn row_offset(row: &ShowRecord) -> i64 {
    match row {
        ShowRecord::ShowStart { .. }
        | ShowRecord::LogLoss { .. }
        | ShowRecord::StreamSample { .. }
        | ShowRecord::Unknown => 0,
        ShowRecord::Marker {
            placed_offset_ns,
            offset_ns,
            ..
        } => (*placed_offset_ns).max(*offset_ns),
        ShowRecord::Heartbeat { offset_ns }
        | ShowRecord::SceneCatalog { offset_ns, .. }
        | ShowRecord::SceneSwitched { offset_ns, .. }
        | ShowRecord::TakeStart { offset_ns, .. }
        | ShowRecord::TakePause { offset_ns, .. }
        | ShowRecord::RecordingStopped { offset_ns }
        | ShowRecord::TakeEnd { offset_ns, .. }
        | ShowRecord::StreamState { offset_ns, .. }
        | ShowRecord::StreamMediaBase { offset_ns, .. }
        | ShowRecord::ReplaySaved { offset_ns, .. }
        | ShowRecord::Warning { offset_ns, .. }
        | ShowRecord::Event { offset_ns, .. }
        | ShowRecord::ShowEnd { offset_ns, .. } => *offset_ns,
    }
}

/// The writer owns all files. A reader receives only byte boundaries and a
/// reference to the bounded in-memory tail. It opens, parses and summarizes
/// independently, without holding any lock or asking the writer to read.
#[derive(Clone)]
struct SavedShow {
    id: String,
    origin_ns: i64,
    disk_bytes: u64,
    fallback: Arc<Vec<u8>>,
    omitted: u64,
    disk_note: Option<String>,
}

const MAX_FALLBACK_BYTES: usize = 1024 * 1024;
const MAX_RECENT_BYTES: usize = 4 * MAX_FALLBACK_BYTES;
const QUEUE_DEPTH: usize = 256;
// Ordinary events and reader requests cannot exhaust the boundary reserve.
const ORDINARY_LIMIT: usize = QUEUE_DEPTH - 16;
const MAX_TEXT_BYTES: usize = 4096;
const MAX_CATALOG_BYTES: usize = 64 * 1024;
// Also bound stale entries if an overloaded input queue lost a disconnect.
const MAX_STREAMS: usize =
    (1 + isocast_protocol::MAX_EXTRA_CANVASES) * isocast_protocol::stream::MAX_DESTINATIONS;

fn small(text: &str) -> String {
    text[..text.floor_char_boundary(MAX_TEXT_BYTES)].to_owned()
}

#[derive(Clone)]
struct Reader {
    dir: PathBuf,
    max_shows: usize,
    active: Option<SavedShow>,
    recent: Vec<SavedShow>,
    live_counts: BTreeMap<String, (u64, StreamCounts)>,
}

struct Files {
    view: Reader,
    file: Option<File>,
    closing: BTreeMap<i64, (File, usize)>,
    daemon: Weak<Daemon>,
}

enum DiskJob {
    Row {
        origin_ns: i64,
        record: ShowRecord,
        pending_finals: usize,
    },
    Snapshot(mpsc::SyncSender<Reader>),
    Shutdown(mpsc::SyncSender<()>),
}

impl Files {
    fn open(dir: PathBuf, max_shows: usize, daemon: Weak<Daemon>) -> Self {
        let files = Self {
            view: Reader {
                dir,
                max_shows: max_shows.max(1),
                active: None,
                recent: Vec::new(),
                live_counts: BTreeMap::new(),
            },
            file: None,
            closing: BTreeMap::new(),
            daemon,
        };
        if private_dir(&files.view.dir).is_ok() {
            files.recover_interrupted();
            files.prune();
        }
        files
    }

    fn warn(&mut self, error: std::io::Error) {
        self.file = None;
        let Some(show) = self.view.active.as_mut() else {
            return;
        };
        if show.disk_note.is_some() {
            return;
        }
        let message = format!(
            "Show log: disk write failed ({error}); keeping a limited log in memory. Recording and streaming continue."
        );
        show.disk_note = Some(message.clone());
        isocast_diagnostics::diagnostic!("warn"; "{message}");
        if let Some(daemon) = self.daemon.upgrade() {
            daemon.send_event(Event::Warning { message });
        }
    }

    // The last output can stop while a superseded sender is still draining.
    // Keep the original handle until its final counters arrive. Never reopen
    // a pathname, recreate a pruned log or extend a finished show's timeline.
    fn finish_sample(&mut self, origin_ns: i64, bytes: &[u8]) {
        if let Some((file, left)) = self.closing.get_mut(&origin_ns) {
            if let Err(err) = file.write_all(bytes).and_then(|_| file.sync_data()) {
                isocast_diagnostics::diagnostic!("warn"; "show log: final stream counters: {err}");
            }
            *left -= 1;
            if *left == 0 {
                self.closing.remove(&origin_ns);
            }
            return;
        }
        // A write failure moved this show into the bounded memory fallback.
        let recent = &mut self.view.recent;
        let used: usize = recent.iter().map(|s| s.fallback.len()).sum();
        if let Some(show) = recent.iter_mut().find(|s| s.origin_ns == origin_ns) {
            if used + bytes.len() <= MAX_RECENT_BYTES
                && show.fallback.len() + bytes.len() <= MAX_FALLBACK_BYTES
            {
                Arc::make_mut(&mut show.fallback).extend_from_slice(bytes);
            } else {
                show.omitted += 1;
            }
        }
    }

    fn append(&mut self, origin_ns: i64, record: ShowRecord, pending_finals: usize) {
        if let ShowRecord::ShowStart { id, .. } = &record {
            self.view.active = Some(SavedShow {
                id: id.clone(),
                origin_ns,
                disk_bytes: 0,
                fallback: Arc::default(),
                omitted: 0,
                disk_note: None,
            });
            let dir = &self.view.dir;
            match private_dir(dir).and_then(|_| open_append(&dir.join(format!("{id}.jsonl")))) {
                Ok(file) => self.file = Some(file),
                Err(err) => self.warn(err),
            }
        }
        let Ok(mut bytes) = serde_json::to_vec(&record) else {
            return;
        };
        bytes.push(b'\n');
        // A queue that loses even a header must never splice the next
        // show's rows into a previous file.
        if self
            .view
            .active
            .as_ref()
            .is_none_or(|s| s.origin_ns != origin_ns)
        {
            if matches!(record, ShowRecord::StreamSample { .. }) {
                self.finish_sample(origin_ns, &bytes);
            }
            return;
        }
        // Keep room for final counters, the loss count and a clean end even
        // when a long stretch of ordinary events exhausts the fallback.
        let reserve = match record {
            ShowRecord::ShowEnd { .. } => 0,
            ShowRecord::LogLoss { .. } => 512,
            ShowRecord::RecordingStopped { .. }
            | ShowRecord::TakeEnd { .. }
            | ShowRecord::StreamState { .. }
            | ShowRecord::StreamSample { .. } => 2048,
            _ => 16 * 1024,
        };
        if let Some(file) = &mut self.file
            && let Err(err) = file.write_all(&bytes)
        {
            self.warn(err);
        }
        let Some(show) = self.view.active.as_mut() else {
            return;
        };
        if self.file.is_some() {
            show.disk_bytes += bytes.len() as u64;
        } else if show.fallback.len() + bytes.len() <= MAX_FALLBACK_BYTES - reserve {
            Arc::make_mut(&mut show.fallback).extend_from_slice(&bytes);
        } else {
            show.omitted += 1;
        }
        if matches!(record, ShowRecord::ShowEnd { .. }) {
            if let Some(file) = self.file.take() {
                if let Err(err) = file.sync_data() {
                    self.warn(err);
                } else if pending_finals != 0 {
                    // Losing a final callback under overload must not leak handles.
                    if self.closing.len() >= MAX_STREAMS {
                        self.closing.pop_first();
                    }
                    self.closing.insert(origin_ns, (file, pending_finals));
                }
            }
            if let Some(saved) = self.view.active.take()
                && saved.disk_note.is_some()
            {
                let recent = &mut self.view.recent;
                recent.push(saved);
                while recent.len() > self.view.max_shows
                    || recent.iter().map(|s| s.fallback.len()).sum::<usize>() > MAX_RECENT_BYTES
                {
                    recent.remove(0);
                }
            }
            self.prune();
        }
    }

    /// Close any show files left open by a previous crash / SIGKILL as `interrupted`.
    fn recover_interrupted(&self) {
        // The daemon has already probed the interrupted movies and read its
        // last live-stream timestamps. Copy just those facts before file I/O.
        let mut takes = BTreeMap::new();
        let mut live = BTreeMap::new();
        if let Some(daemon) = self.daemon.upgrade() {
            for take in daemon.interrupted.lock().iter() {
                if let Some(duration) = take.recording.duration_seconds {
                    let paused = take
                        .recording
                        .pauses
                        .iter()
                        .filter_map(|p| Some(p.end_seconds? - p.start_seconds))
                        .sum::<f64>();
                    takes.insert(
                        take.manifest.clone(),
                        ((duration + paused) * 1e9).round() as i64,
                    );
                }
            }
            for stream in daemon.interrupted_streams.lock().iter() {
                if let Ok(at) = chrono::DateTime::parse_from_rfc3339(&stream.cut_off_at) {
                    live.insert(crate::streams::slot(stream.canvas, &stream.id), at);
                }
            }
        }
        let dir = &self.view.dir;
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                continue;
            }
            let Ok(Some((offset_ns, ended_at))) = interrupted_at(&path, &takes, &live) else {
                continue;
            };
            let end = ShowRecord::ShowEnd {
                offset_ns,
                ended_at,
                status: ShowStatus::Interrupted,
                reason: Some(
                    "the engine stopped unexpectedly before the show ended; recovered on next start"
                        .into(),
                ),
            };
            if let Ok(mut file) = open_append(&path)
                && let Ok(line) = serde_json::to_string(&end)
            {
                // Prepend newline if file didn't end with one (e.g. crash mid-line).
                let _ = file.write_all(b"\n");
                let _ = file.write_all(line.as_bytes());
                let _ = file.write_all(b"\n");
                let _ = file.flush();
            }
        }
    }

    /// Prune finished/interrupted `.jsonl` files older than `self.view.max_shows`.
    fn prune(&self) {
        let dir = &self.view.dir;
        let active_id = self.view.active.as_ref().map(|a| a.id.as_str());
        let mut files: Vec<(String, PathBuf)> = match fs::read_dir(dir) {
            Ok(entries) => entries
                .flatten()
                .filter_map(|e| {
                    let path = e.path();
                    if path.extension().and_then(|ext| ext.to_str()) != Some("jsonl") {
                        return None;
                    }
                    let id = path.file_stem()?.to_str()?.to_string();
                    if active_id == Some(id.as_str()) {
                        return None;
                    }
                    Some((id, path))
                })
                .collect(),
            Err(_) => return,
        };
        // Show ids are timestamp-prefixed, so ascending sort puts oldest first.
        files.sort_by(|a, b| a.0.cmp(&b.0));
        if files.len() > self.view.max_shows {
            let remove = files.len() - self.view.max_shows;
            for (_, path) in files.into_iter().take(remove) {
                let _ = fs::remove_file(path);
            }
        }
    }
}

impl Reader {
    /// Available ids and live status, newest first.
    fn all_show_ids(&self) -> Vec<(String, bool)> {
        let mut ids: Vec<(String, bool)> = Vec::new();
        let active_id = self.active.as_ref().map(|a| a.id.clone());
        if let Some(id) = &active_id {
            ids.push((id.clone(), true));
        }
        let mut saved: Vec<String> = Vec::new();
        if let Ok(entries) = fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                    continue;
                }
                if let Some(id) = path.file_stem().and_then(|s| s.to_str())
                    && active_id.as_deref() != Some(id)
                {
                    saved.push(id.to_string());
                }
            }
        }
        for show in &self.recent {
            if !saved.contains(&show.id) {
                saved.push(show.id.clone());
            }
        }
        saved.sort_by(|a, b| b.cmp(a));
        for id in saved {
            ids.push((id, false));
        }
        ids
    }

    fn load_show(&self, requested: Option<&str>, now_ns: i64) -> Result<LoadedShow, RpcError> {
        if let Some(id) = requested {
            if !valid_show_id(id) {
                return Err(invalid(format!(
                    "show: invalid show id {id:?}; use an id from `show_list`"
                )));
            }
            let live = self.active.as_ref().filter(|show| show.id == id);
            let cached = live.or_else(|| self.recent.iter().find(|show| show.id == id));
            let path = self.dir.join(format!("{id}.jsonl"));
            if cached.is_some() || path.exists() {
                let mut records = match cached {
                    Some(show) if show.disk_bytes == 0 => Vec::new(),
                    _ => File::open(&path)
                        .and_then(|f| {
                            record_rows(f.take(cached.map_or(u64::MAX, |s| s.disk_bytes)))
                                .collect::<std::io::Result<Vec<_>>>()
                        })
                        .map_err(|err| RpcError {
                            code: RpcError::FAILED,
                            message: format!("could not read show {id:?}: {err}"),
                        })?,
                };
                let mut extra_note = cached.and_then(|s| s.disk_note.clone());
                if let Some(show) = cached {
                    records.extend(record_rows(show.fallback.as_slice()).map_while(Result::ok));
                    if show.omitted != 0 {
                        extra_note.get_or_insert_default().push_str(&format!(
                            " Memory limit reached; omitted {} events.",
                            show.omitted
                        ));
                    }
                }
                return Ok(LoadedShow {
                    records,
                    live_now_ns: live.map(|s| now_ns.saturating_sub(s.origin_ns).max(0)),
                    extra_note,
                });
            }
            let recent: Vec<String> = self
                .all_show_ids()
                .into_iter()
                .take(5)
                .map(|(id, _)| id)
                .collect();
            let hint = if recent.is_empty() {
                "no shows recorded yet".to_string()
            } else {
                format!("recent shows: {}", recent.join(", "))
            };
            return Err(invalid(format!("show: unknown show {id:?}; {hint}")));
        }
        // Default: live show, else newest saved show.
        if let Some(active) = &self.active {
            return self.load_show(Some(&active.id), now_ns);
        }
        let ids = self.all_show_ids();
        let Some((latest, _)) = ids.first() else {
            return Err(RpcError {
                code: RpcError::WRONG_STATE,
                message: "no shows recorded yet; start a stream or recording first".into(),
            });
        };
        self.load_show(Some(latest), now_ns)
    }

    pub(crate) fn list(&self, params: ShowListParams, now_ns: i64) -> Result<ShowList, RpcError> {
        let limit = match params.limit {
            Some(0) => {
                return Err(invalid(format!(
                    "limit: must be between 1 and {MAX_LIST_LIMIT}"
                )));
            }
            Some(n) if n > MAX_LIST_LIMIT => {
                return Err(invalid(format!(
                    "limit: must be between 1 and {MAX_LIST_LIMIT}, got {n}"
                )));
            }
            Some(n) => n,
            None => DEFAULT_LIST_LIMIT,
        };
        let ids = self.all_show_ids();
        let total = ids.len();
        let mut shows = Vec::new();
        for (id, _) in ids.into_iter().take(limit) {
            if let Ok(loaded) = self.load_show(Some(&id), now_ns)
                && let Some(item) = summarize_list_item(&loaded)
            {
                shows.push(item);
            }
        }
        Ok(ShowList {
            shows,
            total,
            retention_limit: self.max_shows,
        })
    }

    pub(crate) fn get(&self, params: ShowGetParams, now_ns: i64) -> Result<ShowSummary, RpcError> {
        let loaded = self.load_show(params.show.as_deref(), now_ns)?;
        build_summary(&loaded, &self.live_counts).ok_or_else(|| RpcError {
            code: RpcError::FAILED,
            message: "show log file is empty or missing its header".into(),
        })
    }

    pub(crate) fn chapters(
        &self,
        params: ShowChaptersParams,
        now_ns: i64,
    ) -> Result<ShowChapters, RpcError> {
        let include = match params.include {
            Some(list) if list.is_empty() => {
                return Err(invalid(
                    "include: must not be empty; valid options: markers, scenes",
                ));
            }
            Some(list) => list,
            None => vec![ChapterSource::Markers, ChapterSource::Scenes],
        };
        let min_seconds = match params.min_seconds {
            Some(v) if !v.is_finite() || v < 0.0 => {
                return Err(invalid(
                    "min_seconds: must be a non-negative finite number of seconds",
                ));
            }
            Some(v) => v,
            None => DEFAULT_MIN_CHAPTER_SECONDS,
        };
        let loaded = self.load_show(params.show.as_deref(), now_ns)?;
        build_chapters(&loaded, params.clock.as_deref(), &include, min_seconds)
    }
}

/// Keep room for boundaries even during a storm of ordinary events. Both
/// stages use try_send only; a blocked filesystem cannot back up the
/// clock worker, and neither worker ever calls back into engine state.
struct Queue<T> {
    tx: mpsc::SyncSender<T>,
    pending: Arc<AtomicUsize>,
    lost: Arc<AtomicU64>,
}

impl<T: Send + 'static> Queue<T> {
    fn spawn(
        name: &str,
        init: impl FnOnce(Arc<AtomicU64>) -> Box<dyn FnMut(T) -> bool> + Send + 'static,
    ) -> Self {
        let (tx, rx) = mpsc::sync_channel(QUEUE_DEPTH);
        let pending = Arc::new(AtomicUsize::new(0));
        let queued = pending.clone();
        let lost = Arc::new(AtomicU64::new(0));
        let losses = lost.clone();
        if let Err(err) = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let mut handle = init(losses);
                for msg in rx {
                    queued.fetch_sub(1, Ordering::Relaxed);
                    if !handle(msg) {
                        break;
                    }
                }
            })
        {
            isocast_diagnostics::diagnostic!("warn"; "show log: could not start {name}: {err}");
        }
        Self { tx, pending, lost }
    }

    fn offer(&self, msg: T, limit: usize) -> bool {
        let n = self.pending.fetch_add(1, Ordering::Relaxed);
        if n < limit && self.tx.try_send(msg).is_ok() {
            return true;
        }
        self.pending.fetch_sub(1, Ordering::Relaxed);
        false
    }

    fn send(&self, msg: T, limit: usize) -> bool {
        if self.offer(msg, limit) {
            return true;
        }
        self.lost.fetch_add(1, Ordering::Relaxed);
        false
    }
}

struct StreamBase {
    generation: u64,
    connection: u32,
}

/// Only the current recording and currently live destinations are kept.
/// Rows and old catalog entries live in the file, never in this state.
struct ActiveShow {
    id: String,
    origin_ns: i64,
    recording: Option<String>,
    pause_generation: u64,
    header_queued: bool,
    streams: BTreeMap<String, StreamBase>,
    takes_started: u32,
    first_take: u32,
    current_scene: Option<String>,
    warning_count: usize,
    alert_count: usize,
}

impl ActiveShow {
    fn offset_ns(&self, at_ns: i64) -> i64 {
        at_ns.saturating_sub(self.origin_ns)
    }
}

/// This worker owns the small amount of live state needed to answer a
/// marker. All blocking work belongs to Files or to the querying client.
struct ShowStore {
    disk: Queue<DiskJob>,
    active: Option<ActiveShow>,
    // Superseded sender generation -> original show, even across a restart.
    draining: BTreeMap<u64, i64>,
    cached_ctx: ShowContext,
    input_lost: Arc<AtomicU64>,
}

impl ShowStore {
    fn open(dir: PathBuf, max_shows: usize, daemon: Weak<Daemon>) -> Self {
        let disk = Queue::spawn("show-files", move |_| {
            let mut files = Files::open(dir, max_shows, daemon);
            Box::new(move |job| {
                match job {
                    DiskJob::Row {
                        origin_ns,
                        record,
                        pending_finals,
                    } => files.append(origin_ns, record, pending_finals),
                    DiskJob::Snapshot(reply) => {
                        let _ = reply.try_send(files.view.clone());
                    }
                    DiskJob::Shutdown(reply) => {
                        let _ = reply.try_send(());
                        return false;
                    }
                }
                true
            })
        });
        Self {
            disk,
            active: None,
            draining: BTreeMap::new(),
            cached_ctx: ShowContext::default(),
            input_lost: Arc::default(),
        }
    }

    fn append(&self, record: ShowRecord) -> bool {
        let Some(show) = self.active.as_ref() else {
            return false;
        };
        // Under sustained overload an entire show may fail to open. Never
        // acknowledge an id that cannot exist; carry the count to the next log.
        if !show.header_queued {
            self.disk.lost.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        // Even a stream of lifecycle changes leaves room for the final
        // loss count and a clean end. A new header needs the same reserve.
        let limit = match record {
            ShowRecord::ShowEnd { .. } | ShowRecord::LogLoss { .. } => QUEUE_DEPTH,
            ShowRecord::ShowStart { .. }
            | ShowRecord::TakeStart { .. }
            | ShowRecord::TakeEnd { .. }
            | ShowRecord::RecordingStopped { .. }
            | ShowRecord::StreamState { .. }
            | ShowRecord::StreamSample { .. }
            | ShowRecord::StreamMediaBase { .. }
            | ShowRecord::TakePause { .. } => QUEUE_DEPTH - 2,
            _ => ORDINARY_LIMIT,
        };
        let pending_finals = if matches!(record, ShowRecord::ShowEnd { .. }) {
            self.draining
                .values()
                .filter(|&&origin| origin == show.origin_ns)
                .count()
        } else {
            0
        };
        self.disk.send(
            DiskJob::Row {
                origin_ns: show.origin_ns,
                record,
                pending_finals,
            },
            limit,
        )
    }

    fn note_losses(&self) {
        if self.active.is_none() {
            return;
        }
        let count = self
            .input_lost
            .swap(0, Ordering::Relaxed)
            .saturating_add(self.disk.lost.swap(0, Ordering::Relaxed));
        if count != 0 && !self.append(ShowRecord::LogLoss { count }) {
            self.disk.lost.fetch_add(count - 1, Ordering::Relaxed);
        }
    }

    fn ensure_active(&mut self, origin_ns: i64, wall_at: String, ctx: &ShowContext) {
        if self.active.is_some() {
            return;
        }
        let id = new_show_id();
        self.cached_ctx.clone_from(ctx);
        let initial_scene = self.cached_ctx.visible_scene();
        self.active = Some(ActiveShow {
            id: id.clone(),
            origin_ns,
            recording: None,
            pause_generation: 0,
            header_queued: true,
            streams: BTreeMap::new(),
            takes_started: 0,
            first_take: 0,
            current_scene: initial_scene.clone(),
            warning_count: 0,
            alert_count: 0,
        });
        let queued = self.append(ShowRecord::ShowStart {
            version: 1,
            id,
            started_at: wall_at,
            setup: ctx.setup.clone(),
            collection: ctx.collection.clone(),
            profile: ctx.profile.clone(),
            initial_scene,
            scene_names: ctx.scene_names.clone(),
        });
        if let Some(show) = &mut self.active {
            show.header_queued = queued;
        }
        if ctx.covered {
            self.on_cover(origin_ns, true, None);
        }
    }

    fn maybe_finish(&mut self, at_ns: i64, wall_at: String) {
        if self
            .active
            .as_ref()
            .is_some_and(|a| a.recording.is_none() && a.streams.is_empty())
        {
            self.finish_active(at_ns, wall_at);
        }
    }

    fn finish_active(&mut self, at_ns: i64, wall_at: String) {
        let Some(active) = &self.active else {
            return;
        };
        self.note_losses();
        self.append(ShowRecord::ShowEnd {
            offset_ns: active.offset_ns(at_ns).max(0),
            ended_at: wall_at,
            status: ShowStatus::Finished,
            reason: None,
        });
        self.active = None;
    }

    #[allow(clippy::too_many_arguments)]
    fn on_take_start(
        &mut self,
        at_ns: i64,
        wall_at: String,
        ctx: &ShowContext,
        take: u32,
        session: Option<String>,
        project: Option<String>,
        manifest: Option<String>,
    ) {
        if take == 1 {
            self.ensure_active(at_ns, wall_at, ctx);
        }
        let Some(active) = self.active.as_mut() else {
            return;
        };
        if take == 1 {
            active.recording = Some(session.clone().unwrap_or_default());
            active.pause_generation = 0;
            active.first_take = active.takes_started + 1;
        } else if active.recording.as_deref() != Some(session.as_deref().unwrap_or_default()) {
            return;
        }
        active.takes_started = active.first_take + (take - 1);
        let clock_id = format!("take-{}", active.takes_started);
        let offset_ns = active.offset_ns(at_ns);
        self.append(ShowRecord::TakeStart {
            offset_ns,
            clock_id,
            take,
            session,
            project,
            manifest,
        });
    }

    fn on_take_pause(
        &mut self,
        at_ns: i64,
        session: &str,
        generation: u64,
        paused: bool,
        elapsed_seconds: f64,
        paused_seconds: f64,
    ) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        if active.recording.as_deref() != Some(session) || generation <= active.pause_generation {
            return;
        }
        active.pause_generation = generation;
        let offset_ns = active.offset_ns(at_ns);
        self.append(ShowRecord::TakePause {
            offset_ns,
            paused,
            elapsed_seconds,
            paused_seconds,
        });
    }

    fn on_take_end(&self, at_ns: i64, take: u32, result: TakeResult) {
        let Some(active) = self.active.as_ref().filter(|a| a.recording.is_some()) else {
            return;
        };
        self.append(ShowRecord::TakeEnd {
            offset_ns: active.offset_ns(at_ns),
            clock_id: format!("take-{}", active.first_take + (take - 1)),
            take,
            status: result.status,
            duration_seconds: result.duration_seconds,
            dropped_frames: result.dropped_frames,
            audio_dropouts: result.audio_dropouts,
            errors: result.errors,
            warnings: result.warnings,
            by_file_drops: result.by_file_drops,
        });
    }

    fn on_recording_stopped(&mut self, at_ns: i64, wall_at: String, session: &str) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        if active.recording.as_deref() != Some(session) {
            return;
        }
        active.recording = None;
        let offset_ns = active.offset_ns(at_ns);
        self.append(ShowRecord::RecordingStopped { offset_ns });
        self.maybe_finish(at_ns, wall_at);
    }

    fn on_stream_event(
        &mut self,
        at_ns: i64,
        wall_at: String,
        ctx: &ShowContext,
        mut row: ShowRecord,
    ) {
        let ShowRecord::StreamState {
            clock_id,
            generation,
            state,
            offset_ns,
            counts,
            ..
        } = &mut row
        else {
            return;
        };
        let terminal = matches!(state, StreamState::Offline | StreamState::Failed);
        if terminal && let Some(origin_ns) = self.draining.remove(generation) {
            self.disk.send(
                DiskJob::Row {
                    origin_ns,
                    record: ShowRecord::StreamSample {
                        generation: *generation,
                        counts: *counts,
                    },
                    pending_finals: 0,
                },
                QUEUE_DEPTH - 2,
            );
            return;
        }
        if *state == StreamState::Live {
            self.ensure_active(at_ns, wall_at.clone(), ctx);
        }
        let Some(active) = self.active.as_mut() else {
            return;
        };
        *offset_ns = active.offset_ns(at_ns);
        let current = active.streams.get(clock_id).map(|s| s.generation);
        if *state == StreamState::Live && current != Some(*generation) {
            if let Some(previous) = current {
                if previous > *generation {
                    return;
                }
                // This slot changed hands before Stop finished draining.
                // The new Live closes the old section at this instant. Only
                // final counters can still arrive for the previous sender.
                if self.draining.len() >= MAX_STREAMS {
                    self.draining.pop_first();
                    self.input_lost.fetch_add(1, Ordering::Relaxed);
                }
                self.draining.insert(previous, active.origin_ns);
            } else if active.streams.len() >= MAX_STREAMS {
                self.input_lost.fetch_add(1, Ordering::Relaxed);
                return;
            }
            active.streams.insert(
                clock_id.clone(),
                StreamBase {
                    generation: *generation,
                    connection: 0,
                },
            );
        } else if current != Some(*generation) {
            return;
        } else if terminal {
            active.streams.remove(clock_id);
        }
        self.append(row);
        if terminal {
            self.maybe_finish(at_ns, wall_at);
        }
    }

    fn on_stream_media_base(&mut self, clock_id: &str, generation: u64, base_ns: i64) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        let offset_ns = active.offset_ns(base_ns);
        let Some(base) = active
            .streams
            .get_mut(clock_id)
            .filter(|run| run.generation == generation)
        else {
            return;
        };
        base.connection = base.connection.saturating_add(1);
        let connection = base.connection;
        self.append(ShowRecord::StreamMediaBase {
            offset_ns,
            clock_id: clock_id.to_owned(),
            connection,
        });
    }

    // Keep the return scene up to date even while Cover owns the program.
    fn on_scene_switch(
        &mut self,
        at_ns: i64,
        scene: &str,
        name: Option<String>,
        canvas: CanvasId,
        placed: Option<(u32, f64)>,
    ) {
        if canvas.is_main() {
            self.cached_ctx.current_scene = Some(scene.to_owned());
            if self.cached_ctx.covered {
                return;
            }
        }
        self.visible_scene(at_ns, scene, name, canvas, placed);
    }

    fn visible_scene(
        &mut self,
        at_ns: i64,
        scene: &str,
        name: Option<String>,
        canvas: CanvasId,
        placed: Option<(u32, f64)>,
    ) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        if canvas.is_main() && active.current_scene.as_deref() == Some(scene) {
            return;
        }
        let name = name
            .filter(|n| !n.trim().is_empty())
            .or_else(|| self.cached_ctx.scene_names.get(scene).cloned())
            .unwrap_or_else(|| scene.to_string());
        if canvas.is_main() {
            active.current_scene = Some(scene.to_owned());
        }
        let offset_ns = active.offset_ns(at_ns);
        let (take, take_time_seconds) = placed.unzip();
        self.append(ShowRecord::SceneSwitched {
            offset_ns,
            scene: scene.to_string(),
            name,
            canvas,
            take,
            take_time_seconds,
        });
    }

    fn on_cover(&mut self, at_ns: i64, on: bool, reason: Option<String>) {
        self.cached_ctx.covered = on;
        self.refresh_visible_scene(at_ns);
        let summary = match (on, reason) {
            (true, Some(reason)) => format!("Covered: {reason}"),
            (true, None) => "Covered".into(),
            (false, _) => "Uncovered".into(),
        };
        self.on_notable_event(
            at_ns,
            "cover_changed".into(),
            summary,
            serde_json::json!({"on":on}),
        );
    }

    fn refresh_visible_scene(&mut self, at_ns: i64) {
        if let Some(scene) = self.cached_ctx.visible_scene() {
            self.visible_scene(at_ns, &scene, None, CanvasId::Main, None);
        }
    }

    fn on_setup_changed(&mut self, at_ns: i64, ctx: &ShowContext) {
        if let Some(active) = &self.active
            && self.cached_ctx.scene_names != ctx.scene_names
        {
            // The reader merges catalogs, preserving old names for deleted scenes.
            self.append(ShowRecord::SceneCatalog {
                offset_ns: active.offset_ns(at_ns),
                scene_names: ctx.scene_names.clone(),
            });
        }
        self.cached_ctx.clone_from(ctx);
        self.refresh_visible_scene(at_ns);
    }

    fn on_marker(
        &self,
        placed_ns: i64,
        target_ns: i64,
        label: String,
        back_seconds: Option<f64>,
        take_placement: Option<(u32, f64)>,
    ) -> Option<(String, f64)> {
        let active = self.active.as_ref()?;
        let placed_offset_ns = active.offset_ns(placed_ns).max(0);
        let target = active.offset_ns(target_ns);
        let offset_ns = target.max(0);
        let (take, take_time_seconds) = take_placement.unzip();
        self.append(ShowRecord::Marker {
            offset_ns,
            placed_offset_ns,
            label,
            back_seconds,
            clamped: target < 0,
            take,
            take_time_seconds,
        })
        .then(|| (active.id.clone(), round_ms(offset_ns as f64 / 1e9)))
    }

    fn on_replay_saved(&self, at_ns: i64, canvas: CanvasId, path: String, seconds: f64) {
        let Some(active) = &self.active else { return };
        self.append(ShowRecord::ReplaySaved {
            offset_ns: active.offset_ns(at_ns),
            canvas,
            path,
            seconds,
        });
    }

    fn on_warning(&mut self, at_ns: i64, message: String) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        if active.warning_count >= MAX_SHOW_WARNINGS {
            return;
        }
        active.warning_count += 1;
        let offset_ns = active.offset_ns(at_ns);
        self.append(ShowRecord::Warning { offset_ns, message });
    }

    fn on_notable_event(&mut self, at_ns: i64, kind: String, summary: String, data: Value) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        if active.alert_count >= MAX_SHOW_ALERTS {
            return;
        }
        active.alert_count += 1;
        let offset_ns = active.offset_ns(at_ns);
        self.append(ShowRecord::Event {
            offset_ns,
            kind,
            summary,
            data,
        });
    }

    fn snapshot(&self, reply: mpsc::SyncSender<Reader>) {
        if self.disk.pending.load(Ordering::Relaxed) < ORDINARY_LIMIT {
            self.note_losses();
            self.disk.offer(DiskJob::Snapshot(reply), ORDINARY_LIMIT);
        }
    }
}

// Extract only the final counters. A session manifest can contain the entire
// recording's marker, scene, pause and recovery history.
struct TakeResult {
    status: SessionStatus,
    duration_seconds: Option<f64>,
    dropped_frames: u64,
    audio_dropouts: u64,
    errors: Vec<String>,
    warnings: Vec<String>,
    by_file_drops: BTreeMap<String, u64>,
}

impl From<&SessionManifest> for TakeResult {
    fn from(manifest: &SessionManifest) -> Self {
        let mut result = Self {
            status: manifest.status,
            duration_seconds: manifest.duration_seconds,
            dropped_frames: 0,
            audio_dropouts: 0,
            errors: manifest.errors.iter().take(4).map(|s| small(s)).collect(),
            warnings: manifest.warnings.iter().take(4).map(|s| small(s)).collect(),
            by_file_drops: BTreeMap::new(),
        };
        let mut remaining = MAX_CATALOG_BYTES;
        for file in &manifest.files {
            let drops = file.dropped_frames.unwrap_or(0);
            result.dropped_frames = result.dropped_frames.saturating_add(drops);
            result.audio_dropouts = result
                .audio_dropouts
                .saturating_add(file.audio_dropouts.unwrap_or(0));
            if drops > 0 && remaining >= file.path.len() + 64 {
                remaining -= file.path.len() + 64;
                result.by_file_drops.insert(file.path.clone(), drops);
            }
        }
        result
    }
}

fn stream_row(stream: &StreamStatus, generation: u64) -> ShowRecord {
    ShowRecord::StreamState {
        offset_ns: 0,
        clock_id: crate::streams::slot(stream.canvas, &small(&stream.id)),
        canvas: stream.canvas,
        state: stream.state,
        service: stream.service,
        generation,
        counts: stream.into(),
        elapsed_seconds: stream.elapsed_seconds,
        error: stream
            .last_error
            .as_ref()
            .map(|_| stream_error(stream.state)),
    }
}

struct LoadedShow {
    records: Vec<ShowRecord>,
    /// Present only while the show is currently live.
    live_now_ns: Option<i64>,
    extra_note: Option<String>,
}

/// Internal parsed model of one show from its append-only records.
struct ParsedShow {
    id: String,
    status: ShowStatus,
    started_at: String,
    ended_at: Option<String>,
    end_offset_ns: i64,
    setup: Option<String>,
    collection: Option<String>,
    profile: Option<String>,
    initial_scene: Option<String>,
    scene_names: BTreeMap<String, String>,
    scene_switches: Vec<SceneSwitchRow>,
    markers: Vec<MarkerRow>,
    replays: Vec<ShowReplay>,
    warnings: Vec<(i64, String)>,
    alerts: Vec<ShowAlert>,
    cover_changes: Vec<(i64, bool)>,
    takes: Vec<TakeTrack>,
    streams: Vec<StreamTrack>,
    pauses: Vec<PauseSpan>,
    outages: Vec<OutageTrack>,
    notes: Vec<String>,
}

impl ParsedShow {
    fn covered_at(&self, at: i64) -> bool {
        let i = self.cover_changes.partition_point(|&(time, _)| time <= at);
        // Older logs can start covered and have only an Uncovered alert.
        self.cover_changes[..i].last().map_or_else(
            || self.cover_changes.first().is_some_and(|&(_, on)| !on),
            |&(_, on)| on,
        )
    }
}

struct SceneSwitchRow {
    offset_ns: i64,
    scene: String,
    name: String,
    canvas: CanvasId,
}

struct MarkerRow {
    offset_ns: i64,
    placed_offset_ns: i64,
    label: String,
    back_seconds: Option<f64>,
    clamped: bool,
    take: Option<u32>,
    take_time_seconds: Option<f64>,
}

struct PauseSpan {
    start_ns: i64,
    end_ns: Option<i64>,
}

// Cuts are logged at acceptance and may still be in the future when
// Stop wins. Bound both a pending Pause and a pending Resume by actual
// media end so neither can affect the next recording in the same show.
fn finish_pause(pauses: &mut [PauseSpan], end_ns: i64) {
    if let Some(last) = pauses.last_mut() {
        last.start_ns = last.start_ns.min(end_ns);
        last.end_ns = Some(last.end_ns.unwrap_or(end_ns).min(end_ns));
    }
}

struct TakeTrack {
    clock_id: String,
    take: u32,
    start_ns: i64,
    end_ns: Option<i64>,
    duration_seconds: Option<f64>,
    project: Option<String>,
    manifest: Option<String>,
    dropped_frames: u64,
    audio_dropouts: u64,
    by_file_drops: BTreeMap<String, u64>,
    ended_reason: Option<String>,
}

struct StreamSection {
    start_ns: i64,
    end_ns: Option<i64>,
    /// True once anchored to the exact RTMP first-frame `media_base_ns`.
    has_media_base: bool,
    /// Outage duration that caused this section to split from the previous one.
    split_after_outage_seconds: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(default)]
struct StreamCounts {
    frames_sent: u64,
    dropped_frames: u64,
    outage_frames: u64,
    outage_seconds: f64,
    audio_dropouts: u64,
    reconnects: u32,
}

impl From<&StreamStatus> for StreamCounts {
    fn from(status: &StreamStatus) -> Self {
        Self {
            frames_sent: status.frames_sent,
            dropped_frames: status.dropped_frames,
            outage_frames: status.outage_frames,
            outage_seconds: status.outage_seconds,
            audio_dropouts: status.audio_dropouts,
            reconnects: status.reconnects,
        }
    }
}

impl StreamTrack {
    fn close_run(&mut self, at: i64, outages: &mut [OutageTrack], error: Option<String>) {
        self.end_ns = Some(at);
        if let Some(last) = self.sections.last_mut() {
            last.end_ns.get_or_insert(at);
        }
        if let Some(idx) = self.open_outage_idx.take() {
            let outage = &mut outages[idx];
            outage.ended_ns = Some(at);
            outage.recovered = false;
            if outage.reason.is_none() {
                outage.reason.clone_from(&error);
            }
        }
        self.open_outage_start_ns = None;
        self.ended_reason = error;
    }

    fn observe(&mut self, run: StreamCounts) {
        let base = self.completed_runs;
        let totals = &mut self.totals;
        totals.frames_sent = totals
            .frames_sent
            .max(base.frames_sent.saturating_add(run.frames_sent));
        totals.dropped_frames = totals
            .dropped_frames
            .max(base.dropped_frames.saturating_add(run.dropped_frames));
        totals.outage_frames = totals
            .outage_frames
            .max(base.outage_frames.saturating_add(run.outage_frames));
        totals.outage_seconds = totals
            .outage_seconds
            .max(base.outage_seconds + run.outage_seconds);
        totals.audio_dropouts = totals
            .audio_dropouts
            .max(base.audio_dropouts.saturating_add(run.audio_dropouts));
        totals.reconnects = totals
            .reconnects
            .max(base.reconnects.saturating_add(run.reconnects));
    }
}

struct StreamTrack {
    clock_id: String,
    generation: u64,
    canvas: CanvasId,
    service: StreamService,
    first_live_ns: i64,
    end_ns: Option<i64>,
    totals: StreamCounts,
    completed_runs: StreamCounts,
    ended_reason: Option<String>,
    sections: Vec<StreamSection>,
    /// Any short (<= 90 s) reconnect gaps kept inside a continuous section:
    /// (gap_at_clock_seconds, gap_duration_seconds).
    short_outages: Vec<(f64, f64)>,
    /// Active reconnect start if currently disconnected.
    open_outage_start_ns: Option<i64>,
    /// Index of the matching entry in `ParsedShow.outages`.
    open_outage_idx: Option<usize>,
    /// Count of `StreamMediaBase` records seen so far.
    media_bases_seen: u32,
}

struct OutageTrack {
    destination: String,
    started_ns: i64,
    ended_ns: Option<i64>,
    recovered: bool,
    reason: Option<String>,
}

fn parse_show(loaded: &LoadedShow) -> Option<ParsedShow> {
    let ShowRecord::ShowStart {
        id,
        started_at,
        setup,
        collection,
        profile,
        initial_scene,
        scene_names,
        ..
    } = loaded.records.first()?
    else {
        return None;
    };

    let mut status = if loaded.live_now_ns.is_some() {
        ShowStatus::Live
    } else {
        ShowStatus::Interrupted
    };
    let mut ended_at = None;
    let mut end_offset_ns = loaded.live_now_ns.unwrap_or_else(|| {
        loaded
            .records
            .iter()
            .map(row_offset)
            .max()
            .unwrap_or_default()
    });
    let mut names = scene_names.clone();
    let mut scene_switches = Vec::new();
    let mut markers = Vec::new();
    let mut replays = Vec::new();
    let mut warnings = Vec::new();
    let mut alerts = Vec::new();
    let mut cover_changes = Vec::new();
    let mut takes: Vec<TakeTrack> = Vec::new();
    let mut streams: Vec<StreamTrack> = Vec::new();
    let mut pauses: Vec<PauseSpan> = Vec::new();
    let mut outages: Vec<OutageTrack> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    if let Some(note) = &loaded.extra_note {
        notes.push(note.clone());
    }
    let mut had_explicit_end = false;

    // A detached sender's final sample can arrive after the next Live.
    // Apply its last sample to the original run, once.
    let mut samples: BTreeMap<_, _> = loaded
        .records
        .iter()
        .filter_map(|row| match row {
            ShowRecord::StreamSample { generation, counts } => Some((*generation, *counts)),
            _ => None,
        })
        .collect();

    for rec in loaded.records.iter().skip(1) {
        match rec {
            ShowRecord::ShowStart { .. }
            | ShowRecord::Heartbeat { .. }
            | ShowRecord::StreamSample { .. }
            | ShowRecord::Unknown => {}
            ShowRecord::LogLoss { count } => {
                notes.push(format!("Show log queue overflow: {count} events lost."))
            }
            ShowRecord::RecordingStopped { offset_ns } => {
                if let Some(track) = takes.last_mut() {
                    track.end_ns = Some(track.end_ns.unwrap_or(*offset_ns).min(*offset_ns));
                }
                finish_pause(&mut pauses, *offset_ns);
            }
            ShowRecord::SceneCatalog { scene_names, .. } => {
                for (sid, sname) in scene_names {
                    names.insert(sid.clone(), sname.clone());
                }
            }
            ShowRecord::SceneSwitched {
                offset_ns,
                scene,
                name,
                canvas,
                ..
            } => {
                names.entry(scene.clone()).or_insert_with(|| name.clone());
                scene_switches.push(SceneSwitchRow {
                    offset_ns: *offset_ns,
                    scene: scene.clone(),
                    name: name.clone(),
                    canvas: *canvas,
                });
            }
            ShowRecord::Marker {
                offset_ns,
                placed_offset_ns,
                label,
                back_seconds,
                clamped,
                take,
                take_time_seconds,
            } => {
                markers.push(MarkerRow {
                    placed_offset_ns: *placed_offset_ns,
                    offset_ns: *offset_ns,
                    label: label.clone(),
                    back_seconds: *back_seconds,
                    clamped: *clamped,
                    take: *take,
                    take_time_seconds: *take_time_seconds,
                });
            }
            ShowRecord::TakeStart {
                offset_ns,
                clock_id,
                take,
                project,
                manifest,
                ..
            } => {
                // Bound each take by the next media start, including while
                // its files are still draining. Final counters may arrive later.
                if let Some(prev) = takes.last_mut() {
                    prev.end_ns = Some(prev.end_ns.unwrap_or(*offset_ns).min(*offset_ns));
                }
                if *take == 1 {
                    finish_pause(&mut pauses, *offset_ns);
                }
                takes.push(TakeTrack {
                    clock_id: clock_id.clone(),
                    // Manifest numbering starts over on a new recording;
                    // the clock id is unique within the whole show.
                    take: clock_id
                        .strip_prefix("take-")
                        .and_then(|n| n.parse().ok())
                        .unwrap_or(*take),
                    start_ns: *offset_ns,
                    end_ns: None,
                    duration_seconds: None,
                    project: project.clone(),
                    manifest: manifest.clone(),
                    dropped_frames: 0,
                    audio_dropouts: 0,
                    by_file_drops: BTreeMap::new(),
                    ended_reason: None,
                });
            }
            ShowRecord::TakePause {
                offset_ns, paused, ..
            } => {
                if *paused {
                    if pauses.last().is_none_or(|p| p.end_ns.is_some()) {
                        pauses.push(PauseSpan {
                            start_ns: *offset_ns,
                            end_ns: None,
                        });
                    }
                } else if let Some(last) = pauses.last_mut().filter(|p| p.end_ns.is_none()) {
                    last.end_ns = Some(*offset_ns);
                }
            }
            ShowRecord::TakeEnd {
                offset_ns,
                clock_id,
                status: take_status,
                duration_seconds,
                dropped_frames,
                audio_dropouts,
                errors,
                by_file_drops,
                ..
            } => {
                let latest = takes.last().is_some_and(|t| t.clock_id == *clock_id);
                if let Some(track) = takes.iter_mut().rev().find(|t| t.clock_id == *clock_id) {
                    track.end_ns = Some(track.end_ns.unwrap_or(*offset_ns).min(*offset_ns));
                    if latest {
                        finish_pause(&mut pauses, *offset_ns);
                    }
                    track.duration_seconds = *duration_seconds;
                    track.dropped_frames = *dropped_frames;
                    track.audio_dropouts = *audio_dropouts;
                    track.by_file_drops = by_file_drops.clone();
                    if !errors.is_empty() {
                        track.ended_reason = Some(errors.join("; "));
                    } else if *take_status == SessionStatus::Interrupted {
                        track.ended_reason = Some("recording interrupted".into());
                    }
                }
            }
            ShowRecord::StreamState {
                offset_ns,
                clock_id,
                canvas,
                state,
                service,
                generation,
                counts,
                error,
                ..
            } => {
                let clock_id = stream_clock(clock_id);
                let error = error.as_ref().map(|_| stream_error(*state));
                let idx = match streams.iter().position(|s| s.clock_id == clock_id) {
                    Some(i) => i,
                    None => {
                        streams.push(StreamTrack {
                            clock_id: clock_id.clone(),
                            generation: *generation,
                            canvas: *canvas,
                            service: *service,
                            first_live_ns: *offset_ns,
                            end_ns: None,
                            totals: StreamCounts::default(),
                            completed_runs: StreamCounts::default(),
                            ended_reason: None,
                            sections: vec![StreamSection {
                                start_ns: *offset_ns,
                                end_ns: None,
                                has_media_base: false,
                                split_after_outage_seconds: None,
                            }],
                            short_outages: Vec::new(),
                            open_outage_start_ns: None,
                            open_outage_idx: None,
                            media_bases_seen: 0,
                        });
                        streams.len() - 1
                    }
                };
                let track = &mut streams[idx];
                // A fresh stream handle resets all counters. Snapshot the previous
                // runs once, then keep the high-water mark within this run.
                if *state == StreamState::Live {
                    if track.generation != *generation && track.end_ns.is_none() {
                        track.close_run(*offset_ns, &mut outages, None);
                    }
                    track.generation = *generation;
                    if track.end_ns.is_some() {
                        track.completed_runs = track.totals;
                        track.ended_reason = None;
                    }
                }
                if let Some(sample) = samples.remove(generation) {
                    track.observe(sample);
                }
                track.observe(*counts);
                match state {
                    StreamState::Reconnecting => {
                        if track.open_outage_start_ns.is_none() {
                            track.open_outage_start_ns = Some(*offset_ns);
                            let oidx = outages.len();
                            outages.push(OutageTrack {
                                destination: clock_id.clone(),
                                started_ns: *offset_ns,
                                ended_ns: None,
                                recovered: false,
                                reason: error.clone(),
                            });
                            track.open_outage_idx = Some(oidx);
                        }
                    }
                    StreamState::Live => {
                        if let Some(drop_ns) = track.open_outage_start_ns.take() {
                            let gap_secs = (*offset_ns - drop_ns).max(0) as f64 / 1e9;
                            if let Some(oidx) = track.open_outage_idx.take() {
                                outages[oidx].ended_ns = Some(*offset_ns);
                                outages[oidx].recovered = true;
                            }
                            if gap_secs > DISCONNECT_PROTECTION_SECONDS {
                                if let Some(prev) = track.sections.last_mut() {
                                    prev.end_ns = Some(drop_ns);
                                }
                                track.sections.push(StreamSection {
                                    start_ns: *offset_ns,
                                    end_ns: None,
                                    has_media_base: false,
                                    split_after_outage_seconds: Some(gap_secs),
                                });
                            } else {
                                let at_clock = track
                                    .sections
                                    .last()
                                    .map(|s| (drop_ns - s.start_ns).max(0) as f64 / 1e9)
                                    .unwrap_or(0.0);
                                track.short_outages.push((at_clock, gap_secs));
                            }
                        } else if track.end_ns.take().is_some() {
                            // Destination was stopped and restarted within the same show.
                            track.sections.push(StreamSection {
                                start_ns: *offset_ns,
                                end_ns: None,
                                has_media_base: false,
                                split_after_outage_seconds: None,
                            });
                        }
                    }
                    StreamState::Offline | StreamState::Failed => {
                        track.close_run(*offset_ns, &mut outages, error);
                    }
                    StreamState::Connecting => {}
                }
            }
            ShowRecord::StreamMediaBase {
                offset_ns,
                clock_id,
                ..
            } => {
                let clock_id = stream_clock(clock_id);
                if let Some(track) = streams.iter_mut().find(|s| s.clock_id == clock_id) {
                    track.media_bases_seen += 1;
                    // Anchor the current section to the exact RTMP first-frame timestamp 0
                    // if this section hasn't received a media base yet.
                    if let Some(sec) = track.sections.last_mut()
                        && !sec.has_media_base
                    {
                        sec.start_ns = *offset_ns;
                        sec.has_media_base = true;
                        if track.sections.len() == 1 {
                            track.first_live_ns = *offset_ns;
                        }
                    }
                }
            }
            ShowRecord::ReplaySaved {
                offset_ns,
                canvas,
                path,
                seconds,
            } => {
                replays.push(ShowReplay {
                    time_seconds: round_ms(*offset_ns as f64 / 1e9),
                    path: path.clone(),
                    seconds: round_ms(*seconds),
                    canvas: *canvas,
                });
            }
            ShowRecord::Warning { offset_ns, message } => {
                // Older partial starts copied the raw server error into a
                // warning, even though StreamState was already redacted.
                let message = match message.split_once(" failed to start: ") {
                    Some((what, _))
                        if what.starts_with("the ")
                            && (what.ends_with(" stream") || what.contains(" stream to ")) =>
                    {
                        format!("{what} failed to start: stream_failed")
                    }
                    _ => message.clone(),
                };
                warnings.push((*offset_ns, message));
            }
            ShowRecord::Event {
                offset_ns,
                kind,
                summary,
                data,
            } => {
                if kind == "cover_changed" {
                    let on = data
                        .get("on")
                        .and_then(Value::as_bool)
                        .unwrap_or(summary != "Uncovered");
                    cover_changes.push((*offset_ns, on));
                }
                alerts.push(ShowAlert {
                    time_seconds: round_ms(*offset_ns as f64 / 1e9),
                    kind: kind.clone(),
                    summary: summary.clone(),
                    data: data.clone(),
                });
            }
            ShowRecord::ShowEnd {
                offset_ns,
                ended_at: end_wall,
                status: end_status,
                reason,
            } => {
                had_explicit_end = true;
                status = *end_status;
                ended_at = Some(end_wall.clone());
                // A scheduled cut can extend beyond an early Stop.
                end_offset_ns = *offset_ns;
                if let Some(why) = reason {
                    notes.push(why.clone());
                }
            }
        }
    }

    if !had_explicit_end && loaded.live_now_ns.is_none() {
        notes.push(
            "This show log was not closed cleanly (the engine stopped unexpectedly); \
             values reflect events written before the crash."
                .into(),
        );
    }

    markers.sort_by_key(|m| m.offset_ns);
    cover_changes.sort_by_key(|&(at, _)| at);
    Some(ParsedShow {
        id: id.clone(),
        status,
        started_at: started_at.clone(),
        ended_at,
        end_offset_ns: end_offset_ns.max(0),
        setup: setup.clone(),
        collection: collection.clone(),
        profile: profile.clone(),
        initial_scene: initial_scene.clone(),
        scene_names: names,
        scene_switches,
        markers,
        replays,
        warnings,
        alerts,
        cover_changes,
        takes,
        streams,
        pauses,
        outages,
        notes,
    })
}

/// Paused nanoseconds overlapping `[from_ns, until_ns]`.
fn paused_overlap_ns(pauses: &[PauseSpan], from_ns: i64, until_ns: i64, show_end_ns: i64) -> i64 {
    if until_ns <= from_ns {
        return 0;
    }
    let mut total = 0i64;
    for span in pauses {
        let s = span.start_ns;
        let e = span.end_ns.unwrap_or(show_end_ns);
        let lo = s.max(from_ns);
        let hi = e.min(until_ns);
        if hi > lo {
            total = total.saturating_add(hi - lo);
        }
    }
    total
}

/// Map a monotonic show offset onto a take's active (pause-excluded) seconds.
fn take_offset_seconds(
    take: &TakeTrack,
    pauses: &[PauseSpan],
    at_ns: i64,
    show_end_ns: i64,
) -> f64 {
    if at_ns <= take.start_ns {
        return 0.0;
    }
    let paused = paused_overlap_ns(pauses, take.start_ns, at_ns, show_end_ns);
    let active_ns = (at_ns - take.start_ns - paused).max(0);
    round_ms(active_ns as f64 / 1e9)
}

fn scene_display_name(parsed: &ParsedShow, scene_id: &str, fallback: Option<&str>) -> String {
    if scene_id == ":black" {
        return "Black".into();
    }
    parsed
        .scene_names
        .get(scene_id)
        .filter(|s| !s.trim().is_empty())
        .cloned()
        .or_else(|| {
            fallback
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| scene_id.to_string())
}

fn summarize_list_item(loaded: &LoadedShow) -> Option<ShowListItem> {
    let parsed = parse_show(loaded)?;
    let stream_drops: u64 = parsed.streams.iter().map(|s| s.totals.dropped_frames).sum();
    let take_drops: u64 = parsed.takes.iter().map(|t| t.dropped_frames).sum();
    let main_switches = parsed
        .scene_switches
        .iter()
        .filter(|s| s.canvas.is_main())
        .count();
    Some(ShowListItem {
        id: parsed.id,
        status: parsed.status,
        started_at: parsed.started_at,
        ended_at: parsed.ended_at,
        duration_seconds: round_ms(parsed.end_offset_ns as f64 / 1e9),
        setup: parsed.setup,
        collection: parsed.collection,
        destinations: parsed.streams.iter().map(|s| s.clock_id.clone()).collect(),
        takes: parsed.takes.iter().map(|t| t.clock_id.clone()).collect(),
        marker_count: parsed.markers.len(),
        scene_change_count: main_switches,
        dropped_frames: stream_drops.saturating_add(take_drops),
        outage_count: parsed.outages.len() as u32,
        warning_count: parsed.warnings.len(),
    })
}

fn build_summary(
    loaded: &LoadedShow,
    live_counts: &BTreeMap<String, (u64, StreamCounts)>,
) -> Option<ShowSummary> {
    let mut parsed = parse_show(loaded)?;
    if parsed.status == ShowStatus::Live {
        for track in &mut parsed.streams {
            if track.end_ns.is_none()
                && let Some(&(generation, run)) = live_counts.get(&track.clock_id)
                && track.generation == generation
            {
                track.observe(run);
            }
        }
    }
    let end_ns = parsed.end_offset_ns;

    // Clocks (streams first, then takes).
    let mut clocks = Vec::new();
    let mut drops = ShowDrops::default();

    for stream in &parsed.streams {
        let dur_ns: i64 = stream
            .sections
            .iter()
            .map(|section| (section.end_ns.unwrap_or(end_ns) - section.start_ns).max(0))
            .sum();
        drops.stream = drops.stream.saturating_add(stream.totals.dropped_frames);
        drops.audio_dropouts = drops
            .audio_dropouts
            .saturating_add(stream.totals.audio_dropouts);
        if stream.totals.dropped_frames > 0 {
            drops
                .by_output
                .insert(stream.clock_id.clone(), stream.totals.dropped_frames);
        }
        let svc = stream.service.id();
        clocks.push(ShowClockInfo {
            id: stream.clock_id.clone(),
            kind: ShowClockKind::Stream,
            label: format!("{} ({svc})", stream.clock_id),
            canvas: stream.canvas,
            start_offset_seconds: round_ms(stream.first_live_ns.max(0) as f64 / 1e9),
            duration_seconds: round_ms(dur_ns as f64 / 1e9),
            paused_seconds: 0.0,
            service: Some(stream.service),
            frames_sent: Some(stream.totals.frames_sent),
            dropped_frames: stream.totals.dropped_frames,
            outage_frames: stream.totals.outage_frames,
            outage_seconds: round_ms(stream.totals.outage_seconds),
            audio_dropouts: stream.totals.audio_dropouts,
            reconnects: stream.totals.reconnects,
            manifest: None,
            project: None,
            ended_reason: stream.ended_reason.clone(),
        });
    }

    for take in &parsed.takes {
        let t_end = take.end_ns.unwrap_or(end_ns).min(end_ns);
        let paused_ns = paused_overlap_ns(&parsed.pauses, take.start_ns, t_end, end_ns);
        let computed_dur = (t_end - take.start_ns - paused_ns).max(0) as f64 / 1e9;
        let duration_seconds = round_ms(take.duration_seconds.unwrap_or(computed_dur));
        drops.recording = drops.recording.saturating_add(take.dropped_frames);
        drops.audio_dropouts = drops.audio_dropouts.saturating_add(take.audio_dropouts);
        for (file, count) in &take.by_file_drops {
            *drops.by_output.entry(file.clone()).or_insert(0) += *count;
        }
        clocks.push(ShowClockInfo {
            id: take.clock_id.clone(),
            kind: ShowClockKind::Take,
            label: format!("Take {}", take.take),
            canvas: CanvasId::Main,
            start_offset_seconds: round_ms(take.start_ns.max(0) as f64 / 1e9),
            duration_seconds,
            paused_seconds: round_ms(paused_ns as f64 / 1e9),
            service: None,
            frames_sent: None,
            dropped_frames: take.dropped_frames,
            outage_frames: 0,
            outage_seconds: 0.0,
            audio_dropouts: take.audio_dropouts,
            reconnects: 0,
            manifest: take.manifest.clone(),
            project: take.project.clone(),
            ended_reason: take.ended_reason.clone(),
        });
    }
    drops.total = drops.stream.saturating_add(drops.recording);

    // Time per main-canvas scene.
    let mut scene_totals: BTreeMap<String, (i64, u32, Option<String>)> = BTreeMap::new();
    let mut current: Option<(String, i64, Option<String>)> = parsed
        .initial_scene
        .as_ref()
        .map(|s| (s.clone(), 0i64, parsed.scene_names.get(s).cloned()));
    if let Some((ref sid, _, ref sname)) = current {
        scene_totals.insert(sid.clone(), (0, 1, sname.clone()));
    }
    for sw in parsed.scene_switches.iter().filter(|s| s.canvas.is_main()) {
        let t = sw.offset_ns.clamp(0, end_ns);
        if let Some((ref prev_id, prev_start, _)) = current {
            if prev_id == &sw.scene {
                continue;
            }
            if let Some(entry) = scene_totals.get_mut(prev_id) {
                entry.0 = entry.0.saturating_add((t - prev_start).max(0));
            }
        }
        let entry = scene_totals
            .entry(sw.scene.clone())
            .or_insert_with(|| (0, 0, Some(sw.name.clone())));
        entry.1 += 1;
        entry.2 = Some(sw.name.clone());
        current = Some((sw.scene.clone(), t, Some(sw.name.clone())));
    }
    if let Some((prev_id, prev_start, _)) = current
        && let Some(entry) = scene_totals.get_mut(&prev_id)
    {
        entry.0 = entry.0.saturating_add((end_ns - prev_start).max(0));
    }
    let mut scenes: Vec<ShowSceneTime> = scene_totals
        .into_iter()
        .map(|(scene, (ns, switches, fallback))| ShowSceneTime {
            name: scene_display_name(&parsed, &scene, fallback.as_deref()),
            scene,
            seconds: round_ms(ns as f64 / 1e9),
            switches,
        })
        .collect();
    scenes.sort_by(|a, b| {
        b.seconds
            .total_cmp(&a.seconds)
            .then_with(|| a.scene.cmp(&b.scene))
    });

    // Use the event's exact target (before rounding) and half-open takes.
    // A reconnect outage starts on the departing stream section's last tick.
    let clocks_at = |at: i64| {
        let mut result = BTreeMap::new();
        for stream in &parsed.streams {
            if let Some(sec) = stream
                .sections
                .iter()
                .rev()
                .find(|s| at >= s.start_ns && s.end_ns.is_none_or(|e| at <= e))
            {
                result.insert(
                    stream.clock_id.clone(),
                    round_ms((at - sec.start_ns) as f64 / 1e9),
                );
            }
        }
        for take in &parsed.takes {
            if at >= take.start_ns && take.end_ns.is_none_or(|e| at < e) {
                result.insert(
                    take.clock_id.clone(),
                    take_offset_seconds(take, &parsed.pauses, at, end_ns),
                );
            }
        }
        result
    };
    let warnings = parsed
        .warnings
        .iter()
        .map(|(offset_ns, message)| ShowWarning {
            time_seconds: round_ms(*offset_ns as f64 / 1e9),
            message: message.clone(),
            clocks: clocks_at(*offset_ns),
        })
        .collect();

    let markers: Vec<ShowMarker> = parsed
        .markers
        .iter()
        .map(|m| ShowMarker {
            label: m.label.clone(),
            time_seconds: round_ms(m.offset_ns as f64 / 1e9),
            back_seconds: m.back_seconds,
            take: m.take,
            take_time_seconds: m.take_time_seconds.map(round_ms),
            clocks: clocks_at(m.offset_ns),
        })
        .collect();

    // Outages.
    let outages: Vec<ShowOutage> = parsed
        .outages
        .iter()
        .map(|o| {
            let ended = o.ended_ns.unwrap_or(end_ns);
            ShowOutage {
                destination: o.destination.clone(),
                started_at_seconds: round_ms(o.started_ns.max(0) as f64 / 1e9),
                clocks: clocks_at(o.started_ns),
                ended_at_seconds: o.ended_ns.map(|e| round_ms(e.max(0) as f64 / 1e9)),
                duration_seconds: round_ms((ended - o.started_ns).max(0) as f64 / 1e9),
                recovered: o.recovered,
                reason: o.reason.clone(),
            }
        })
        .collect();

    Some(ShowSummary {
        id: parsed.id,
        status: parsed.status,
        started_at: parsed.started_at,
        ended_at: parsed.ended_at,
        duration_seconds: round_ms(end_ns as f64 / 1e9),
        setup: parsed.setup,
        collection: parsed.collection,
        profile: parsed.profile,
        clocks,
        scenes,
        markers,
        replays: parsed.replays,
        dropped_frames: drops,
        outages,
        warnings,
        alerts: parsed.alerts,
        notes: parsed.notes,
    })
}

enum ResolvedClock<'a> {
    Stream(&'a StreamTrack),
    Take(&'a TakeTrack),
    Show,
}

fn resolve_clock<'a>(
    parsed: &'a ParsedShow,
    requested: Option<&str>,
) -> Result<(String, ResolvedClock<'a>), RpcError> {
    if let Some(req) = requested {
        if let Some(s) = parsed.streams.iter().find(|s| s.clock_id == req) {
            return Ok((s.clock_id.clone(), ResolvedClock::Stream(s)));
        }
        if let Some(t) = parsed.takes.iter().find(|t| t.clock_id == req) {
            return Ok((t.clock_id.clone(), ResolvedClock::Take(t)));
        }
        // Friendly aliases for takes: `"take:1"` or `"1"` -> `"take-1"`.
        let alias = req
            .strip_prefix("take:")
            .or_else(|| req.chars().all(|c| c.is_ascii_digit()).then_some(req));
        if let Some(num) = alias.and_then(|s| s.parse::<u32>().ok())
            && let Some(t) = parsed
                .takes
                .iter()
                .find(|t| t.clock_id == format!("take-{num}"))
        {
            return Ok((t.clock_id.clone(), ResolvedClock::Take(t)));
        }
        let mut valid: Vec<String> = parsed.streams.iter().map(|s| s.clock_id.clone()).collect();
        valid.extend(parsed.takes.iter().map(|t| t.clock_id.clone()));
        let list = if valid.is_empty() {
            "none".to_string()
        } else {
            valid.join(", ")
        };
        return Err(invalid(format!(
            "clock: unknown clock {req:?} in show {}; valid clocks: {list}",
            parsed.id
        )));
    }
    if let Some(s) = parsed
        .streams
        .iter()
        .find(|s| s.clock_id == MAIN_DESTINATION)
    {
        return Ok((s.clock_id.clone(), ResolvedClock::Stream(s)));
    }
    if let Some(s) = parsed.streams.first() {
        return Ok((s.clock_id.clone(), ResolvedClock::Stream(s)));
    }
    if let Some(t) = parsed.takes.first() {
        return Ok((t.clock_id.clone(), ResolvedClock::Take(t)));
    }
    Ok(("show".into(), ResolvedClock::Show))
}

#[derive(Debug, Clone)]
struct Candidate {
    time_seconds: f64,
    label: String,
    is_marker: bool,
}

fn scene_on_air_at(parsed: &ParsedShow, at_ns: i64) -> Option<(String, String)> {
    let mut current = parsed
        .initial_scene
        .as_ref()
        .map(|id| (id.clone(), scene_display_name(parsed, id, None)));
    for sw in parsed.scene_switches.iter().filter(|s| s.canvas.is_main()) {
        if sw.offset_ns <= at_ns {
            current = Some((
                sw.scene.clone(),
                scene_display_name(parsed, &sw.scene, Some(&sw.name)),
            ));
        } else {
            break;
        }
    }
    current
}

#[allow(clippy::too_many_arguments)]
fn build_section_chapters(
    parsed: &ParsedShow,
    section_start_ns: i64,
    section_end_ns: i64,
    map_time: impl Fn(i64) -> f64,
    section_duration: f64,
    include_markers: bool,
    include_scenes: bool,
    min_seconds: f64,
    notes: &mut Vec<String>,
) -> Vec<ShowChapter> {
    let initial_scene = scene_on_air_at(parsed, section_start_ns);
    let mut merged = std::collections::BTreeSet::new();
    let mut clamped_markers = 0usize;
    let mut candidates = Vec::new();

    // Measure actual time on air before considering markers. A marker never
    // shortens the scene it annotates. Covered intervals still delimit scenes.
    if include_scenes {
        let mut raw = Vec::new();
        if let Some((id, name)) = &initial_scene {
            raw.push((section_start_ns, id.as_str(), sanitize_label(name, id)));
        }
        for sw in parsed.scene_switches.iter().filter(|s| s.canvas.is_main()) {
            if sw.offset_ns <= section_start_ns || sw.offset_ns >= section_end_ns {
                continue;
            }
            if raw.last().is_some_and(|(_, id, _)| *id == sw.scene) {
                continue;
            }
            let name = scene_display_name(parsed, &sw.scene, Some(&sw.name));
            raw.push((sw.offset_ns, &sw.scene, sanitize_label(&name, &sw.scene)));
        }
        let mut previous = None;
        for (i, &(at, id, ref label)) in raw.iter().enumerate() {
            let t = map_time(at);
            let until = raw
                .get(i + 1)
                .map_or(section_duration, |next| map_time(next.0));
            if parsed.covered_at(at) || until - t < min_seconds {
                merged.insert(label.clone());
                continue;
            }
            if previous == Some(id) {
                continue;
            }
            previous = Some(id);
            candidates.push(Candidate {
                time_seconds: if candidates.is_empty() { 0.0 } else { t },
                label: label.clone(),
                is_marker: false,
            });
        }
    }
    if include_markers {
        for m in &parsed.markers {
            if m.offset_ns < section_start_ns
                || m.offset_ns >= section_end_ns
                || parsed.covered_at(m.offset_ns)
                || parsed.covered_at(m.placed_offset_ns)
            {
                continue;
            }
            let label = sanitize_label(&m.label, "");
            if label.is_empty() {
                continue;
            }
            if m.clamped {
                clamped_markers += 1;
            }
            candidates.push(Candidate {
                time_seconds: map_time(m.offset_ns),
                label,
                is_marker: true,
            });
        }
    }
    // Stable ordering keeps a sustained scene ahead of a simultaneous marker.
    candidates.sort_by(|a, b| a.time_seconds.total_cmp(&b.time_seconds));
    let mut kept: Vec<Candidate> = Vec::new();
    if candidates
        .first()
        .is_none_or(|entry| entry.time_seconds >= 0.5)
    {
        let label = initial_scene
            .as_ref()
            .filter(|_| !parsed.covered_at(section_start_ns))
            .map_or_else(|| "Start".into(), |(id, name)| sanitize_label(name, id));
        merged.remove(&label);
        kept.push(Candidate {
            time_seconds: 0.0,
            label,
            is_marker: false,
        });
    }
    for mut entry in candidates {
        if let Some(last) = kept.last_mut() {
            let gap = entry.time_seconds - last.time_seconds;
            if gap < min_seconds || entry.time_seconds.round() == last.time_seconds.round() {
                // A scene that survived the duration check wins on either
                // side of a nearby marker. Replacing it only widens the gap
                // to the preceding chapter.
                if !entry.is_marker && last.is_marker {
                    std::mem::swap(last, &mut entry);
                }
                merged.insert(entry.label);
                continue;
            }
            if section_duration - entry.time_seconds < min_seconds {
                merged.insert(entry.label);
                continue;
            }
        } else {
            entry.time_seconds = 0.0;
        }
        kept.push(entry);
    }
    if clamped_markers > 0 {
        notes.push(format!(
            "{clamped_markers} marker(s) had back_seconds reaching before the start and were clamped to 00:00."
        ));
    }
    if !merged.is_empty() {
        let labels = merged.into_iter().collect::<Vec<_>>().join(", ");
        notes.push(format!("Merged into nearby chapters: {labels}."));
    }

    kept.into_iter()
        .map(|c| ShowChapter {
            time_seconds: round_ms(c.time_seconds),
            label: c.label,
            section: None,
        })
        .collect()
}

fn build_chapters(
    loaded: &LoadedShow,
    clock_req: Option<&str>,
    include: &[ChapterSource],
    min_seconds: f64,
) -> Result<ShowChapters, RpcError> {
    let parsed = parse_show(loaded).ok_or_else(|| RpcError {
        code: RpcError::FAILED,
        message: "show log file is empty or missing its header".into(),
    })?;
    let (clock_id, resolved) = resolve_clock(&parsed, clock_req)?;
    let include_markers = include.contains(&ChapterSource::Markers);
    let include_scenes = include.contains(&ChapterSource::Scenes);
    let end_ns = parsed.end_offset_ns;
    let mut notes = parsed.notes.clone();

    if parsed.status == ShowStatus::Live {
        notes.push("Show is still live; chapter list is up to now.".into());
    } else if parsed.status == ShowStatus::Interrupted {
        notes.push(
            "Show ended unexpectedly; chapter list reflects events recorded before interruption."
                .into(),
        );
    }
    if min_seconds < DEFAULT_MIN_CHAPTER_SECONDS {
        notes.push(format!(
            "min_seconds is {min_seconds:.1} s; YouTube ignores chapters shorter than 10 s."
        ));
    }

    let mut all_chapters: Vec<ShowChapter> = Vec::new();
    let mut text_blocks: Vec<String> = Vec::new();

    match resolved {
        ResolvedClock::Stream(stream) => {
            for (at_clock, gap) in &stream.short_outages {
                notes.push(format!(
                    "{clock_id} reconnected after a {gap:.1} s outage at {}. If the service removed the gap, \
                     later chapter times may be about {gap:.1} s late.",
                    format_timestamp(*at_clock)
                ));
            }
            let multi = stream.sections.len() > 1;
            if multi {
                let gaps: Vec<String> = stream
                    .sections
                    .iter()
                    .skip(1)
                    .filter_map(|s| s.split_after_outage_seconds.map(|g| format!("{g:.0} s")))
                    .collect();
                if !gaps.is_empty() {
                    notes.push(format!(
                        "{clock_id} had an outage longer than 90 s ({}); started a new chapter section at 00:00 after each long outage.",
                        gaps.join(", "),
                    ));
                }
                if stream.sections.len() > gaps.len() + 1 {
                    notes.push(format!(
                        "{clock_id} stopped and restarted; each new run starts at 00:00."
                    ));
                }
            }
            for (idx, sec) in stream.sections.iter().enumerate() {
                let sec_end = sec
                    .end_ns
                    .unwrap_or_else(|| stream.end_ns.unwrap_or(end_ns));
                let sec_dur = (sec_end - sec.start_ns).max(0) as f64 / 1e9;
                let mut chaps = build_section_chapters(
                    &parsed,
                    sec.start_ns,
                    sec_end,
                    |t_ns| (t_ns - sec.start_ns).max(0) as f64 / 1e9,
                    sec_dur,
                    include_markers,
                    include_scenes,
                    min_seconds,
                    &mut notes,
                );
                let sec_num = idx as u32 + 1;
                if multi {
                    for c in &mut chaps {
                        c.section = Some(sec_num);
                    }
                }
                if chaps.len() >= 3 {
                    let lines: Vec<String> = chaps
                        .iter()
                        .map(|c| format!("{} {}", format_timestamp(c.time_seconds), c.label))
                        .collect();
                    if multi {
                        let header = match sec.split_after_outage_seconds {
                            Some(gap) => format!("Part {sec_num} (after {gap:.0} s outage):"),
                            None => format!("Part {sec_num}:"),
                        };
                        text_blocks.push(format!("{header}\n{}", lines.join("\n")));
                    } else {
                        text_blocks.push(lines.join("\n"));
                    }
                } else if multi {
                    notes.push(format!(
                        "Part {sec_num} has only {} chapter(s) (YouTube requires at least 3 \
                         chapters starting at 00:00, each at least 10 s); omitted from chapter text.",
                        chaps.len()
                    ));
                } else {
                    notes.push(format!(
                        "Only {} chapter(s) found (YouTube requires at least 3 chapters starting \
                         at 00:00, each at least 10 s); chapter text omitted so YouTube does not \
                         ignore it.",
                        chaps.len()
                    ));
                }
                all_chapters.extend(chaps);
            }
        }
        ResolvedClock::Take(take) => {
            let take_end = take.end_ns.unwrap_or(end_ns).min(end_ns);
            let paused_ns = paused_overlap_ns(&parsed.pauses, take.start_ns, take_end, end_ns);
            let dur = take
                .duration_seconds
                .unwrap_or_else(|| (take_end - take.start_ns - paused_ns).max(0) as f64 / 1e9);
            let chaps = build_section_chapters(
                &parsed,
                take.start_ns,
                take_end,
                |t_ns| take_offset_seconds(take, &parsed.pauses, t_ns, end_ns),
                dur,
                include_markers,
                include_scenes,
                min_seconds,
                &mut notes,
            );
            if chaps.len() >= 3 {
                let lines: Vec<String> = chaps
                    .iter()
                    .map(|c| format!("{} {}", format_timestamp(c.time_seconds), c.label))
                    .collect();
                text_blocks.push(lines.join("\n"));
            } else {
                notes.push(format!(
                    "Only {} chapter(s) found (YouTube requires at least 3 chapters starting \
                     at 00:00, each at least 10 s); chapter text omitted so YouTube does not \
                     ignore it.",
                    chaps.len()
                ));
            }
            all_chapters = chaps;
        }
        ResolvedClock::Show => {
            let dur = end_ns as f64 / 1e9;
            let chaps = build_section_chapters(
                &parsed,
                0,
                end_ns,
                |t_ns| t_ns.max(0) as f64 / 1e9,
                dur,
                include_markers,
                include_scenes,
                min_seconds,
                &mut notes,
            );
            if chaps.len() >= 3 {
                let lines: Vec<String> = chaps
                    .iter()
                    .map(|c| format!("{} {}", format_timestamp(c.time_seconds), c.label))
                    .collect();
                text_blocks.push(lines.join("\n"));
            } else {
                notes.push(format!(
                    "Only {} chapter(s) found (YouTube requires at least 3 chapters starting \
                     at 00:00, each at least 10 s); chapter text omitted so YouTube does not \
                     ignore it.",
                    chaps.len()
                ));
            }
            all_chapters = chaps;
        }
    }

    Ok(ShowChapters {
        show: parsed.id,
        clock: clock_id,
        text: text_blocks.join("\n\n"),
        chapters: all_chapters,
        notes,
    })
}

fn invalid(message: impl Into<String>) -> RpcError {
    RpcError {
        code: RpcError::INVALID_PARAMS,
        message: message.into(),
    }
}

/// Lock order: callers (including daemon state, mixer, coordinator and
/// stream callbacks) only try_send. The clock worker never takes daemon
/// state, waits for disk, or waits for a reader. Only the file worker may
/// touch the log for writing. Readers own detached, byte-limited snapshots.
#[derive(Default)]
pub(crate) struct ShowLog {
    queue: OnceLock<Queue<Change>>,
}

type Change = Box<dyn FnOnce(&mut ShowStore) -> bool + Send>;

pub(crate) struct MarkerReceipt(mpsc::Receiver<Option<(String, f64)>>);

impl MarkerReceipt {
    /// Only the marker client waits, after dropping daemon state. This is
    /// the clock worker's answer; it never waits for the file to be written.
    pub(crate) fn placement(self) -> Result<Option<(String, f64)>, RpcError> {
        self.0
            .recv_timeout(Duration::from_millis(250))
            .map_err(|_| RpcError {
                code: RpcError::FAILED,
                message: "show log: marker could not be confirmed; check show_get before retrying"
                    .into(),
            })
    }
}

impl ShowLog {
    pub(crate) fn start(&self, dir: PathBuf, initial_ctx: ShowContext, daemon: Weak<Daemon>) {
        let mut store = ShowStore::open(dir, MAX_SAVED_SHOWS, daemon);
        store.cached_ctx = initial_ctx;
        let queue = Queue::spawn("show-clock", move |lost| {
            store.input_lost = lost;
            Box::new(move |change: Change| change(&mut store))
        });
        let _ = self.queue.set(queue);
    }

    fn post(&self, boundary: bool, apply: impl FnOnce(&mut ShowStore) + Send + 'static) {
        if let Some(queue) = self.queue.get() {
            queue.send(
                Box::new(move |store| {
                    apply(store);
                    true
                }),
                if boundary {
                    QUEUE_DEPTH
                } else {
                    ORDINARY_LIMIT
                },
            );
        }
    }

    /// Called by the idle monitor. Skip the checkpoint under pressure:
    /// a heartbeat must not compete with actual events or count as a loss.
    pub(crate) fn heartbeat(&self) {
        let at = now().as_nanos();
        if let Some(queue) = self.queue.get() {
            queue.offer(
                Box::new(move |store| {
                    if let Some(show) = store.active.as_ref().filter(|s| s.header_queued) {
                        store.disk.offer(
                            DiskJob::Row {
                                origin_ns: show.origin_ns,
                                pending_finals: 0,
                                record: ShowRecord::Heartbeat {
                                    offset_ns: show.offset_ns(at),
                                },
                            },
                            ORDINARY_LIMIT,
                        );
                    }
                    true
                }),
                ORDINARY_LIMIT,
            );
        }
    }

    pub(crate) fn stop(&self) {
        let Some(queue) = self.queue.get() else {
            return;
        };
        let (tx, rx) = mpsc::sync_channel(1);
        let at = now().as_nanos();
        queue.send(
            Box::new(move |store| {
                store.finish_active(at, wall_now());
                store.disk.offer(DiskJob::Shutdown(tx), QUEUE_DEPTH);
                false
            }),
            QUEUE_DEPTH,
        );
        // Graceful daemon shutdown only, after all media outputs have stopped.
        let _ = rx.recv_timeout(Duration::from_secs(2));
    }

    pub(crate) fn record_take_start(
        &self,
        at: Time,
        take: u32,
        session: String,
        project: String,
        manifest: &Path,
    ) {
        let path = small(&manifest.to_string_lossy());
        let project = small(&project);
        self.post(true, move |store| {
            let ctx = store.cached_ctx.clone();
            store.on_take_start(
                at.as_nanos(),
                wall_now(),
                &ctx,
                take,
                Some(session),
                Some(project),
                Some(path),
            );
        });
    }

    pub(crate) fn record_take_pause(
        &self,
        at: Time,
        session: String,
        generation: u64,
        paused: bool,
        status: &RecordingPause,
    ) {
        let (elapsed, paused_seconds) = (status.elapsed_seconds, status.paused_seconds);
        self.post(true, move |store| {
            store.on_take_pause(
                at.as_nanos(),
                &session,
                generation,
                paused,
                elapsed,
                paused_seconds,
            )
        });
    }

    pub(crate) fn record_take_end(&self, at: Time, take: u32, manifest: &SessionManifest) {
        let result = TakeResult::from(manifest);
        self.post(true, move |store| {
            store.on_take_end(at.as_nanos(), take, result)
        });
    }

    pub(crate) fn record_recording_stopped(&self, at: Time, session: String) {
        self.post(true, move |store| {
            store.on_recording_stopped(at.as_nanos(), wall_now(), &session)
        });
    }

    pub(crate) fn record_stream(&self, generation: u64, stream: &StreamStatus) {
        let at = now().as_nanos();
        let row = stream_row(stream, generation);
        self.post(true, move |store| {
            let ctx = store.cached_ctx.clone();
            store.on_stream_event(at, wall_now(), &ctx, row);
        });
    }

    pub(crate) fn record_stream_stopping(
        &self,
        slot: &str,
        generation: u64,
        stream: &StreamStatus,
    ) {
        let slot = small(slot);
        let counts = stream.into();
        self.post(true, move |store| {
            if let Some(show) = &store.active
                && show
                    .streams
                    .get(&slot)
                    .is_some_and(|s| s.generation == generation)
            {
                store.append(ShowRecord::StreamSample { generation, counts });
            }
        });
    }

    pub(crate) fn record_stream_media_base(&self, clock_id: &str, generation: u64, base: Time) {
        let clock_id = small(clock_id);
        self.post(true, move |store| {
            store.on_stream_media_base(&clock_id, generation, base.as_nanos())
        });
    }

    pub(crate) fn record_cover(&self, at: Time, on: bool, reason: Option<&str>) {
        let reason = reason.map(small);
        self.post(true, move |store| store.on_cover(at.as_nanos(), on, reason));
    }

    pub(crate) fn record_scene_switch(
        &self,
        at: Time,
        scene: &str,
        name: Option<String>,
        canvas: CanvasId,
        placed: Option<(u32, f64)>,
    ) {
        let scene = small(scene);
        let name = name.map(|s| small(&s));
        self.post(false, move |store| {
            store.on_scene_switch(at.as_nanos(), &scene, name, canvas, placed)
        });
    }

    pub(crate) fn record_marker(
        &self,
        placed_at: Time,
        target_at: Time,
        label: String,
        back_seconds: Option<f64>,
        take_placement: Option<(u32, f64)>,
    ) -> MarkerReceipt {
        let (tx, rx) = mpsc::sync_channel(1);
        let label = small(&label);
        self.post(false, move |store| {
            if store.active.is_none() {
                let _ = tx.try_send(None);
            } else if let Some(placement) = store.on_marker(
                placed_at.as_nanos(),
                target_at.as_nanos(),
                label,
                back_seconds,
                take_placement,
            ) {
                let _ = tx.try_send(Some(placement));
            }
        });
        MarkerReceipt(rx)
    }

    fn note_event(&self, kind: &'static str, summary: String, data: Value) {
        let at = now().as_nanos();
        let summary = small(&summary);
        self.post(false, move |store| {
            store.on_notable_event(at, kind.into(), summary, data)
        });
    }

    pub(crate) fn record_setup(&self, state: &State, covered: bool) {
        let at = now().as_nanos();
        let ctx = ShowContext::capture(state, covered);
        self.post(true, move |store| store.on_setup_changed(at, &ctx));
    }

    pub(crate) fn on_event(&self, event: &Event) {
        match event {
            // The sender posts Stream changes directly with its generation.
            Event::ReplaySaved { saved } => {
                let at = now().as_nanos();
                let (canvas, path, seconds) = (saved.canvas, small(&saved.path), saved.seconds);
                self.post(false, move |store| {
                    store.on_replay_saved(at, canvas, path, seconds)
                });
            }
            Event::Warning { message } => {
                let at = now().as_nanos();
                let message = small(message);
                self.post(false, move |store| store.on_warning(at, message));
            }
            Event::EncoderOverload { overload } => {
                let take = overload.take;
                let dropping = overload.dropping.len();
                self.note_event("encoder_overload", format!("Encoder overload in take {take}: {dropping} dropping file(s)"),
                    serde_json::json!({ "take": take, "dropping_files": dropping, "elapsed_seconds": overload.elapsed_seconds }));
            }
            // Apply, library switches and go_on_air submit their snapshots
            // under state, before public event delivery.
            Event::AudioAlert {
                kind,
                source,
                state: AudioAlertState::Raised,
                ..
            } => {
                let source = small(source);
                let summary = match kind {
                    AudioAlertKind::TalkingWhileMuted => format!("Talking while {source} is muted"),
                    AudioAlertKind::DeadMic => format!("No sound from {source}"),
                    AudioAlertKind::SilentProgram => "The program was silent".to_string(),
                };
                self.note_event(
                    "audio_alert",
                    summary,
                    serde_json::json!({ "kind": kind, "source": source }),
                );
            }
            Event::CueFired {
                id, words, error, ..
            } => {
                let summary = match error {
                    Some(error) => format!("Cue failed: {words}: {error}"),
                    None => format!("Cue: {words}"),
                };
                self.note_event("cue_fired", summary, serde_json::json!({ "id": small(id) }));
            }
            Event::CueSkipped { id, words, why, .. } => {
                self.note_event(
                    "cue_skipped",
                    format!("Cue skipped: {words}: {why}"),
                    serde_json::json!({ "id": small(id) }),
                );
            }
            _ => {}
        }
    }

    fn reader(&self) -> Result<Reader, RpcError> {
        let (tx, rx) = mpsc::sync_channel(1);
        if let Some(queue) = self.queue.get() {
            queue.offer(
                Box::new(move |store| {
                    store.snapshot(tx);
                    true
                }),
                ORDINARY_LIMIT,
            );
        } else {
            drop(tx);
        }
        rx.recv_timeout(Duration::from_secs(2))
            .map_err(|_| RpcError {
                code: RpcError::FAILED,
                message: "show log: writer unavailable or busy; try again shortly".into(),
            })
    }

    pub(crate) fn list(&self, params: ShowListParams) -> Result<ShowList, RpcError> {
        self.reader()?.list(params, now().as_nanos())
    }

    pub(crate) fn get(
        &self,
        daemon: &Daemon,
        params: ShowGetParams,
    ) -> Result<ShowSummary, RpcError> {
        let mut reader = self.reader()?;
        // Sample on the RPC thread only. No daemon state guard across either
        // the writer barrier above or any file reads below.
        if let Some(active) = &reader.active
            && params.show.as_ref().is_none_or(|id| *id == active.id)
        {
            for (slot, output) in &daemon.state.read().streams {
                let status = output.status();
                if matches!(status.state, StreamState::Live | StreamState::Reconnecting)
                    && let Some(generation) = daemon.live_streams.lock().current_generation(slot)
                {
                    reader
                        .live_counts
                        .insert(stream_clock(slot), (generation, (&status).into()));
                }
            }
        }
        reader.get(params, now().as_nanos())
    }

    pub(crate) fn chapters(&self, params: ShowChaptersParams) -> Result<ShowChapters, RpcError> {
        self.reader()?.chapters(params, now().as_nanos())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use isocast_protocol::manifest::{ManifestFile, SessionManifest};

    const SEC: i64 = 1_000_000_000;

    impl ShowStore {
        fn reader(&self) -> Reader {
            let (tx, rx) = mpsc::sync_channel(1);
            self.snapshot(tx);
            rx.recv_timeout(Duration::from_secs(5)).unwrap()
        }
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "isocast-show-log-{name}-{}-{}",
            std::process::id(),
            SHOW_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn ctx(scenes: &[(&str, &str)], current: &str) -> ShowContext {
        ShowContext {
            setup: Some("Stream Setup".into()),
            collection: Some("default".into()),
            profile: Some("default".into()),
            current_scene: Some(current.into()),
            covered: false,
            cover_scene: None,
            scene_names: scenes
                .iter()
                .map(|(id, name)| ((*id).to_string(), (*name).to_string()))
                .collect(),
        }
    }

    fn stream_status(id: &str, state: StreamState, service: StreamService) -> StreamStatus {
        let settings: isocast_protocol::stream::StreamSettings =
            serde_json::from_value(serde_json::json!({ "service": service.id() })).unwrap();
        let mut s = StreamStatus::offline(&settings, true);
        s.id = id.into();
        s.state = state;
        s
    }

    #[test]
    fn recording_and_streaming_different_start_times_have_per_clock_offsets() {
        let dir = temp_dir("diff-starts");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(
            &[
                ("intro", "Starting Soon"),
                ("code", "Live Coding"),
                ("demo", "Demo"),
                ("outro", "Wrap Up"),
            ],
            "intro",
        );

        // Recording starts at t=0.
        store.on_take_start(
            100 * SEC,
            "2026-12-21T10:00:00Z".into(),
            &c,
            1,
            None,
            None,
            None,
        );
        // Stream starts 15 s later (media base at t=15).
        let mut live = stream_status("main", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(
            115 * SEC,
            "2026-12-21T10:00:15Z".into(),
            &c,
            stream_row(&live, 0),
        );
        store.on_stream_media_base("main", 0, 115 * SEC);

        // Scene switches at t=25, t=45, t=65; stop at t=90.
        store.on_scene_switch(
            125 * SEC,
            "code",
            Some("Live Coding".into()),
            CanvasId::Main,
            Some((1, 25.0)),
        );
        store.on_scene_switch(
            145 * SEC,
            "demo",
            Some("Demo".into()),
            CanvasId::Main,
            Some((1, 45.0)),
        );
        store.on_scene_switch(
            165 * SEC,
            "outro",
            Some("Wrap Up".into()),
            CanvasId::Main,
            Some((1, 65.0)),
        );

        // Stop recording at t=80, stream stays live until t=90.
        store.on_recording_stopped(180 * SEC, "2026-12-21T10:01:20Z".into(), "");
        assert!(store.active.is_some(), "show stays live while stream runs");

        live.state = StreamState::Offline;
        live.frames_sent = 2250;
        store.on_stream_event(
            190 * SEC,
            "2026-12-21T10:01:30Z".into(),
            &c,
            stream_row(&live, 0),
        );
        assert!(store.active.is_none(), "show ends when last output stops");

        let take_ch = store
            .reader()
            .chapters(
                ShowChaptersParams {
                    clock: Some("take-1".into()),
                    ..Default::default()
                },
                190 * SEC,
            )
            .unwrap();
        assert_eq!(
            take_ch.text,
            "00:00 Starting Soon\n00:25 Live Coding\n00:45 Demo\n01:05 Wrap Up"
        );

        let stream_ch = store
            .reader()
            .chapters(
                ShowChaptersParams {
                    clock: Some("main".into()),
                    ..Default::default()
                },
                190 * SEC,
            )
            .unwrap();
        assert_eq!(
            stream_ch.text,
            "00:00 Starting Soon\n00:10 Live Coding\n00:30 Demo\n00:50 Wrap Up"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn two_destinations_started_at_different_times() {
        let dir = temp_dir("two-dest");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(
            &[
                ("s1", "Intro"),
                ("s2", "Main"),
                ("s3", "Q&A"),
                ("s4", "Outro"),
            ],
            "s1",
        );

        let mut main = stream_status("main", StreamState::Live, StreamService::Twitch);
        store.on_stream_event(0, "2026-12-21T10:00:00Z".into(), &c, stream_row(&main, 0));
        store.on_stream_media_base("main", 0, 0);

        // Marker at t=10 before youtube starts.
        store.on_marker(10 * SEC, 10 * SEC, "Pre-YouTube".into(), None, None);
        store.on_scene_switch(20 * SEC, "s2", Some("Main".into()), CanvasId::Main, None);

        // Second destination starts at t=30 while "s2" is already on air.
        let mut yt = stream_status("youtube", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(
            30 * SEC,
            "2026-12-21T10:00:30Z".into(),
            &c,
            stream_row(&yt, 0),
        );
        store.on_stream_media_base("youtube", 0, 30 * SEC);

        store.on_scene_switch(50 * SEC, "s3", Some("Q&A".into()), CanvasId::Main, None);
        store.on_scene_switch(75 * SEC, "s4", Some("Outro".into()), CanvasId::Main, None);

        main.state = StreamState::Offline;
        yt.state = StreamState::Offline;
        store.on_stream_event(
            100 * SEC,
            "2026-12-21T10:01:40Z".into(),
            &c,
            stream_row(&main, 0),
        );
        store.on_stream_event(
            100 * SEC,
            "2026-12-21T10:01:40Z".into(),
            &c,
            stream_row(&yt, 0),
        );

        let main_ch = store
            .reader()
            .chapters(
                ShowChaptersParams {
                    clock: Some("main".into()),
                    ..Default::default()
                },
                100 * SEC,
            )
            .unwrap();
        assert_eq!(
            main_ch.text,
            "00:00 Intro\n00:10 Pre-YouTube\n00:20 Main\n00:50 Q&A\n01:15 Outro"
        );

        let yt_ch = store
            .reader()
            .chapters(
                ShowChaptersParams {
                    clock: Some("youtube".into()),
                    ..Default::default()
                },
                100 * SEC,
            )
            .unwrap();
        assert_eq!(yt_ch.text, "00:00 Main\n00:20 Q&A\n00:45 Outro");
        assert!(!yt_ch.text.contains("Pre-YouTube"));

        // In the next show main joins late. Its media base must not
        // shift either a current marker or a target before it joined.
        yt.state = StreamState::Live;
        main.state = StreamState::Live;
        store.on_stream_event(120 * SEC, wall_now(), &c, stream_row(&yt, 0));
        store.on_stream_media_base("youtube", 0, 121 * SEC);
        store.on_stream_event(180 * SEC, wall_now(), &c, stream_row(&main, 0));
        store.on_stream_media_base("main", 0, 181 * SEC);
        let at = 190 * SEC + 600_000;
        let current = store.on_marker(at, at, "Now".into(), None, None).unwrap();
        let earlier = store
            .on_marker(at, at - 20 * SEC, "Earlier".into(), Some(20.0), None)
            .unwrap();
        let summary = store.reader().get(Default::default(), 191 * SEC).unwrap();
        assert_eq!(current.1, 70.001);
        assert_eq!(earlier.1, 50.001);
        assert_eq!(current.1, summary.markers[1].time_seconds);
        assert_eq!(earlier.1, summary.markers[0].time_seconds);
        assert_eq!(summary.markers[1].clocks["main"], 9.001);
        assert!(!summary.markers[0].clocks.contains_key("main"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconnect_short_gap_stays_continuous_and_long_gap_splits_sections() {
        let dir = temp_dir("reconnect");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(
            &[
                ("a", "Opening"),
                ("b", "Deep Dive"),
                ("c", "Demo"),
                ("d", "Wrap"),
            ],
            "a",
        );

        // Short outage: 25 s (<= 90 s).
        let mut s = stream_status("main", StreamState::Live, StreamService::Twitch);
        store.on_stream_event(0, "2026-12-21T10:00:00Z".into(), &c, stream_row(&s, 0));
        store.on_stream_media_base("main", 0, 0);
        store.on_scene_switch(
            20 * SEC,
            "b",
            Some("Deep Dive".into()),
            CanvasId::Main,
            None,
        );
        s.state = StreamState::Reconnecting;
        s.last_error = Some("connection reset".into());
        store.on_stream_event(
            35 * SEC,
            "2026-12-21T10:00:35Z".into(),
            &c,
            stream_row(&s, 0),
        );
        s.state = StreamState::Live;
        s.reconnects = 1;
        s.outage_seconds = 25.0;
        s.last_error = None;
        store.on_stream_event(
            60 * SEC,
            "2026-12-21T10:01:00Z".into(),
            &c,
            stream_row(&s, 0),
        );
        store.on_stream_media_base("main", 0, 60 * SEC);
        store.on_scene_switch(80 * SEC, "c", Some("Demo".into()), CanvasId::Main, None);
        s.state = StreamState::Offline;
        store.on_stream_event(
            100 * SEC,
            "2026-12-21T10:01:40Z".into(),
            &c,
            stream_row(&s, 0),
        );

        let short_ch = store
            .reader()
            .chapters(Default::default(), 100 * SEC)
            .unwrap();
        assert_eq!(short_ch.text, "00:00 Opening\n00:20 Deep Dive\n01:20 Demo");
        assert!(
            short_ch
                .notes
                .iter()
                .any(|n| n.contains("25.0 s outage") && n.contains("about 25.0 s late"))
        );
        assert!(short_ch.chapters.iter().all(|c| c.section.is_none()));

        // Long outage: 120 s (> 90 s) splits into 2 sections each starting at 00:00.
        let mut s2 = stream_status("main", StreamState::Live, StreamService::Twitch);
        store.on_stream_event(
            200 * SEC,
            "2026-12-21T11:00:00Z".into(),
            &c,
            stream_row(&s2, 0),
        );
        store.on_stream_media_base("main", 0, 200 * SEC);
        store.on_scene_switch(
            215 * SEC,
            "b",
            Some("Deep Dive".into()),
            CanvasId::Main,
            None,
        );
        store.on_scene_switch(230 * SEC, "c", Some("Demo".into()), CanvasId::Main, None);
        s2.state = StreamState::Reconnecting;
        s2.last_error = Some("ISP dropped".into());
        store.on_stream_event(
            250 * SEC,
            "2026-12-21T11:00:50Z".into(),
            &c,
            stream_row(&s2, 0),
        );
        // Reconnect 120 s later at 370 s.
        s2.state = StreamState::Live;
        s2.reconnects = 1;
        s2.outage_seconds = 120.0;
        s2.last_error = None;
        store.on_stream_event(
            370 * SEC,
            "2026-12-21T11:02:50Z".into(),
            &c,
            stream_row(&s2, 0),
        );
        store.on_stream_media_base("main", 0, 370 * SEC);
        store.on_scene_switch(
            390 * SEC,
            "b",
            Some("Deep Dive".into()),
            CanvasId::Main,
            None,
        );
        store.on_scene_switch(410 * SEC, "d", Some("Wrap".into()), CanvasId::Main, None);
        s2.state = StreamState::Offline;
        store.on_stream_event(
            440 * SEC,
            "2026-12-21T11:04:00Z".into(),
            &c,
            stream_row(&s2, 0),
        );

        let long_ch = store
            .reader()
            .chapters(Default::default(), 440 * SEC)
            .unwrap();
        assert!(long_ch.notes.iter().any(|n| n.contains("longer than 90 s")));
        assert!(
            long_ch
                .text
                .contains("Part 1:\n00:00 Opening\n00:15 Deep Dive\n00:30 Demo")
        );
        assert!(
            long_ch
                .text
                .contains("Part 2 (after 120 s outage):\n00:00 Demo\n00:20 Deep Dive\n00:40 Wrap")
        );
        assert_eq!(long_ch.chapters[0].section, Some(1));
        assert_eq!(long_ch.chapters[3].section, Some(2));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pausing_recording_excludes_pause_from_take_but_not_stream() {
        let dir = temp_dir("pause");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(
            &[("s1", "Part 1"), ("s2", "Part 2"), ("s3", "Part 3")],
            "s1",
        );

        store.on_take_start(0, "2026-12-21T10:00:00Z".into(), &c, 1, None, None, None);
        let mut s = stream_status("main", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(0, "2026-12-21T10:00:00Z".into(), &c, stream_row(&s, 0));
        store.on_stream_media_base("main", 0, 0);

        store.on_scene_switch(
            15 * SEC,
            "s2",
            Some("Part 2".into()),
            CanvasId::Main,
            Some((1, 15.0)),
        );
        // Pause recording from t=25 to t=55 (30 s paused).
        store.on_take_pause(25 * SEC, "", 1, true, 25.0, 0.0);
        store.on_take_pause(55 * SEC, "", 2, false, 25.0, 30.0);
        // Switch at t=70 (take time = 70 - 30 = 40 s; stream time = 70 s).
        store.on_scene_switch(
            70 * SEC,
            "s3",
            Some("Part 3".into()),
            CanvasId::Main,
            Some((1, 40.0)),
        );
        // Marker at t=85 with back_seconds=5 -> target t=80 (take time 50 s, stream time 80 s).
        store.on_marker(
            85 * SEC,
            80 * SEC,
            "Climax".into(),
            Some(5.0),
            Some((1, 50.0)),
        );

        store.on_recording_stopped(100 * SEC, "2026-12-21T10:01:40Z".into(), "");
        s.state = StreamState::Offline;
        store.on_stream_event(
            100 * SEC,
            "2026-12-21T10:01:40Z".into(),
            &c,
            stream_row(&s, 0),
        );

        let take_ch = store
            .reader()
            .chapters(
                ShowChaptersParams {
                    clock: Some("take-1".into()),
                    ..Default::default()
                },
                100 * SEC,
            )
            .unwrap();
        assert_eq!(
            take_ch.text,
            "00:00 Part 1\n00:15 Part 2\n00:40 Part 3\n00:50 Climax"
        );

        let stream_ch = store
            .reader()
            .chapters(
                ShowChaptersParams {
                    clock: Some("main".into()),
                    ..Default::default()
                },
                100 * SEC,
            )
            .unwrap();
        assert_eq!(
            stream_ch.text,
            "00:00 Part 1\n00:15 Part 2\n01:10 Part 3\n01:20 Climax"
        );

        let summary = store.reader().get(Default::default(), 100 * SEC).unwrap();
        let take_clock = summary.clocks.iter().find(|c| c.id == "take-1").unwrap();
        assert!((take_clock.paused_seconds - 30.0).abs() < 0.01);
        assert!((take_clock.duration_seconds - 70.0).abs() < 0.01);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn no_scene_change_and_fewer_than_three_chapters_omit_text_with_note() {
        let dir = temp_dir("few-chapters");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(&[("only", "Just Chatting")], "only");

        let mut s = stream_status("main", StreamState::Live, StreamService::Twitch);
        store.on_stream_event(0, "2026-12-21T10:00:00Z".into(), &c, stream_row(&s, 0));
        store.on_stream_media_base("main", 0, 0);
        s.state = StreamState::Offline;
        store.on_stream_event(
            120 * SEC,
            "2026-12-21T10:02:00Z".into(),
            &c,
            stream_row(&s, 0),
        );

        let ch = store
            .reader()
            .chapters(Default::default(), 120 * SEC)
            .unwrap();
        assert!(
            ch.text.is_empty(),
            "must not print YouTube-ignored text: {:?}",
            ch.text
        );
        assert_eq!(ch.chapters.len(), 1);
        assert_eq!(ch.chapters[0].label, "Just Chatting");
        assert!(ch.notes.iter().any(|n| n.contains("at least 3 chapters")));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn dozens_of_quick_switches_merge_cleanly() {
        let dir = temp_dir("quick-switches");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(
            &[
                ("a", "Intro"),
                ("b", "Flash"),
                ("c", "Cam"),
                ("d", "Main Demo"),
                ("e", "Outro"),
            ],
            "a",
        );

        let mut s = stream_status("main", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(0, "2026-12-21T10:00:00Z".into(), &c, stream_row(&s, 0));
        store.on_stream_media_base("main", 0, 0);

        // 30 rapid switches (1 s each) from t=20 to t=50.
        for i in 0..30 {
            let scene = if i % 2 == 0 { "b" } else { "c" };
            store.on_scene_switch((20 + i) * SEC, scene, None, CanvasId::Main, None);
        }
        store.on_marker(45 * SEC, 45 * SEC, "Before".into(), None, None);
        store.on_scene_switch(50 * SEC, "d", None, CanvasId::Main, None);
        store.on_marker(54 * SEC, 54 * SEC, "After".into(), None, None);
        store.on_scene_switch(100 * SEC, "e", None, CanvasId::Main, None);
        // Short 3 s tail switch before stop -> merged into Outro.
        store.on_scene_switch(127 * SEC, "b", None, CanvasId::Main, None);
        s.state = StreamState::Offline;
        store.on_stream_event(
            130 * SEC,
            "2026-12-21T10:02:10Z".into(),
            &c,
            stream_row(&s, 0),
        );

        let ch = store
            .reader()
            .chapters(Default::default(), 130 * SEC)
            .unwrap();
        assert_eq!(ch.text, "00:00 Intro\n00:50 Main Demo\n01:40 Outro");
        for label in ["Flash", "Cam", "Before", "After"] {
            assert!(ch.notes.iter().any(|n| n.contains(label)));
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scene_renamed_and_deleted_mid_show_keeps_human_names() {
        let dir = temp_dir("rename-delete");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c1 = ctx(
            &[("s1", "Starting"), ("s2", "Old Name"), ("s3", "Ending")],
            "s1",
        );
        let mut s = stream_status("main", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(0, "2026-12-21T10:00:00Z".into(), &c1, stream_row(&s, 0));
        store.on_stream_media_base("main", 0, 0);

        store.on_scene_switch(
            20 * SEC,
            "s2",
            Some("Old Name".into()),
            CanvasId::Main,
            None,
        );

        // Rename s2 -> "Live Coding", delete s1, and stay on s2.
        let c2 = ctx(&[("s2", "Live Coding"), ("s3", "Ending")], "s2");
        store.on_setup_changed(25 * SEC, &c2);

        // Delete the currently live scene s2 so daemon falls back to s3.
        let c3 = ctx(&[("s3", "Ending")], "s3");
        store.on_setup_changed(45 * SEC, &c3);

        s.state = StreamState::Offline;
        store.on_stream_event(
            70 * SEC,
            "2026-12-21T10:01:10Z".into(),
            &c3,
            stream_row(&s, 0),
        );

        let ch = store
            .reader()
            .chapters(Default::default(), 70 * SEC)
            .unwrap();
        assert_eq!(ch.text, "00:00 Starting\n00:20 Live Coding\n00:45 Ending");

        let summary = store.reader().get(Default::default(), 70 * SEC).unwrap();
        let s1_row = summary.scenes.iter().find(|r| r.scene == "s1").unwrap();
        assert_eq!(s1_row.name, "Starting");
        let s2_row = summary.scenes.iter().find(|r| r.scene == "s2").unwrap();
        assert_eq!(s2_row.name, "Live Coding");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn marker_back_seconds_before_start_clamps_to_zero() {
        let dir = temp_dir("back-clamp");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(&[("s1", "Intro"), ("s2", "Body"), ("s3", "Outro")], "s1");

        let mut s = stream_status("main", StreamState::Live, StreamService::Twitch);
        store.on_stream_event(
            100 * SEC,
            "2026-12-21T10:00:00Z".into(),
            &c,
            stream_row(&s, 0),
        );
        store.on_stream_media_base("main", 0, 100 * SEC);

        // Placed at t=5 with back_seconds=30 -> target is -25s, clamped to 0.
        let placed = store.on_marker(105 * SEC, 75 * SEC, "Hot Open".into(), Some(30.0), None);
        assert_eq!(placed.unwrap().1, 0.0);
        store.on_scene_switch(120 * SEC, "s2", None, CanvasId::Main, None);
        store.on_scene_switch(140 * SEC, "s3", None, CanvasId::Main, None);
        s.state = StreamState::Offline;
        store.on_stream_event(
            160 * SEC,
            "2026-12-21T10:01:00Z".into(),
            &c,
            stream_row(&s, 0),
        );

        let ch = store
            .reader()
            .chapters(Default::default(), 160 * SEC)
            .unwrap();
        assert_eq!(ch.text, "00:00 Intro\n00:20 Body\n00:40 Outro");
        assert!(ch.notes.iter().any(|n| n.contains("Hot Open")));
        let only = store
            .reader()
            .chapters(
                ShowChaptersParams {
                    include: Some(vec![ChapterSource::Markers]),
                    ..Default::default()
                },
                160 * SEC,
            )
            .unwrap();
        assert_eq!(only.chapters[0].label, "Hot Open");
        assert!(ch.notes.iter().any(|n| n.contains("clamped to 00:00")));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stream_error_details_never_enter_the_log_or_summary() {
        let dir = temp_dir("private-server");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(&[("a", "A")], "a");
        let mut s = stream_status("main", StreamState::Live, StreamService::Custom);
        s.server = "rtmp://localhost/private-path?private-query".into();
        store.on_stream_event(0, wall_now(), &c, stream_row(&s, 0));
        s.last_error = Some(format!("failed to write to {}", s.server));
        s.state = StreamState::Reconnecting;
        store.on_stream_event(SEC, wall_now(), &c, stream_row(&s, 0));
        s.state = StreamState::Failed;
        store.on_stream_event(2 * SEC, wall_now(), &c, stream_row(&s, 0));
        let summary = store.reader().get(Default::default(), 3 * SEC).unwrap();
        let file = dir.join(format!("{}.jsonl", summary.id));
        assert!(!fs::read_to_string(file).unwrap().contains("private-"));
        let mut legacy = store.reader().load_show(None, 3 * SEC).unwrap();
        legacy.records.push(ShowRecord::Warning {
            offset_ns: SEC,
            message: format!(
                "the vertical stream to backup failed to start: {}",
                s.server
            ),
        });
        legacy.records.push(ShowRecord::Warning {
            offset_ns: SEC,
            message: "the camera failed to start: disconnected".into(),
        });
        let read = build_summary(&legacy, &BTreeMap::new()).unwrap();
        assert_eq!(
            read.warnings[0].message,
            "the vertical stream to backup failed to start: stream_failed"
        );
        assert_eq!(
            read.warnings[1].message,
            "the camera failed to start: disconnected"
        );
        assert!(
            !serde_json::to_string(&summary)
                .unwrap()
                .contains("private-")
        );
        assert_eq!(
            summary.outages[0].reason.as_deref(),
            Some("connection_lost")
        );
        assert_eq!(
            summary.clocks[0].ended_reason.as_deref(),
            Some("stream_failed")
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn restart_adds_each_runs_final_counters_without_inventing_an_outage() {
        let dir = temp_dir("restart");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(&[("a", "A")], "a");
        let mut keep = stream_status("keep", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(0, wall_now(), &c, stream_row(&keep, 0));
        for (start, count) in [(0, 10), (45, 3)] {
            let mut s = stream_status("main", StreamState::Live, StreamService::Twitch);
            store.on_stream_event(start * SEC, wall_now(), &c, stream_row(&s, 0));
            let mut reader = store.reader();
            reader.live_counts.insert(
                "main".into(),
                (
                    0,
                    StreamCounts {
                        frames_sent: 123,
                        dropped_frames: 2,
                        ..Default::default()
                    },
                ),
            );
            let live = reader.get(Default::default(), (start + 15) * SEC).unwrap();
            let clock = live.clocks.iter().find(|c| c.id == "main").unwrap();
            assert_eq!(clock.frames_sent, Some(if start == 0 { 123 } else { 1123 }));
            assert_eq!(live.dropped_frames.stream, if start == 0 { 2 } else { 12 });
            s.frames_sent = count * 100;
            s.dropped_frames = count;
            s.outage_frames = count * 2;
            s.outage_seconds = count as f64;
            s.audio_dropouts = count;
            s.reconnects = 1;
            store.on_stream_event((start + 25) * SEC, wall_now(), &c, stream_row(&s, 0));
            s.state = StreamState::Offline;
            store.on_stream_event((start + 30) * SEC, wall_now(), &c, stream_row(&s, 0));
        }
        let summary = store.reader().get(Default::default(), 80 * SEC).unwrap();
        let clock = summary.clocks.iter().find(|c| c.id == "main").unwrap();
        assert_eq!(clock.frames_sent, Some(1300));
        assert_eq!(clock.dropped_frames, 13);
        assert_eq!(clock.outage_frames, 26);
        assert_eq!(clock.outage_seconds, 13.0);
        assert_eq!(clock.audio_dropouts, 13);
        assert_eq!(clock.reconnects, 2);
        assert_eq!(clock.duration_seconds, 60.0);
        assert!(summary.outages.is_empty());
        let ch = store
            .reader()
            .chapters(Default::default(), 80 * SEC)
            .unwrap();
        assert!(ch.notes.iter().any(|n| n.contains("restarted")));
        assert!(!ch.notes.iter().any(|n| n.contains("90 s")));
        assert_eq!(ch.chapters.last().unwrap().section, Some(2));

        keep.state = StreamState::Offline;
        store.on_stream_event(81 * SEC, wall_now(), &c, stream_row(&keep, 0));

        // One sender is still draining when the same slot goes live
        // again. Its late events cannot anchor or finish the replacement.
        let mut old = stream_status("main", StreamState::Live, StreamService::Twitch);
        let mut next = old.clone();
        old.frames_sent = 80;
        store.on_stream_event(90 * SEC, wall_now(), &c, stream_row(&old, 1));
        store.on_stream_media_base("main", 1, 90 * SEC);
        old.frames_sent = 99;
        store.append(ShowRecord::StreamSample {
            generation: 1,
            counts: (&old).into(),
        });
        store.on_stream_event(100 * SEC, wall_now(), &c, stream_row(&next, 2));
        store.on_stream_media_base("main", 1, 98 * SEC);
        store.on_stream_media_base("main", 2, 101 * SEC);
        let draining = store.reader().get(Default::default(), 102 * SEC).unwrap();
        assert_eq!(draining.clocks[0].frames_sent, Some(99));
        old.state = StreamState::Reconnecting;
        store.on_stream_event(102 * SEC, wall_now(), &c, stream_row(&old, 1));
        old.state = StreamState::Offline;
        old.frames_sent = 100;
        store.on_stream_event(103 * SEC, wall_now(), &c, stream_row(&old, 1));
        store.on_stream_event(104 * SEC, wall_now(), &c, stream_row(&old, 1));
        store
            .on_marker(105 * SEC, 105 * SEC, "New".into(), None, None)
            .unwrap();
        let mut reader = store.reader();
        reader
            .live_counts
            .insert("main".into(), (1, StreamCounts::from(&old)));
        let live = reader.get(Default::default(), 106 * SEC).unwrap();
        assert_eq!(live.status, ShowStatus::Live);
        assert_eq!(live.clocks[0].frames_sent, Some(100));
        assert_eq!(live.markers[0].clocks["main"], 4.0);
        next.state = StreamState::Offline;
        next.frames_sent = 60;
        store.on_stream_event(110 * SEC, wall_now(), &c, stream_row(&next, 2));
        let summary = store.reader().get(Default::default(), 111 * SEC).unwrap();
        assert_eq!(summary.status, ShowStatus::Finished);
        assert_eq!(summary.clocks.len(), 1);
        assert_eq!(summary.clocks[0].frames_sent, Some(160));
        assert_eq!(summary.clocks[0].duration_seconds, 19.0);
        assert!(summary.outages.is_empty());

        // Reverse the Stop order. Even with a third show already live,
        // the late final count belongs only to the closed show.
        old.state = StreamState::Live;
        old.frames_sent = 21;
        next.state = StreamState::Live;
        next.frames_sent = 0;
        store.on_stream_event(120 * SEC, wall_now(), &c, stream_row(&old, 3));
        store.on_stream_event(125 * SEC, wall_now(), &c, stream_row(&next, 4));
        next.state = StreamState::Offline;
        next.frames_sent = 7;
        store.on_stream_event(126 * SEC, wall_now(), &c, stream_row(&next, 4));
        let closed = store.reader().get(Default::default(), 126 * SEC).unwrap();
        assert_eq!(closed.status, ShowStatus::Finished);
        assert_eq!(closed.clocks[0].frames_sent, Some(28));
        store.on_take_start(127 * SEC, wall_now(), &c, 1, None, None, None);
        old.state = StreamState::Offline;
        old.frames_sent = 22;
        store.on_stream_event(128 * SEC, wall_now(), &c, stream_row(&old, 3));
        let reader = store.reader();
        let latest = reader.get(Default::default(), 129 * SEC).unwrap();
        assert_eq!(latest.status, ShowStatus::Live);
        assert_eq!(latest.clocks.len(), 1);
        assert_eq!(latest.clocks[0].id, "take-1");
        let final_show = reader
            .get(
                ShowGetParams {
                    show: Some(closed.id),
                },
                129 * SEC,
            )
            .unwrap();
        assert_eq!(final_show.status, ShowStatus::Finished);
        assert_eq!(final_show.clocks[0].frames_sent, Some(29));
        assert_eq!(final_show.duration_seconds, closed.duration_seconds);
        assert_eq!(final_show.ended_at, closed.ended_at);
        store.on_recording_stopped(130 * SEC, wall_now(), "");
        assert_eq!(
            store
                .reader()
                .get(Default::default(), 131 * SEC)
                .unwrap()
                .id,
            latest.id
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn take_named_destination_and_backdated_markers_keep_distinct_ordered_clocks() {
        let dir = temp_dir("namespaces");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(&[("a", "A")], "a");
        store.on_take_start(0, wall_now(), &c, 1, None, None, None);
        let s = stream_status("take-1", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(5 * SEC, wall_now(), &c, stream_row(&s, 0));
        store.on_stream_media_base("take-1", 0, 6 * SEC);
        for (placed, target, name) in [(30, 30, "third"), (40, 20, "first"), (45, 20, "second")] {
            store.on_marker(placed * SEC, target * SEC, name.into(), None, None);
        }
        let summary = store.reader().get(Default::default(), 60 * SEC).unwrap();
        assert_eq!(
            summary
                .markers
                .iter()
                .map(|m| m.label.as_str())
                .collect::<Vec<_>>(),
            ["first", "second", "third"]
        );
        assert_eq!(summary.markers[0].clocks["take-1"], 20.0);
        assert_eq!(summary.markers[0].clocks["stream/take-1"], 14.0);
        for (id, seconds) in [("take-1", 20.0), ("stream/take-1", 14.0)] {
            let ch = store
                .reader()
                .chapters(
                    ShowChaptersParams {
                        clock: Some(id.into()),
                        ..Default::default()
                    },
                    60 * SEC,
                )
                .unwrap();
            assert_eq!(ch.chapters[1].time_seconds, seconds);
        }
        let _ = fs::remove_dir_all(dir);
    }
    #[test]
    fn crash_mid_show_still_reads_and_next_start_closes_as_interrupted() {
        let dir = temp_dir("crash");
        let show_id = {
            let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
            let c = ctx(&[("a", "Intro"), ("b", "Work"), ("c", "End")], "a");
            let s = stream_status("main", StreamState::Live, StreamService::Twitch);
            store.on_stream_event(0, "2026-12-21T10:00:00Z".into(), &c, stream_row(&s, 0));
            store.on_stream_media_base("main", 0, 0);
            store.on_scene_switch(15 * SEC, "b", None, CanvasId::Main, None);
            store.on_scene_switch(35 * SEC, "c", None, CanvasId::Main, None);
            store.on_marker(39 * SEC, 39 * SEC, "Crash soon".into(), None, None);
            store.append(ShowRecord::Heartbeat {
                offset_ns: 50 * SEC,
            });
            let id = store.active.as_ref().unwrap().id.clone();
            drop(store.reader());
            // Simulate a mid-write partial line followed by SIGKILL (drop without shutdown).
            let path = dir.join(format!("{id}.jsonl"));
            let mut f = open_append(&path).unwrap();
            f.write_all(b"{\"type\":\"marker\",\"label\":\"\xe2\x98")
                .unwrap();
            f.flush().unwrap();
            id
        };

        // Even before recovery runs, reading the raw file works.
        let path = dir.join(format!("{show_id}.jsonl"));
        let read_end = || interrupted_at(&path, &BTreeMap::new(), &BTreeMap::new()).unwrap();
        assert_eq!(read_end().unwrap().0, 50 * SEC);

        // Next daemon start closes it as interrupted.
        let reopened = ShowStore::open(dir.clone(), 10, Weak::new());
        drop(reopened.reader());
        assert_eq!(read_end(), None);
        drop(ShowStore::open(dir.clone(), 10, Weak::new()).reader());
        let again = record_rows(File::open(path).unwrap())
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            again
                .iter()
                .filter(|row| matches!(row, ShowRecord::ShowEnd { .. }))
                .count(),
            1
        );

        let summary = reopened
            .reader()
            .get(
                ShowGetParams {
                    show: Some(show_id.clone()),
                },
                0,
            )
            .unwrap();
        assert_eq!(summary.status, ShowStatus::Interrupted);
        assert_eq!(summary.duration_seconds, 50.0);
        assert_eq!(
            summary.ended_at.as_deref(),
            Some("2026-12-21T10:00:50.000+00:00")
        );
        assert_eq!(
            summary
                .scenes
                .iter()
                .map(|scene| scene.seconds)
                .sum::<f64>(),
            50.0
        );
        assert_eq!(summary.markers.len(), 1);

        let ch = reopened
            .reader()
            .chapters(
                ShowChaptersParams {
                    show: Some(show_id),
                    ..Default::default()
                },
                0,
            )
            .unwrap();
        assert_eq!(ch.text, "00:00 Intro\n00:15 Work\n00:35 End");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn crossing_midnight_and_wall_clock_jump_use_monotonic_clock() {
        let dir = temp_dir("midnight");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(
            &[
                ("a", "Late Night"),
                ("b", "After Midnight"),
                ("c", "DST Jump"),
            ],
            "a",
        );

        // Wall clock crosses midnight AND jumps backwards 1 hour (DST / NTP step).
        let mut s = stream_status("main", StreamState::Live, StreamService::Youtube);
        store.on_stream_event(
            500 * SEC,
            "2026-11-01T23:59:50-04:00".into(),
            &c,
            stream_row(&s, 0),
        );
        store.on_stream_media_base("main", 0, 500 * SEC);
        store.on_scene_switch(520 * SEC, "b", None, CanvasId::Main, None);
        store.on_scene_switch(545 * SEC, "c", None, CanvasId::Main, None);
        s.state = StreamState::Offline;
        // Wall clock says 23:01:10 (an hour earlier!) while monotonic moved +80 s.
        store.on_stream_event(
            580 * SEC,
            "2026-11-01T23:01:10-05:00".into(),
            &c,
            stream_row(&s, 0),
        );

        let summary = store.reader().get(Default::default(), 580 * SEC).unwrap();
        assert_eq!(summary.duration_seconds, 80.0);

        let ch = store
            .reader()
            .chapters(Default::default(), 580 * SEC)
            .unwrap();
        assert_eq!(
            ch.text,
            "00:00 Late Night\n00:20 After Midnight\n00:45 DST Jump"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn long_labels_newlines_and_control_chars_are_sanitized() {
        let raw = "  Hello\r\n\tworld\x00\x1b[31m\x07\u{061C}\u{202E}\u{2066}   test  ";
        let clean = sanitize_label(raw, "Fallback");
        assert_eq!(clean, "Hello world[31m test");
        assert!(!clean.chars().any(char::is_control));

        let huge = "A".repeat(250);
        let clipped = sanitize_label(&huge, "Fallback");
        assert_eq!(clipped.chars().count(), MAX_CHAPTER_LABEL_CHARS);
        assert!(clipped.ends_with('…'));

        assert_eq!(sanitize_label("\r\n\x00\t", "Fallback"), "Fallback");
    }

    #[test]
    fn unwritable_disk_never_fails_and_warns_once() {
        let dir = temp_dir("unwritable");
        // Put a regular file where the shows directory should be so creating/writing fails.
        let blocker = dir.join("not-a-dir");
        fs::write(&blocker, b"blocker").unwrap();
        let mut store = ShowStore::open(blocker.clone(), 10, Weak::new());
        let c = ctx(&[("a", "A"), ("b", "B"), ("c", "C")], "a");

        let mut s = stream_status("main", StreamState::Live, StreamService::Twitch);
        store.on_stream_event(0, wall_now(), &c, stream_row(&s, 0));
        store.on_scene_switch(15 * SEC, "b", None, CanvasId::Main, None);
        store.on_scene_switch(30 * SEC, "c", None, CanvasId::Main, None);
        assert!(
            store
                .on_marker(40 * SEC, 40 * SEC, "Still works".into(), None, None)
                .is_some()
        );
        s.state = StreamState::Offline;
        store.on_stream_event(50 * SEC, wall_now(), &c, stream_row(&s, 0));

        // In-memory fallback still serves `show_get` and `show_chapters`.
        let summary = store.reader().get(Default::default(), 50 * SEC).unwrap();
        assert_eq!(summary.duration_seconds, 50.0);
        assert_eq!(
            summary
                .notes
                .iter()
                .filter(|note| note.contains("disk write failed"))
                .count(),
            1
        );
        assert_eq!(summary.markers.len(), 1);
        let ch = store
            .reader()
            .chapters(Default::default(), 50 * SEC)
            .unwrap();
        assert_eq!(ch.text, "00:00 A\n00:15 B\n00:30 C\n00:40 Still works");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn blocked_writer_keeps_boundaries_and_counts_overflow_without_waiting() {
        let dir = temp_dir("pressure");
        // A full, undrained file queue simulates a filesystem which never
        // returns. The clock worker must still place markers and finish.
        let (tx, rx) = mpsc::sync_channel(QUEUE_DEPTH);
        let mut store = ShowStore {
            disk: Queue {
                tx,
                pending: Arc::default(),
                lost: Arc::default(),
            },
            active: None,
            draining: BTreeMap::new(),
            cached_ctx: ShowContext::default(),
            input_lost: Arc::default(),
        };
        let c = ctx(&[("a", "A")], "a");
        store.on_take_start(0, wall_now(), &c, 1, None, None, None);
        let total = 4 * QUEUE_DEPTH;
        let mut accepted = 0;
        for i in 0..total {
            let at = i as i64;
            if store.on_marker(at, at, "Here".into(), None, None).is_some() {
                accepted += 1;
            }
        }
        assert!(accepted > 0 && accepted < total);
        // Overloaded reads cannot steal the space for closing records;
        // rejecting a query isn't an event loss.
        for _ in 0..QUEUE_DEPTH {
            let (reply, _) = mpsc::sync_channel(1);
            store.snapshot(reply);
        }
        store.on_recording_stopped(SEC, wall_now(), "");
        drop(store);
        let mut files = Files::open(dir.clone(), 10, Weak::new());
        for job in rx {
            if let DiskJob::Row {
                origin_ns,
                record,
                pending_finals,
            } = job
            {
                files.append(origin_ns, record, pending_finals);
            }
        }
        let summary = files.view.get(Default::default(), SEC).unwrap();
        assert_eq!(summary.status, ShowStatus::Finished);
        assert_eq!(summary.markers.len(), accepted);
        assert_eq!(
            summary.notes,
            [format!(
                "Show log queue overflow: {} events lost.",
                total - accepted
            )]
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn detached_reads_and_byte_caps_hold_with_or_without_a_disk() {
        let dir = temp_dir("byte-caps");
        let blocker = dir.join("not-a-directory");
        fs::write(&blocker, "blocked").unwrap();
        let c = ctx(&[("a", "A")], "a");
        for path in [&dir, &blocker] {
            let mut store = ShowStore::open(path.clone(), 10, Weak::new());
            for i in 0..6 {
                store.on_take_start(0, wall_now(), &c, 1, None, None, None);
                store.on_marker(SEC, SEC, format!("first {i}"), None, None);
                let view = store.reader();
                for n in 0..320 {
                    store.on_marker(2 * SEC, 2 * SEC, "x".repeat(MAX_TEXT_BYTES), None, None);
                    if n % 80 == 79 {
                        drop(store.reader());
                    }
                }
                let old = view.get(Default::default(), 2 * SEC).unwrap();
                assert_eq!(old.markers.len(), 1);
                assert_eq!(old.status, ShowStatus::Live);
                let latest = store.reader();
                let show = latest.active.as_ref().unwrap();
                assert!(show.fallback.len() <= MAX_FALLBACK_BYTES);
                if path == &dir {
                    assert!(
                        show.fallback.is_empty() && show.disk_bytes > MAX_FALLBACK_BYTES as u64
                    );
                } else {
                    assert!(show.omitted > 0 && show.disk_bytes == 0);
                }
                store.on_recording_stopped(3 * SEC, wall_now(), "");
                let finished = store.reader();
                assert!(
                    finished
                        .recent
                        .iter()
                        .map(|s| s.fallback.len())
                        .sum::<usize>()
                        <= MAX_RECENT_BYTES
                );
                let summary = finished.get(Default::default(), 4 * SEC).unwrap();
                assert_eq!(summary.status, ShowStatus::Finished);
                if path == &blocker {
                    assert!(summary.notes.iter().any(|n| n.contains("omitted")));
                } else {
                    assert_eq!(summary.markers.len(), 321);
                    assert!(finished.recent.is_empty());
                }
            }
        }
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn pruning_keeps_newest_shows_up_to_limit() {
        let dir = temp_dir("prune");
        let mut store = ShowStore::open(dir.clone(), 3, Weak::new());
        let c = ctx(&[("a", "A")], "a");

        let mut ids = Vec::new();
        for i in 0..5 {
            let mut s = stream_status("main", StreamState::Live, StreamService::Twitch);
            store.on_stream_event(
                i * 10 * SEC,
                format!("2026-12-21T10:0{i}:00Z"),
                &c,
                stream_row(&s, 0),
            );
            ids.push(store.active.as_ref().unwrap().id.clone());
            s.state = StreamState::Offline;
            store.on_stream_event(
                (i * 10 + 5) * SEC,
                format!("2026-12-21T10:0{i}:05Z"),
                &c,
                stream_row(&s, 0),
            );
        }

        let listed = store
            .reader()
            .list(ShowListParams::default(), 100 * SEC)
            .unwrap();
        assert_eq!(listed.retention_limit, 3);
        assert_eq!(listed.total, 3);
        let kept: Vec<&str> = listed.shows.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(
            kept,
            vec![ids[4].as_str(), ids[3].as_str(), ids[2].as_str()]
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clocks_follow_targets_finalization_cannot_extend_a_split_or_open_pause() {
        let dir = temp_dir("boundaries");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(&[("a", "A")], "a");
        let mut stream = stream_status("main", StreamState::Live, StreamService::Twitch);
        store.on_stream_event(0, wall_now(), &c, stream_row(&stream, 0));
        store.on_take_start(5 * SEC, wall_now(), &c, 1, Some("a".into()), None, None);
        store.on_take_start(35 * SEC, wall_now(), &c, 2, Some("a".into()), None, None);
        let before = store.reader().get(Default::default(), 34 * SEC).unwrap();
        assert_eq!(before.clocks[1].duration_seconds, 29.0);
        store.on_marker(35 * SEC, 35 * SEC, "Boundary".into(), None, Some((2, 0.0)));
        store.on_marker(36 * SEC, 36 * SEC, "Second".into(), None, Some((2, 1.0)));
        let live = store.reader().get(Default::default(), 36 * SEC).unwrap();
        assert_eq!(live.clocks[1].duration_seconds, 30.0);
        for marker in live.markers {
            assert!(marker.clocks.contains_key("take-2"));
            assert!(!marker.clocks.contains_key("take-1"));
        }
        store.on_take_end(
            42 * SEC,
            1,
            TakeResult {
                status: SessionStatus::Complete,
                duration_seconds: Some(30.0),
                dropped_frames: 3,
                audio_dropouts: 1,
                by_file_drops: BTreeMap::new(),
                errors: Vec::new(),
                warnings: Vec::new(),
            },
        );
        store.on_take_pause(50 * SEC, "a", 1, true, 45.0, 0.0);
        store.on_take_pause(66 * SEC, "a", 2, false, 45.0, 16.0);
        store.on_recording_stopped(65 * SEC, wall_now(), "a");
        store.on_take_start(70 * SEC, wall_now(), &c, 1, Some("b".into()), None, None);
        store.on_recording_stopped(71 * SEC, wall_now(), "a");
        store.on_take_pause(72 * SEC, "a", 3, true, 45.0, 16.0);
        store.on_take_pause(76 * SEC, "b", 1, true, 6.0, 0.0);
        store.on_take_pause(80 * SEC, "b", 2, false, 6.0, 4.0);
        store.on_take_pause(81 * SEC, "b", 1, true, 7.0, 4.0);
        store.on_warning(86 * SEC, "device interrupted".into());
        stream.state = StreamState::Reconnecting;
        store.on_stream_event(86 * SEC, wall_now(), &c, stream_row(&stream, 0));
        stream.state = StreamState::Live;
        store.on_stream_event(88 * SEC, wall_now(), &c, stream_row(&stream, 0));
        store.on_recording_stopped(110 * SEC, wall_now(), "b");
        // A stream-only backdate can refer to media already closed.
        store.on_marker(116 * SEC, 86 * SEC, "Back".into(), Some(30.0), None);
        stream.state = StreamState::Offline;
        store.on_stream_event(120 * SEC, wall_now(), &c, stream_row(&stream, 0));
        let view = store.reader();
        let summary = view.get(Default::default(), 130 * SEC).unwrap();
        assert_eq!(summary.clocks[1].dropped_frames, 3);
        assert_eq!(summary.clocks[2].paused_seconds, 15.0);
        assert_eq!(summary.clocks[3].paused_seconds, 4.0);
        assert_eq!(summary.clocks[3].label, "Take 3");
        assert_eq!(summary.clocks[3].duration_seconds, 36.0);
        let parsed = parse_show(&view.load_show(None, 130 * SEC).unwrap()).unwrap();
        assert_eq!(parsed.pauses.len(), 2);
        assert_eq!(parsed.pauses[0].end_ns, Some(65 * SEC));
        let clocks = &summary.markers[2].clocks;
        assert_eq!(clocks["take-3"], 12.0);
        assert_eq!(clocks["main"], 86.0);
        assert_eq!(&summary.warnings[0].clocks, clocks);
        assert_eq!(&summary.outages[0].clocks, clocks);

        // Stop can also beat a future pause in a recording-only show.
        store.on_take_start(130 * SEC, wall_now(), &c, 1, Some("c".into()), None, None);
        store.on_take_pause(141 * SEC, "c", 1, true, 11.0, 0.0);
        store.on_recording_stopped(140 * SEC, wall_now(), "c");
        let stopped = store.reader().get(Default::default(), 142 * SEC).unwrap();
        assert_eq!(stopped.duration_seconds, 10.0);
        assert_eq!(stopped.clocks[0].paused_seconds, 0.0);
        // Chapter membership independent of scene priority: an explicit
        // marker at zero belongs to the second take, even after finalization.
        for (id, label) in [("take-1", "A"), ("take-2", "Boundary"), ("take-3", "Back")] {
            let ch = view
                .chapters(
                    ShowChaptersParams {
                        show: Some(summary.id.clone()),
                        clock: Some(id.into()),
                        include: Some(vec![ChapterSource::Markers]),
                        ..Default::default()
                    },
                    130 * SEC,
                )
                .unwrap();
            assert_eq!(ch.chapters.last().unwrap().label, label);
        }
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn cover_changes_the_visible_scene_and_transient_opener_yields_to_first_long_scene() {
        let dir = temp_dir("covered");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(
            &[
                ("old", "Previous"),
                ("a", "Welcome"),
                ("brb", "Break"),
                ("b", "Demo"),
            ],
            "old",
        );
        store.on_take_start(0, wall_now(), &c, 1, None, None, None);
        store.on_scene_switch(SEC / 8, "a", None, CanvasId::Main, None);
        store.cached_ctx.cover_scene = Some("brb".into());
        store.on_cover(20 * SEC, true, None);
        store.on_marker(35 * SEC, 35 * SEC, "Private".into(), None, None);
        store.on_marker(
            36 * SEC,
            12 * SEC,
            "Placed under cover".into(),
            Some(24.0),
            None,
        );
        store.on_scene_switch(25 * SEC, "b", None, CanvasId::Main, None);
        store.on_cover(80 * SEC, false, None);
        store.on_marker(81 * SEC, 60 * SEC, "Hidden target".into(), Some(21.0), None);
        store.on_marker(82 * SEC, 82 * SEC, "Just after".into(), None, None);
        store.on_marker(90 * SEC, 90 * SEC, " \t\n".into(), None, None);
        store.on_marker(95 * SEC, 95 * SEC, "Details".into(), None, None);
        store.on_recording_stopped(110 * SEC, wall_now(), "");
        let view = store.reader();
        let summary = view.get(Default::default(), 115 * SEC).unwrap();
        assert_eq!(summary.scenes[0].seconds, 60.0);
        assert_eq!(summary.scenes[0].scene, "brb");
        assert_eq!(summary.scenes[1].seconds, 30.0);
        assert_eq!(summary.scenes[1].scene, "b");
        let ch = view.chapters(Default::default(), 115 * SEC).unwrap();
        assert_eq!(ch.text, "00:00 Welcome\n01:20 Demo\n01:35 Details");
        assert_eq!(summary.markers.len(), 6);
        let notes = ch.notes.join(" ");
        assert!(notes.contains("Just after") && notes.contains("Break"));
        assert!(!notes.contains("Private") && !notes.contains("Hidden target"));
        let markers = view
            .chapters(
                ShowChaptersParams {
                    include: Some(vec![ChapterSource::Markers]),
                    min_seconds: Some(1.0),
                    ..Default::default()
                },
                115 * SEC,
            )
            .unwrap();
        assert_eq!(
            markers.text,
            "00:00 Previous\n01:22 Just after\n01:35 Details"
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn a_show_started_under_black_tracks_only_what_viewers_can_see() {
        let dir = temp_dir("initial-cover");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let mut c = ctx(&[("a", "Intro"), ("b", "Demo"), ("brb", "Break")], "a");
        c.covered = true;
        store.on_take_start(0, wall_now(), &c, 1, None, None, None);
        c.current_scene = Some("b".into());
        store.on_setup_changed(5 * SEC, &c);
        c.cover_scene = Some("brb".into());
        store.on_setup_changed(20 * SEC, &c);
        store.on_cover(40 * SEC, false, None);
        store.on_recording_stopped(60 * SEC, wall_now(), "");
        let view = store.reader();
        let ch = view.chapters(Default::default(), 60 * SEC).unwrap();
        assert_eq!(ch.chapters.len(), 1);
        assert_eq!(ch.chapters[0].label, "Demo");
        let summary = view.get(Default::default(), 60 * SEC).unwrap();
        assert_eq!(summary.alerts.len(), 2);
        assert_eq!(summary.alerts[0].summary, "Covered");
        assert_eq!(summary.alerts[0].time_seconds, 0.0);
        assert_eq!(summary.alerts[1].summary, "Uncovered");
        assert_eq!(summary.scenes.len(), 3);
        assert!(summary.scenes.iter().all(|s| s.seconds == 20.0));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn generic_notable_events_and_take_drops_appear_in_summary() {
        let dir = temp_dir("notable");
        let mut store = ShowStore::open(dir.clone(), 10, Weak::new());
        let c = ctx(&[("a", "A")], "a");

        store.on_take_start(
            0,
            "2026-12-21T10:00:00Z".into(),
            &c,
            1,
            None,
            Some("proj".into()),
            None,
        );
        store.on_notable_event(
            5 * SEC,
            "audio_alert".into(),
            "Mic muted while talking".into(),
            serde_json::json!({"kind": "talking_while_muted", "source": "mic"}),
        );
        store.on_notable_event(
            12 * SEC,
            "cover_changed".into(),
            "Cover enabled (.env opened)".into(),
            serde_json::json!({"on": true}),
        );
        store.on_notable_event(
            20 * SEC,
            "cue_fired".into(),
            "Cue start_live fired".into(),
            serde_json::json!({"id": "start_live"}),
        );
        store.on_warning(22 * SEC, "camera dropped 2 frame(s)".into());
        store.on_replay_saved(25 * SEC, CanvasId::Main, "/tmp/replay.mp4".into(), 15.0);

        let manifest = SessionManifest {
            covers: Vec::new(),
            version: 1,
            setup: "Stream Setup".into(),
            status: SessionStatus::Complete,
            started_at: "2026-12-21T10:00:00Z".into(),
            host_time_ns: 0,
            duration_seconds: Some(30.0),
            files: vec![ManifestFile {
                path: "program.mp4".into(),
                part: None,
                source: "program".into(),
                kind: "program".into(),
                width: 1280,
                height: 720,
                fps: 30,
                audio: vec![],
                start_offset_seconds: Some(0.0),
                duration_seconds: Some(30.0),
                frames: Some(900),
                frames_captured: None,
                repeated_frames: Some(0),
                dropped_frames: Some(4),
                audio_dropouts: Some(1),
                audio_stops: vec![],
                encoder: None,
            }],
            video_recovery: None,
            markers: vec![],
            scenes: vec![],
            vertical_scenes: vec![],
            canvas_scenes: BTreeMap::new(),
            pauses: vec![],
            warnings: vec![],
            errors: vec![],
            cameras: BTreeMap::new(),
        };
        store.on_take_end(30 * SEC, 1, TakeResult::from(&manifest));
        store.on_recording_stopped(30 * SEC, "2026-12-21T10:00:30Z".into(), "");

        let summary = store.reader().get(Default::default(), 30 * SEC).unwrap();
        assert_eq!(summary.alerts.len(), 3);
        assert_eq!(summary.alerts[0].kind, "audio_alert");
        assert_eq!(summary.alerts[1].kind, "cover_changed");
        assert_eq!(summary.alerts[2].kind, "cue_fired");
        assert_eq!(summary.warnings.len(), 1);
        assert_eq!(summary.replays.len(), 1);
        assert_eq!(summary.dropped_frames.recording, 4);
        assert_eq!(summary.dropped_frames.total, 4);
        assert_eq!(summary.dropped_frames.audio_dropouts, 1);

        let _ = fs::remove_dir_all(&dir);
    }
}
