//! Cues (`cue_*`): actions the engine runs by itself at a time, after a
//! while, or when an on-screen countdown ends. One worker waits for them,
//! started by the first cue; nothing runs on the media tick.
//!
//! Due cues stay in the book until the action commits to a target under
//! daemon state. Hold, Cancel, replacement and revocation can still win
//! while a previous cue runs, a thread starts or an edit is being planned.
//!
//! Lock order: daemon state, then the cue book. Never wait on the worker,
//! run an action or publish under either. The worker sleeps with no state.

use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, OnceLock, Weak};
use std::thread;
use std::time::Duration;

use chrono::{DateTime, Local, SecondsFormat, Utc};
use isocast_protocol::agent::{Problem, ProblemSeverity};
use isocast_protocol::api::{Event, RpcError};
use isocast_protocol::caller::{Caller, Origin};
use isocast_protocol::cues::{
    Cue, CueCancelParams, CueHoldParams, CueList, CueOutcome, CueSetParams, CueState, CueWhen,
    CuesStatus, FinishedCue, MAX_AHEAD_SECONDS, MAX_CUES, MAX_LATE_SECONDS, WaitingCue,
};
use isocast_protocol::hotkeys::{Arguments, Binding, Phase};
use isocast_protocol::{CanvasId, Setup};
use parking_lot::{Condvar, Mutex};

use crate::show_log::clean_label;
use crate::{Daemon, PluginCaller, State, callers, hotkeys};
use judge::{Clocks, Counting, Follow, Moment, Verdict, steady};
use words::Expected;

mod judge;
mod words;

/// How often the worker looks at the countdowns cues follow, and at the
/// clocks (which jump when the computer sleeps or its clock is set) for the
/// rest. It wakes for a known moment by itself.
const COUNTDOWN_POLL: Duration = Duration::from_millis(100);
const CLOCK_POLL: Duration = Duration::from_secs(1);
/// Slow actions can retain images and file handles. Cover has its own slot.
const ACTION_SLOTS: usize = 4;
/// How many finished cues `recent` keeps.
const RECENT: usize = MAX_CUES;
const PLUGIN_GONE: &str = "the plugin that set it was disabled, removed or replaced";
const UNPAIRED: &str = "the computer that set it was unpaired";

#[derive(Default)]
pub(crate) struct Cues {
    shared: Arc<Shared>,
    worker: OnceLock<()>,
    file: Mutex<Option<std::path::PathBuf>>,
    /// A request may already be parsed when its connection is closed.
    /// Updated at the pairing store's commit, before cleanup can wait on
    /// daemon state. Leaf lock: never take state, book or store inside it.
    unpaired: Mutex<HashSet<String>>,
}

impl Cues {
    pub(super) fn pairing_changed(&self, client: &str, paired: bool) {
        let mut unpaired = self.unpaired.lock();
        if paired {
            unpaired.remove(client);
        } else {
            unpaired.insert(client.into());
        }
    }

    fn unpaired(&self, caller: &Caller) -> bool {
        matches!(&caller.origin, Origin::Remote { client_id, .. } if self.unpaired.lock().contains(client_id))
    }
}

#[derive(Default)]
struct Shared {
    book: Mutex<Book>,
    /// Signalled when the book changes.
    changed: Condvar,
}

#[derive(Default)]
struct Book {
    /// In the order they were set.
    waiting: Vec<Waiting>,
    /// Held, and by whom if they said.
    held: Option<Option<String>>,
    /// Reserved under the book lock before spawning. The attempt lives
    /// until dispatch returns or unwinds, even after the cue was claimed.
    actions: [Weak<()>; ACTION_SLOTS],
    cover_action: Weak<()>,
    /// One ordered batch at a time. Its last serial attempt keeps the slot
    /// until all earlier scene changes, markers and setup saves return.
    ordered: Weak<()>,
    recent: VecDeque<FinishedCue>,
    /// Lost at startup, until set again.
    lost: Vec<(String, String)>,
    /// The worker coalesces removals across a batch, outside dispatch.
    dirty: bool,
    /// A watcher can disconnect or kill the engine on the first event.
    /// Publish these only once the batch has left the recovery file.
    completed: Vec<Event>,
}

/// Descriptions only. This file is never a source of commands or authority.
#[derive(serde::Serialize, serde::Deserialize)]
struct SavedCue {
    id: String,
    label: Option<String>,
    words: String,
    by: Option<String>,
}

impl Book {
    fn restart_warning(&self) -> Option<String> {
        if self.lost.is_empty() {
            return None;
        }
        let names = self
            .lost
            .iter()
            .map(|(id, words)| format!("{id} ({words})"))
            .collect::<Vec<_>>();
        Some(format!(
            "The engine restarted with cues waiting: {}. They were skipped; set them again.",
            names.join(", ")
        ))
    }
}

impl Daemon {
    /// Run once before accepting requests. Consume the record even if the
    /// next engine also crashes. A clean shutdown has already removed it.
    pub(crate) fn recover_cues(&self, path: std::path::PathBuf) {
        *self.cues.file.lock() = Some(path.clone());
        let saved = match std::fs::read(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(error) => Err(error.into()),
            Ok(bytes) => {
                serde_json::from_slice::<Vec<SavedCue>>(&bytes).map_err(anyhow::Error::from)
            }
        };
        let message = match saved {
            Ok(saved) => {
                let mut book = self.cues.shared.book.lock();
                let at = Local::now().to_rfc3339_opts(SecondsFormat::Millis, false);
                for mut cue in saved {
                    cue.id = clean_label(&cue.id);
                    cue.label = cue.label.map(|label| clean_label(&label));
                    cue.words = clean_label(&cue.words);
                    cue.by = cue.by.map(|by| clean_label(&by));
                    book.lost.push((
                        cue.id.clone(),
                        cue.label.clone().unwrap_or_else(|| cue.words.clone()),
                    ));
                    book.finish(FinishedCue {
                        id: cue.id,
                        label: cue.label,
                        words: cue.words,
                        by: cue.by,
                        at: at.clone(),
                        outcome: CueOutcome::Skipped,
                        late_ms: None,
                        why: Some("the engine restarted while it was waiting; set it again".into()),
                    });
                }
                book.restart_warning()
            }
            Err(error) => Some(format!(
                "Could not read the cues waiting at restart: {error}. Check the plan and set them again."
            )),
        };
        self.save_cues();
        if let Some(message) = message {
            self.publish(Event::Warning { message });
        }
    }

    pub(crate) fn lost_cues_warning(&self) -> Option<String> {
        self.cues.shared.book.lock().restart_warning()
    }

    /// Serialize writers *before* sampling the book, so a slow writer can
    /// never put back a cancelled cue. File -> book; callers have dropped
    /// state and book, and no engine or book lock is held for disk I/O.
    fn save_cues(&self) {
        if let Err(error) = self.cues.save() {
            self.publish(Event::Warning {
                message: format!("Could not update the list of cues for crash recovery: {error:#}"),
            });
        }
    }
}

impl Cues {
    fn save(&self) -> anyhow::Result<()> {
        let file = self.file.lock();
        let mut book = self.shared.book.lock();
        book.dirty = false;
        let Some(path) = file.as_ref() else {
            return Ok(());
        };
        let waiting: Vec<_> = {
            book.waiting
                .iter()
                .map(|w| SavedCue {
                    id: w.cue.id.clone(),
                    label: w.cue.label.clone(),
                    words: words::action(&w.names, &w.cue.action),
                    by: w.by.clone(),
                })
                .collect()
        };
        drop(book);
        if waiting.is_empty() {
            for file in [
                path.clone(),
                path.with_added_extension("partial"),
                path.with_added_extension("bak"),
            ] {
                if let Err(error) = std::fs::remove_file(file)
                    && error.kind() != std::io::ErrorKind::NotFound
                {
                    return Err(error.into());
                }
            }
        } else {
            crate::store::write_atomically(path, &serde_json::to_vec(&waiting)?)?;
        }
        Ok(())
    }
}

/// A cue and what firing it needs.
#[derive(Clone)]
struct Waiting {
    cue: Cue,
    moment: Moment,
    /// Shared with the compositor. Cover can change without taking daemon state.
    cover: Arc<isocast_engine::cover::Cover>,
    /// Who set it: its action runs as their request, held to their policy.
    caller: Caller,
    plugin: Option<Arc<crate::plugins::Scope>>,
    by: Option<String>,
    set_at: DateTime<Local>,
    /// [`steady`] when it was set.
    set: Duration,
    /// The scene collection it was set for: another can have scenes and
    /// sources with the same ids.
    collection: Option<String>,
    show: Option<u64>,
    output: Option<Target>,
    names: Arc<words::Names>,
    /// Not set yet, in a dry run.
    proposed: bool,
    /// Due and still waiting for a worker. Warn once per wait.
    busy: bool,
    /// One dispatch attempt. A replacement with the same id cannot be
    /// claimed by the old attempt. An abandoned attempt can be retried.
    attempt: Weak<()>,
}

/// Why a cue doesn't fire, and whether someone should be warned.
struct Skip {
    why: String,
    warn: bool,
}

/// A cue whose moment has come.
struct Due {
    cue: Waiting,
    worker: Worker,
    attempt: Arc<()>,
}

#[derive(PartialEq, Eq)]
enum Worker {
    Cover,
    Ordered,
    Parallel,
}

// The hotkey/RPC path is synchronous on the caller's thread, just like
// PluginCaller. Only the action that locks the target can claim a cue.
// A skipped or withdrawn attempt must never run or report a second result.
thread_local! {
    static DISPATCH: RefCell<Option<Dispatch>> = const { RefCell::new(None) };
}

struct Dispatch {
    attempt: Weak<()>,
    decision: Option<Decision>,
}

enum Decision {
    Withdrawn,
    Skip(Skip),
    Fire(Duration),
}

pub(super) fn dispatching() -> bool {
    DISPATCH.with_borrow(Option::is_some)
}

struct Entered;

impl Drop for Entered {
    fn drop(&mut self) {
        DISPATCH.set(None);
    }
}

/// What one look at the waiting cues found.
struct Pass {
    due: Vec<Due>,
    skipped: Vec<(Waiting, Skip)>,
    /// How long until the next look.
    sleep: Duration,
    /// A countdown started, was edited or left the air.
    moved: bool,
    overload: Option<String>,
}

fn invalid(message: impl Into<String>) -> RpcError {
    RpcError {
        code: RpcError::INVALID_PARAMS,
        message: message.into(),
    }
}

fn read_clocks() -> Clocks {
    Clocks {
        steady: steady(),
        wall: Utc::now(),
        engine: crate::now(),
    }
}

/// Who sets, cancels or holds cues: the label they gave, and the name of a
/// client on another computer or of a plugin.
fn who(label: Option<String>) -> Option<String> {
    let label = label
        .filter(|label| !label.trim().is_empty())
        .or_else(callers::request_by);
    let from = PluginCaller::current()
        .map(|id| format!("plugin {id}"))
        .or_else(callers::by);
    match (label, from) {
        (Some(label), Some(from)) => Some(format!("{label} ({from})")),
        (label, from) => label.or(from),
    }
    .map(|by| clean_label(&by))
    .filter(|by| !by.is_empty())
}

/// Whether anyone could be watching: anything streams, records or feeds the
/// virtual camera, or is starting to.
fn going_out(state: &State) -> bool {
    state.session.is_some()
        || state.streaming()
        || state.streams_starting != 0
        || state.camera.active()
}

/// The canvas an action is for, if it names one.
fn canvas_of(arguments: &Arguments) -> Option<CanvasId> {
    match arguments {
        Arguments::Scene(args) => Some(args.canvas),
        Arguments::Take(args) => Some(args.canvas),
        Arguments::TakeWith(args) => Some(args.canvas),
        Arguments::Stream(args) => Some(args.canvas),
        Arguments::Replay(args) => Some(args.canvas),
        _ => None,
    }
}

impl State {
    /// Called under state, before attaching a recording or stream, and
    /// when scheduling and claiming its cues. The first output starts the
    /// show; overlapping outputs belong to it. Otherwise the first recording
    /// of show B could match a stop planned during a stream-only show A.
    pub(super) fn cue_show(&self) -> u64 {
        self.output_run + u64::from(self.session.is_none() && !self.streaming())
    }
}

/// With no output yet a plan may start and end one show. Once that
/// generation has ended its actions cannot roll over to another show.
#[derive(Clone, PartialEq)]
enum Target {
    Recording(u64),
    Streams(u64),
    Replay(u64),
}

impl Target {
    fn of(state: &State, cue: &Cue) -> Option<Self> {
        match (cue.action.action.as_str(), cue.action.arguments().ok()?) {
            ("streaming.stop", Arguments::Stream(args)) => {
                let generation = state
                    .stream_starts
                    .get(&args.canvas)
                    .copied()
                    .unwrap_or_default();
                Some(Self::Streams(
                    generation + u64::from(!state.streaming_on(args.canvas)),
                ))
            }
            ("replay.stop" | "replay.save", Arguments::Replay(args)) => {
                Some(Self::Replay(state.replay.cue_generation(args.canvas)))
            }
            ("recording.stop" | "recording.split" | "recording.pause" | "recording.resume", _) => {
                Some(Self::Recording(
                    state
                        .session
                        .as_ref()
                        .map_or(state.next_session + 1, |s| s.id),
                ))
            }
            _ => None,
        }
    }

    fn ended(&self) -> &'static str {
        match self {
            Self::Recording(_) => "the recording it was set for has ended",
            Self::Streams(_) => "the streams it was set for have changed",
            Self::Replay(_) => "the replay buffer it was set for has ended",
        }
    }
}

/// Scheduling is not a grant to perform the underlying RPC. Include
/// actions like setup edits and program switches which bypass Daemon::call.
fn plugin_refusal(scope: &crate::plugins::Scope, cue: &Cue) -> Option<String> {
    let method = match cue.action.action.as_str() {
        "scene.switch" => "switch_scene",
        "scene.preview" => "preview",
        "transition.take" | "transition.take_with" => "take",
        "transition.set" | "audio.mute" | "audio.unmute" | "item.show" | "item.hide" => "apply",
        "recording.start" => "start",
        "recording.stop" => "request_stop",
        "recording.pause" => "pause",
        "recording.resume" => "resume",
        "recording.split" => "split",
        "recording.marker" => "marker",
        "streaming.stop" => "stream_stop",
        "replay.start" => "replay_start",
        "replay.stop" => "replay_stop",
        "replay.save" => "replay_save",
        "program.screenshot" => "snapshot",
        "cover.on" => "cover",
        _ => return Some("this action is unavailable to plugins".into()),
    };
    scope
        .method_refusal("cue_set")
        .or_else(|| scope.method_refusal(method))
}

/// A setter needs field paths and valid ids. Once accepted, explain a
/// missing target using the names the operator saw when setting the cue.
fn check_references(setup: &Setup, cue: &Cue, saved: Option<&words::Names>) -> Result<(), String> {
    let within = |field: &str, error: RpcError| {
        let message = error.message;
        format!(
            "{field}: {}",
            message.strip_prefix("canvas: ").unwrap_or(&message)
        )
    };
    let arguments = cue.action.arguments().map_err(|e| format!("do.{e}"))?;
    if let Some(canvas) = canvas_of(&arguments).filter(|canvas| !canvas.is_main()) {
        let checked = if matches!(arguments, Arguments::Stream(_) | Arguments::Replay(_)) {
            if setup.has_canvas(canvas) {
                Ok(())
            } else {
                Err(crate::failed(anyhow::anyhow!(crate::streams::no_canvas(
                    setup, canvas
                ))))
            }
        } else {
            crate::check_independent_canvas(setup, canvas, "switch scenes on")
        };
        checked.map_err(|e| match saved {
            Some(_) => format!("the {canvas} canvas is no longer available for this action"),
            None => within("do.args.canvas", e),
        })?;
    }
    let check_scene = |id: &str| {
        crate::check_scene(Some(setup), id).map_err(|e| match saved {
            Some(names) => format!("{} is no longer in this collection", names.scene),
            None => within("do.args.scene", e),
        })
    };
    match &arguments {
        Arguments::Scene(args) => check_scene(&args.scene)?,
        Arguments::Source(args) => {
            hotkeys::check_audio(setup, &args.source).map_err(|e| match saved {
                Some(names) => {
                    format!("{} is no longer available as an audio source", names.source)
                }
                None => format!("do.{}", e.message),
            })?;
        }
        Arguments::Item(args) => {
            check_scene(&args.scene)?;
            let scene = setup.scenes.iter().find(|s| s.id == args.scene);
            let mut ids = Vec::new();
            let items = scene.map(|scene| serde_json::to_value(&scene.items).unwrap_or_default());
            hotkeys::item_ids(&items.unwrap_or_default(), &mut ids);
            if !ids.contains(&args.item) {
                if let Some(names) = saved {
                    return Err(format!(
                        "{} is no longer in {}",
                        names.source,
                        words::scene(setup, &args.scene)
                    ));
                }
                return Err(format!(
                    "do.args.item: no item {:?} in scene {:?}; items: {}",
                    args.item,
                    args.scene,
                    ids.join(", ")
                ));
            }
        }
        _ => {}
    }
    if let Some(scene) = &cue.only_if_scene {
        crate::check_scene(Some(setup), scene).map_err(|e| match saved {
            Some(names) => format!("{} is no longer in this collection", names.guard),
            None => within("only_if_scene", e),
        })?;
    }
    if let CueWhen::CountdownEnds(id) = &cue.when {
        let countdowns: Vec<&str> = setup
            .sources
            .iter()
            .filter(|source| words::countdown(setup, &source.id).is_some())
            .map(|source| source.id.as_str())
            .collect();
        if !countdowns.contains(&id.as_str()) {
            if let Some(names) = saved {
                return Err(format!(
                    "{} is no longer available as a countdown",
                    names.countdown
                ));
            }
            let what = match setup.source(id) {
                Some(_) => format!("source {id:?} isn't a countdown"),
                None => format!("no source {id:?}"),
            };
            return Err(format!(
                "when.countdown_ends: {what}; {}",
                if countdowns.is_empty() {
                    "the setup has no countdown: add a text source with countdown_seconds to a \
                     scene (the stream-starter template's countdown_minutes makes one)"
                        .to_string()
                } else {
                    format!("countdowns: {}", countdowns.join(", "))
                }
            ));
        }
        if words::scenes_showing(setup, id, cue).is_empty() {
            if let Some(names) = saved {
                return Err(format!("no scene shows the countdown {}", names.countdown));
            }
            return Err(format!(
                "when.countdown_ends: no scene shows {id:?}, so it never counts down; add it to \
                 one, or show its item"
            ));
        }
    }
    Ok(())
}

impl Waiting {
    /// Why its ids don't mean what they did when it was set: another scene
    /// collection is in use.
    fn foreign(&self, state: &State) -> Option<String> {
        let current = state.file.current().map(|c| &c.collection);
        (self.collection.as_ref() != current).then(|| "another scene collection is in use".into())
    }

    /// Why it would be skipped now for want of something it refers to.
    fn problem(&self, state: &State) -> Option<String> {
        self.problem_in(state, state.setup.as_ref())
    }

    fn problem_in(&self, state: &State, setup: Option<&Setup>) -> Option<String> {
        let Some(setup) = setup else {
            return Some("there is no live setup".into());
        };
        self.foreign(state).or_else(|| {
            if self.show.is_some_and(|show| show != state.cue_show()) {
                return Some("the show it was set for has ended".into());
            }
            if let Some(output) = &self.output
                && Target::of(state, &self.cue).as_ref() != Some(output)
            {
                return Some(output.ended().into());
            }
            check_references(setup, &self.cue, Some(&self.names)).err()
        })
    }

    /// The countdown must be visible on the action's canvas. An action
    /// without a canvas can follow a countdown on any program.
    fn counting(&self, state: &State) -> Counting {
        let CueWhen::CountdownEnds(id) = &self.cue.when else {
            return None;
        };
        if self.foreign(state).is_some() {
            return None;
        }
        let setup = state.setup.as_ref()?;
        let whole = words::countdown(setup, id)?;
        let since = state.engine.as_ref()?.on_air_since(id)?;
        let covered = self.cover.is_on();
        let shows = |canvas| {
            state
                .visible_scene(setup, canvas, covered)
                .is_some_and(|scene| {
                    scene
                        .shown_sources_on(&setup.scenes, canvas)
                        .contains(&id.as_str())
                })
        };
        let arguments = self.cue.action.arguments();
        let shown = match arguments.as_ref().ok().and_then(canvas_of) {
            Some(canvas) => shows(canvas),
            None => shows(CanvasId::Main) || setup.extra_canvas_ids().into_iter().any(shows),
        };
        shown.then_some((since, whole))
    }

    /// Whether it may still fire, looked at as it does.
    fn ready(&self, state: &State) -> Result<(), Skip> {
        if let Some(why) = self.problem(state) {
            return Err(Skip { why, warn: true });
        }
        let skip = |why: String| Err(Skip { why, warn: false });
        if matches!(self.cue.when, CueWhen::CountdownEnds(_)) && self.counting(state).is_none() {
            return skip("the show had moved on from the countdown before it ended".into());
        }
        let arguments = self.cue.action.arguments();
        let canvas = arguments
            .as_ref()
            .ok()
            .and_then(canvas_of)
            .unwrap_or_default();
        let setup = state.setup.as_ref().expect("checked by problem");
        let covered = self.cover.is_on();
        if let Some(only) = &self.cue.only_if_scene {
            let scene = state.visible_scene(setup, canvas, covered);
            if scene.is_none_or(|actual| actual.id != *only) {
                let expected = words::scene(setup, only);
                return skip(match scene {
                    Some(actual) => format!(
                        "{} was on air instead of {expected}",
                        words::scene(setup, &actual.id)
                    ),
                    None => format!("{expected} wasn't on air"),
                });
            }
        }
        if self.cue.action.action == "scene.switch"
            && let Ok(Arguments::Scene(args)) = &arguments
            && state.return_scene(canvas).as_ref() == Some(&args.scene)
        {
            let scene = words::scene(setup, &args.scene);
            return skip(if covered {
                format!("{scene} was already selected for the return")
            } else {
                format!("{scene} was already on air")
            });
        }
        Ok(())
    }

    fn words(&self, state: &State) -> String {
        if let Some(setup) = &state.setup
            && self.problem(state).is_none()
        {
            return words::action(&words::Names::of(setup, &self.cue), &self.cue.action);
        }
        words::action(&self.names, &self.cue.action)
    }

    /// The cue as `cue_list` shows it, and how soon it is expected.
    fn view(&self, state: &State, clocks: &Clocks, now: DateTime<Local>) -> (Duration, WaitingCue) {
        // A copy: looking doesn't advance it.
        let mut moment = self.moment.clone();
        let verdict = moment.judge(clocks, self.set, self.counting(state), going_out(state));
        let whole = match (&self.cue.when, &state.setup) {
            (CueWhen::CountdownEnds(id), Some(setup)) => words::countdown(setup, id),
            _ => None,
        };
        let off_air = matches!(
            &moment,
            Moment::Countdown(Follow { run: Some(run), .. }) if run.left == Some(true)
        );
        let expected = match verdict {
            Verdict::Wait(Some(left)) if off_air => Expected::Lost(left),
            Verdict::Wait(Some(left)) => Expected::In(left),
            Verdict::Wait(None) => whole.map_or(Expected::Unknown, Expected::AfterStart),
            Verdict::Due(_) | Verdict::Skip { .. } => Expected::In(Duration::ZERO),
        };
        let (state_now, left) = match &expected {
            Expected::In(left) => (CueState::Scheduled, Some(*left)),
            Expected::Lost(left) => (CueState::OffAir, Some(*left)),
            Expected::AfterStart(_) | Expected::Unknown => (CueState::WaitingForCountdown, None),
        };
        // One waiting for its countdown sorts as if that started now.
        let order = left.or(whole).unwrap_or(Duration::MAX);
        let problem = self.problem(state);
        let words = match &state.setup {
            Some(setup) => {
                let live = problem
                    .is_none()
                    .then(|| words::Names::of(setup, &self.cue));
                words::cue(
                    setup,
                    &self.cue,
                    live.as_ref().unwrap_or(&self.names),
                    &expected,
                    now,
                )
            }
            None => self.words(state),
        };
        let view = WaitingCue {
            id: self.cue.id.clone(),
            label: self.cue.label.clone(),
            when: self.cue.when.clone(),
            action: self.cue.action.clone(),
            only_if_scene: self.cue.only_if_scene.clone(),
            words,
            state: state_now,
            fires_at: left
                .and_then(|left| chrono::Duration::from_std(left).ok())
                .map(|left| (now + left).to_rfc3339_opts(SecondsFormat::Millis, false)),
            seconds_left: left.map(|left| (left.as_secs_f64() * 1e3).round() / 1e3),
            problem,
            set_at: self.set_at.to_rfc3339_opts(SecondsFormat::Millis, false),
            by: self.by.clone(),
        };
        (order, view)
    }
}

impl Book {
    /// The plan of `waiting`, as every cue method returns it.
    fn list(&self, state: &State, waiting: &[Waiting], dry_run: bool) -> CueList {
        let (clocks, now) = (read_clocks(), Local::now());
        let mut views: Vec<(Duration, WaitingCue, bool)> = waiting
            .iter()
            .map(|cue| {
                let (order, view) = cue.view(state, &clocks, now);
                (order, view, cue.proposed)
            })
            .collect();
        views.sort_by_key(|(order, ..)| *order);
        let count = match views.len() {
            1 => "1 cue".to_string(),
            n => format!("{n} cues"),
        };
        let mut text = match (views.is_empty(), dry_run) {
            (true, _) => "No cues are waiting.".to_string(),
            (_, true) => format!("Not set yet. The plan would be {count}, in this order:"),
            (_, false) => format!("{count} waiting, in this order:"),
        };
        for (i, (_, view, proposed)) in views.iter().enumerate() {
            text.push_str(&format!("\n{}. {}", i + 1, view.words));
            if let Some(problem) = &view.problem {
                text.push_str(&format!(" It would be skipped now: {problem}."));
            }
            if dry_run && !proposed {
                text.push_str(" (Already set.)");
            }
        }
        if self.held.is_some() {
            text.push_str(
                "\nCues are held: nothing fires until they are released, and a cue whose moment \
                 comes meanwhile is skipped.",
            );
        }
        let mut notes = countdown_notes(state, waiting, &clocks);
        if let Some(message) = busy_note(waiting) {
            notes.push(message);
        }
        CueList {
            text,
            cues: views.into_iter().map(|(_, view, _)| view).collect(),
            held: self.held.is_some(),
            held_by: self.held.clone().flatten(),
            dry_run,
            notes,
            recent: self.recent.iter().cloned().collect(),
        }
    }

    fn finish(&mut self, cue: FinishedCue) {
        if self.recent.len() == RECENT {
            self.recent.pop_front();
        }
        self.recent.push_back(cue);
    }

    /// Judge every waiting cue, taking out those that are over. While held,
    /// a cue whose moment has come is skipped, so a release never fires a
    /// backlog.
    fn look(&mut self, state: &State) -> Pass {
        let clocks = read_clocks();
        let going_out = going_out(state);
        let mut pass = Pass {
            due: Vec::new(),
            skipped: Vec::new(),
            sleep: CLOCK_POLL,
            moved: false,
            overload: None,
        };
        let mut ready = Vec::new();
        let held = self.held.is_some();
        let mut kept = Vec::with_capacity(self.waiting.len());
        for mut cue in std::mem::take(&mut self.waiting) {
            // Replacement can fail after revoking the old scope, before
            // the registry can publish a PluginChanged event.
            if cue.plugin.as_ref().is_some_and(|scope| scope.revoked()) {
                pass.skipped.push((
                    cue,
                    Skip {
                        why: PLUGIN_GONE.into(),
                        warn: false,
                    },
                ));
                continue;
            }
            let before = cue.moment.clone();
            let counting = cue.counting(state);
            let verdict = cue.moment.judge(&clocks, cue.set, counting, going_out);
            pass.moved |= cue.moment.moved_from(&before);
            match verdict {
                Verdict::Wait(left) => {
                    cue.busy = false;
                    let poll = match cue.moment {
                        Moment::Countdown(_) => COUNTDOWN_POLL,
                        _ => CLOCK_POLL,
                    };
                    pass.sleep = pass.sleep.min(left.unwrap_or(poll)).min(poll);
                    kept.push(cue);
                }
                Verdict::Due(_) if held => pass.skipped.push((
                    cue,
                    Skip {
                        why: "cues were held at its moment".into(),
                        warn: false,
                    },
                )),
                Verdict::Due(late) => {
                    // Waiting for capacity or for a claim never pauses expiry.
                    let expiry = Duration::from_secs(MAX_LATE_SECONDS).saturating_sub(late);
                    pass.sleep = pass.sleep.min(expiry + Duration::from_millis(1));
                    if matches!(cue.moment, Moment::Countdown(_)) {
                        pass.sleep = pass.sleep.min(COUNTDOWN_POLL);
                    }
                    if cue.attempt.strong_count() == 0 {
                        ready.push((kept.len(), late));
                    }
                    kept.push(cue);
                }
                Verdict::Skip { why, warn } => {
                    // A countdown that was deleted or renamed left the air
                    // too: say that rather than that the show moved on.
                    let problem = match cue.moment {
                        Moment::Countdown(_) => cue.problem(state),
                        _ => None,
                    };
                    let skip = match problem {
                        Some(why) => Skip { why, warn: true },
                        None if cue.busy && warn => Skip {
                            why: format!("cue workers were busy; {why}"),
                            warn,
                        },
                        None => Skip { why, warn },
                    };
                    pass.skipped.push((cue, skip));
                }
            }
        }
        self.waiting = kept;
        // Reserve in deadline order, then admission order for ties. Leave
        // excess work in the book, with no attempt and no thread behind it.
        ready.sort_by_key(|&(_, late)| std::cmp::Reverse(late));
        let mut warn = false;
        let ordered_busy = self.ordered.strong_count() != 0;
        for (i, _) in ready {
            let cue = &mut self.waiting[i];
            let worker = match cue.cue.action.action.as_str() {
                "cover.on" => Worker::Cover,
                // Keep commands that change or depend on scene state in
                // the same order as before, including preview then take.
                "scene.switch"
                | "scene.preview"
                | "transition.take"
                | "transition.take_with"
                | "transition.set"
                | "audio.mute"
                | "audio.unmute"
                | "item.show"
                | "item.hide"
                | "recording.marker" => Worker::Ordered,
                _ => Worker::Parallel,
            };
            let slot = match worker {
                Worker::Cover => Some(&mut self.cover_action).filter(|s| s.strong_count() == 0),
                _ if ordered_busy => None,
                Worker::Ordered => Some(&mut self.ordered),
                Worker::Parallel => self.actions.iter_mut().find(|s| s.strong_count() == 0),
            };
            let Some(slot) = slot else {
                warn |= !cue.busy;
                cue.busy = true;
                continue;
            };
            cue.busy = false;
            let attempt = Arc::new(());
            cue.attempt = Arc::downgrade(&attempt);
            *slot = cue.attempt.clone();
            pass.due.push(Due {
                cue: cue.clone(),
                worker,
                attempt,
            });
        }
        if warn {
            pass.overload = busy_note(&self.waiting);
        }
        pass
    }
}

fn busy_note(waiting: &[Waiting]) -> Option<String> {
    let ids: Vec<_> = waiting
        .iter()
        .filter(|c| c.busy)
        .map(|c| c.cue.id.as_str())
        .collect();
    (!ids.is_empty()).then(|| {
        format!(
            "Cue workers are busy. Still waiting: {}. Cancel with cue_cancel; cues over \
             {MAX_LATE_SECONDS} s late are skipped.",
            ids.join(", ")
        )
    })
}

/// What to know about the countdowns `waiting` follow.
fn countdown_notes(state: &State, waiting: &[Waiting], clocks: &Clocks) -> Vec<String> {
    let Some(setup) = &state.setup else {
        return Vec::new();
    };
    let mut notes: Vec<String> = Vec::new();
    for cue in waiting {
        let (CueWhen::CountdownEnds(id), Moment::Countdown(follow)) = (&cue.cue.when, &cue.moment)
        else {
            continue;
        };
        if cue.problem(state).is_some() {
            continue;
        }
        let countdown =
            words::the_countdown(setup, id, &cue.cue, &words::Names::of(setup, &cue.cue));
        let whole = words::countdown(setup, id).unwrap_or_default();
        let note = match cue.counting(state) {
            // The cue's own words say so once it has left the air.
            None if follow.run.is_some() => continue,
            None => format!(
                "Not running yet: {countdown}. It starts at {} once {} is on air and you stream, \
                 record or open the preview.",
                words::length(whole),
                words::scenes(setup, id, &cue.cue).unwrap_or_default()
            ),
            Some((since, _)) => {
                let left = (since + whole).saturating_since(clocks.engine);
                if left.is_zero() {
                    format!(
                        "Already at 0:00: {countdown}. The cue waits for its next run: switch to \
                         another scene and back to start it again."
                    )
                } else if !going_out(state) {
                    format!(
                        "Already running, {} left: {countdown}, although nothing is streaming or \
                         recording. Going live doesn't start it again: switch to another scene \
                         and back for the whole {}.",
                        words::length(left),
                        words::length(whole)
                    )
                } else {
                    continue;
                }
            }
        };
        if !notes.contains(&note) {
            notes.push(note);
        }
    }
    notes
}

impl Daemon {
    pub(crate) fn cue_set(self: &Arc<Self>, params: CueSetParams) -> Result<CueList, RpcError> {
        crate::history::check_labels(params.by.as_deref(), None)?;
        if params.cues.is_empty() {
            return Err(invalid(
                "cues: give at least one cue (cue_list shows those already waiting)",
            ));
        }
        if params.cues.len() > MAX_CUES {
            return Err(invalid(format!(
                "cues: at most {MAX_CUES} can wait at once; this gives {}",
                params.cues.len()
            )));
        }
        // Before any lock: a caller who may not write there is told now, not
        // when the cue fires (which checks again).
        for (i, cue) in params.cues.iter().enumerate() {
            if let Ok(Arguments::Screenshot(args)) = cue.action.arguments() {
                self.check_cue_path(&format!("cues[{i}].do.args.path"), &args.path)?;
            }
        }
        let by = who(params.by);
        let state = self.state.read();
        let mut book = self.cues.shared.book.lock();
        if self.shutting_down.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(invalid("the engine is shutting down"));
        }
        let Some(setup) = &state.setup else {
            return Err(state.no_setup("cues need a setup"));
        };
        let (clocks, now) = (read_clocks(), Local::now());
        let mut problems: Vec<String> = Vec::new();
        let plugin = PluginCaller::scope();
        let caller = callers::current();
        if self.cues.unpaired(&caller) {
            return Err(RpcError {
                code: RpcError::NOT_PERMITTED,
                message: "cue_set: this computer was unpaired".into(),
            });
        }
        let mut new: Vec<Waiting> = Vec::new();
        for (i, mut cue) in params.cues.into_iter().enumerate() {
            cue.label = cue
                .label
                .map(|text| clean_label(&text))
                .filter(|text| !text.is_empty());
            if cue.action.action == "recording.marker"
                && let Some(serde_json::Value::String(label)) = cue.action.args.get_mut("label")
            {
                *label = clean_label(label);
            }
            let mut problem = |message: String| problems.push(format!("cues[{i}].{message}"));
            if !isocast_protocol::library::valid_id(&cue.id) {
                problem("id: use lowercase letters, digits and dashes, at most 64".into());
            } else if new.iter().any(|other| other.cue.id == cue.id) {
                problem(format!("id: {:?} is given twice", cue.id));
            } else if !params.replace
                && let Some(other) = book.waiting.iter().find(|other| other.cue.id == cue.id)
            {
                problem(format!(
                    "id: {:?} is already waiting{} ({}); give another id, or replace: true to \
                     replace it",
                    cue.id,
                    match &other.by {
                        Some(by) => format!(", set by {by}"),
                        None => String::new(),
                    },
                    other.words(&state)
                ));
            }
            if cue.label.as_ref().is_some_and(|l| l.chars().count() > 80) {
                problem("label: at most 80 characters".into());
            }
            if let Err(message) = check_references(setup, &cue, None) {
                problem(message);
                continue;
            }
            if let Some(message) = plugin
                .as_ref()
                .and_then(|scope| plugin_refusal(scope, &cue))
            {
                return Err(RpcError {
                    code: RpcError::NOT_PERMITTED,
                    message: format!("cues[{i}].do.action: {message}"),
                });
            }
            let moment = match &cue.when {
                CueWhen::AfterSeconds(seconds) if (1..=MAX_AHEAD_SECONDS).contains(seconds) => {
                    Moment::Steady(clocks.steady + Duration::from_secs((*seconds).into()))
                }
                CueWhen::AfterSeconds(seconds) => {
                    problem(format!(
                        "when.after_seconds: {seconds} is out of range; give 1 to \
                         {MAX_AHEAD_SECONDS} (24 hours)"
                    ));
                    continue;
                }
                CueWhen::At(text) => match words::parse_at(text, now) {
                    Ok(at) => Moment::Wall(at),
                    Err(message) => {
                        problem(format!("when.at: {message}"));
                        continue;
                    }
                },
                CueWhen::CountdownEnds(_) => Moment::Countdown(Follow::new(clocks.engine)),
            };
            new.push(Waiting {
                // A marker may be for a stream-only show. Only actions
                // on a specific output also need its individual generation.
                show: (cue.action.action.starts_with("recording.")
                    || cue.action.action == "streaming.stop")
                    .then(|| state.cue_show()),
                output: Target::of(&state, &cue),
                names: Arc::new(words::Names::of(setup, &cue)),
                cover: self.cover.gate.clone(),
                cue,
                moment,
                caller: caller.clone(),
                plugin: plugin.clone(),
                by: by.clone(),
                set_at: now,
                set: clocks.steady,
                collection: state.file.current().map(|c| c.collection.clone()),
                proposed: params.dry_run,
                busy: false,
                attempt: Weak::new(),
            });
        }
        if !problems.is_empty() {
            return Err(invalid(problems.join("\n")));
        }
        let (replaced, mut waiting): (Vec<Waiting>, Vec<Waiting>) = book
            .waiting
            .iter()
            .cloned()
            .partition(|cue| new.iter().any(|new| new.cue.id == cue.cue.id));
        if waiting.len() + new.len() > MAX_CUES {
            return Err(invalid(format!(
                "cues: at most {MAX_CUES} can wait at once; {} are waiting and this adds {}. \
                 Cancel some first (cue_cancel)",
                waiting.len(),
                new.len()
            )));
        }
        waiting.extend(new);
        if params.dry_run {
            return Ok(book.list(&state, &waiting, true));
        }
        for cue in &replaced {
            let why = by.as_ref().map_or_else(
                || "replaced by another cue with its id".to_string(),
                |by| format!("replaced by {by}"),
            );
            let over = finished(
                cue,
                cue.words(&state),
                CueOutcome::Cancelled,
                None,
                Some(why),
            );
            book.finish(over);
        }
        book.lost
            .retain(|(id, _)| !waiting.iter().any(|cue| cue.cue.id == *id));
        book.waiting = waiting;
        let list = book.list(&state, &book.waiting, false);
        let changed = book.changed(by);
        drop(state);
        drop(book);
        self.start_cues();
        self.cues.shared.changed.notify_all();
        self.save_cues();
        self.publish(changed);
        Ok(list)
    }

    pub(crate) fn cue_list(&self) -> CueList {
        let state = self.state.read();
        let book = self.cues.shared.book.lock();
        book.list(&state, &book.waiting, false)
    }

    pub(crate) fn cue_cancel(&self, params: CueCancelParams) -> Result<CueList, RpcError> {
        crate::history::check_labels(params.by.as_deref(), None)?;
        let by = who(params.by);
        let state = self.state.read();
        let mut book = self.cues.shared.book.lock();
        let cancelled = match (&params.id, params.all) {
            (None, true) => std::mem::take(&mut book.waiting),
            (Some(id), false) => {
                let Some(i) = book.waiting.iter().position(|cue| cue.cue.id == *id) else {
                    let ids: Vec<&str> = book.waiting.iter().map(|c| c.cue.id.as_str()).collect();
                    let over = book.recent.iter().rev().find(|cue| cue.id == *id);
                    return Err(invalid(format!(
                        "id: no cue {id:?} is waiting{}; waiting: {}",
                        match over {
                            Some(over) => format!(" (it is over: {} at {})", label(over), over.at),
                            None => String::new(),
                        },
                        if ids.is_empty() {
                            "none".into()
                        } else {
                            ids.join(", ")
                        }
                    )));
                };
                vec![book.waiting.remove(i)]
            }
            _ => {
                return Err(invalid(
                    "id, all: give exactly one (a waiting cue's id, or all: true)",
                ));
            }
        };
        let why = by.as_ref().map(|by| format!("cancelled by {by}"));
        for cue in &cancelled {
            let words = cue.words(&state);
            book.finish(finished(
                cue,
                words,
                CueOutcome::Cancelled,
                None,
                why.clone(),
            ));
        }
        let list = book.list(&state, &book.waiting, false);
        let changed = book.changed(by);
        drop(state);
        drop(book);
        if !cancelled.is_empty() {
            self.save_cues();
            self.publish(changed);
        }
        Ok(list)
    }

    pub(crate) fn cue_hold(&self, params: CueHoldParams) -> Result<CueList, RpcError> {
        crate::history::check_labels(params.by.as_deref(), None)?;
        let by = who(params.by);
        let state = self.state.read();
        let mut book = self.cues.shared.book.lock();
        let was = book.held.is_some();
        // Whatever came due up to now did so while held, even if the worker
        // hasn't got to it.
        let missed = if was && !params.on {
            book.look(&state).skipped
        } else {
            Vec::new()
        };
        if was != params.on {
            book.held = params.on.then(|| by.clone());
        }
        let missed: Vec<_> = missed
            .into_iter()
            .map(|(cue, skip)| book.skip(&state, cue, skip))
            .collect();
        let list = book.list(&state, &book.waiting, false);
        let changed = book.changed(by);
        drop(state);
        drop(book);
        if !missed.is_empty() {
            self.save_cues();
        }
        for events in missed {
            self.publish_all(events);
        }
        if was != params.on {
            self.publish(changed);
        }
        Ok(list)
    }

    /// Check the setup being applied, including a dry run. Callers hold
    /// daemon state, so changes to the waiting plan cannot race the edit.
    pub(crate) fn cue_problems(&self, state: &State, setup: Option<&Setup>) -> Vec<Problem> {
        let book = self.cues.shared.book.lock();
        book.waiting.iter().filter_map(|waiting| {
            let why = waiting.problem_in(state, setup)?;
            let id = &waiting.cue.id;
            Some(Problem {
                severity: ProblemSeverity::Warning,
                location: format!("cues.{id}"),
                what: format!("Cue {id:?} would be skipped: {why}."),
                fix: format!("Restore the target, replace the cue with cue_set, or cancel it with cue_cancel (id: {id:?})."),
            })
        }).collect()
    }

    /// The cues in `status`, if there is anything to say.
    pub(crate) fn cues_status(&self) -> Option<CuesStatus> {
        let state = self.state.read();
        let book = self.cues.shared.book.lock();
        if book.waiting.is_empty() && book.held.is_none() {
            return None;
        }
        let (clocks, now) = (read_clocks(), Local::now());
        let mut views: Vec<_> = book
            .waiting
            .iter()
            .map(|cue| cue.view(&state, &clocks, now))
            .collect();
        views.sort_by_key(|(order, _)| *order);
        let mut views = views.into_iter().map(|(_, view)| view);
        Some(CuesStatus {
            waiting: book.waiting.len(),
            held: book.held.is_some(),
            next: views.next().map(Box::new),
            following: views.take(2).map(|view| view.words).collect(),
        })
    }

    /// How many cues are waiting.
    pub(crate) fn cues_waiting(&self) -> usize {
        self.cues.shared.book.lock().waiting.len()
    }

    /// Drop the waiting cues `gone` picks, saying `why`.
    fn drop_cues(&self, why: &str, gone: impl Fn(&Waiting) -> bool) {
        let state = self.state.read();
        let mut book = self.cues.shared.book.lock();
        let (dropped, kept) = std::mem::take(&mut book.waiting)
            .into_iter()
            .partition(|cue| gone(cue));
        book.waiting = kept;
        let dropped: Vec<Waiting> = dropped;
        if dropped.is_empty() {
            return;
        }
        let events: Vec<_> = dropped
            .into_iter()
            .map(|cue| {
                let why = why.to_string();
                book.skip(&state, cue, Skip { why, warn: false })
            })
            .collect();
        drop(state);
        drop(book);
        self.save_cues();
        for events in events {
            self.publish_all(events);
        }
    }

    /// The engine is stopping: no cue fires any more, and watchers hear so.
    pub(crate) fn stop_cues(&self) {
        self.drop_cues("the engine was stopped", |_| true);
        // Also drain a last claim whose action is still running.
        self.save_cues();
    }

    /// A computer was unpaired: what it queued doesn't run either.
    pub(crate) fn drop_client_cues(&self, client: &str) {
        self.drop_cues(UNPAIRED, |cue| {
            matches!(&cue.caller.origin, Origin::Remote { client_id, .. } if client_id == client)
        });
    }

    pub(super) fn drop_revoked_plugin_cues(&self) {
        self.drop_cues(PLUGIN_GONE, |cue| {
            cue.plugin.as_ref().is_some_and(|scope| scope.revoked())
        });
    }

    /// Refuse a file a cue would write where its caller may not.
    fn check_cue_path(&self, field: &str, path: &std::path::Path) -> Result<(), RpcError> {
        self.checked_path(field, &path.to_string_lossy(), crate::roots::Access::Write)?;
        if PluginCaller::current().is_some() {
            let mut roots = self.remembered_recording_folders();
            let state = self.state.read();
            roots.extend(
                state
                    .setup
                    .as_ref()
                    .map(|setup| crate::expand_home(&setup.recording.folder)),
            );
            let folder = path.parent().unwrap_or(path);
            crate::plugin_folder_refusal(field, &crate::projects::root_of(folder), &roots)?;
        }
        Ok(())
    }

    fn publish_all(&self, events: impl IntoIterator<Item = Event>) {
        for event in events {
            self.publish(event);
        }
    }

    fn start_cues(self: &Arc<Self>) {
        self.cues.worker.get_or_init(|| {
            let shared = self.cues.shared.clone();
            let daemon = Arc::downgrade(self);
            thread::spawn(move || {
                // A panic (contained) must not end the cues that still wait.
                while let Err(message) =
                    isocast_diagnostics::contain("cues", || work(&shared, &daemon))
                {
                    let Some(daemon) = daemon.upgrade() else {
                        return;
                    };
                    daemon.worker_failed(message);
                    thread::sleep(Duration::from_secs(1));
                }
            });
        });
    }

    /// Only spawn for slots reserved under the book lock. Run the ordered
    /// actions together, off the clock thread: even a mute can block saving
    /// the setup. Cover never joins that batch.
    fn fire_cues(self: &Arc<Self>, due: Vec<Due>) {
        let mut batch = Vec::new();
        for action in due {
            if action.worker == Worker::Cover
                || (batch.is_empty() && action.worker == Worker::Parallel)
            {
                self.fire_cue(action);
            } else {
                batch.push(action);
            }
        }
        if !batch.is_empty() {
            self.cue_worker(move |daemon| {
                for action in batch {
                    daemon.fire_cue(action);
                }
            });
        }
    }

    fn fire_cue(self: &Arc<Self>, due: Due) {
        if due.worker != Worker::Ordered {
            self.cue_worker(move |daemon| daemon.dispatch_cue(due));
        } else {
            self.dispatch_cue(due);
        }
    }

    fn cue_worker(self: &Arc<Self>, run: impl FnOnce(&Arc<Self>) + Send + 'static) {
        let daemon = self.clone();
        thread::spawn(move || {
            daemon.contain("cue action", || run(&daemon));
            // Due drops after the claim and completion notifications.
            // Wake again with the wait lock so no release can be missed.
            let _book = daemon.cues.shared.book.lock();
            daemon.cues.shared.changed.notify_all();
        });
    }

    fn dispatch_cue(self: &Arc<Self>, due: Due) {
        let _entered = Entered;
        DISPATCH.set(Some(Dispatch {
            attempt: Arc::downgrade(&due.attempt),
            decision: None,
        }));
        let result = {
            let _plugin = due.cue.plugin.as_ref().map(PluginCaller::set);
            let _caller = callers::enter(due.cue.caller.clone());
            self.run_cue_action(&due.cue)
        };
        // A request can fail in preparation (or already be satisfied)
        // before it reaches the mutation. Finish it exactly once too.
        let mut dispatch = DISPATCH.take().expect("dispatch in progress");
        let decision = dispatch
            .decision
            .take()
            .unwrap_or_else(|| self.decide_cue(&self.state.read(), &dispatch.attempt, true));
        match decision {
            Decision::Withdrawn => {}
            Decision::Skip(skip) => self.cue_skipped(due.cue, skip),
            Decision::Fire(late) => self.cue_fired(&due.cue, late, result),
        }
    }

    /// Called with the same state lock that protects the mutation/target
    /// selection. Ordinary hotkeys and RPCs have no dispatch to check.
    pub(super) fn claim_cue(&self, state: &State) -> Result<(), RpcError> {
        self.check_cue(state, true)
    }

    fn check_cue(&self, state: &State, claim: bool) -> Result<(), RpcError> {
        DISPATCH.with_borrow_mut(|current| {
            let Some(dispatch) = current else {
                return Ok(());
            };
            let decision = self.decide_cue(state, &dispatch.attempt, claim);
            let allowed = matches!(decision, Decision::Fire(_));
            if claim || !allowed {
                dispatch.decision = Some(decision);
            }
            if allowed {
                Ok(())
            } else {
                Err(RpcError {
                    code: RpcError::WRONG_STATE,
                    message: "cue no longer due".into(),
                })
            }
        })
    }

    /// Check again even for a cue picked on the previous line: the first
    /// action in its batch, the OS scheduler or setup planning may be slow.
    fn decide_cue(&self, state: &State, attempt: &Weak<()>, claim: bool) -> Decision {
        let mut book = self.cues.shared.book.lock();
        let Some(i) = book
            .waiting
            .iter()
            .position(|cue| cue.attempt.ptr_eq(attempt))
        else {
            // Already accounted for by cancel/replace, a hold or unpair.
            return Decision::Withdrawn;
        };
        let held = book.held.is_some();
        let cue = &mut book.waiting[i];
        let decision = if self.shutting_down.load(std::sync::atomic::Ordering::SeqCst) {
            Decision::Skip(Skip {
                why: "the engine was stopped".into(),
                warn: false,
            })
        } else if held {
            Decision::Skip(Skip {
                why: "cues were held at its moment".into(),
                warn: false,
            })
        } else if let Err(skip) = cue.ready(state) {
            Decision::Skip(skip)
        } else {
            let counting = cue.counting(state);
            match cue
                .moment
                .judge(&read_clocks(), cue.set, counting, going_out(state))
            {
                // Look last: resolving a countdown can wait on the engine.
                Verdict::Due(_) if self.cues.unpaired(&cue.caller) => Decision::Skip(Skip {
                    why: UNPAIRED.into(),
                    warn: false,
                }),
                Verdict::Due(_)
                    if let Some(scope) = &cue.plugin
                        && plugin_refusal(scope, &cue.cue).is_some() =>
                {
                    let why = if scope.revoked() {
                        PLUGIN_GONE
                    } else {
                        "the plugin no longer has permission to run this action"
                    };
                    Decision::Skip(Skip {
                        why: why.into(),
                        warn: false,
                    })
                }
                Verdict::Due(late) if claim => Decision::Fire(late),
                Verdict::Due(late) => return Decision::Fire(late),
                Verdict::Skip { why, warn } => Decision::Skip(Skip { why, warn }),
                Verdict::Wait(_) => {
                    // The countdown restarted or the wall clock moved back.
                    cue.attempt = Weak::new();
                    self.cues.shared.changed.notify_all();
                    return Decision::Withdrawn;
                }
            }
        };
        book.waiting.remove(i);
        book.dirty = true;
        self.cues.shared.changed.notify_all();
        decision
    }

    fn run_cue_action(self: &Arc<Self>, cue: &Waiting) -> Result<(), RpcError> {
        if cue.cue.action.action == "scene.switch"
            && let Ok(Arguments::Scene(args)) = cue.cue.action.arguments()
        {
            return self
                .switch_scene_if(args.scene, None, args.canvas, |state| self.claim_cue(state))
                .map(|_| ());
        }
        let binding = Binding {
            keys: String::new(),
            action: cue.cue.action.action.clone(),
            args: cue.cue.action.args.clone(),
        };
        // Muting or showing something edits the setup. Someone else's edit
        // at the same moment refuses it, so try again on top of theirs.
        let edits = ["audio.", "item.", "transition.set"]
            .iter()
            .any(|prefix| binding.action.starts_with(prefix));
        let mut tries = if edits { 5 } else { 1 };
        loop {
            tries -= 1;
            let revision = {
                let state = self.state.read();
                self.check_cue(&state, false)?;
                state.revision
            };
            let result = self.fire_hotkey(
                &format!("cue:{}", cue.cue.id),
                &binding,
                Phase::Press,
                Some(format!("Cue {}", cue.cue.id)),
            );
            match result {
                Err(error)
                    if tries > 0
                        && DISPATCH
                            .with_borrow(|d| d.as_ref().is_some_and(|d| d.decision.is_none()))
                        && error.code == RpcError::WRONG_STATE
                        && self.state.read().revision != revision => {}
                result => return result,
            }
        }
    }

    fn cue_fired(&self, cue: &Waiting, late: Duration, result: Result<(), RpcError>) {
        let error = result.err();
        if let Some(error) = &error {
            self.note_refusal(
                &cue.caller,
                &format!("cue {}", cue.cue.action.action),
                error,
            );
        }
        let error = error.map(|error| error.message);
        let late_ms = late.as_millis() as u64;
        let words = cue.words(&self.state.read());
        let outcome = if error.is_some() {
            CueOutcome::Failed
        } else {
            CueOutcome::Fired
        };
        let over = finished(cue, words.clone(), outcome, Some(late_ms), error.clone());
        let mut book = self.cues.shared.book.lock();
        book.finish(over);
        if let Some(error) = &error {
            book.completed.push(Event::Warning {
                message: format!("cue {:?} ({words}) failed: {error}", cue.cue.id),
            });
        }
        book.completed.push(Event::CueFired {
            id: cue.cue.id.clone(),
            error,
            label: cue.cue.label.clone(),
            words,
            late_ms,
            by: cue.by.clone(),
        });
        self.cues.shared.changed.notify_all();
    }

    fn cue_skipped(&self, cue: Waiting, skip: Skip) {
        let state = self.state.read();
        let mut book = self.cues.shared.book.lock();
        let events = book.skip(&state, cue, skip);
        book.completed.extend(events);
        self.cues.shared.changed.notify_all();
    }
}

impl Book {
    /// Note that `cue` is skipped; the events that say so.
    fn skip(&mut self, state: &State, cue: Waiting, skip: Skip) -> Vec<Event> {
        let words = cue.words(state);
        let Skip { why, warn } = skip;
        self.finish(finished(
            &cue,
            words.clone(),
            CueOutcome::Skipped,
            None,
            Some(why.clone()),
        ));
        let warning = warn.then(|| Event::Warning {
            message: format!("cue {:?} ({words}) was skipped: {why}", cue.cue.id),
        });
        let skipped = Event::CueSkipped {
            id: cue.cue.id,
            why,
            label: cue.cue.label,
            words,
            by: cue.by,
        };
        warning.into_iter().chain([skipped]).collect()
    }

    fn changed(&self, by: Option<String>) -> Event {
        Event::CuesChanged {
            waiting: self.waiting.len(),
            held: self.held.is_some(),
            by,
        }
    }
}

fn label(cue: &FinishedCue) -> &'static str {
    match cue.outcome {
        CueOutcome::Fired => "fired",
        CueOutcome::Failed => "failed",
        CueOutcome::Skipped => "skipped",
        CueOutcome::Cancelled => "cancelled",
    }
}

fn finished(
    cue: &Waiting,
    words: String,
    outcome: CueOutcome,
    late_ms: Option<u64>,
    why: Option<String>,
) -> FinishedCue {
    FinishedCue {
        id: cue.cue.id.clone(),
        label: cue.cue.label.clone(),
        words,
        outcome,
        at: Local::now().to_rfc3339_opts(SecondsFormat::Millis, false),
        late_ms,
        why,
        by: cue.by.clone(),
    }
}

/// Wait for cues and fire them, until the daemon is gone.
fn work(shared: &Shared, daemon: &Weak<Daemon>) {
    loop {
        let Some(daemon) = daemon.upgrade() else {
            return;
        };
        let state = daemon.state.read();
        let mut book = shared.book.lock();
        if book.dirty || !book.completed.is_empty() {
            let events = std::mem::take(&mut book.completed);
            drop(state);
            drop(book);
            daemon.save_cues();
            daemon.publish_all(events);
            continue;
        }
        if book.waiting.is_empty() {
            drop(state);
            drop(daemon);
            shared.changed.wait(&mut book);
            continue;
        }
        let pass = book.look(&state);
        for (cue, skip) in pass.skipped {
            let events = book.skip(&state, cue, skip);
            book.completed.extend(events);
        }
        let moved = pass.moved.then(|| book.changed(None));
        drop(state);
        if pass.due.is_empty()
            && book.completed.is_empty()
            && moved.is_none()
            && pass.overload.is_none()
        {
            drop(daemon);
            shared.changed.wait_for(&mut book, pass.sleep);
            continue;
        }
        drop(book);
        daemon.fire_cues(pass.due);
        if let Some(message) = pass.overload {
            daemon.publish(Event::Warning { message });
        }
        if let Some(event) = moved {
            daemon.publish(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use isocast_protocol::cues::CueAction;
    use serde_json::{Value, json};
    use std::time::Instant;

    /// A daemon with the stream starter's scenes that matter here, saving
    /// nothing.
    fn daemon() -> Arc<Daemon> {
        let daemon = Arc::new(Daemon::default());
        let setup = json!({
            "version": 1, "name": "cues",
            "canvas": {"width": 1280, "height": 720, "fps": 30},
            "sources": [
                {"id": "countdown", "name": "Countdown", "kind": "text", "countdown_seconds": 300},
                {"id": "title", "kind": "text", "text": "Hi"},
                {"id": "tone", "name": "Mic", "kind": "tone"},
            ],
            "scenes": [
                {"id": "starting", "name": "Starting soon", "items": [{"source": "countdown", "rect": {"x":0,"y":0,"width":640,"height":360}}]},
                {"id": "live", "name": "Live", "items": [{"source": "title", "rect": {"x":0,"y":0,"width":640,"height":360}}]},
                {"id": "brb", "name": "Be right back", "items": [{"source": "title", "rect": {"x":0,"y":0,"width":640,"height":360}}]},
            ],
            "recording": {
                "folder": "~/nowhere",
                "program": {"enabled": true, "encoder": {"codec": "hevc"}},
            },
        });
        let mut state = daemon.state.lock();
        state.setup = Some(serde_json::from_value(setup).unwrap());
        state.scene = Some("starting".into());
        drop(state);
        daemon
    }

    fn cue(id: &str, when: CueWhen, action: &str, args: Value) -> Cue {
        Cue {
            id: id.into(),
            when,
            action: CueAction {
                action: action.into(),
                args,
            },
            only_if_scene: None,
            label: None,
        }
    }

    fn switch(id: &str, seconds: u32, scene: &str) -> Cue {
        cue(
            id,
            CueWhen::AfterSeconds(seconds),
            "scene.switch",
            json!({"scene": scene}),
        )
    }

    fn set(cues: Vec<Cue>) -> CueSetParams {
        CueSetParams {
            cues,
            ..Default::default()
        }
    }

    /// Wait until no cue waits, then the finished ones.
    fn settled(daemon: &Daemon) -> Vec<FinishedCue> {
        let deadline = Instant::now() + Duration::from_secs(10);
        while daemon.cues_waiting() != 0 {
            assert!(Instant::now() < deadline, "a cue never ended");
            thread::sleep(Duration::from_millis(5));
        }
        // It left the list before its action ran.
        thread::sleep(Duration::from_millis(100));
        daemon.cue_list().recent
    }

    #[test]
    fn a_restart_reports_only_the_waiting_cues_once_and_never_rearms_them() {
        let path = std::env::temp_dir().join(format!("isocast-cues-{}.json", std::process::id()));
        let first = daemon();
        first.recover_cues(path.clone());
        let (tx, fired) = std::sync::mpsc::sync_channel(1);
        first.watchers.lock().push(crate::Watcher {
            key: 1,
            wanted: crate::EventKinds::NONE.with(crate::EventKind::CueFired),
            tx,
        });
        first
            .cue_set(set(vec![
                switch("now", 1, "live"),
                switch("removed", 90, "live"),
                switch("air", 60, "live"),
                switch("end", 120, "brb"),
            ]))
            .unwrap();
        first
            .cue_cancel(CueCancelParams {
                id: Some("removed".into()),
                all: false,
                by: None,
            })
            .unwrap();
        // Treat the fired event as the last thing heard before a crash.
        fired.recv_timeout(Duration::from_secs(10)).unwrap();
        let saved: Vec<SavedCue> = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            saved.iter().map(|cue| cue.id.as_str()).collect::<Vec<_>>(),
            ["air", "end"]
        );
        drop(first);

        let next = daemon();
        let (tx, events) = std::sync::mpsc::sync_channel(4);
        next.watchers.lock().push(crate::Watcher {
            key: 1,
            wanted: crate::EventKinds::NONE.with(crate::EventKind::Warning),
            tx,
        });
        next.recover_cues(path.clone());
        let list = next.cue_list();
        assert!(list.cues.is_empty());
        assert_eq!(
            list.recent
                .iter()
                .map(|c| c.id.as_str())
                .collect::<Vec<_>>(),
            ["air", "end"]
        );
        assert!(list.recent.iter().all(|c| c.outcome == CueOutcome::Skipped));
        let warning: Value = serde_json::from_slice(&events.try_recv().unwrap()).unwrap();
        let message = warning["params"]["message"].as_str().unwrap();
        assert!(message.contains("air") && message.contains("end") && !message.contains("removed"));
        assert_eq!(next.lost_cues_warning().as_deref(), Some(message));
        assert!(events.try_recv().is_err());
        assert!(!path.exists());

        next.cue_set(set(vec![
            switch("air", 60, "live"),
            switch("end", 120, "brb"),
        ]))
        .unwrap();
        assert!(next.lost_cues_warning().is_none());
        next.stop_cues();
        assert!(!path.exists());
        let clean = daemon();
        clean.recover_cues(path);
        assert!(clean.cue_list().recent.is_empty());
        assert!(clean.lost_cues_warning().is_none());
    }

    #[test]
    fn labels_are_safe_in_the_plan_and_the_scheduled_marker() {
        let daemon = daemon();
        let mut marker = cue(
            "mark",
            CueWhen::AfterSeconds(60),
            "recording.marker",
            json!({"label":"Op\u{7}en\u{202e}ing"}),
        );
        marker.label = Some("Th\u{2066}eme\u{2069}".into());
        let list = daemon.cue_set(set(vec![marker])).unwrap();
        assert_eq!(list.cues[0].label.as_deref(), Some("Theme"));
        assert_eq!(list.cues[0].action.args["label"], "Opening");
        assert!(list.text.contains("Theme:") && list.text.contains("Opening"));
        assert!(
            daemon
                .cue_set(set(vec![switch("mark\u{202e}", 60, "live")]))
                .is_err()
        );
    }

    #[test]
    fn a_plan_reads_back_in_order_and_a_dry_run_sets_nothing() {
        let daemon = daemon();
        let plan = vec![
            switch("break", 3600, "brb"),
            cue(
                "go-live",
                CueWhen::CountdownEnds("countdown".into()),
                "scene.switch",
                json!({"scene": "live"}),
            ),
            cue(
                "mic",
                CueWhen::AfterSeconds(60),
                "audio.unmute",
                json!({"source": "tone"}),
            ),
        ];
        let list = daemon
            .cue_set(CueSetParams {
                dry_run: true,
                by: Some("claude".into()),
                ..set(plan)
            })
            .unwrap();
        let ids: Vec<&str> = list.cues.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["mic", "go-live", "break"]);
        let lines: Vec<&str> = list.text.lines().collect();
        assert!(lines[0].starts_with("Not set yet. The plan would be 3 cues"));
        assert!(
            lines[1].ends_with("(in 1:00), unmute \"Mic\"."),
            "{}",
            lines[1]
        );
        assert_eq!(
            lines[2],
            "2. When the countdown in \"Starting soon\" ends, 5:00 after it next goes on air, \
             switch to \"Live\", unless the show has moved on by then."
        );
        assert_eq!(list.cues[1].state, CueState::WaitingForCountdown);
        assert_eq!(list.cues[1].by.as_deref(), Some("claude"));
        assert!(
            list.notes[0].starts_with("Not running yet"),
            "{:?}",
            list.notes
        );
        assert_eq!(daemon.cues_waiting(), 0);
        assert!(daemon.cues_status().is_none());
    }

    #[test]
    fn a_countdown_in_only_the_vertical_arrangement_can_drive_its_scene() {
        let daemon = daemon();
        {
            let mut state = daemon.state.lock();
            let setup = state.setup.as_mut().unwrap();
            setup.vertical = Some(
                serde_json::from_value(json!({"width":720,"height":1280,"follow_main":false}))
                    .unwrap(),
            );
            let scene = &mut setup.scenes[0];
            scene.vertical = Some(serde_json::from_value(json!({"items":scene.items})).unwrap());
            scene.items.clear();
        }
        let plan = set(vec![cue(
            "vertical",
            CueWhen::CountdownEnds("countdown".into()),
            "scene.switch",
            json!({"scene":"live","canvas":"vertical"}),
        )]);
        let list = daemon.cue_set(plan).unwrap();
        assert!(list.text.contains("Starting soon"), "{}", list.text);
        assert!(list.cues[0].problem.is_none());
        // A main-only switch cannot follow a clock visible solely on vertical.
        let wrong = cue(
            "main",
            CueWhen::CountdownEnds("countdown".into()),
            "scene.switch",
            json!({"scene":"live"}),
        );
        assert!(daemon.cue_set(set(vec![wrong])).is_err());
        let stop = cue(
            "stop",
            CueWhen::CountdownEnds("countdown".into()),
            "streaming.stop",
            json!({"canvas":"main"}),
        );
        assert!(daemon.cue_set(set(vec![stop])).is_err());
        daemon.state.lock().setup.as_mut().unwrap().scenes[0].vertical = None;
        assert_eq!(
            daemon.cue_list().cues[0].problem.as_deref(),
            Some("no scene shows the countdown \"Countdown\"")
        );
    }

    #[test]
    fn every_problem_is_named_and_then_nothing_is_set() {
        let daemon = daemon();
        let countdown = |id: &str, source: &str| {
            cue(
                id,
                CueWhen::CountdownEnds(source.into()),
                "recording.split",
                json!({}),
            )
        };
        let error = daemon
            .cue_set(set(vec![
                switch("ok", 60, "live"),
                switch("ok", 60, "live"),
                switch("Bad Id", 60, "live"),
                switch("scene", 60, "lve"),
                switch("soon", 0, "live"),
                switch("far", 86_401, "live"),
                countdown("text", "title"),
                countdown("none", "timer"),
                cue(
                    "mute",
                    CueWhen::At("noon".into()),
                    "audio.mute",
                    json!({"source": "title"}),
                ),
                cue(
                    "start",
                    CueWhen::At("noon".into()),
                    "streaming.start",
                    json!({}),
                ),
                cue(
                    "item",
                    CueWhen::AfterSeconds(1),
                    "item.hide",
                    json!({"scene": "live", "item": "x"}),
                ),
                Cue {
                    only_if_scene: Some("gone".into()),
                    ..switch("only", 60, "live")
                },
            ]))
            .unwrap_err();
        assert_eq!(error.code, RpcError::INVALID_PARAMS);
        for expected in [
            "cues[1].id: \"ok\" is given twice",
            "cues[2].id: use lowercase",
            "cues[3].do.args.scene: no scene \"lve\"; scenes: starting, live, brb",
            "cues[4].when.after_seconds: 0 is out of range",
            "cues[5].when.after_seconds: 86401",
            "cues[6].when.countdown_ends: source \"title\" isn't a countdown; countdowns: countdown",
            "cues[7].when.countdown_ends: no source \"timer\"; countdowns: countdown",
            "cues[8].do.args.source: unknown/non-audio \"title\"; valid audio sources: tone",
            "cues[9].do.action: a cue can't start a stream",
            "cues[10].do.args.item: no item \"x\" in scene \"live\"; items: title",
            "cues[11].only_if_scene: no scene \"gone\"",
        ] {
            assert!(
                error.message.contains(expected),
                "{expected}\n{}",
                error.message
            );
        }
        assert_eq!(daemon.cues_waiting(), 0);
        let many = (0..65).map(|i| switch(&format!("c{i}"), 60, "live"));
        let error = daemon.cue_set(set(many.collect())).unwrap_err();
        assert!(error.message.contains("at most 64"), "{}", error.message);
        let most = (0..64).map(|i| switch(&format!("c{i}"), 60, "live"));
        assert_eq!(daemon.cue_set(set(most.collect())).unwrap().cues.len(), 64);
        let error = daemon
            .cue_set(set(vec![switch("more", 60, "live")]))
            .unwrap_err();
        assert!(
            error.message.contains("64 are waiting"),
            "{}",
            error.message
        );
    }

    #[test]
    fn plugin_cues_need_the_action_grant_and_the_original_live_scope() {
        use crate::plugins::Scope;
        use isocast_protocol::plugin::Permissions;

        let daemon = daemon();
        daemon.cues.worker.set(()).unwrap();
        let grant = |methods: &[&str]| {
            Arc::new(Scope::new(
                "deck",
                &Permissions {
                    methods: methods.iter().map(|m| m.to_string()).collect(),
                    ..Default::default()
                },
            ))
        };
        {
            let _caller = PluginCaller::set(&grant(&["cue_set"]));
            for (action, method) in [
                (switch("switch", 1, "live"), "switch_scene"),
                (
                    cue(
                        "mute",
                        CueWhen::AfterSeconds(1),
                        "audio.mute",
                        json!({"source":"tone"}),
                    ),
                    "apply",
                ),
                (
                    cue(
                        "stop",
                        CueWhen::AfterSeconds(1),
                        "recording.stop",
                        json!({}),
                    ),
                    "request_stop",
                ),
            ] {
                let error = daemon.cue_set(set(vec![action])).unwrap_err();
                assert_eq!(error.code, RpcError::NOT_PERMITTED);
                assert!(error.message.contains(method), "{error:?}");
            }
        }
        assert_eq!(daemon.cues_waiting(), 0);
        let old = grant(&["cue_set", "switch_scene"]);
        {
            let _caller = PluginCaller::set(&old);
            daemon
                .cue_set(set(vec![
                    switch("now", 1, "live"),
                    switch("later", 30, "brb"),
                ]))
                .unwrap();
        }
        let due = {
            let state = daemon.state.read();
            let mut book = daemon.cues.shared.book.lock();
            book.waiting[0].moment = Moment::Wall(Utc::now());
            book.look(&state).due.pop().unwrap()
        };
        // The registry revoked the scope, but its change event hasn't
        // reached the daemon yet. The action must still be refused.
        old.revoke();
        daemon.fire_cue(due);
        assert_eq!(daemon.state.read().scene.as_deref(), Some("starting"));
        assert_eq!(daemon.cues_waiting(), 1);
        {
            let _caller = PluginCaller::set(&grant(&["cue_set", "switch_scene"]));
            daemon
                .cue_set(set(vec![switch("new", 10, "live")]))
                .unwrap();
        }
        daemon.drop_revoked_plugin_cues();
        let list = daemon.cue_list();
        assert_eq!(list.cues.len(), 1);
        assert_eq!(list.cues[0].id, "new");
        assert_eq!(list.recent.len(), 2);
        assert!(
            list.recent
                .iter()
                .all(|c| c.outcome == CueOutcome::Skipped && c.why.as_deref() == Some(PLUGIN_GONE))
        );
    }

    #[test]
    fn claimed_actions_keep_their_slots_while_waiting_cues_can_expire_or_be_cancelled() {
        let daemon = daemon();
        daemon.cues.worker.set(()).unwrap();
        let mut batch = Vec::new();
        for i in 0..7 {
            let path = std::env::temp_dir().join(format!("shot-{i}.png"));
            batch.push(cue(
                &format!("shot-{i}"),
                CueWhen::AfterSeconds(10),
                "program.screenshot",
                json!({"path":path}),
            ));
        }
        for id in ["emergency", "again"] {
            batch.push(cue(id, CueWhen::AfterSeconds(10), "cover.on", json!({})));
        }
        daemon.cue_set(set(batch)).unwrap();
        let mut running = {
            let state = daemon.state.read();
            let mut book = daemon.cues.shared.book.lock();
            let now = Utc::now();
            for cue in &mut book.waiting {
                cue.moment = Moment::Wall(now);
            }
            book.look(&state).due
        };
        // Claim the targets and pause the actions before completion.
        assert_eq!(running.len(), 5);
        for due in &running {
            assert!(matches!(
                daemon.decide_cue(&daemon.state.read(), &Arc::downgrade(&due.attempt), true),
                Decision::Fire(_)
            ));
        }
        let plan = daemon.cue_list();
        let ids: Vec<_> = plan.cues.iter().map(|cue| cue.id.as_str()).collect();
        assert_eq!(ids, ["shot-4", "shot-5", "shot-6", "again"]);
        assert!(
            plan.notes
                .iter()
                .any(|n| n.contains("busy") && n.contains("shot-4"))
        );

        daemon
            .cue_cancel(CueCancelParams {
                id: Some("shot-5".into()),
                ..Default::default()
            })
            .unwrap();
        let state = daemon.state.read();
        let mut book = daemon.cues.shared.book.lock();
        assert!(book.look(&state).due.is_empty());
        running.retain(|d| d.cue.cue.id != "shot-0");
        let next = book.look(&state).due;
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].cue.cue.id, "shot-4");
        // Releasing a screenshot slot hasn't released the separate Cover slot.
        for cue in &mut book.waiting {
            if cue.cue.id != "shot-4" {
                cue.moment = Moment::Wall(Utc::now() - chrono::Duration::seconds(6));
            }
        }
        let pass = book.look(&state);
        assert!(pass.due.is_empty());
        assert_eq!(pass.skipped.len(), 2);
        for (_, skip) in pass.skipped {
            assert!(skip.warn && skip.why.contains("too late") && skip.why.contains("busy"));
        }
    }

    #[test]
    fn a_stalled_setup_edit_holds_the_next_switch_but_not_cover() {
        // A setup save can stall after the edit has taken effect. While
        // the ordered worker is there, a new Cover still gets a slot.
        let daemon = daemon();
        daemon.cues.worker.set(()).unwrap();
        daemon
            .cue_set(set(vec![
                cue(
                    "mute",
                    CueWhen::AfterSeconds(10),
                    "audio.mute",
                    json!({"source": "tone"}),
                ),
                switch("next", 20, "live"),
                cue("urgent", CueWhen::AfterSeconds(20), "cover.on", json!({})),
            ]))
            .unwrap();
        let state = daemon.state.read();
        let edit = {
            let mut book = daemon.cues.shared.book.lock();
            book.waiting[0].moment = Moment::Wall(Utc::now());
            book.look(&state).due.pop().unwrap()
        };
        assert!(matches!(
            daemon.decide_cue(&state, &Arc::downgrade(&edit.attempt), true),
            Decision::Fire(_)
        ));
        let mut book = daemon.cues.shared.book.lock();
        for cue in &mut book.waiting {
            cue.moment = Moment::Wall(Utc::now());
        }
        let urgent = book.look(&state).due;
        assert_eq!(urgent.len(), 1);
        assert_eq!(urgent[0].cue.cue.id, "urgent");
        drop(edit);
        assert_eq!(book.look(&state).due[0].cue.cue.id, "next");
    }

    #[test]
    fn due_actions_stay_addressable_until_their_own_dispatch() {
        for operation in [
            "cancel", "hold", "release", "replace", "unpair", "revoking", "late",
        ] {
            let daemon = daemon();
            // Drive the real worker pass ourselves, pausing it between actions.
            daemon.cues.worker.set(()).unwrap();
            {
                let _caller = callers::enter(Caller {
                    origin: Origin::Remote {
                        client_id: "desk".into(),
                        name: "Desk".into(),
                        addr: "127.0.0.1:9000".parse().unwrap(),
                    },
                });
                daemon
                    .cue_set(set(vec![
                        switch("first", 10, "live"),
                        switch("next", 10, "brb"),
                    ]))
                    .unwrap();
            }
            let mut due = {
                let state = daemon.state.read();
                let mut book = daemon.cues.shared.book.lock();
                let now = Utc::now();
                for cue in &mut book.waiting {
                    cue.moment = Moment::Wall(now);
                }
                book.look(&state).due.into_iter()
            };
            daemon.fire_cue(due.next().unwrap());
            assert_eq!(daemon.state.read().scene.as_deref(), Some("live"));
            assert_eq!(daemon.cue_list().cues[0].id, "next");
            match operation {
                "cancel" => {
                    daemon
                        .cue_cancel(CueCancelParams {
                            all: true,
                            ..Default::default()
                        })
                        .unwrap();
                }
                "hold" | "release" => {
                    daemon
                        .cue_hold(CueHoldParams { on: true, by: None })
                        .unwrap();
                    if operation == "release" {
                        daemon
                            .cue_hold(CueHoldParams {
                                on: false,
                                by: None,
                            })
                            .unwrap();
                    }
                }
                "replace" => {
                    daemon
                        .cue_set(CueSetParams {
                            replace: true,
                            ..set(vec![switch("next", 20, "starting")])
                        })
                        .unwrap();
                }
                "unpair" => daemon.drop_client_cues("desk"),
                "revoking" => daemon.cues.pairing_changed("desk", false),
                _ => {
                    // Move the wall deadline instead of sleeping six seconds.
                    daemon.cues.shared.book.lock().waiting[0].moment =
                        Moment::Wall(Utc::now() - chrono::Duration::seconds(6));
                }
            }
            daemon.fire_cue(due.next().unwrap());
            assert_eq!(
                daemon.state.read().scene.as_deref(),
                Some("live"),
                "{operation}"
            );
            let list = daemon.cue_list();
            assert_eq!(list.cues.len(), usize::from(operation == "replace"));
            assert_eq!(list.recent.len(), 2, "{operation}");
            let last = &list.recent[1];
            assert_eq!(last.id, "next");
            if matches!(operation, "cancel" | "replace") {
                assert_eq!(last.outcome, CueOutcome::Cancelled);
            } else {
                assert_eq!(last.outcome, CueOutcome::Skipped);
                let reason = match operation {
                    "unpair" | "revoking" => "unpaired",
                    "late" => "too late",
                    _ => "held",
                };
                assert!(last.why.as_ref().unwrap().contains(reason), "{last:?}");
            }
        }
    }

    #[test]
    fn a_setup_edit_checks_the_scene_again_after_preparation_and_a_conflict() {
        let daemon = daemon();
        daemon.cues.worker.set(()).unwrap();
        let mut mute = cue(
            "mute",
            CueWhen::AfterSeconds(10),
            "audio.mute",
            json!({"source":"tone"}),
        );
        mute.only_if_scene = Some("starting".into());
        daemon.cue_set(set(vec![mute])).unwrap();
        let due = {
            let state = daemon.state.read();
            let mut book = daemon.cues.shared.book.lock();
            book.waiting[0].moment = Moment::Wall(Utc::now());
            book.look(&state).due.pop().unwrap()
        };
        let _entered = Entered;
        DISPATCH.set(Some(Dispatch {
            attempt: Arc::downgrade(&due.attempt),
            decision: None,
        }));
        daemon.check_cue(&daemon.state.read(), false).unwrap();
        let edit = |revision| {
            daemon.apply(crate::ApplyParams {
                revision,
                by: None,
                message: None,
                live: false,
                change: crate::Change::Patch(
                    json!({"sources":[{"id":"tone","audio":{"muted":true}}]}),
                ),
            })
        };
        daemon.state.lock().revision += 1;
        assert_eq!(edit(0).unwrap_err().code, RpcError::WRONG_STATE);
        assert_eq!(daemon.cues_waiting(), 1);
        daemon.check_cue(&daemon.state.read(), false).unwrap();
        // Scene switches do not advance the setup revision.
        daemon.state.lock().scene = Some("live".into());
        let refused = edit(1).unwrap_err();
        assert_eq!(refused.code, RpcError::WRONG_STATE, "{refused:?}");
        assert!(
            !daemon
                .state
                .read()
                .setup
                .as_ref()
                .unwrap()
                .source("tone")
                .unwrap()
                .audio
                .muted
        );
        assert!(matches!(
            DISPATCH.take().unwrap().decision,
            Some(Decision::Skip(_))
        ));
    }

    #[test]
    fn output_cues_expire_even_if_their_output_never_joined_the_show() {
        let daemon = daemon();
        daemon.cues.worker.set(()).unwrap();
        daemon
            .cue_set(set(vec![
                cue(
                    "end",
                    CueWhen::AfterSeconds(10),
                    "recording.stop",
                    json!({}),
                ),
                cue(
                    "offline",
                    CueWhen::AfterSeconds(10),
                    "streaming.stop",
                    json!({}),
                ),
                cue(
                    "chapter",
                    CueWhen::AfterSeconds(10),
                    "recording.marker",
                    json!({"label":"Opening"}),
                ),
            ]))
            .unwrap();
        assert!(daemon.cue_list().cues.iter().all(|c| c.problem.is_none()));
        // The show ended without touching these outputs (e.g. only the
        // vertical stream ran). Their individual generations still match.
        {
            let mut state = daemon.state.lock();
            state.output_run = state.cue_show();
            state.stream_starts.insert(CanvasId::Vertical, 1);
        }
        let list = daemon.cue_list();
        assert_eq!(list.cues.len(), 3);
        assert!(
            list.cues
                .iter()
                .all(|c| c.problem.as_deref() == Some("the show it was set for has ended"))
        );
    }

    #[test]
    fn stops_are_bound_to_the_collection_and_output_even_when_planned_before_start() {
        let daemon = daemon();
        daemon.cues.worker.set(()).unwrap();
        daemon
            .state
            .lock()
            .file
            .set_current(("one", "default"), ("One", "Default"));
        daemon
            .cue_set(set(vec![
                cue(
                    "end",
                    CueWhen::AfterSeconds(10),
                    "recording.stop",
                    json!({}),
                ),
                cue(
                    "offline",
                    CueWhen::AfterSeconds(10),
                    "streaming.stop",
                    json!({}),
                ),
            ]))
            .unwrap();
        daemon
            .state
            .lock()
            .file
            .set_current(("two", "default"), ("Two", "Default"));
        assert!(
            daemon.cue_list().cues.iter().all(|c| c
                .problem
                .as_ref()
                .unwrap()
                .contains("collection"))
        );
        {
            let mut state = daemon.state.lock();
            state
                .file
                .set_current(("one", "default"), ("One", "Default"));
            state.next_session = 1;
            state.stream_starts.insert(CanvasId::Main, 1);
        }
        let due = {
            let state = daemon.state.read();
            let mut book = daemon.cues.shared.book.lock();
            for cue in &mut book.waiting {
                cue.moment = Moment::Wall(Utc::now());
            }
            book.look(&state).due
        };
        for cue in due {
            daemon.dispatch_cue(cue);
        }
        let list = daemon.cue_list();
        assert_eq!(list.recent.len(), 2);
        assert!(
            list.recent
                .iter()
                .all(|cue| cue.outcome == CueOutcome::Skipped)
        );
    }

    #[test]
    fn a_cue_fires_once_and_says_how_late() {
        let daemon = daemon();
        daemon
            .cue_set(set(vec![
                switch("go", 1, "live"),
                // The scene is on air by then.
                switch("again", 1, "live"),
                Cue {
                    only_if_scene: Some("brb".into()),
                    ..switch("only", 1, "starting")
                },
            ]))
            .unwrap();
        let recent = settled(&daemon);
        assert_eq!(daemon.state.read().scene.as_deref(), Some("live"));
        let outcomes: Vec<_> = recent.iter().map(|c| (c.id.as_str(), c.outcome)).collect();
        assert_eq!(
            outcomes,
            [
                ("go", CueOutcome::Fired),
                ("again", CueOutcome::Skipped),
                ("only", CueOutcome::Skipped)
            ]
        );
        assert!(recent[0].late_ms.unwrap() < 1000, "{:?}", recent[0]);
        assert_eq!(
            recent[1].why.as_deref(),
            Some("\"Live\" was already on air")
        );
        assert_eq!(
            recent[2].why.as_deref(),
            Some("\"Live\" was on air instead of \"Be right back\"")
        );
        let error = daemon
            .cue_cancel(CueCancelParams {
                id: Some("go".into()),
                ..Default::default()
            })
            .unwrap_err();
        assert!(
            error.message.contains("it is over: fired at"),
            "{}",
            error.message
        );
    }

    #[test]
    fn a_scene_switch_goes_on_air_in_studio_mode() {
        let daemon = daemon();
        daemon.state.lock().preview = Some("brb".into());
        daemon.cue_set(set(vec![switch("go", 1, "live")])).unwrap();
        settled(&daemon);
        let state = daemon.state.read();
        assert_eq!(state.scene.as_deref(), Some("live"));
        assert_eq!(state.preview.as_deref(), Some("brb"));
        drop(state);

        // Under black even the current return scene cannot authorize a cue.
        daemon.cover.gate.on(crate::now(), false);
        let mut hidden = switch("hidden", 1, "starting");
        hidden.only_if_scene = Some("live".into());
        daemon.cue_set(set(vec![hidden])).unwrap();
        let recent = settled(&daemon);
        assert_eq!(recent.last().unwrap().outcome, CueOutcome::Skipped);
        assert_eq!(daemon.state.read().scene.as_deref(), Some("live"));

        daemon.state.lock().setup.as_mut().unwrap().cover.scene = Some("brb".into());
        let mut duplicate = switch("same", 1, "live");
        duplicate.only_if_scene = Some("brb".into());
        let mut choose = switch("choose", 1, "brb");
        choose.only_if_scene = Some("brb".into());
        daemon.cue_set(set(vec![duplicate, choose])).unwrap();
        let recent = settled(&daemon);
        assert!(recent[2].why.as_ref().unwrap().contains("already"));
        assert_eq!(recent[3].outcome, CueOutcome::Fired);
        assert!(daemon.cover.on());
        assert_eq!(daemon.state.read().scene.as_deref(), Some("brb"));
    }

    #[test]
    fn releasing_a_hold_never_fires_what_it_missed() {
        let daemon = daemon();
        let hold = |on| {
            daemon
                .cue_hold(CueHoldParams {
                    on,
                    by: Some("Ryan".into()),
                })
                .unwrap()
        };
        assert!(hold(true).held);
        daemon
            .cue_set(set(vec![
                switch("missed", 1, "live"),
                switch("missed-too", 1, "brb"),
                switch("later", 3, "brb"),
            ]))
            .unwrap();
        thread::sleep(Duration::from_millis(1500));
        let list = hold(false);
        assert_eq!(list.cues.len(), 1);
        assert_eq!(daemon.state.read().scene.as_deref(), Some("starting"));
        let recent = settled(&daemon);
        let outcomes: Vec<_> = recent.iter().map(|c| (c.id.as_str(), c.outcome)).collect();
        assert_eq!(
            outcomes,
            [
                ("missed", CueOutcome::Skipped),
                ("missed-too", CueOutcome::Skipped),
                ("later", CueOutcome::Fired)
            ]
        );
        assert_eq!(daemon.state.read().scene.as_deref(), Some("brb"));
    }

    #[test]
    fn missing_targets_keep_their_display_names_in_the_plan_and_skip_reasons() {
        let daemon = daemon();
        daemon.cues.worker.set(()).unwrap();
        {
            let mut state = daemon.state.lock();
            let setup = state.setup.as_mut().unwrap();
            setup.sources[1].name = Some("Guest title".into());
            setup.scenes[1].items[0].id = Some("gfx-7".into());
        }
        daemon
            .cue_set(set(vec![
                cue(
                    "mute",
                    CueWhen::AfterSeconds(1),
                    "audio.mute",
                    json!({"source":"tone"}),
                ),
                cue(
                    "show",
                    CueWhen::AfterSeconds(2),
                    "item.show",
                    json!({"scene":"live","item":"gfx-7"}),
                ),
                Cue {
                    only_if_scene: Some("brb".into()),
                    ..switch("guard", 3, "live")
                },
            ]))
            .unwrap();
        {
            let mut state = daemon.state.lock();
            let setup = state.setup.as_mut().unwrap();
            setup.sources.retain(|s| s.id != "tone");
            setup.scenes[1].items.clear();
            setup.scenes.pop();
        }
        let list = daemon.cue_list();
        for (cue, name) in list
            .cues
            .iter()
            .zip(["Mic", "Guest title", "Be right back"])
        {
            assert!(cue.words.contains(name), "{cue:?}");
            let problem = cue.problem.as_ref().unwrap();
            assert!(
                problem.contains(name) && !problem.contains(';'),
                "{problem}"
            );
        }
        let due = {
            let state = daemon.state.read();
            let mut book = daemon.cues.shared.book.lock();
            for c in &mut book.waiting {
                c.moment = Moment::Wall(Utc::now());
            }
            book.look(&state).due
        };
        for action in due {
            daemon.fire_cue(action);
        }
        let recent = daemon.cue_list().recent;
        assert_eq!(recent.len(), 3);
        for (result, cue) in recent.iter().zip(list.cues) {
            assert_eq!(result.outcome, CueOutcome::Skipped);
            assert_eq!(result.why, cue.problem);
        }
    }

    #[test]
    fn what_a_cue_needs_is_checked_again_as_it_fires() {
        let daemon = daemon();
        daemon
            .cue_set(set(vec![
                switch("gone", 1, "live"),
                switch("back", 2, "brb"),
            ]))
            .unwrap();
        let whole = daemon.state.read().setup.clone();
        let remove = |ids: &[&str]| {
            let mut state = daemon.state.lock();
            let setup = state.setup.as_mut().unwrap();
            setup.scenes.retain(|s| !ids.contains(&s.id.as_str()));
        };
        remove(&["live", "brb"]);
        let list = daemon.cue_list();
        assert!(
            list.cues[1]
                .problem
                .as_ref()
                .unwrap()
                .contains("\"Be right back\" is no longer in this collection"),
            "{:?}",
            list.cues[1]
        );
        thread::sleep(Duration::from_millis(1300));
        // An undo in time puts the second right.
        daemon.state.lock().setup = whole;
        let recent = settled(&daemon);
        assert_eq!(recent[0].outcome, CueOutcome::Skipped);
        assert!(
            recent[0]
                .why
                .as_ref()
                .unwrap()
                .contains("\"Live\" is no longer in this collection")
        );
        assert_eq!(recent[1].outcome, CueOutcome::Fired);
    }

    #[test]
    fn the_setter_and_the_person_replacing_or_cancelling_are_both_named() {
        let daemon = daemon();
        let plan = || set(vec![switch("go", 600, "live")]);
        {
            let _caller = callers::enter_request_by(Some("mcp:desk".into()));
            let list = daemon.cue_set(plan()).unwrap();
            assert_eq!(list.cues[0].by.as_deref(), Some("mcp:desk"));
        }
        {
            let _caller = callers::enter_request_by(Some("mcp:director".into()));
            let list = daemon
                .cue_set(CueSetParams {
                    replace: true,
                    ..plan()
                })
                .unwrap();
            assert_eq!(list.recent[0].by.as_deref(), Some("mcp:desk"));
            assert_eq!(
                list.recent[0].why.as_deref(),
                Some("replaced by mcp:director")
            );
            let list = daemon
                .cue_hold(CueHoldParams { on: true, by: None })
                .unwrap();
            assert_eq!(list.held_by.as_deref(), Some("mcp:director"));
        }
        let _caller = callers::enter_request_by(Some("mcp:assistant".into()));
        let list = daemon
            .cue_cancel(CueCancelParams {
                id: None,
                all: true,
                by: None,
            })
            .unwrap();
        assert_eq!(list.recent[1].by.as_deref(), Some("mcp:director"));
        assert_eq!(
            list.recent[1].why.as_deref(),
            Some("cancelled by mcp:assistant")
        );
    }

    #[test]
    fn one_id_belongs_to_whoever_set_it_first() {
        let daemon = daemon();
        let setters: Vec<_> = ["one", "two"]
            .map(|name| {
                let daemon = daemon.clone();
                thread::spawn(move || {
                    daemon.cue_set(CueSetParams {
                        by: Some(name.into()),
                        ..set(vec![switch("go", 600, "live")])
                    })
                })
            })
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect();
        let refused: Vec<_> = setters.iter().filter_map(|r| r.as_ref().err()).collect();
        assert_eq!(refused.len(), 1);
        let first = daemon.cue_list().cues[0].by.clone().unwrap();
        assert!(
            refused[0].message.contains(&format!("set by {first}")),
            "{}",
            refused[0].message
        );
        let list = daemon
            .cue_set(CueSetParams {
                replace: true,
                ..set(vec![switch("go", 900, "brb")])
            })
            .unwrap();
        assert_eq!(list.cues.len(), 1);
        assert!(list.text.contains("Be right back"), "{}", list.text);
        assert_eq!(list.recent[0].outcome, CueOutcome::Cancelled);
    }

    #[test]
    fn an_unpaired_computer_takes_its_cues_with_it() {
        let daemon = daemon();
        daemon
            .cue_set(set(vec![switch("mine", 600, "live")]))
            .unwrap();
        {
            let _entered = callers::enter(Caller {
                origin: Origin::Remote {
                    client_id: "ab".into(),
                    name: "Desk".into(),
                    addr: "127.0.0.1:9000".parse().unwrap(),
                },
            });
            daemon.cues.pairing_changed("ab", false);
            // A request parsed before unpair must not put a cue back
            // after the old connection's pending actions were removed.
            let error = daemon
                .cue_set(set(vec![switch("stale", 600, "live")]))
                .unwrap_err();
            assert_eq!(error.code, RpcError::NOT_PERMITTED);
            daemon.cues.pairing_changed("ab", true);
            daemon
                .cue_set(set(vec![switch("theirs", 600, "live")]))
                .unwrap();
        }
        assert_eq!(daemon.cue_list().cues[1].by.as_deref(), Some("Desk"));
        daemon.drop_client_cues("ab");
        let list = daemon.cue_list();
        assert_eq!(list.cues.len(), 1);
        assert_eq!(list.cues[0].id, "mine");
        daemon.stop_cues();
        assert_eq!(
            daemon.cue_list().recent[1].why.as_deref(),
            Some("the engine was stopped")
        );
    }
}
