//! The engine's worker and watcher deliver data to Rune. Only `poll` and
//! actions on the window thread touch the session or run reply closures.

mod edits;
mod scenes;

use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

use isocast_protocol::api::{EngineState, Event, Live, Method, Report, RpcError, Status};
use isocast_protocol::devices::Devices;
use isocast_protocol::hotkeys::Hotkeys;
use isocast_protocol::library::LibraryAction;
use isocast_protocol::mic_watch::AudioAlert;
use isocast_protocol::stream::{StreamState, StreamStatus};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::daemon::{self, CallError, Link, Request, Update};
use crate::session::Session;
use crate::{
    App, alerts, clock, cover, cues, diagnostics, engine, history, library, model, projectors,
};

type Reply = Box<dyn FnOnce(&mut App, Result<Value, CallError>)>;
type EditDone = Box<dyn FnOnce(&mut App, bool)>;

#[derive(Default)]
pub struct ClientState {
    requests: Option<Sender<Request>>,
    /// A second connection, never behind a slow call.
    urgent: Option<Sender<Request>>,
    updates: Option<Receiver<Update>>,
    next_id: u64,
    replies: HashMap<u64, Reply>,
    // One per ordinary patch, in application order. Only live steps can
    // merge or supersede one another; those never have a completion.
    completions: VecDeque<EditDone>,
    // A stale patch can be rebased only within its original collection/profile.
    library: (Option<String>, Option<String>),
    reading_setup: bool,
    status_at: Option<f64>,
    /// Up to when the streams' clocks have run.
    clocks_at: Option<f64>,
    reload_at: Option<f64>,
    last_edit_at: Option<f64>,
    edit_at: Option<f64>,
}

impl ClientState {
    /// The scene collection in use, as the last read setup had it.
    pub fn collection(&self) -> Option<&str> {
        self.library.0.as_deref()
    }
}

#[cfg(test)]
impl ClientState {
    /// What the window asks its engine, and a way to answer.
    pub fn stand_in() -> (Self, Receiver<Request>, Sender<Update>) {
        let (requests, asked) = mpsc::channel();
        let (tell, updates) = mpsc::channel();
        let state = Self {
            urgent: Some(requests.clone()),
            requests: Some(requests),
            updates: Some(updates),
            ..Self::default()
        };
        (state, asked, tell)
    }
}

pub fn start(s: &mut App, wake: rune::Waker) {
    let (tx, rx) = mpsc::channel();
    s.session.link = Some(Link::Connecting);
    s.client.updates = Some(rx);
    let deliver = move |update| {
        if tx.send(update).is_ok() {
            wake();
        }
    };
    s.client.urgent = Some(daemon::start_urgent(deliver.clone()));
    s.client.requests = Some(daemon::start(deliver));
}

/// The streams on air or trying to be.
fn running_streams(s: &mut Session) -> impl Iterator<Item = &mut StreamStatus> {
    s.stream
        .iter_mut()
        .chain(&mut s.streams)
        .chain(&mut s.vertical_streams)
        .chain(s.canvases.iter_mut().flat_map(|c| &mut c.streams))
        .filter(|x| matches!(x.state, StreamState::Live | StreamState::Reconnecting))
}

/// The engine is only asked every few seconds how the streams are. Their
/// clocks run on in between, or they would jump by that much. Returns
/// whether one now reads differently.
fn run_clocks(s: &mut App, now: f64) -> bool {
    let passed = now - s.client.clocks_at.replace(now).unwrap_or(now);
    let reads = |x: &StreamStatus| {
        let wait = x.next_retry_in_seconds.unwrap_or_default();
        (x.elapsed_seconds as u64, wait.ceil() as u64)
    };
    let mut turned = false;
    for x in running_streams(&mut s.session) {
        let before = reads(x);
        x.elapsed_seconds += passed.max(0.);
        if let Some(wait) = &mut x.next_retry_in_seconds {
            *wait = (*wait - passed).max(0.);
        }
        turned |= reads(x) != before;
    }
    turned
}

/// Seconds until one of them reads differently, and a little more: a wake
/// just short of it would show the old time for another second.
fn next_turn(s: &mut Session) -> Option<f64> {
    running_streams(s)
        .flat_map(|x| {
            let wait = x.next_retry_in_seconds.filter(|wait| *wait > 0.);
            [
                Some(1. - x.elapsed_seconds.fract()),
                wait.map(|wait| wait - (wait.ceil() - 1.)),
            ]
        })
        .flatten()
        .reduce(f64::min)
        .map(|seconds| seconds + 0.005)
}

pub fn poll(s: &mut App, now: f64, tx: &mut rune::Tx) -> bool {
    const WAKE: rune::WakeKey = rune::WakeKey::new(u64::from_be_bytes(*b"isoclnt1"));
    // First: what arrives below is as of now.
    let mut changed = run_clocks(s, now);
    while let Some(update) = s.client.updates.as_ref().and_then(|rx| rx.try_recv().ok()) {
        changed |= s.update_client(update);
    }

    if s.client.edit_at.is_some_and(|at| now >= at) {
        s.client.edit_at = None;
        s.pump();
    }
    if s.client.reload_at.is_some_and(|at| now >= at) && !s.client.reading_setup {
        s.reload();
    }
    if s.client.status_at.is_some_and(|at| now >= at) {
        s.read_status(true);
    }
    // One replaceable wake, even while preview frames are arriving.
    let due = [
        s.client.edit_at,
        s.client.reload_at.filter(|_| !s.client.reading_setup),
        s.client.status_at,
        next_turn(&mut s.session).map(|seconds| now + seconds),
    ]
    .into_iter()
    .flatten()
    .reduce(f64::min);
    if let Some(at) = due {
        tx.wake_at_key(WAKE, at);
    } else {
        tx.cancel_wake(WAKE);
    }
    changed
}

impl App {
    /// The script's last click may have queued work on the daemon thread.
    /// Let Rune deliver its reply before exporting a snapshot or quitting.
    pub fn capture_ready(&self) -> bool {
        self.client.replies.is_empty()
            && !self.session.editing()
            && !self.session.finalizing()
            && self
                .session
                .status
                .as_ref()
                .is_none_or(|status| match status.state {
                    EngineState::Starting => false,
                    EngineState::Recording => status.live.is_some(),
                    EngineState::Idle => true,
                })
    }

    pub fn call(
        &mut self,
        method: Method,
        reply: impl FnOnce(&mut App, Result<Value, CallError>) + 'static,
    ) {
        if !engine::is_local()
            && let Some(reason) = isocast_protocol::caller::local_only_reason(&method)
        {
            let name = engine::hello().map_or_else(|| "the engine’s computer".into(), |h| h.name);
            reply(
                self,
                Err(CallError {
                    code: Some(RpcError::NOT_PERMITTED),
                    message: format!("This only works on {name} itself: {reason}."),
                }),
            );
            return;
        }
        // Controls snapshots the next epoch before calling us. A status
        // read started before a transport action cannot settle that action.
        if matches!(
            method,
            Method::Start(_)
                | Method::Stop(_)
                | Method::RequestStop(_)
                | Method::Pause
                | Method::Resume
                | Method::Split
        ) {
            self.session.record_epoch += 1;
        }
        self.queue(false, method, reply);
    }

    /// A call that goes ahead of everything already asked.
    pub fn call_now(
        &mut self,
        method: Method,
        reply: impl FnOnce(&mut App, Result<Value, CallError>) + 'static,
    ) {
        self.queue(true, method, reply);
    }

    fn queue(
        &mut self,
        urgent: bool,
        method: Method,
        reply: impl FnOnce(&mut App, Result<Value, CallError>) + 'static,
    ) {
        self.client.next_id += 1;
        let id = self.client.next_id;
        let queue = if urgent {
            &self.client.urgent
        } else {
            &self.client.requests
        };
        if queue
            .as_ref()
            .is_some_and(|tx| tx.send(Request { id, method }).is_ok())
        {
            self.client.replies.insert(id, Box::new(reply));
        } else {
            reply(
                self,
                Err(CallError {
                    code: None,
                    message: "The link to isocastd has stopped".into(),
                }),
            );
        }
    }

    fn call_as<T: DeserializeOwned + 'static>(
        &mut self,
        method: Method,
        reply: impl FnOnce(&mut App, Result<T, CallError>) + 'static,
    ) {
        self.call(method, move |s, result| {
            let result = result.and_then(|value| {
                serde_json::from_value(value).map_err(|error| CallError {
                    message: format!("isocastd sent an unexpected reply: {error}"),
                    code: None,
                })
            });
            reply(s, result);
        });
    }

    pub fn send(&mut self, method: Method) {
        self.call(method, |s, result| {
            if let Err(error) = result {
                s.error(error.message);
            }
            s.read_status(true);
        });
    }

    fn update_client(&mut self, update: Update) -> bool {
        match update {
            Update::Reply { id, result } => {
                let Some(reply) = self.client.replies.remove(&id) else {
                    return false;
                };
                reply(self, result);
            }
            Update::Link(link, why) => {
                self.session.link = Some(link);
                self.session.link_error = why;
                if link != Link::Connected && self.session.loaded {
                    self.disconnected();
                }
            }
            Update::Hello(hello) => engine::set_hello(*hello),
            Update::EngineNotice(title, message) => self.toast(format!("{title}: {message}")),
            Update::Watching(live) => self.watching(*live),
            Update::Event(event) => return self.event(*event),
        }
        true
    }

    fn disconnected(&mut self) {
        // An old worker reply must never pop an edit from the next watch.
        // Settle callers now so a lost reply cannot leave a dialog busy.
        let replies = std::mem::take(&mut self.client.replies);
        let completions = std::mem::take(&mut self.client.completions);
        self.client.edit_at = None;
        self.client.reload_at = None;
        self.client.status_at = None;
        self.session.loaded = false;
        cover::disconnected(self);
        if self.session.editing() {
            self.session.forget_undo();
        }
        self.session.forget();
        self.session.recompute();
        self.session.running.clear();
        self.session.levels.clear();
        self.session.record_epoch += 1;
        for reply in replies.into_values() {
            reply(
                self,
                Err(CallError {
                    code: None,
                    message: "Lost the connection to isocastd".into(),
                }),
            );
        }
        for done in completions {
            done(self, false);
        }
    }

    fn watching(&mut self, live: Live) {
        // A restarted engine can number revisions afresh.
        self.session.forget();
        self.session.switched_at = None;
        self.session.status_applied_from = None;
        self.client.last_edit_at = None;
        self.install_setup(live);
        self.refresh_status();
        // Connected before it is needed.
        self.call_now(Method::Hello, |_, _| {});
        library::reload(self);
        cues::refresh(self);
        history::reconnected(self);
        if self.session.devices.is_some() {
            self.load_devices();
        }
    }

    pub fn refresh_status(&mut self) {
        self.read_status(false);
    }

    fn read_status(&mut self, quiet: bool) {
        self.client.status_at = None;
        if self.session.link != Some(Link::Connected) {
            return;
        }
        let asked = clock::now();
        let epoch = self.session.record_epoch;
        self.call_as::<Status>(Method::Status, move |app, result| {
            let s = &mut app.session;
            if s.link != Some(Link::Connected) {
                return;
            }
            let interval = if app.dialog == "properties" && app.properties.is_camera() {
                1.0
            } else {
                3.0
            };
            app.client.status_at = Some(app.now + interval);
            if s.record_epoch != epoch || s.status_applied_from.is_some_and(|newer| newer > asked) {
                return;
            }
            let mut status = match result {
                Ok(status) => status,
                Err(error) => {
                    if !quiet && !crate::update::stopping_engine() {
                        app.error(format!("Couldn’t read the engine’s status: {error}"));
                    }
                    return;
                }
            };
            s.status_applied_from = Some(asked);
            // Older engines can omit this while the blocking Stop owns it.
            if s.busy_record && s.finalizing() {
                status.finalizing = true;
            }
            s.running = status
                .engine
                .iter()
                .flat_map(|e| &e.sources)
                .map(|x| (x.source.clone(), x.clone()))
                .collect();
            if s.switched_at
                .is_none_or(|at| asked > at + Duration::from_millis(300))
            {
                s.scene = status.scene.clone();
                s.preview = status.preview.clone();
                s.set_canvas_scenes(&status.canvases);
                s.studio = s.staged().is_some();
            }
            if !s.busy_stream {
                s.set_streams(status.stream.clone(), status.streams.clone());
            }
            if !s.busy_canvas_stream {
                s.vertical_streams = status.vertical_streams.clone();
                s.canvases = status.canvases.clone();
            }
            if !s.busy_vcam {
                s.vcam = status.virtual_camera.clone();
            }
            if !s.busy_replay {
                s.replay = status.replay.clone();
            }
            let covered = status.cover.clone();
            alerts::read(&app.alerts, s.status.as_ref(), &mut status, asked);
            s.status = Some(status);
            alerts::tidy(app);
            cover::read(app, covered, asked);
            app.prune_selection();
            diagnostics::status_changed(app);
        });
    }

    pub fn load_devices(&mut self) {
        self.call_as::<Devices>(Method::Devices, |s, result| match result {
            Ok(devices) => s.session.devices = Some(devices),
            Err(error) => s.error(format!("Couldn’t list devices: {error}")),
        });
    }

    fn event(&mut self, event: Event) -> bool {
        projectors::event(self, &event);
        match event {
            Event::SetupChanged {
                revision,
                version,
                by,
            } => {
                history::changed(self, version, by);
                cues::setup_changed(self);
                if revision > self.session.revision && !self.session.editing() {
                    self.reload();
                }
                return false;
            }
            Event::LibraryChanged { action, .. } => {
                if matches!(action, LibraryAction::Switched | LibraryAction::Migrated) {
                    self.session.forget_undo();
                    self.session.switched_at = None;
                    self.read_status(true);
                }
                library::reload(self);
                self.reload();
            }
            Event::SceneChanged { scene, .. } => self.session.scene = Some(scene),
            Event::CanvasSceneChanged { canvas, scene, .. } => {
                self.session.canvas_scenes.insert(canvas, scene);
            }
            Event::PreviewChanged { scene } => self.preview_changed(Some(scene)),
            Event::PreviewCleared => self.preview_changed(None),
            Event::CanvasPreviewChanged { canvas, scene } => {
                if let Some(scene) = scene {
                    self.session.canvas_previews.insert(canvas, scene);
                } else {
                    self.session.canvas_previews.remove(&canvas);
                }
                self.session.studio = self.session.staged().is_some();
            }
            Event::HotkeyFired {
                action,
                error: None,
                ..
            } if action == "studio.toggle" => {
                self.call_as::<Hotkeys>(Method::HotkeysGet, |s, result| {
                    if let Ok(keys) = result
                        && keys.studio_mode != s.session.studio
                    {
                        s.set_studio(keys.studio_mode);
                    }
                });
                return false;
            }
            Event::Started { .. } => {
                self.session.record_epoch += 1;
                self.read_status(true);
            }
            Event::Stopped { error, report, .. } => {
                self.session.record_epoch += 1;
                // Another take may have started already. Ask instead of assuming idle.
                self.read_status(true);
                if let Some(error) = error {
                    self.error(format!("Recording stopped: {error}"));
                } else if let Some(report) = report {
                    self.recording_finished(&report);
                }
            }
            Event::RecordingPaused { recording, .. } => {
                self.session.record_epoch += 1;
                if let Some(live) = self.session.status.as_mut().and_then(|s| s.live.as_mut()) {
                    live.paused = recording.paused;
                    live.elapsed_seconds = recording.elapsed_seconds;
                    live.paused_seconds = recording.paused_seconds;
                }
                self.read_status(true);
            }
            Event::Status { live } => {
                self.mixer.received(&live.levels, self.now);
                for level in &live.levels {
                    self.session
                        .levels
                        .insert(level.source.clone(), level.clone());
                }
                let status = self.session.status.get_or_insert_with(|| {
                    serde_json::from_value(json!({"state": EngineState::Recording}))
                        .expect("a minimal recording status")
                });
                status.state = EngineState::Recording;
                status.live = Some(live);
                diagnostics::status_changed(self);
                return true;
            }
            Event::Levels { levels } => {
                self.mixer.received(&levels, self.now);
                for level in levels {
                    self.session.levels.insert(level.source.clone(), level);
                }
                // LiveRev repaints mounted meters directly. Only the properties
                // sheet also displays a text reading on a level packet.
                return self.dialog == "properties";
            }
            Event::SourceChanged { status } => {
                self.session.running.insert(status.source.clone(), status);
                alerts::tidy(self);
            }
            Event::EngineChanged { running: true } => self.read_status(true),
            Event::EngineChanged { running: false } => {
                self.session.running.clear();
                self.session.levels.clear();
            }
            Event::Stream { stream, .. } => self.stream_changed(stream),
            Event::AudioAlert {
                kind,
                source,
                state,
                since,
            } => alerts::changed(
                self,
                AudioAlert {
                    kind,
                    source,
                    since,
                },
                state,
            ),
            Event::CuesChanged { .. } => cues::refresh(self),
            Event::CueFired {
                id, error, words, ..
            } => cues::fired(self, &id, error, &words),
            Event::CueSkipped { id, why, words, .. } => cues::skipped(self, &id, &why, &words),
            Event::CoverChanged { cover } => cover::changed(self, cover),
            Event::VirtualCamera { camera } => self.session.vcam = Some(camera),
            Event::Replay { replay } => self.session.set_replay(replay),
            Event::ReplaySaved { saved } if !self.session.saving_replay => {
                self.toast(format!(
                    "Replay saved: {} ({:.1} s)",
                    saved.path, saved.seconds
                ));
            }
            Event::GovernorChanged { governor } => {
                if let Some(status) = self.session.status.as_mut() {
                    status.governor = Some(governor);
                }
            }
            Event::DeviceChanged { .. } if self.session.devices.is_some() => self.load_devices(),
            Event::Warning { message } => self.toast(message),
            Event::EncoderOverload { overload } => self.error(overload.reason),
            Event::Projectors { reason, .. } => {
                if let Some(reason) = reason {
                    self.toast(reason);
                }
            }
            Event::RemotePaired { client } if engine::is_local() => {
                self.toast(format!("Paired with {}", client.name));
            }
            _ => return false,
        }
        self.prune_selection();
        true
    }

    fn preview_changed(&mut self, scene: Option<String>) {
        self.session.preview = scene;
        self.session.studio = self.session.staged().is_some();
    }

    fn stream_changed(&mut self, stream: StreamStatus) {
        let canvas = stream.canvas;
        let streams = if canvas.is_main() {
            &self.session.streams
        } else if canvas.is_vertical() {
            &self.session.vertical_streams
        } else if let Some(c) = self.session.canvases.iter().find(|c| c.id == canvas) {
            &c.streams
        } else {
            self.read_status(true);
            return;
        };
        let before = streams.iter().find(|s| s.id == stream.id).map(|s| s.state);
        if before != Some(stream.state) {
            let name = if canvas.is_main() {
                "Stream".to_owned()
            } else {
                format!("{} stream", self.session.canvas_label(canvas))
            };
            let name = if streams.len() > 1 {
                format!("{name} to {}", stream.id)
            } else {
                name
            };
            match stream.state {
                StreamState::Failed => self.error(format!(
                    "{name} stopped: {}",
                    stream
                        .last_error
                        .as_deref()
                        .unwrap_or("The connection dropped.")
                )),
                StreamState::Reconnecting if before == Some(StreamState::Live) => {
                    self.toast(format!("{name} is reconnecting"));
                }
                StreamState::Live if before == Some(StreamState::Reconnecting) => {
                    self.toast(format!("{name} is live again"));
                }
                _ => {}
            }
        }
        self.session.set_stream(stream);
    }

    fn recording_finished(&mut self, report: &Report) {
        let mut issues = report.errors.clone();
        for file in &report.files {
            for stop in &file.audio_stops {
                if stop.reason.starts_with("it stopped before this take began") {
                    continue;
                }
                let name = self
                    .session
                    .setup
                    .as_ref()
                    .and_then(|s| s.source(&stop.source))
                    .map_or(stop.source.as_str(), model::source_name);
                let message = format!(
                    "{name} audio stopped in take {} at {:.1} s: {}",
                    file.take, stop.time_seconds, stop.reason
                );
                if !issues.contains(&message) {
                    issues.push(message);
                }
            }
        }
        if issues.is_empty() {
            self.toast(format!("Recording saved in {}", report.folder.display()));
        } else {
            self.error(format!(
                "Recording in {}: {}",
                report.folder.display(),
                issues.join("; ")
            ));
        }
    }
}
