//! The transport and output controls. The daemon owns the output clocks and
//! lifecycle. In particular, accepting a stop doesn't mean the files closed.

mod camera;
mod readouts;
#[cfg(test)]
mod tests;
mod transition;

use isocast_protocol::CanvasId;
use isocast_protocol::api::{
    EngineState, LiveStatus, Marked, Method, RecordingPause, Report, Started, StopAccepted,
    StopParams, StreamStartParams, Streaming,
};
use isocast_protocol::replay::{ReplayParams, ReplaySaved, ReplayState, ReplayStatus};
use isocast_protocol::stream::{StreamService, StreamState, StreamStatus};
use rune::{Color, El, ScrollSpec, col, row};
use serde::de::DeserializeOwned;

use crate::daemon::{self, CallError};
use crate::{App, kit};

pub use readouts::{bar, status};
pub use transition::transitions;

#[derive(Default)]
pub struct State {
    dock_width: f32,
    dock_height: f32,
    busy_pause: bool,
    busy_split: bool,
    busy_marker: bool,
    marker: String,
    starting_record: bool,
    starting_stream: bool,
    streams_left: usize,
    starting_replay: bool,
    starting_camera: bool,
    installing_camera: bool,
    expanded: String,
    transition: transition::Draft,
    duration: Option<(&'static str, u32, String)>,
    codec: Option<String>,
}

// Replies and events arrive over separate connections. Don't let a reply
// from before a reconnect install the previous engine's output state.
fn request<T: DeserializeOwned>(
    s: &mut App,
    method: Method,
    done: impl FnOnce(&mut App, Result<T, CallError>) + 'static,
) {
    let generation = daemon::link().1;
    s.call(method, move |s, result| {
        let result = if generation != daemon::link().1 || !s.connected() {
            Err(CallError {
                message: "The connection to the engine changed.".into(),
                code: None,
            })
        } else {
            result.and_then(|value| {
                serde_json::from_value(value).map_err(|e| CallError {
                    message: format!("Unexpected engine reply: {e}"),
                    code: None,
                })
            })
        };
        done(s, result);
    });
}

fn failed(s: &mut App, action: &str, error: CallError) {
    if error.message.contains("OpenH264") && error.message.contains("; fix: ") {
        s.controls.codec = Some(error.message.clone());
    }
    s.error(format!("{action}: {error}"));
}

fn ready(s: &App) -> bool {
    s.connected() && s.session.setup.is_some()
}

fn live(s: &App) -> Option<&LiveStatus> {
    s.session.status.as_ref()?.live.as_ref()
}

pub(crate) fn recording(s: &App) -> bool {
    s.session
        .status
        .as_ref()
        .is_some_and(|x| x.state == EngineState::Recording)
}

fn can_record(s: &App) -> bool {
    s.connected()
        && !s.session.record_busy()
        && s.session
            .status
            .as_ref()
            .is_some_and(|x| x.state != EngineState::Idle || s.session.setup.is_some())
}

fn record_label(s: &App) -> &'static str {
    if s.session.finalizing() {
        "Finishing…"
    } else if s.session.busy_record && s.controls.starting_record {
        "Starting…"
    } else if recording(s) {
        "Stop Recording"
    } else if s
        .session
        .status
        .as_ref()
        .is_some_and(|x| x.state == EngineState::Starting)
    {
        "Cancel Start"
    } else {
        "Start Recording"
    }
}

/// Shared by the dock, transport and keyboard shortcuts.
pub fn record(s: &mut App) {
    if !can_record(s) {
        return;
    }
    let Some(status) = s.session.status.as_mut() else {
        return;
    };
    let starting = status.state == EngineState::Idle;
    s.session.busy_record = true;
    s.controls.starting_record = starting;
    // App::call advances the epoch once before queuing each transport
    // request. A later watch event advances it again and wins over the reply.
    let epoch = s.session.record_epoch + 1;
    if starting {
        request::<Started>(s, Method::Start(Box::default()), move |s, result| {
            s.session.busy_record = false;
            match result {
                Ok(started) => {
                    s.controls.codec = None;
                    let already_starting = started.already_recording && started.files.is_empty();
                    if s.session.record_epoch == epoch
                        && let Some(status) = s.session.status.as_mut()
                        && !status.finalizing
                        && (status.session.is_none() || status.session == started.session)
                    {
                        status.state = if already_starting {
                            EngineState::Starting
                        } else {
                            EngineState::Recording
                        };
                        status.session = started.session;
                        status.files = started.files;
                    }
                    if already_starting {
                        s.toast("Recording is already starting.");
                    } else if started.already_recording {
                        s.toast("Recording was already running.");
                    } else if let Some(note) = started.notes.first() {
                        s.toast(note.clone());
                    }
                }
                Err(e) => failed(s, "Couldn’t start recording", e),
            }
            s.refresh_status();
        });
    } else {
        status.finalizing = true;
        // Reuse this exact target for a legacy Stop too. A later recording
        // on another client must not become the target of a delayed stop.
        let params = status
            .session
            .clone()
            .map(|id| StopParams { session: Some(id) });
        request::<StopAccepted>(s, Method::RequestStop(params.clone()), move |s, result| {
            match result {
                Ok(_) => finish_request(s, epoch, None),
                Err(e) if e.is_unknown_method() && s.session.record_epoch == epoch => {
                    let epoch = epoch + 1;
                    request::<Report>(s, Method::Stop(params), move |s, result| match result {
                        Ok(report) => {
                            if let Some(message) = report.errors.first() {
                                s.error(format!("Recording finished with errors: {message}"));
                            }
                            finish_request(s, epoch, None);
                        }
                        Err(e) => finish_request(s, epoch, Some(e)),
                    });
                }
                Err(e) => finish_request(s, epoch, Some(e)),
            }
        });
    }
}

fn finish_request(s: &mut App, epoch: u64, error: Option<CallError>) {
    s.session.busy_record = false;
    if let Some(e) = error {
        // A transport failure leaves the outcome unknown. Only roll back a
        // definite refusal of this request; otherwise wait for fresh status.
        if e.code
            .is_some_and(|code| code != isocast_protocol::api::RpcError::FAILED)
            && s.session.record_epoch == epoch
            && let Some(status) = s.session.status.as_mut()
        {
            status.finalizing = false;
        }
        failed(s, "Couldn’t stop recording", e);
    }
    s.refresh_status();
}

fn can_mark(s: &App) -> bool {
    s.connected() && recording(s) && !s.session.record_busy() && !s.controls.busy_marker
}

fn can_pause(s: &App) -> bool {
    s.connected()
        && recording(s)
        && !s.session.record_busy()
        && !s.controls.busy_pause
        && !s.controls.busy_split
        && live(s).is_some_and(|x| !x.handover)
}

fn can_split(s: &App) -> bool {
    can_pause(s) && !live(s).is_some_and(|x| x.paused)
}

fn pause(s: &mut App) {
    if !can_pause(s) {
        return;
    }
    let resume = live(s).is_some_and(|x| x.paused);
    let method = if resume {
        Method::Resume
    } else {
        Method::Pause
    };
    let epoch = s.session.record_epoch + 1;
    s.controls.busy_pause = true;
    request::<RecordingPause>(s, method, move |s, result| {
        s.controls.busy_pause = false;
        match result {
            Ok(reply) => {
                if epoch == s.session.record_epoch
                    && !s.session.record_busy()
                    && let Some(live) = s.session.status.as_mut().and_then(|x| x.live.as_mut())
                    && live.paused == resume
                    && live.paused_seconds <= reply.paused_seconds
                {
                    live.paused = reply.paused;
                    live.elapsed_seconds = reply.elapsed_seconds;
                    live.paused_seconds = reply.paused_seconds;
                }
                if let Some(error) = reply.errors.first() {
                    s.error(format!(
                        "Recording paused, but some files couldn’t be saved: {error}"
                    ));
                }
            }
            Err(e) => failed(
                s,
                if resume {
                    "Couldn’t resume recording"
                } else {
                    "Couldn’t pause recording"
                },
                e,
            ),
        }
        s.refresh_status();
    });
}

fn marker(s: &mut App, named: bool) {
    if !can_mark(s) {
        return;
    }
    let label = s.controls.marker.trim();
    let label = if named && !label.is_empty() {
        label
    } else {
        "Marker"
    }
    .to_string();
    let draft = s.controls.marker.clone();
    let epoch = s.session.record_epoch;
    s.controls.busy_marker = true;
    request::<Marked>(
        s,
        Method::Marker {
            label,
            back_seconds: None,
        },
        move |s, result| {
            s.controls.busy_marker = false;
            match result {
                Ok(m) => {
                    if named && epoch == s.session.record_epoch && s.controls.marker == draft {
                        s.controls.marker.clear();
                    }
                    let detail = match m.take {
                        Some(take) => format!("Take {take} at {:.1} s", m.time_seconds),
                        None => format!("{:.1} s", m.time_seconds),
                    };
                    s.toast(format!("Marked “{}” · {detail}", m.label));
                }
                Err(e) => failed(s, "Couldn’t add the marker", e),
            }
        },
    );
}

fn split(s: &mut App) {
    if !can_split(s) {
        return;
    }
    s.controls.busy_split = true;
    request::<Started>(s, Method::Split, |s, result| {
        s.controls.busy_split = false;
        match result {
            Ok(started) => s.toast(format!(
                "Split into a new take · {} new files",
                started.files.len()
            )),
            Err(e) => failed(s, "Couldn’t split the recording", e),
        }
        s.refresh_status();
    });
}

fn extra_streams(s: &App) -> impl Iterator<Item = (CanvasId, &[StreamStatus])> {
    std::iter::once((CanvasId::Vertical, s.session.vertical_streams.as_slice())).chain(
        s.session
            .canvases
            .iter()
            .filter(|c| !c.id.is_vertical())
            .map(|c| (c.id, c.streams.as_slice())),
    )
}

/// Every canvas's live Twitch destinations.
pub(crate) fn live_on_twitch(s: &App) -> impl Iterator<Item = &StreamStatus> {
    s.session
        .streams
        .iter()
        .chain(extra_streams(s).flat_map(|(_, streams)| streams))
        .filter(|x| x.service == StreamService::Twitch && x.state == StreamState::Live)
}

pub(crate) fn stream_on(s: &App) -> bool {
    s.session
        .stream
        .as_ref()
        .is_some_and(StreamStatus::is_active)
        || extra_streams(s).any(|(_, streams)| streams.iter().any(StreamStatus::is_active))
}

/// The canvases whose program is being streamed or recorded.
pub(crate) fn programs(s: &App) -> Vec<CanvasId> {
    let streamed = |canvas: CanvasId| {
        std::iter::once((CanvasId::Main, s.session.streams.as_slice()))
            .chain(extra_streams(s))
            .any(|(of, streams)| of == canvas && streams.iter().any(StreamStatus::is_active))
    };
    // The setup may already say otherwise, for the next take.
    let recorded = |canvas: CanvasId| {
        let name = canvas.program();
        live(s).is_some_and(|live| live.files.iter().any(|file| file.source == name))
    };
    let canvases = s.session.setup.as_deref().map(|setup| setup.canvas_ids());
    canvases
        .into_iter()
        .flatten()
        .filter(|canvas| streamed(*canvas) || recorded(*canvas))
        .collect()
}

fn can_stream(s: &App) -> bool {
    s.connected()
        && s.session.status.is_some()
        && !s.session.busy_stream
        && !s.session.busy_canvas_stream
        && (s.session.setup.is_some() || stream_on(s))
}

fn stream_label(s: &App) -> &'static str {
    if s.session.busy_stream || s.session.busy_canvas_stream {
        return if s.controls.starting_stream {
            "Connecting…"
        } else {
            "Stopping…"
        };
    }
    match s.session.stream.as_ref().map(|x| x.state) {
        Some(StreamState::Connecting) => "Connecting…",
        Some(StreamState::Reconnecting) => "Reconnecting…",
        _ if stream_on(s) => "Stop Streaming",
        _ => "Start Streaming",
    }
}

pub fn stream(s: &mut App) {
    if !can_stream(s) {
        return;
    }
    let start = !stream_on(s);
    let main = s.session.stream.as_ref();
    if start {
        let missing = if s.session.setup.as_ref().is_none_or(|x| x.stream.is_none()) {
            Some("Choose a destination in Settings › Stream.")
        } else if main.is_some_and(|x| x.key_problem.is_some()) {
            Some("The engine can’t read the stream key. Check Settings › Stream.")
        } else if main.is_some_and(|x| !x.key_set) {
            Some("Add a stream key in Settings › Stream.")
        } else {
            None
        };
        if let Some(message) = missing {
            crate::settings::open(s);
            s.toast(message);
            return;
        }
    }

    // The main output, vertical program and each extra canvas have separate
    // sets of destinations and keys. Stop every active set, even if the main
    // stream failed while another was on air.
    let mut canvases = Vec::new();
    if start || main.is_some_and(StreamStatus::is_active) {
        canvases.push(CanvasId::Main);
    }
    let mut skipped = Vec::new();
    for (id, streams) in extra_streams(s) {
        let active = streams.iter().any(StreamStatus::is_active);
        if !start {
            if active {
                canvases.push(id);
            }
        } else if streams.iter().any(|x| x.enabled) {
            if streams
                .iter()
                .filter(|x| x.enabled)
                .all(|x| x.key_set && x.key_problem.is_none())
            {
                canvases.push(id);
            } else {
                skipped.push(s.session.canvas_label(id));
            }
        } else if id.is_vertical()
            && streams.is_empty()
            && s.session
                .setup
                .as_ref()
                .and_then(|x| x.vertical.as_ref())
                .is_some_and(|v| v.stream.is_some())
        {
            skipped.push(s.session.canvas_label(id));
        }
    }
    if !skipped.is_empty() {
        s.toast(format!(
            "{} won’t go live. Check the stream keys in Settings.",
            skipped.join(", ")
        ));
    }
    s.controls.starting_stream = start;
    s.controls.streams_left = canvases.len();
    s.session.busy_stream = true;
    s.session.busy_canvas_stream = canvases.iter().any(|id| !id.is_main());
    for id in canvases {
        let params = (!id.is_main()).then_some(StreamStartParams {
            canvas: id,
            ..Default::default()
        });
        let method = if start {
            Method::StreamStart(params)
        } else {
            Method::StreamStop(params)
        };
        let before = destinations(s, id).to_vec();
        request::<Streaming>(s, method, move |s, result| {
            if start && let Ok(reply) = &result {
                started_notes(s, &reply.notes);
            }
            match result {
                // A watch event may already have supplied newer counters or
                // reported a failure after this reply was produced.
                Ok(reply) if destinations(s, id) == before && reply.stream.canvas == id => {
                    if id.is_main() {
                        s.session
                            .set_streams(Some(reply.stream), reply.destinations);
                    } else {
                        let statuses = if reply.destinations.is_empty() {
                            vec![reply.stream]
                        } else {
                            reply.destinations
                        };
                        for status in statuses {
                            s.session.set_stream(status);
                        }
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    let action = if start {
                        "Couldn’t start streaming"
                    } else {
                        "Couldn’t stop streaming"
                    };
                    let label = if id.is_main() {
                        action.into()
                    } else {
                        format!("{action} · {}", s.session.canvas_label(id))
                    };
                    failed(s, &label, e);
                }
            }
            s.controls.streams_left = s.controls.streams_left.saturating_sub(1);
            if s.controls.streams_left == 0 {
                s.session.busy_stream = false;
                s.session.busy_canvas_stream = false;
                s.refresh_status();
            }
        });
    }
}

/// What viewers would notice, said once when the stream starts.
pub(crate) fn started_notes(s: &mut App, notes: &[String]) {
    if !notes.is_empty() {
        s.toast_long(format!("You’re live, but {}.", notes.join("; ")));
    }
}

fn destinations(s: &App, id: CanvasId) -> &[StreamStatus] {
    if id.is_main() {
        &s.session.streams
    } else {
        extra_streams(s)
            .find(|(canvas, _)| *canvas == id)
            .map_or(&[], |(_, streams)| streams)
    }
}

fn replay_on(s: &App) -> bool {
    s.session
        .replay
        .as_ref()
        .is_some_and(|x| x.state == ReplayState::Running)
}

fn replay(s: &mut App) {
    if !ready(s) || s.session.busy_replay || s.session.saving_replay {
        return;
    }
    let start = !replay_on(s);
    let before = s.session.replay.clone();
    let params = ReplayParams::of(CanvasId::Main);
    let method = if start {
        Method::ReplayStart(params)
    } else {
        Method::ReplayStop(params)
    };
    s.controls.starting_replay = start;
    s.session.busy_replay = true;
    request::<ReplayStatus>(s, method, move |s, result| {
        s.session.busy_replay = false;
        match result {
            Ok(status) if status.canvas.is_main() && s.session.replay == before => {
                s.session.set_replay(status)
            }
            Ok(_) => {}
            Err(e) => failed(
                s,
                if start {
                    "Couldn’t start the replay buffer"
                } else {
                    "Couldn’t stop the replay buffer"
                },
                e,
            ),
        }
        s.refresh_status();
    });
}

fn save_replay(s: &mut App) {
    if !s.connected() || !replay_on(s) || s.session.busy_replay || s.session.saving_replay {
        return;
    }
    s.session.saving_replay = true;
    request::<ReplaySaved>(
        s,
        Method::ReplaySave(ReplayParams::of(CanvasId::Main)),
        |s, result| {
            s.session.saving_replay = false;
            match result {
                Ok(saved) => {
                    let mut message =
                        format!("Replay saved · {:.1} s · {}", saved.seconds, saved.path);
                    if saved.short {
                        message.push_str(" · Buffer wasn’t full");
                    }
                    if saved.dropped_frames > 0 {
                        message.push_str(&format!(" · {} frames missed", saved.dropped_frames));
                    }
                    s.toast(message);
                }
                Err(e) => failed(s, "Couldn’t save the replay", e),
            }
            s.refresh_status();
        },
    );
}

fn enabled(button: El, on: bool) -> El {
    if on {
        button
    } else {
        button.disabled(true).opacity(0.4).inert()
    }
}

pub(crate) fn warning() -> Color {
    Color::srgb(0xff8f3f)
}

fn dock_button(key: &str, icon: &str, name: &str, action: fn(&mut App)) -> El {
    kit::icon(key, icon, name, action)
        .w_full()
        .h(28.)
        .px(8.)
        .gap(6.)
        .justify_start()
        .fill(kit::control())
        .child(
            kit::label(name)
                .font(rune::TextStyle::new(13., 400.).lh(18.))
                .shrink()
                .truncate()
                .a11y_hidden(),
        )
}

fn switch(key: &str, icon: &str, name: &str, active: bool, action: fn(&mut App)) -> El {
    let button = dock_button(key, icon, name, action)
        .role("switch")
        .checked(active);
    if active {
        button
            .fill(kit::selected())
            .border(1., kit::accent())
            .hover_fill(kit::accent().alpha(0.2))
    } else {
        button
    }
}

fn record_row(s: &App) -> El {
    let label = record_label(s);
    let active = recording(s) && !s.session.record_busy();
    let short = active && s.controls.dock_width < 232.;
    let mut button = dock_button(
        "controls-record",
        if active { "square" } else { "record" },
        if short { "Stop" } else { label },
        record,
    )
    .label(label)
    .help(label);
    if active || s.session.record_busy() {
        button = button
            .fill(Color::srgb(0xc7332c))
            .hover_fill(Color::srgb(0xda3d34))
            .press_fill(Color::srgb(0xb62e28));
    } else {
        button = button.border(1., kit::danger_color().alpha(0.45));
    }
    if !active {
        return enabled(button, can_record(s));
    }
    let resume = live(s).is_some_and(|l| l.paused);
    let pause = kit::icon(
        "controls-pause",
        if resume { "play" } else { "pause" },
        if resume {
            "Resume Recording"
        } else {
            "Pause Recording"
        },
        pause,
    )
    .size(28., 28.)
    .fill(if resume {
        warning().alpha(0.24)
    } else {
        kit::control()
    });
    row()
        .items_center()
        .gap(4.)
        .child(enabled(button.grow(1.).min_w(0.), can_record(s)))
        .child(enabled(pause, can_pause(s)))
        .child(enabled(
            kit::icon("controls-marker", "flag", "Add Marker", |s| {
                marker(s, false)
            })
            .size(28., 28.)
            .fill(kit::control()),
            can_mark(s),
        ))
}

pub fn dock(s: &App) -> El {
    let tight = s.controls.dock_height < 240.;
    let mut broadcast = dock_button("controls-stream", "broadcast", stream_label(s), stream);
    if stream_on(s) {
        let color = if s
            .session
            .stream
            .as_ref()
            .is_some_and(|x| x.state == StreamState::Reconnecting)
        {
            warning()
        } else {
            kit::onair()
        };
        broadcast = broadcast
            .fill(color.alpha(0.15))
            .border(1., color)
            .hover_fill(color.alpha(0.25))
            .help("Stop Streaming")
            .label("Stop Streaming");
    }
    let replay_label = match (s.session.busy_replay, s.controls.starting_replay) {
        (true, true) => "Starting…",
        (true, false) => "Stopping…",
        _ if s.controls.dock_width < 196. => "Replay",
        _ => "Replay Buffer",
    };
    let replay_help = if replay_on(s) {
        "Stop Replay Buffer".into()
    } else if let Some(error) = s
        .session
        .replay
        .as_ref()
        .and_then(|x| x.last_error.as_ref())
    {
        format!("Start Replay Buffer · {error}")
    } else {
        let seconds = s
            .session
            .setup
            .as_ref()
            .map_or(0, |x| x.recording.replay.seconds);
        format!("Start Replay Buffer · Keep the last {seconds} s")
    };
    let save_help = if s.session.saving_replay {
        "Saving replay…".into()
    } else if let Some(r) = s
        .session
        .replay
        .as_ref()
        .filter(|r| r.state == ReplayState::Running)
    {
        format!(
            "Save Replay · {:.0} of {} s held · {:.0} MB",
            r.buffered_seconds.min(f64::from(r.seconds)),
            r.seconds,
            r.memory_bytes as f64 / 1e6
        )
    } else {
        "Start the replay buffer to save a replay".into()
    };
    let available = ready(s) && !s.session.busy_replay && !s.session.saving_replay;
    let buffer = row()
        .items_center()
        .gap(4.0)
        .child(enabled(
            switch(
                "controls-replay",
                "history",
                replay_label,
                replay_on(s),
                replay,
            )
            .grow(1.0)
            .min_w(0.0)
            .label(if replay_on(s) {
                "Stop Replay Buffer"
            } else {
                "Start Replay Buffer"
            })
            .help(replay_help),
            available,
        ))
        .child(enabled(
            kit::icon("controls-save", "download", "Save Replay", save_replay)
                .size(28.0, 28.0)
                .fill(kit::control())
                .help(save_help),
            available && replay_on(s),
        ));
    let body = col()
        .w_full()
        .min_h(0.0)
        .grow(1.0)
        .scroll(ScrollSpec::default())
        .px(8.0)
        .py(if tight { 5. } else { 8. })
        .gap(if tight { 2. } else { 4. })
        .child(enabled(broadcast, can_stream(s)))
        .child(record_row(s))
        .child(buffer)
        .child(camera::buttons(s))
        .child(enabled(
            switch(
                "controls-studio",
                "columns",
                "Studio Mode",
                s.session.studio,
                |s| s.set_studio(!s.session.studio),
            ),
            ready(s),
        ));
    let footer = row()
        .w_full()
        .items_center()
        .gap(4.)
        .child(
            dock_button(
                "controls-settings",
                "settings",
                "Settings",
                crate::settings::open,
            )
            .grow(1.)
            .h(26.)
            .fill(kit::panel()),
        )
        .child(kit::icon("controls-quit", "log-out", "Exit Isocast", |s| {
            if s.can_leave() {
                s.exit = true;
            }
        }));
    kit::dock_with("Controls", crate::cover::heading(s), body, footer).on_layout(
        |s: &mut App, [_, _, w, h]| {
            s.controls.dock_width = w;
            s.controls.dock_height = h;
        },
    )
}

fn close_button() -> El {
    kit::button("controls-close", "Close", |s| s.close_dialog())
}

fn sheet(s: &App, title: &str, width: f32, body: El, footer: El) -> El {
    let viewport = col()
        .key(format!("{}-body", s.dialog))
        .w_full()
        .min_h(0.0)
        .max_h((s.height - 170.0).clamp(120.0, 530.0))
        .scroll(ScrollSpec::default())
        .child(body.w_full().shrink_by(0.));
    kit::sheet(title, width, viewport, footer)
}

pub(crate) fn form_row(label: &str, field: El) -> El {
    row()
        .w_full()
        .items_center()
        .gap(10.0)
        .child(kit::muted(label).w(104.0))
        .child(field.grow(1.0).min_w(0.0))
}

// Keep pickers usable on platforms without native pop-up menus as well as
// in the keyboard-driven UI. At most one list is expanded in the sheet.
pub(crate) fn picker(
    s: &App,
    key: &'static str,
    label: &'static str,
    current: &str,
    options: Vec<(String, String)>,
    change: impl Fn(&mut App, &str) + Copy + 'static,
) -> El {
    let expanded = s.controls.expanded == key;
    let selected = options
        .iter()
        .find(|(k, _)| k == current)
        .map_or(current, |(_, v)| v.as_str());
    let button = kit::button(key, format!("{selected}  ▾"), move |s| {
        if s.controls.expanded == key {
            s.controls.expanded.clear()
        } else {
            s.controls.expanded = key.into()
        }
    })
    .label(format!("{label}: {selected}"))
    .help(selected)
    .expanded(expanded);
    let mut result = col().gap(3.0).child(form_row(label, button));
    if expanded {
        for (id, title) in options {
            let active = id == current;
            let option = kit::quiet(format!("{key}-{id}"), title, move |s| {
                s.controls.expanded.clear();
                if !active {
                    change(s, &id);
                }
            })
            .h(26.0)
            .checked(active);
            result.push_child(if active {
                option.fill(kit::selected())
            } else {
                option
            });
        }
    }
    result
}

pub fn dialog(s: &App) -> Option<El> {
    Some(match s.dialog.as_str() {
        "controls:recording" => readouts::recording_details(s),
        "controls:stream" => readouts::stream_details(s),
        "controls:camera" => camera::dialog(s),
        "controls:codec" => readouts::codec(s),
        "controls:choose" => transition::choices(s),
        "controls:transition" => transition::properties(s),
        _ => return None,
    })
}
