//! Cues: what the engine will do by itself, and when. It keeps the time and
//! decides whether one still fits; this window lists what waits, adds the
//! common ones and says once what became of each.
#[cfg(test)]
mod tests;

use chrono::{DateTime, Local, NaiveTime, TimeZone};
use isocast_protocol::api::Method;
use isocast_protocol::cues::{
    Cue, CueAction, CueCancelParams, CueHoldParams, CueList, CueSetParams, CueState, CueWhen,
    WaitingCue,
};
use isocast_protocol::{Setup, SourceKind};
use rune::{El, TextStyle, col, row};
use serde_json::{Value, json};

use crate::controls::{form_row, picker, warning};
use crate::daemon::CallError;
use crate::{App, kit, model};

const ROW: f32 = 32.;
const WAKE: rune::WakeKey = rune::WakeKey::new(u64::from_be_bytes(*b"isocues1"));

#[derive(Default)]
pub struct State {
    list: CueList,
    /// When `list` was read: its times count from then.
    read: f64,
    asking: bool,
    stale: bool,
    draft: Draft,
}

#[derive(Default)]
struct Draft {
    when: &'static str,
    countdown: String,
    minutes: String,
    time: String,
    scene: String,
    busy: bool,
    error: String,
}

fn install(s: &mut App, list: CueList) {
    s.cues.list = list;
    s.cues.read = s.now;
}

/// The plan as the engine has it now. Asked again after each event about it.
pub fn refresh(s: &mut App) {
    if s.cues.asking {
        s.cues.stale = true;
        return;
    }
    s.cues.asking = true;
    s.cues.stale = false;
    s.call(Method::CueList, |s, reply| {
        s.cues.asking = false;
        // An engine without cues has none waiting.
        let list = reply.ok().and_then(|v| serde_json::from_value(v).ok());
        install(s, list.unwrap_or_default());
        if s.cues.stale {
            refresh(s);
        }
    });
}

/// Names and problems in the plan follow the setup.
pub fn setup_changed(s: &mut App) {
    if !s.cues.list.cues.is_empty() {
        refresh(s);
    }
}

fn send(s: &mut App, method: Method, done: impl FnOnce(&mut App, Result<(), CallError>) + 'static) {
    s.call(method, move |s, reply| {
        let result = reply.map(|value| {
            if let Ok(list) = serde_json::from_value(value) {
                install(s, list);
            }
        });
        done(s, result);
    });
}

fn by() -> Option<String> {
    Some("app".into())
}

fn cancel(s: &mut App, id: &str) {
    let params = CueCancelParams {
        id: Some(id.into()),
        all: false,
        by: by(),
    };
    // One that can't be cancelled any more has just fired, and says so.
    send(s, Method::CueCancel(params), |s, _| refresh(s));
}

fn hold(s: &mut App, on: bool) {
    let params = CueHoldParams { on, by: by() };
    send(s, Method::CueHold(params), |s, result| {
        if let Err(error) = result {
            s.error(format!("Couldn’t change the cues: {}", error.message));
        }
    });
}

fn scene_name(s: &App, id: &str) -> String {
    let setup = s.session.setup.as_deref();
    let name = setup
        .and_then(|setup| model::find_scene(setup, id))
        .map_or(id, model::scene_name);
    format!("“{name}”")
}

/// What it does, or did, in the docks' words.
fn phrase(s: &App, action: &CueAction, done: bool) -> String {
    let arg = |key: &str| action.args[key].as_str().unwrap_or_default();
    let source = |id: &str| {
        let setup = s.session.setup.as_deref();
        let name = setup
            .and_then(|setup| setup.source(id))
            .map_or(id, model::source_name);
        format!("“{name}”")
    };
    let (now, past) = match action.action.as_str() {
        "scene.switch" => {
            let scene = scene_name(s, arg("scene"));
            (format!("Switch to {scene}"), format!("Switched to {scene}"))
        }
        "scene.preview" => {
            let scene = scene_name(s, arg("scene"));
            (
                format!("Preview {scene}"),
                format!("Put {scene} in preview"),
            )
        }
        "audio.mute" | "audio.unmute" => {
            let verb = if action.action == "audio.mute" {
                ["Mute", "Muted"]
            } else {
                ["Unmute", "Unmuted"]
            };
            let name = source(arg("source"));
            (format!("{} {name}", verb[0]), format!("{} {name}", verb[1]))
        }
        "item.show" | "item.hide" => {
            let verb = if action.action == "item.show" {
                ["Show", "Showed"]
            } else {
                ["Hide", "Hid"]
            };
            let name = source(arg("item"));
            (format!("{} {name}", verb[0]), format!("{} {name}", verb[1]))
        }
        "recording.marker" => {
            let label = arg("label");
            (
                format!("Add the marker “{label}”"),
                format!("Added the marker “{label}”"),
            )
        }
        other => {
            let [now, past] = match other {
                "transition.take" | "transition.take_with" => ["Put the preview on air"; 2],
                "transition.set" => ["Change the transition", "Changed the transition"],
                "recording.start" => ["Start recording", "Started recording"],
                "recording.stop" => ["Stop recording", "Stopped recording"],
                "recording.pause" => ["Pause recording", "Paused recording"],
                "recording.resume" => ["Resume recording", "Resumed recording"],
                "recording.split" => ["Split the recording"; 2],
                "streaming.stop" => ["Stop streaming", "Stopped streaming"],
                "replay.start" => ["Start the replay buffer", "Started the replay buffer"],
                "replay.stop" => ["Stop the replay buffer", "Stopped the replay buffer"],
                "replay.save" => ["Save a replay", "Saved a replay"],
                "program.screenshot" => ["Take a screenshot", "Took a screenshot"],
                _ => [other; 2],
            };
            (now.into(), past.into())
        }
    };
    if done { past } else { now }
}

fn title(s: &App, cue: &WaitingCue) -> String {
    let what = phrase(s, &cue.action, false);
    match &cue.label {
        Some(label) => format!("{label} · {what}"),
        None => what,
    }
}

fn lower(text: &str) -> String {
    let mut chars = text.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_lowercase().chain(chars).collect()
    })
}

/// The engine's reason, with names for the ids it quotes.
fn sentence(s: &App, text: &str) -> String {
    let setup = s.session.setup.as_deref();
    let named = |id: &str| {
        let scene = setup.and_then(|x| model::find_scene(x, id).map(model::scene_name));
        let name = scene.or_else(|| setup.and_then(|x| x.source(id).map(model::source_name)));
        format!("“{}”", name.unwrap_or(id))
    };
    let text: String = text
        .split('"')
        .enumerate()
        .map(|(i, part)| if i % 2 == 1 { named(part) } else { part.into() })
        .collect();
    kit::sentence(&text)
}

/// Gone from the list at once, whatever else changed with it.
fn over(s: &mut App, id: &str) {
    s.cues.list.cues.retain(|cue| cue.id != id);
    refresh(s);
}

/// `cue_fired`: said once. (A failure also comes as a warning, just before.)
pub fn fired(s: &mut App, id: &str, error: Option<String>, words: &str) {
    let cue = s.cues.list.cues.iter().find(|cue| cue.id == id);
    match error {
        Some(why) => {
            let what = cue.map_or_else(|| sentence(s, words), |cue| phrase(s, &cue.action, false));
            s.error(format!(
                "Cue failed: {}. {}",
                lower(&what),
                sentence(s, &why)
            ));
        }
        None => {
            let what = cue.map_or_else(|| words.into(), |cue| phrase(s, &cue.action, true));
            s.toast(format!("Cue: {}", lower(&what)));
        }
    }
    over(s, id);
}

pub fn skipped(s: &mut App, id: &str, why: &str, words: &str) {
    let cue = s.cues.list.cues.iter().find(|cue| cue.id == id);
    let what = cue.map_or_else(|| sentence(s, words), |cue| phrase(s, &cue.action, false));
    s.toast(format!(
        "Cue skipped: {}. {}",
        lower(&what),
        sentence(s, why).trim_end_matches('.')
    ));
    over(s, id);
}

fn left(s: &App, cue: &WaitingCue) -> Option<f64> {
    cue.seconds_left
        .map(|seconds| (seconds - (s.now - s.cues.read)).max(0.))
}

/// `M:SS`, or `H:MM:SS` from an hour, as countdowns show it.
fn clock(seconds: f64) -> String {
    let s = seconds.ceil() as u64;
    match (s / 3600, s / 60 % 60, s % 60) {
        (0, m, s) => format!("{m}:{s:02}"),
        (h, m, s) => format!("{h}:{m:02}:{s:02}"),
    }
}

/// Tick with the seconds of the next cue, only while one is counting.
pub fn poll(s: &App, now: f64, tx: &mut rune::Tx) -> bool {
    let Some(left) = s.cues.list.cues.iter().find_map(|cue| left(s, cue)) else {
        tx.cancel_wake(WAKE);
        return false;
    };
    if left > 0. {
        let next = left - (left.ceil() - 1.);
        tx.wake_at_key(WAKE, now + next + 0.005);
    }
    true
}

fn when(s: &App, cue: &WaitingCue) -> String {
    let mut text = match &cue.when {
        CueWhen::CountdownEnds(_) => "when the countdown ends".to_string(),
        CueWhen::AfterSeconds(_) | CueWhen::At(_) => cue
            .fires_at
            .as_deref()
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map_or_else(String::new, |at| {
                format!("at {}", at.with_timezone(&Local).format("%H:%M"))
            }),
    };
    if let Some(scene) = &cue.only_if_scene {
        text.push_str(&format!(" if {} is on air", scene_name(s, scene)));
    }
    if let Some(by) = cue.by.as_deref().filter(|by| *by != "app") {
        text.push_str(&format!(" · {by}"));
    }
    text
}

fn cue_row(s: &App, cue: &WaitingCue, first: bool) -> El {
    let held = s.cues.list.held;
    let title = title(s, cue);
    let (note, color) = match &cue.problem {
        Some(why) => (sentence(s, why), warning()),
        None => (when(s, cue), kit::dim()),
    };
    let counting = left(s, cue);
    let state = match (cue.state, counting) {
        (CueState::WaitingForCountdown, _) => "Not started".to_string(),
        (CueState::OffAir, Some(left)) => format!("Skipped in {}", clock(left)),
        (_, Some(left)) => clock(left),
        _ => String::new(),
    };
    let spoken = format!(
        "{title}, {note}. {}{state}",
        if held { "Held. " } else { "" }
    );
    let mut line = row()
        .key(format!("cue:{}", cue.id))
        .role("listitem")
        .label(spoken)
        .w_full()
        .h(ROW)
        .shrink_by(0.)
        .px(14.)
        .gap(10.)
        .center_y()
        .child(kit::glyph(
            "clock",
            if first { kit::accent() } else { kit::dim() },
        ))
        .child(
            kit::label(&title)
                .font(TextStyle::new(13., 500.).lh(18.))
                .shrink()
                .min_w(0.)
                .truncate()
                .help_when_truncated(&title)
                .color(if held { kit::dim() } else { kit::ink() }),
        )
        .child(
            kit::muted(&note)
                .color(color)
                .grow(1.)
                .shrink()
                .min_w(0.)
                .truncate()
                .help_when_truncated(&note),
        );
    if held && first {
        line.push_child(kit::muted("Held").color(kit::accent()));
    }
    line.push_child(
        kit::mono(state)
            .font(
                TextStyle::new(if first { 13. } else { 11. }, 200.)
                    .mono()
                    .lh(16.),
            )
            .shrink_by(0.)
            .color(if first && !held {
                kit::ink()
            } else {
                kit::dim()
            }),
    );
    if first {
        line.push_child(hold_button(held));
    }
    let id = cue.id.clone();
    line.child(
        kit::icon(
            format!("cue:{id}:cancel"),
            "x",
            format!("Cancel: {}", lower(&title)),
            move |s| cancel(s, &id),
        )
        .shrink_by(0.),
    )
}

fn hold_button(held: bool) -> El {
    kit::button(
        "cues:hold",
        if held { "Release" } else { "Hold" },
        move |s| hold(s, !held),
    )
    .label(if held {
        "Release the cues"
    } else {
        "Hold the cues"
    })
    .help(if held {
        "Let the waiting cues fire again"
    } else {
        "Nothing fires until you release"
    })
    .h(24.)
    .w(74.)
    .px(0.)
    .shrink_by(0.)
}

/// How many rows fit without taking the stage: more scroll.
fn most(s: &App) -> usize {
    if s.height < 700. { 2 } else { 3 }
}

pub fn height(s: &App) -> f32 {
    let list = &s.cues.list;
    let count = list.cues.len();
    if count == 0 {
        return if list.held { ROW } else { 0. };
    }
    // Part of the next one shows that there are more.
    let rows = if count > most(s) {
        most(s) as f32 + 0.4
    } else {
        count as f32
    };
    rows * ROW
}

pub fn strip(s: &App) -> Option<El> {
    let list = &s.cues.list;
    if list.cues.is_empty() && !list.held {
        return None;
    }
    let mut view = col()
        .key("cues")
        .role("list")
        .label("Cues")
        .w_full()
        .h(height(s))
        .shrink_by(0.)
        .fill(kit::panel())
        .border_sides([1., 0., 0., 0.], kit::stage())
        .scroll(Default::default());
    if list.cues.is_empty() {
        return Some(
            view.child(
                row()
                    .w_full()
                    .h(ROW)
                    .px(14.)
                    .gap(10.)
                    .center_y()
                    .child(kit::glyph("clock", kit::dim()))
                    .child(kit::label("Cues are held").grow(1.))
                    .child(hold_button(true)),
            ),
        );
    }
    for (i, cue) in list.cues.iter().enumerate() {
        view.push_child(cue_row(s, cue, i == 0));
    }
    Some(view)
}

// Adding one: a countdown, a number of minutes or a time, and a scene.

fn countdowns(setup: &Setup) -> Vec<(String, String)> {
    let counts = |kind: &SourceKind| matches!(kind, SourceKind::Text(text) if text.countdown_seconds.is_some());
    setup
        .sources
        .iter()
        .filter(|src| counts(&src.kind))
        .map(|src| (src.id.clone(), model::source_name(src).to_owned()))
        .collect()
}

pub fn open(s: &mut App) {
    open_for(s, None);
}

pub fn open_for(s: &mut App, scene: Option<&str>) {
    let Some(setup) = s.session.setup.as_deref() else {
        s.toast("Open a setup to add a cue.");
        return;
    };
    let countdown = countdowns(setup).into_iter().next().map(|(id, _)| id);
    let on_air = s.session.scene.as_deref();
    let scene = scene.map(str::to_owned).or_else(|| {
        let other = setup.scenes.iter().find(|x| Some(x.id.as_str()) != on_air);
        other.or(setup.scenes.first()).map(|x| x.id.clone())
    });
    let soon = Local::now() + chrono::Duration::minutes(10);
    s.cues.draft = Draft {
        when: if countdown.is_some() {
            "countdown"
        } else {
            "after"
        },
        countdown: countdown.unwrap_or_default(),
        minutes: "5".into(),
        time: soon.format("%H:%M").to_string(),
        scene: scene.unwrap_or_default(),
        ..Draft::default()
    };
    s.open_dialog("cues:add", "");
}

fn switch(id: String, when: CueWhen, scene: &str) -> Method {
    // A countdown has one next scene; any other id already waiting is
    // somebody else's.
    let replace = matches!(when, CueWhen::CountdownEnds(_));
    Method::CueSet(Box::new(CueSetParams {
        cues: vec![Cue {
            id,
            when,
            action: CueAction {
                action: "scene.switch".into(),
                args: json!({"scene": scene}),
            },
            only_if_scene: None,
            label: None,
        }],
        dry_run: false,
        replace,
        by: by(),
    }))
}

/// Free of every waiting cue's id.
fn new_id(s: &App, name: &str) -> String {
    model::new_id(name, s.cues.list.cues.iter().map(|cue| cue.id.as_str()))
}

fn parse(draft: &Draft) -> Result<CueWhen, String> {
    match draft.when {
        "countdown" => Ok(CueWhen::CountdownEnds(draft.countdown.clone())),
        "after" => {
            let minutes: Option<f64> = draft.minutes.trim().replace(',', ".").parse().ok();
            minutes
                .map(|m| (m * 60.).round())
                .filter(|s| (1. ..=86_400.).contains(s))
                .map(|s| CueWhen::AfterSeconds(s as u32))
                .ok_or_else(|| "Enter minutes, up to 1440.".into())
        }
        _ => {
            let time = NaiveTime::parse_from_str(draft.time.trim(), "%H:%M")
                .map_err(|_| "Enter a time like 20:00.")?;
            let now = Local::now();
            let on = |date: chrono::NaiveDate| Local.from_local_datetime(&date.and_time(time));
            [Some(now.date_naive()), now.date_naive().succ_opt()]
                .into_iter()
                .flatten()
                .filter_map(|date| on(date).earliest())
                .find(|at| *at > now)
                .map(|at| CueWhen::At(at.to_rfc3339()))
                .ok_or_else(|| "Enter a time like 20:00.".into())
        }
    }
}

fn refusal(s: &App, message: &str) -> String {
    // "cues[0].when.at: why": the path is for programs.
    let why = message
        .split_once(": ")
        .filter(|(path, _)| !path.contains(' '))
        .map_or(message, |(_, why)| why);
    sentence(s, why)
}

fn add(s: &mut App) {
    let draft = &s.cues.draft;
    if draft.busy || draft.scene.is_empty() {
        return;
    }
    let when = match parse(draft) {
        Ok(when) => when,
        Err(why) => {
            s.cues.draft.error = why;
            return;
        }
    };
    let scene = draft.scene.clone();
    let id = match &when {
        CueWhen::CountdownEnds(id) => countdown_id(s, id),
        _ => new_id(s, &format!("app-{scene}")),
    };
    s.cues.draft.busy = true;
    s.cues.draft.error.clear();
    send(s, switch(id, when, &scene), |s, result| {
        s.cues.draft.busy = false;
        if s.dialog != "cues:add" {
            if let Err(error) = result {
                s.error(format!(
                    "Couldn’t add the cue: {}",
                    refusal(s, &error.message)
                ));
            }
            return;
        }
        match result {
            Ok(()) => s.close_dialog(),
            Err(error) => s.cues.draft.error = refusal(s, &error.message),
        }
    });
}

pub fn dialog(s: &App) -> Option<El> {
    let setup = s.session.setup.as_deref()?;
    let draft = &s.cues.draft;
    let counts = countdowns(setup);
    let mut kinds = vec![
        ("after".to_string(), "In some minutes".to_string()),
        ("at".into(), "At a time".into()),
    ];
    if !counts.is_empty() {
        kinds.insert(0, ("countdown".into(), "When a countdown ends".into()));
    }
    let mut body =
        col()
            .w_full()
            .gap(8.)
            .child(picker(s, "cues:when", "When", draft.when, kinds, |s, v| {
                s.cues.draft.when = match v {
                    "countdown" => "countdown",
                    "at" => "at",
                    _ => "after",
                };
                s.cues.draft.error.clear();
            }));
    match draft.when {
        "countdown" if counts.len() > 1 => {
            let current = &draft.countdown;
            body.push_child(picker(
                s,
                "cues:countdown",
                "Countdown",
                current,
                counts,
                |s, id| s.cues.draft.countdown = id.into(),
            ));
        }
        "after" => {
            body.push_child(form_row(
                "Minutes",
                kit::field("cues:minutes", &draft.minutes, "5", |s, text| {
                    s.cues.draft.minutes = text;
                    s.cues.draft.error.clear();
                })
                .label("Minutes")
                .select_all_on_focus(true)
                .on_submit(|s: &mut App, _| add(s)),
            ));
        }
        "at" => {
            body.push_child(form_row(
                "Time",
                kit::field("cues:time", &draft.time, "20:00", |s, text| {
                    s.cues.draft.time = text;
                    s.cues.draft.error.clear();
                })
                .label("Time")
                .select_all_on_focus(true)
                .on_submit(|s: &mut App, _| add(s)),
            ));
        }
        _ => {}
    }
    let scenes = setup
        .scenes
        .iter()
        .map(|scene| (scene.id.clone(), model::scene_name(scene).to_owned()))
        .collect();
    body.push_child(picker(
        s,
        "cues:scene",
        "Switch to",
        &draft.scene,
        scenes,
        |s, id| s.cues.draft.scene = id.into(),
    ));
    if !draft.error.is_empty() {
        body.push_child(
            kit::muted(&draft.error)
                .role("alert")
                .color(kit::danger_color())
                .wrap_anywhere(),
        );
    }
    let button = kit::primary("cues:add", "Add Cue", add);
    let footer = row()
        .gap(8.)
        .child(kit::quiet("cues:cancel", "Cancel", App::close_dialog))
        .child(if draft.busy {
            button.disabled(true).inert().opacity(0.4)
        } else {
            button
        });
    let body = body
        .max_h((s.height - 164.).max(96.))
        .scroll(Default::default());
    Some(kit::sheet("Add Cue", 420., body, footer))
}

// A countdown's own "When it ends, switch to".

fn of_countdown<'a>(s: &'a App, source: &str) -> Option<&'a WaitingCue> {
    s.cues.list.cues.iter().find(|cue| {
        cue.action.action == "scene.switch"
            && matches!(&cue.when, CueWhen::CountdownEnds(id) if id == source)
    })
}

/// The scene this countdown switches to, if a cue waits for it.
pub fn after_countdown(s: &App, source: &str) -> Value {
    of_countdown(s, source).map_or(Value::Null, |cue| cue.action.args["scene"].clone())
}

fn countdown_id(s: &App, source: &str) -> String {
    of_countdown(s, source).map_or_else(
        || new_id(s, &format!("app-{source}-ends")),
        |cue| cue.id.clone(),
    )
}

pub fn set_after_countdown(s: &mut App, source: &str, scene: &Value) {
    let method = match scene.as_str() {
        Some(scene) => switch(
            countdown_id(s, source),
            CueWhen::CountdownEnds(source.into()),
            scene,
        ),
        None => match of_countdown(s, source).map(|cue| cue.id.clone()) {
            Some(id) => return cancel(s, &id),
            None => return,
        },
    };
    send(s, method, |s, result| {
        if let Err(error) = result {
            s.error(format!(
                "Couldn’t set the cue: {}",
                refusal(s, &error.message)
            ));
        }
    });
}
