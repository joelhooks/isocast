//! Cover: one press hides everything viewers see and mutes the microphones,
//! one press puts it back. The engine does both and says so; this window
//! asks on a connection of its own, so nothing slow is ever in the way.
#[cfg(test)]
mod tests;

use std::time::Instant;

use chrono::{DateTime, Local};
use isocast_protocol::api::{EngineState, Method};
use isocast_protocol::cover::{CoverParams, CoverStatus, Covered};
use isocast_protocol::virtual_camera::VirtualCameraState;
use rune::{El, Provided, TextStyle, col, row};

use crate::{App, clock, hotkeys, kit, model};

/// A press this soon after covering is the end of a double-click, or meant
/// to cover: it never uncovers.
const SETTLE: f64 = 1.;

/// What the button offers now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Face {
    Cover,
    Covering,
    Uncover,
    Uncovering,
}

pub struct State {
    now: Option<CoverStatus>,
    /// When `now` was heard. A status asked for before that is older.
    heard: Option<Instant>,
    asking: Option<bool>,
    request: u64,
    covered_at: f64,
    /// The button in a sheet's header, where nothing behind can be pressed.
    in_sheets: Provided<Option<Face>>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            now: None,
            heard: None,
            asking: None,
            request: 0,
            covered_at: f64::NEG_INFINITY,
            in_sheets: Provided::new(None),
        }
    }
}

impl State {
    pub fn in_sheets(&self) -> &Provided<Option<Face>> {
        &self.in_sheets
    }
}

/// The cover, while viewers see it.
pub fn on(s: &App) -> Option<&CoverStatus> {
    s.cover.now.as_ref().filter(|cover| cover.on)
}

/// Whether the cover, not its own switch, mutes source `id`.
pub fn mutes(s: &App, id: &str) -> bool {
    on(s).is_some_and(|cover| cover.muted.iter().any(|mic| mic == id))
}

fn face(s: &App) -> Option<Face> {
    let cover = s.cover.now.as_ref()?;
    Some(match s.cover.asking {
        Some(true) => Face::Covering,
        Some(false) => Face::Uncovering,
        None if cover.on => Face::Uncover,
        None => Face::Cover,
    })
}

/// Something is going out, or being kept, that people will see.
fn going_out(s: &App) -> bool {
    crate::controls::stream_on(s)
        || s.session
            .status
            .as_ref()
            .is_some_and(|x| x.state != EngineState::Idle)
        || s.session
            .vcam
            .as_ref()
            .is_some_and(|x| x.state == VirtualCameraState::Running)
}

fn install(s: &mut App, next: Option<CoverStatus>) {
    // The watch, status and urgent command use different connections.
    if let (Some(now), Some(next)) = (&s.cover.now, &next)
        && next.revision < now.revision
    {
        return;
    }
    let on = |cover: &Option<CoverStatus>| cover.as_ref().is_some_and(|c| c.on);
    if on(&next) && !on(&s.cover.now) {
        s.cover.covered_at = s.now;
    }
    s.cover.now = next;
}

/// `status.cover`, as asked for at `asked`.
pub fn read(s: &mut App, status: Option<CoverStatus>, asked: Instant) {
    if s.cover.asking.is_none() && s.cover.heard.is_none_or(|at| at < asked) {
        install(s, status);
    }
}

/// A `cover_changed` event, or the answer to this window's own press.
pub fn changed(s: &mut App, status: CoverStatus) {
    install(s, Some(status));
    s.cover.heard = Some(clock::now());
}

pub fn disconnected(s: &mut App) {
    s.cover = State {
        request: s.cover.request.wrapping_add(1),
        ..State::default()
    };
}

pub fn poll(s: &mut App) {
    let wanted = face(s).filter(|face| *face != Face::Cover || going_out(s));
    // Kept while it is the same: a new one redraws every row of a sheet.
    if **s.cover.in_sheets() != wanted {
        s.cover.in_sheets = Provided::new(wanted);
    }
}

pub fn press(s: &mut App) {
    match face(s) {
        Some(Face::Cover | Face::Uncovering) => ask(s, true),
        Some(Face::Uncover) if s.now >= s.cover.covered_at + SETTLE => ask(s, false),
        _ => {}
    }
}

fn ask(s: &mut App, on: bool) {
    s.cover.request += 1;
    let request = s.cover.request;
    s.cover.asking = Some(on);
    let method = Method::Cover(CoverParams { on, reason: None });
    s.call_now(method, move |s, reply| {
        if s.cover.request == request {
            s.cover.asking = None;
        }
        let result = reply.map_err(|e| e.message).and_then(|value| {
            serde_json::from_value::<Covered>(value).map_err(|e| format!("Unexpected reply: {e}"))
        });
        match result {
            // Its warnings also come as events.
            Ok(done) if s.cover.request == request => changed(s, done.cover),
            Ok(_) => {}
            Err(why) if on => s.error(format!("Couldn’t cover. Viewers may still see it. {why}")),
            Err(why) => s.error(format!("Couldn’t uncover: {why}")),
        }
        s.refresh_status();
    });
}

fn scene<'a>(s: &'a App, id: &'a str) -> &'a str {
    s.session
        .setup
        .as_deref()
        .and_then(|setup| model::find_scene(setup, id))
        .map_or(id, model::scene_name)
}

/// "Mic, Guest and Deck".
fn listed(names: &[&str]) -> String {
    match names {
        [] => String::new(),
        [one] => (*one).into(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

fn viewers(s: &App, cover: &CoverStatus) -> String {
    cover.scene.as_deref().map_or_else(
        || "Viewers see black".into(),
        |id| format!("Viewers see “{}”", scene(s, id)),
    )
}

fn since(cover: &CoverStatus) -> Option<String> {
    let at = DateTime::parse_from_rfc3339(cover.since.as_deref()?).ok()?;
    Some(at.with_timezone(&Local).format("%H:%M").to_string())
}

fn microphones(s: &App, cover: &CoverStatus) -> Option<String> {
    let setup = s.session.setup.as_deref()?;
    let name = |id: &str| {
        setup
            .source(id)
            .map_or_else(|| id.to_owned(), |src| model::source_name(src).to_owned())
    };
    if !cover.muted.is_empty() {
        let names: Vec<_> = cover.muted.iter().map(|id| name(id)).collect();
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        return Some(format!("{} muted", listed(&names)));
    }
    let heard: Vec<_> = setup
        .microphones()
        .filter(|id| {
            setup.recording.program.audio.iter().any(|x| x == id)
                && setup.source(id).is_some_and(|src| !src.audio.muted)
        })
        .map(name)
        .collect();
    let names: Vec<_> = heard.iter().map(String::as_str).collect();
    (!heard.is_empty()).then(|| format!("{} still on", listed(&names)))
}

/// The status bar's line.
pub fn line(s: &App) -> Option<String> {
    let cover = on(s)?;
    let mut line = viewers(s, cover);
    if let Some(at) = since(cover) {
        line.push_str(&format!(" since {at}"));
    }
    if let Some(mics) = microphones(s, cover) {
        line.push_str(&format!(" · {mics}"));
    }
    Some(line)
}

/// Across the top of the program monitor: its picture is the cover, not
/// `hidden`, the scene that comes back.
pub fn banner(s: &App, hidden: &str) -> Option<El> {
    let cover = on(s)?;
    let mut what = viewers(s, cover);
    if !hidden.is_empty() {
        what.push_str(&format!(", not “{hidden}”"));
    }
    let mut facts = Vec::new();
    facts.extend(since(cover).map(|at| format!("Since {at}")));
    facts.extend(cover.by.as_ref().map(|by| format!("By {by}")));
    facts.extend(microphones(s, cover));
    let ink = kit::on_solid();
    let mut text = col()
        .grow(1.)
        .min_w(0.)
        .child(
            kit::label(what)
                .font(TextStyle::new(13., 600.).lh(18.))
                .color(ink)
                .wrap_anywhere(),
        )
        .child(kit::muted(facts.join(" · ")).color(ink).wrap_anywhere());
    for more in [&cover.reason, &cover.note].into_iter().flatten() {
        text.push_child(kit::muted(kit::sentence(more)).color(ink).wrap_anywhere());
    }
    let mut band = row()
        .key("cover:banner")
        .role("status")
        .w_full()
        .px(12.)
        .py(7.)
        .gap(12.)
        .center_y()
        .fill(kit::solid_fill())
        .child(text);
    // The button is in the Controls dock. Never leave it out of reach.
    if !s.layout.visible[4] {
        band.push_child(
            kit::button("cover:uncover", "Uncover", press)
                .shrink_by(0.)
                .fill(kit::stage()),
        );
    }
    Some(band)
}

fn help(s: &App) -> String {
    let setup = s.session.setup.as_deref();
    let words = if setup.is_none_or(|x| x.cover.mute) {
        "Hide everything and mute the mics"
    } else {
        "Hide everything. The mics stay on"
    };
    let keys = setup.and_then(|setup| {
        hotkeys::chord(setup, "cover.toggle").or_else(|| hotkeys::chord(setup, "cover.on"))
    });
    keys.map_or_else(|| words.into(), |keys| format!("{words} ({keys})"))
}

fn solid(key: &str, face: Face) -> El {
    let (icon, label) = match face {
        Face::Cover | Face::Covering => ("eye-off", "Covering…"),
        Face::Uncover => ("eye", "Uncover"),
        Face::Uncovering => ("eye", "Uncovering…"),
    };
    kit::solid(key, icon, label, press)
}

/// The Controls dock's heading, which holds the button: always in sight at
/// any size, and all of it while covered.
pub fn heading(s: &App) -> El {
    let Some(face) = face(s) else {
        return kit::dock_heading("Controls");
    };
    if face != Face::Cover {
        return solid("cover", face).h(32.).radius(0.);
    }
    kit::dock_heading("Controls").pr(6.).gap(8.).child(
        kit::labelled("cover", "eye-off", "Cover", press)
            .grow(1.)
            .max_w(132.)
            .h(24.)
            .help(help(s)),
    )
}

/// For the transport toolbar while the Controls dock is hidden. Only the
/// icon fits a narrow one.
pub fn tool(s: &App) -> Option<El> {
    let face = face(s).filter(|_| !s.layout.visible[4])?;
    let wide = s.width >= 1090.;
    let button = match (face, wide) {
        (Face::Cover, true) => kit::labelled("cover:tool", "eye-off", "Cover", press),
        (_, true) => return Some(solid("cover:tool", face).h(30.).px(10.).shrink_by(0.)),
        (Face::Cover, false) => {
            kit::icon("cover:tool", "eye-off", "Cover", press).fill(kit::control())
        }
        (_, false) => kit::solid_icon("cover:tool", "eye", "Uncover", press),
    };
    let button = button.h(30.).shrink_by(0.);
    let button = if wide { button } else { button.w(30.) };
    Some(if face == Face::Cover {
        button.help(help(s))
    } else {
        button
    })
}

/// For a sheet's header.
pub fn in_sheet() -> Option<El> {
    let face = (*rune::provided::<Option<Face>>()?)?;
    let button = if face == Face::Cover {
        kit::labelled("cover:sheet", "eye-off", "Cover", press)
    } else {
        solid("cover:sheet", face).px(10.)
    };
    Some(button.h(26.).shrink_by(0.))
}

/// The scenes with a screen in them, which would show what is being hidden.
pub fn exposes(setup: &isocast_protocol::Setup, scene: &isocast_protocol::Scene) -> bool {
    setup
        .cover_sources(scene)
        .iter()
        .any(|id| setup.source(id).is_some_and(|src| src.kind.is_screen()))
}
