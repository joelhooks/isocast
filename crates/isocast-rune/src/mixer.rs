//! The mixer follows the main program and (in Studio Mode) the preview.
//! Edits always target source ids, even for sources in nested scenes.
mod advanced;
mod meters;
#[cfg(test)]
mod tests;

pub(crate) use meters::master;
pub use meters::poll;

use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use isocast_protocol::api::SourceRun;
use isocast_protocol::stream::StreamService;
use isocast_protocol::{Monitoring, SceneItem, Setup, Source};
use rune::{Cursor, El, Phase, Shape, TextStyle, col, el, row};
use serde_json::{Value, json};

use crate::controls::warning;
use crate::{App, kit, model};

#[derive(Default)]
pub struct State {
    hidden: HashSet<String>,
    solo: Option<Solo>,
    number: Option<advanced::Draft>,
    meters: meters::Bank,
}

fn source<'a>(s: &'a App, id: &str) -> Option<&'a Source> {
    s.session
        .setup
        .as_deref()?
        .source(id)
        .filter(|src| src.kind.has_audio())
}

/// Any canvas has a Twitch destination.
fn streams_to_twitch(setup: &Setup) -> bool {
    let extra = setup.extra_canvas_ids();
    let extra = extra
        .iter()
        .filter_map(|id| setup.extra_canvas(*id)?.stream.as_ref());
    setup.stream.iter().chain(extra).any(|stream| {
        let others = stream.destinations.iter().map(|to| to.service);
        std::iter::once(stream.service)
            .chain(others)
            .any(|service| service == StreamService::Twitch)
    })
}

fn edit_audio(s: &mut App, id: &str, fields: Value) {
    if source(s, id).is_some() {
        s.edit(json!({"sources": [{"id": id, "audio": fields}]}));
    }
}

// The daemon has mute, not solo. Change the mix in one undoable patch and
// keep the original mutes across switches from one solo to another.
struct Solo {
    id: String,
    before: HashMap<String, bool>,
}

fn solo(s: &App) -> Option<&Solo> {
    let solo = s.mixer.solo.as_ref()?;
    let setup = s.session.setup.as_deref()?;
    // Undo or an edit from another client can have replaced the mix.
    setup
        .sources
        .iter()
        .filter(|src| src.kind.has_audio())
        .all(|src| !solo.before.contains_key(&src.id) || src.audio.muted == (src.id != solo.id))
        .then_some(solo)
}

fn change_mix(s: &mut App, solo_id: Option<&str>, mute: Option<(&str, bool)>) {
    let Some(setup) = s.session.setup.as_deref() else {
        return;
    };
    let previous = solo(s);
    let mut next = solo_id.map(|id| Solo {
        id: id.into(),
        before: HashMap::new(),
    });
    let mut changes = Vec::new();
    for src in setup.sources.iter().filter(|src| src.kind.has_audio()) {
        let original = previous
            .and_then(|old| old.before.get(&src.id))
            .copied()
            .unwrap_or(src.audio.muted);
        let muted = if let Some(target) = &mut next {
            target.before.insert(src.id.clone(), original);
            src.id != target.id
        } else if let Some((_, on)) = mute.filter(|(id, _)| *id == src.id) {
            on
        } else {
            original
        };
        if muted != src.audio.muted {
            changes.push(json!({"id": src.id, "audio": {"muted": muted}}));
        }
    }
    s.mixer.solo = next;
    if !changes.is_empty() {
        s.edit(json!({"sources": changes}));
    }
}

fn toggle_mute(s: &mut App, id: &str) {
    if let Some(src) = source(s, id) {
        let muted = !src.audio.muted;
        change_mix(s, None, Some((id, muted)));
    }
}

pub(crate) fn unmute(s: &mut App, id: &str) {
    if source(s, id).is_some_and(|src| src.audio.muted) {
        toggle_mute(s, id);
    }
}

fn toggle_solo(s: &mut App, id: &str) {
    if source(s, id).is_some() {
        let on = solo(s).is_none_or(|old| old.id != id);
        change_mix(s, on.then_some(id), None);
    }
}

fn set_monitor(s: &mut App, id: &str, mode: Monitoring) {
    if source(s, id).is_some_and(|src| src.audio.monitor != mode) {
        edit_audio(s, id, json!({"monitor": mode}));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Param {
    Gain,
    Balance,
    Offset,
}

impl Param {
    fn field(self) -> &'static str {
        match self {
            Self::Gain => "gain_db",
            Self::Balance => "balance",
            Self::Offset => "offset_ms",
        }
    }

    fn read(self, src: &Source) -> f64 {
        match self {
            Self::Gain => src.audio.gain_db,
            Self::Balance => src.audio.balance,
            Self::Offset => f64::from(src.audio.offset_ms),
        }
    }

    fn limits(self) -> (f64, f64, f64) {
        match self {
            Self::Gain => (-60., 24., 0.1),
            Self::Balance => (-1., 1., 0.01),
            Self::Offset => (-2000., 2000., 1.),
        }
    }

    fn set(self, s: &mut App, id: &str, value: f64, live: bool) {
        let Some(src) = source(s, id) else { return };
        let (min, max, step) = self.limits();
        let scale = 1. / step;
        let value = (value.clamp(min, max) * scale).round() / scale;
        if !value.is_finite() || self.read(src) == value {
            return;
        }
        let field = self.field();
        let value = if self == Self::Offset {
            json!(value as i32)
        } else {
            json!(value)
        };
        let patch = json!({"sources": [{"id": id, "audio": { (field): value }}]});
        if live {
            s.edit_live(patch, format!("audio:{id}:{field}"));
        } else {
            s.edit(patch);
        }
    }

    fn display(self, value: f64) -> String {
        match self {
            Self::Gain => model::db_text(value),
            Self::Balance => balance_text(value),
            Self::Offset => format!("{value:.0} ms"),
        }
    }
}

/// "C", "L20", "R100".
pub(crate) fn balance_text(value: f64) -> String {
    if value.abs() < 0.005 {
        return "C".into();
    }
    format!(
        "{}{:.0}",
        if value < 0. { "L" } else { "R" },
        (value.abs() * 100.).round()
    )
}

// The strip is an attenuator. Positive trim is entered in Advanced Audio
// Properties and remains visible in the readout, even at the fader's stop.
fn slider(src: &Source, param: Param) -> El {
    let gain = param == Param::Gain;
    let (min, max, step) = if gain {
        (-60., 0., 0.1)
    } else {
        param.limits()
    };
    let raw = param.read(src);
    let value = raw.clamp(min, max);
    let fraction = ((value - min) / (max - min)) as f32;
    let label = if gain { "Volume" } else { "Balance" };
    let shown = param.display(raw);
    let radius = if gain { 6. } else { 5. };
    let fill = if !gain {
        kit::accent()
    } else if src.audio.muted {
        rune::Color::srgb(0x555555)
    } else {
        kit::onair()
    };
    let id = &src.id;
    el().key(format!("mixer:{}:{id}", param.field()))
        .role("slider")
        .label(format!("{label} of {}", model::source_name(src)))
        .range_value(value, min, max)
        .range_step(step)
        .a11y_value(&shown)
        .help(format!("{label}: {shown}. Double-click to reset."))
        .focusable(true)
        .tab_always(true)
        .focus_ring(1., 1., kit::accent())
        .cursor(Cursor::ResizeEw)
        .w_full()
        .h(22.)
        .instant_changes()
        .shape_with(move |[w, h], _| {
            let span = (w - 2. * radius).max(0.);
            let x = radius + span * fraction;
            let base = if gain { radius } else { w / 2. };
            let bar = if gain { 4. } else { 2. };
            let top = (h - bar) / 2.;
            Shape::with_capacity(3)
                .rounded_rect([radius, top, span, bar], bar / 2., kit::control())
                .rounded_rect([base.min(x), top, (base - x).abs(), bar], bar / 2., fill)
                .rounded_rect(
                    [x - radius, h / 2. - radius, 2. * radius, 2. * radius],
                    radius,
                    kit::ink(),
                )
        })
        .on_drag({
            let id = id.clone();
            move |s: &mut App, drag, tx| {
                let span = (drag.w - 2. * radius).max(1.);
                if drag.phase == Phase::Down {
                    let offset = drag.x - (radius + span * fraction);
                    drag.set_data_xy([
                        raw as f32,
                        if offset.abs() <= radius { offset } else { 0. },
                    ]);
                }
                let [start, offset] = drag.data_xy();
                let v = if drag.cancelled() {
                    f64::from(start)
                } else if drag.clicks == 2 {
                    0.
                } else {
                    let t = ((drag.x - radius - offset) / span).clamp(0., 1.);
                    min + f64::from(t) * (max - min)
                };
                tx.instant();
                param.set(s, &id, v, true);
            }
        })
        .on_step({
            let id = id.clone();
            move |s: &mut App, count, tx| {
                if let Some(src) = source(s, &id) {
                    let n = if tx.mods().shift { 10. } else { 1. };
                    let v = param.read(src).clamp(min, max) + f64::from(count) * step * n;
                    param.set(s, &id, v.clamp(min, max), true);
                }
            }
        })
        .on_step_limit({
            let id = id.clone();
            move |s: &mut App, end, _| param.set(s, &id, if end { max } else { min }, true)
        })
        .on_set_value({
            let id = id.clone();
            move |s: &mut App, value, _| param.set(s, &id, value.clamp(min, max), true)
        })
}

fn mini(src: &Source, letter: &str, action: &str, on: bool, toggle: fn(&mut App, &str)) -> El {
    let id = src.id.clone();
    let label = format!("{action} {}", model::source_name(src));
    el().key(format!("mixer:{letter}:{id}"))
        .role("button")
        .label(&label)
        .help(label)
        .checked(on)
        .focusable(true)
        .tab_always(true)
        .press_on_return()
        .focus_ring(1., 1., kit::accent())
        .size(20., 20.)
        .center()
        .radius(4.)
        .cursor(Cursor::Pointer)
        .fill(if on { kit::accent() } else { kit::control() })
        .hover_brightness(1.2)
        .press_brightness(0.88)
        .on_press(move |s: &mut App| toggle(s, &id))
        .child(
            kit::label(letter)
                .font(TextStyle::new(11., 600.))
                .color(if on { kit::inset() } else { kit::ink() }),
        )
}

fn strip(
    s: &App,
    src: &Source,
    mixed: bool,
    soloed: bool,
    narrow: bool,
    twitch: bool,
    meter: &Rc<meters::Meter>,
) -> El {
    let name = model::source_name(src);
    let id = &src.id;
    let a = src.audio;
    let covered = crate::cover::mutes(s, id);
    let alert = crate::alerts::mark(s, id);
    let silent = a.muted || covered;
    let mut title = col().grow(1.).min_w(0.).max_w(150.).justify_center().child(
        kit::label(name)
            .font(TextStyle::new(13., 500.).lh(18.))
            .truncate_fade()
            .help_when_truncated(name)
            .color(if silent { kit::dim() } else { kit::ink() }),
    );
    let run = s.session.running.get(id);
    let flag = match run.map(|r| r.state) {
        _ if covered => {
            let words = if narrow { "Covered" } else { "Muted by cover" };
            Some(
                kit::muted(words)
                    .color(kit::accent())
                    .help("Muted by the cover"),
            )
        }
        _ if alert.is_some() => {
            alert.map(|words| kit::muted(words[usize::from(narrow)]).color(warning()))
        }
        Some(SourceRun::Failed) if run.is_some_and(|r| !r.needs_pick) => Some(
            kit::label("Failed").color(kit::danger_color()).help(
                run.and_then(|r| r.error.as_deref())
                    .unwrap_or("This source couldn’t start."),
            ),
        ),
        Some(SourceRun::Opening) => Some(kit::muted("Starting…")),
        _ if a.monitor == Monitoring::MonitorOnly => Some(kit::muted("Monitor only")),
        _ if !mixed => Some(kit::muted("Not in mix").help("Not in the program mix")),
        _ if a.leave_out_of_vod && twitch => {
            Some(kit::muted("Not in VOD").help("Left out of the Twitch VOD"))
        }
        _ => None,
    };
    if let Some(flag) = flag {
        title.push_child(flag.font(TextStyle::new(10., 400.)).truncate_fade());
    }

    let mut buttons = row()
        .center_y()
        .gap(2.)
        .child(mini(
            src,
            "M",
            if a.muted { "Unmute" } else { "Mute" },
            a.muted,
            toggle_mute,
        ))
        .child(mini(
            src,
            "S",
            if soloed { "Stop soloing" } else { "Solo" },
            soloed,
            toggle_solo,
        ));
    if !narrow {
        let on = a.monitor != Monitoring::Off;
        let label = if on { "Stop monitoring" } else { "Monitor" };
        let mut monitor = kit::icon(
            format!("mixer:monitor:{id}"),
            "headphones",
            format!("{label} {name}"),
            {
                let id = id.clone();
                move |s| {
                    if let Some(src) = source(s, &id) {
                        let mode = if src.audio.monitor == Monitoring::Off {
                            Monitoring::MonitorAndOutput
                        } else {
                            Monitoring::Off
                        };
                        set_monitor(s, &id, mode);
                    }
                }
            },
        )
        .size(22., 22.)
        .checked(on);
        if on {
            monitor = monitor.fill(kit::selected()).border(1., kit::accent());
        }
        buttons.push_child(monitor);
    }

    let more = kit::icon(
        format!("mixer:more:{id}"),
        "more",
        format!("More for {name}"),
        {
            let id = id.clone();
            move |s| s.open_dialog("mixer:strip", &id)
        },
    )
    .size(24., 24.);
    let tail = if narrow {
        more
    } else {
        row()
            .w(64.)
            .h(24.)
            .justify_end()
            .center_y()
            .child(
                kit::mono(model::db_text(a.gain_db))
                    .group_opacity(1., 0.)
                    .color(if a.muted { kit::dim() } else { kit::ink() }),
            )
            .child(more.absolute(40., 0.).group_opacity(0., 1.))
    };
    row()
        .key(format!("mixer:strip:{id}"))
        .role("group")
        .label(name)
        .hover_group()
        .w_full()
        .min_w(0.)
        .h(44.)
        .shrink_by(0.)
        .px(if narrow { 8. } else { 14. })
        .gap(6.)
        .center_y()
        .fill(kit::hover())
        .on_secondary_press({
            let id = id.clone();
            move |s: &mut App, _, _| s.open_dialog("mixer:strip", &id)
        })
        .child(title)
        .child(buttons)
        .child(
            col()
                .grow(1.2)
                .min_w(if narrow { 72. } else { 90. })
                .child(slider(src, Param::Gain))
                .child(meter.bar(format!("{name} level"), silent, 3.)),
        )
        .child(tail)
}

// Hidden video items are still mixer controls. Include groups, nested
// scenes and both sides of Studio Mode, once each in setup order.
fn collect<'a>(setup: &'a Setup, items: &'a [SceneItem], shown: &mut HashSet<&'a str>, depth: u32) {
    for item in items {
        if let Some(id) = item.source.as_deref() {
            shown.insert(id);
        }
        if depth < 8
            && let Some(id) = item.scene.as_deref()
            && let Some(scene) = model::find_scene(setup, id)
        {
            collect(setup, &scene.items, shown, depth + 1);
        }
        collect(setup, &item.children, shown, depth);
    }
}

pub fn dock(s: &App) -> El {
    let narrow = rune::memo::layout_with("mixer:list", |rect| rect[2] < 310.).unwrap_or(true);
    let mut list = col()
        .key("mixer:list")
        .role("list")
        .label("Audio Mixer")
        .w_full()
        .min_w(0.)
        .grow(1.)
        .min_h(0.)
        .py(6.)
        .gap(1.)
        .scroll(Default::default())
        .on_secondary_press(|s: &mut App, _, _| s.open_dialog("mixer", ""));
    let mut visible = 0;
    let mut available = 0;
    let mut has_audio = false;
    let solo = solo(s);
    if let Some(setup) = s.session.setup.as_deref() {
        // While the engine warns that music is going in, don't say it isn't.
        let twitch = streams_to_twitch(setup)
            && crate::controls::live_on_twitch(s).all(|x| x.vod_warning.is_none());
        let mut shown = HashSet::new();
        let preview = s.session.preview.as_deref().filter(|_| s.session.studio);
        for scene in [s.session.scene.as_deref(), preview].into_iter().flatten() {
            if let Some(scene) = model::find_scene(setup, scene) {
                collect(setup, &scene.items, &mut shown, 0);
            }
        }
        for src in setup.sources.iter().filter(|src| src.kind.has_audio()) {
            has_audio = true;
            let id = &src.id;
            if src.kind.has_video() && !shown.contains(id.as_str()) {
                continue;
            }
            available += 1;
            if s.mixer.hidden.contains(id) {
                continue;
            }
            visible += 1;
            let mixed = setup.recording.program.audio.contains(id);
            let soloed = solo.is_some_and(|x| x.id == *id);
            let run = s.session.running.get(id);
            let a = src.audio;
            let version = (
                model::source_name(src),
                a.muted,
                a.gain_db.to_bits(),
                a.monitor as u8,
                mixed,
                soloed,
                narrow,
                (twitch, a.leave_out_of_vod),
                (crate::cover::mutes(s, id), crate::alerts::mark(s, id)),
                run.map(|r| (r.state as u8, r.needs_pick, r.error.as_deref())),
            );
            let meter = s.mixer.meters.for_source(s, src);
            list.push_child(rune::memo(format!("mixer:row:{id}"), version, || {
                strip(s, src, mixed, soloed, narrow, twitch, &meter)
            }));
        }
    }
    if visible == 0 {
        let label = if available > 0 {
            "Every audio source is hidden"
        } else {
            "No audio sources"
        };
        list = list.center().child(kit::muted(label));
    }
    let advanced = kit::icon(
        "mixer:advanced",
        "sliders",
        "Advanced Audio Properties",
        |s| s.open_dialog("mixer", ""),
    );
    let mut tools = row().center_y().gap(3.).child(if has_audio {
        advanced
    } else {
        advanced.disabled(true).inert().opacity(0.4)
    });
    if !s.mixer.hidden.is_empty() {
        tools.push_child(
            kit::icon("mixer:unhide", "eye", "Unhide all audio sources", |s| {
                s.mixer.hidden.clear()
            })
            .size(24., 24.),
        );
    }
    if let Some(active) = solo {
        let name = source(s, &active.id).map_or(active.id.as_str(), model::source_name);
        tools.push_child(
            kit::quiet("mixer:clear-solo", "End Solo", |s| {
                change_mix(s, None, None)
            })
            .help(format!("Restore the mix before soloing {name}")),
        );
    }
    let footer = row()
        .w_full()
        .center_y()
        .gap(6.)
        .child(tools)
        .child(el().grow(1.))
        .child(master(s, "mixer:master").grow(1.).max_w(120.).min_w(32.));
    kit::dock("Audio Mixer", list, footer)
}

pub fn dialog(s: &App) -> Option<El> {
    match s.dialog.as_str() {
        "mixer" | "mixer:advanced" => Some(advanced::sheet(s)),
        "mixer:strip" => Some(advanced::actions(s)),
        _ => None,
    }
}
