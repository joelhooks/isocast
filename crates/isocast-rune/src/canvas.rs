//! The Console stage. One layout drives both the visible pictures and the
//! subscription sizes; all editor geometry lives in canvas pixels.
mod editor;
mod geometry;
mod menus;
mod transforms;

use std::cell::Cell;

use crate::{App, cover, kit, model};
use geometry::Point;
use isocast_protocol::{
    CanvasId, Scene, Setup,
    stream::{StreamState, StreamStatus},
};
use rune::{ChromeInsets, Color, Cx, El, col, el, row};

pub use editor::{key, nudge};
pub use transforms::transform;

const HEAD: f32 = 28.;
const GAP: f32 = 8.;
const COLUMN: f32 = 160.;

#[derive(Default)]
pub struct State {
    viewport: Viewport,
    chrome: Cell<ChromeInsets>,
    actual: bool,
    pan: [Point; 2],
    locked: bool,
    hide_extra: bool,
    wide_extra: bool,
    menu: Option<menus::Menu>,
    editor: editor::State,
}

#[derive(Clone, Copy, Default)]
struct Viewport {
    w: f32,
    h: f32,
    scale: f32,
}

#[derive(Clone, Copy, PartialEq)]
enum Role {
    Editor,
    Program,
    Extra,
}

impl Role {
    fn key(self) -> &'static str {
        match self {
            Self::Editor => "canvas:editor",
            Self::Program => "canvas:program",
            Self::Extra => "canvas:extra",
        }
    }
}

/// The part of the stage reserved for one monitor, and the picture relative
/// to that slot. At 100%, `offset` can be negative on a panned axis.
#[derive(Clone, Copy)]
struct Slot {
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    offset: Point,
    picture: Point,
    zoom: f32,
    overflow: Point,
}

impl Slot {
    fn new(bounds: [f32; 4], source: Point, actual: bool, scale: f32, pan: Point) -> Self {
        let [x, y, w, h] = bounds;
        let zoom = if actual {
            1. / scale
        } else {
            (w / source[0]).min(h / source[1])
        };
        let picture = source.map(|n| n * zoom);
        let room = [w, h];
        let overflow = if actual {
            std::array::from_fn(|i| (picture[i] - room[i]).max(0.))
        } else {
            [0.; 2]
        };
        let offset = std::array::from_fn(|i| {
            if overflow[i] > 0. {
                -pan[i].min(overflow[i])
            } else {
                (room[i] - picture[i]) / 2.
            }
        });
        Self {
            x,
            y,
            w,
            h,
            offset,
            picture,
            zoom,
            overflow,
        }
    }

    fn pan(self, s: &mut App, role: Role, delta: Point) -> bool {
        if self.overflow == [0., 0.] || role == Role::Extra {
            return false;
        }
        let pan = &mut s.canvas.pan[usize::from(role == Role::Program)];
        for i in 0..2 {
            pan[i] = (pan[i].min(self.overflow[i]) - delta[i]).clamp(0., self.overflow[i]);
        }
        true
    }
}

struct Monitor<'a> {
    role: Role,
    canvas: CanvasId,
    setup: &'a Setup,
    scene: Option<&'a Scene>,
    target: String,
    slot: Slot,
}

impl Monitor<'_> {
    fn name(&self) -> &str {
        self.scene.map_or("", model::scene_name)
    }
}

fn dimensions(setup: &Setup) -> Point {
    [
        setup.canvas.width.max(1) as f32,
        setup.canvas.height.max(1) as f32,
    ]
}

/// In Studio the two fitted pictures meet the central transition column.
/// At actual size each side instead has a clipped, independently pannable
/// viewport, so the enlarged pictures can never cover each other.
fn monitors(s: &App, viewport: Viewport) -> Vec<Monitor<'_>> {
    let mut monitors = Vec::with_capacity(3);
    let Viewport { w, h, scale } = viewport;
    let session = &s.session;
    let Some(setup) = session.edited_setup() else {
        return monitors;
    };
    if w <= 2. * GAP || h <= HEAD + GAP || scale <= 0. {
        return monitors;
    }
    let chrome = s.canvas.chrome.get();
    let mut main = w;
    let mut extra = None;
    if !s.canvas.hide_extra
        && !session.editing_extra()
        && let (Some(canvas), Some(side)) = (session.extra_canvas(), session.extra.as_deref())
    {
        let source = dimensions(side);
        let aspect = source[0] / source[1];
        let (width, height) = if s.canvas.wide_extra {
            (0.3, 1.)
        } else {
            (0.2, 0.6)
        };
        let top = if chrome.trailing > 0. { HEAD } else { 0. };
        let avail = (h - GAP - HEAD - top).max(0.);
        let sw = (w * width).min(avail * height * aspect);
        let sh = sw / aspect;
        main -= sw + GAP;
        let bounds = [main, HEAD + top + (avail - sh) / 2., sw, sh];
        extra = Some(Monitor {
            role: Role::Extra,
            canvas,
            setup: side,
            scene: session
                .scene_on(canvas)
                .and_then(|id| model::find_scene(side, id)),
            target: canvas.program_target(),
            slot: Slot::new(bounds, source, false, scale, [0.; 2]),
        });
    }
    let canvas = session.edit_canvas();
    let source = dimensions(setup);
    let program = session.on_air().and_then(|id| model::find_scene(setup, id));
    let actual = s.canvas.actual;
    if session.studio {
        let top = if chrome.leading > 0. || chrome.trailing > 0. {
            HEAD
        } else {
            GAP
        };
        let room = ((main - 4. * GAP - COLUMN) / 2.).max(0.);
        let height = (h - HEAD - top - GAP).max(0.);
        let fit = (room / source[0]).min(height / source[1]);
        let [pw, ph] = if actual {
            [
                (source[0] / scale).min(room),
                (source[1] / scale).min(height),
            ]
        } else {
            source.map(|n| n * fit)
        };
        let y = (HEAD + (h - HEAD - ph) / 2.).max(HEAD + top);
        let left = GAP + room - pw;
        let right = main - GAP - room;
        monitors.push(Monitor {
            role: Role::Editor,
            canvas,
            setup,
            scene: session.staged().and_then(|id| model::find_scene(setup, id)),
            target: canvas.preview_target(),
            slot: Slot::new([left, y, pw, ph], source, actual, scale, s.canvas.pan[0]),
        });
        monitors.push(Monitor {
            role: Role::Program,
            canvas,
            setup,
            scene: program,
            target: canvas.program_target(),
            slot: Slot::new([right, y, pw, ph], source, actual, scale, s.canvas.pan[1]),
        });
    } else {
        let pad = GAP + 1.;
        let bounds = [
            pad,
            HEAD + 1.,
            (main - 2. * pad).max(0.),
            (h - HEAD - pad - 1.).max(0.),
        ];
        monitors.push(Monitor {
            role: Role::Editor,
            canvas,
            setup,
            scene: program,
            target: canvas.program_target(),
            slot: Slot::new(bounds, source, actual, scale, s.canvas.pan[0]),
        });
    }
    monitors.extend(extra);
    monitors
}

pub fn targets(s: &App) -> Vec<(String, u32, u32, u32)> {
    // Headless snapshots wait for the first picture before the first layout.
    // Bootstrap only that first request; visible windows use measured pixels.
    let mut viewport = s.canvas.viewport;
    if s.headless && viewport.scale == 0. {
        viewport = Viewport {
            w: s.width,
            h: s.height,
            scale: 1.,
        };
    }
    monitors(s, viewport)
        .into_iter()
        .filter_map(|m| {
            m.scene?;
            let [w, h] = m.slot.picture.map(|p| (p * viewport.scale).round() as u32);
            (w > 0 && h > 0).then_some((m.target, w, h, m.setup.canvas.fps.clamp(1, 60)))
        })
        .collect()
}

fn stream(s: &App, canvas: CanvasId) -> Option<&StreamStatus> {
    let session = &s.session;
    if canvas.is_main() {
        return session.stream.as_ref();
    }
    let list = if canvas.is_vertical() {
        &session.vertical_streams
    } else {
        &session.canvases.iter().find(|c| c.id == canvas)?.streams
    };
    list.iter().find(|x| x.is_active()).or_else(|| list.first())
}

fn live(s: &App, canvas: CanvasId) -> bool {
    stream(s, canvas)
        .is_some_and(|x| matches!(x.state, StreamState::Live | StreamState::Reconnecting))
}

fn message(s: &App, m: &Monitor<'_>) -> Option<String> {
    let status = s.session.status.as_ref();
    if !m.canvas.is_main()
        && let Some(why) = status
            .and_then(|x| x.engine.as_ref())
            .and_then(|e| e.canvases.iter().find(|c| c.id == m.canvas))
            .and_then(|c| c.stopped.as_deref())
    {
        let name = s.session.canvas_label(m.canvas);
        return Some(format!(
            "{name} stopped. {}",
            model::canvas_recovery(why, &name)
        ));
    }
    if m.scene.is_none() {
        return Some(
            if m.setup.scenes.is_empty() {
                "Add a scene with + under Scenes."
            } else if m.role == Role::Editor && s.session.studio {
                "Click a scene to put it in preview."
            } else {
                "Nothing on air."
            }
            .into(),
        );
    }
    if let Some(why) = status
        .and_then(|x| x.governor.as_ref())
        .and_then(|g| g.previews_paused_why())
    {
        return Some(if why.starts_with("to protect ") {
            format!(
                "Automatic quality paused previews {why} on this {}’s software graphics.",
                crate::engine::words().machine
            )
        } else {
            "Automatic quality paused previews until the program keeps up; they come back on their own.".into()
        });
    }
    None
}

fn monitor(s: &App, m: &Monitor<'_>) -> El {
    let slot = m.slot;
    let [x, y] = slot.offset;
    let [w, h] = slot.picture;
    let role = m.role;
    let editor = role == Role::Editor;
    let program = !editor || !s.session.studio;
    let covered = program && cover::on(s).is_some();
    let on_air = program && live(s, m.canvas);
    let (stroke, color) = if covered {
        (2., kit::solid_fill())
    } else if on_air {
        (2., kit::danger_color())
    } else {
        (1., kit::line())
    };
    let label = match role {
        Role::Editor if s.session.studio => "Preview".to_string(),
        Role::Extra => s.session.canvas_label(m.canvas),
        _ => "Program".to_string(),
    };
    let mut viewport = el()
        .key(role.key())
        .absolute(slot.x, slot.y)
        .size(slot.w, slot.h)
        .role("group")
        .label(format!("{label}: {}", m.name()))
        .on_wheel(move |s: &mut App, ev, tx| {
            let panned = slot.pan(s, role, [ev.dx, ev.dy]);
            if panned {
                tx.instant();
            }
            panned
        })
        .on_secondary_press_local(move |s: &mut App, p, _| {
            let at = [p.x + slot.x, p.y + slot.y];
            s.canvas.menu = Some(if role == Role::Extra {
                menus::Menu::extra(at)
            } else {
                menus::Menu::view(at)
            });
        });
    let mut note = message(s, m);
    let blank = note.is_some();
    let empty = editor && !covered && m.scene.is_some_and(|scene| scene.items.is_empty());
    let mut picture = el().absolute(x, y).size(w, h).fill(Color::BLACK);
    if !blank && !empty {
        picture = picture.child(s.feeds.picture(&m.target));
        if let Some(error) = s.feeds.error(&m.target) {
            note = Some(error.to_string());
        } else if !s.feeds.has_picture(&m.target) {
            note = Some("Waiting for picture…".into());
        }
    }
    // Keep a full-size ring inside the visible bounds when zoomed in.
    let rw = w.min(slot.w);
    let rh = h.min(slot.h);
    let left = x.max(0.);
    let top = y.max(0.);
    viewport.push_child(
        el().absolute(left - stroke, top - stroke)
            .size(rw + 2. * stroke, rh + 2. * stroke)
            .fill(color),
    );
    viewport.push_child(
        el().absolute(0., 0.)
            .w_full()
            .h_full()
            .clip_soft(0.)
            .child(picture),
    );
    // Its handles would be over a picture they don't belong to.
    if editor && !blank && !empty && !covered {
        viewport.push_child(editor::overlay(s, m));
    }
    if note.is_some() || empty {
        let mut caption = col()
            .absolute(left, top)
            .size(rw, rh)
            .padding(8.)
            .gap(10.)
            .clip_soft(0.)
            .center();
        if let Some(text) = note {
            caption = caption
                .child(
                    kit::muted(text)
                        .wrap()
                        .max_w((rw - 16.).max(0.))
                        .align(rune::Align::Center),
                )
                .inert();
        } else {
            if rh >= 130. {
                caption.push_child(menus::empty_icon());
            }
            if rh >= 72. {
                caption.push_child(kit::muted("Nothing in this scene yet"));
            }
            caption.push_child(kit::button(
                "canvas:add",
                "Add a source",
                crate::sources::add,
            ));
        }
        viewport.push_child(caption);
    }
    if covered && role != Role::Extra {
        viewport.push_child(
            row()
                .absolute(left, top)
                .w(rw)
                .children(cover::banner(s, m.name())),
        );
    }
    viewport
}

pub fn view(s: &App, cx: &mut Cx<App>) -> El {
    let chrome = cx.chrome_insets();
    s.canvas.chrome.set(chrome);
    let mut viewport = s.canvas.viewport;
    viewport.scale = cx.env().scale;
    // A row that appears under the stage takes its room at once; the
    // measured height follows a frame later.
    viewport.h = viewport
        .h
        .min((cx.window_size().1 - crate::desktop::below_stage(s)).max(0.));
    let mut stage = el()
        .key("canvas:stage")
        .w_full()
        .grow(1.)
        .min_h(0.)
        .min_w(0.)
        .fill(kit::stage())
        .clip_soft(0.)
        .role("group")
        .label("Viewer")
        .on_layout_tx(|s: &mut App, [_, _, w, h], tx| {
            s.canvas.viewport = Viewport {
                w,
                h,
                scale: tx.scale(),
            };
            tx.instant();
        })
        .on_secondary_press_local(|s: &mut App, p, _| {
            if s.session.setup.is_some() {
                s.canvas.menu = Some(menus::Menu::view([p.x, p.y]));
            }
        });
    let frames = monitors(s, viewport);
    if s.session.setup.is_none() {
        let w = (viewport.w - 2. * GAP)
            .max(0.)
            .min((viewport.h - HEAD - GAP).max(0.) * 16. / 9.);
        let h = w * 9. / 16.;
        return stage
            .child(menus::bar(
                viewport.w,
                chrome.leading,
                chrome.trailing,
                kit::muted("No format").shrink().min_w(0.).truncate(),
                kit::muted("No scene"),
                kit::muted("Fit"),
            ))
            .child(
                el().absolute(
                    (viewport.w - w) / 2.,
                    HEAD + (viewport.h - HEAD - GAP - h) / 2.,
                )
                .size(w, h)
                .fill(Color::BLACK),
            );
    }
    for m in &frames {
        if m.slot.w <= 0. || m.slot.h <= 0. {
            continue;
        }
        stage.push_child(monitor(s, m));
        stage.push_child(menus::header(s, m, viewport.scale, viewport.w, chrome));
        if m.role == Role::Editor && s.session.studio {
            stage.push_child(menus::studio(s, m, viewport.h));
        }
    }
    if let Some(menu) = &s.canvas.menu
        && s.dialog.is_empty()
    {
        stage.push_child(menus::popup(s, menu, viewport));
    }
    stage
}
