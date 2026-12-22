//! Viewer lines, Studio takes, and focusable menus inside the stage. These
//! menus use Rune on all three platforms, including Linux.
use super::{COLUMN, GAP, HEAD, Monitor, Point, Role, Viewport, live, stream};
use crate::{App, kit, model};
use isocast_protocol::{
    CanvasId, Transition, TransitionKind,
    api::{EngineState, Method, StreamStartParams},
};
use rune::{
    Align, ChromeInsets, Color, Cursor, El, Family, HasPopup, LineCap, Shape, TextStyle, col, el,
    row,
};
use serde_json::json;

const MENU_WIDTH: f32 = 246.;
const ROW: f32 = 27.;
const EDGE: f32 = 14.;
const SMALL: TextStyle = TextStyle::new(11., 400.).lh(14.);
const NAME: TextStyle = TextStyle::new(12., 500.).lh(16.);
const TAG: TextStyle = TextStyle::new(10., 600.)
    .family(Family::Named("Hubot Sans"))
    .tracking(1.2);

#[derive(Clone, Copy, PartialEq)]
enum Page {
    Scale,
    View,
    Extra,
    Item,
}

#[derive(Clone, Copy)]
pub(super) struct Menu {
    at: Point,
    page: Page,
}

impl Menu {
    pub fn view(at: Point) -> Self {
        Self {
            at,
            page: Page::View,
        }
    }
    pub fn extra(at: Point) -> Self {
        Self {
            at,
            page: Page::Extra,
        }
    }
    pub fn item(at: Point) -> Self {
        Self {
            at,
            page: Page::Item,
        }
    }
}

fn hint(text: impl Into<String>) -> El {
    kit::muted(text).font(SMALL).color(Color::srgb(0x8f8f8f))
}

fn trigger(
    s: &App,
    page: Page,
    key: &'static str,
    label: String,
    face: El,
    right: f32,
    y: f32,
) -> El {
    let open = s.canvas.menu.is_some_and(|m| m.page == page);
    let shape = Shape::new().stroke([[1., 3.], [5., 7.], [9., 3.]], 1.4, kit::dim());
    row()
        .key(key)
        .h(22.)
        .px(4.)
        .gap(4.)
        .items_center()
        .radius(4.)
        .role("button")
        .label(&label)
        .help(label)
        .has_popup(HasPopup::Menu)
        .expanded(open)
        .cursor(Cursor::Pointer)
        .focusable(true)
        .tab_always(true)
        .press_on_return()
        .focus_ring(1., 0., kit::accent())
        .hover_fill(kit::hover())
        .fill(if open {
            kit::control()
        } else {
            Color::TRANSPARENT
        })
        .child(face)
        .child(el().size(10., 10.).shape(shape))
        .on_press(move |s: &mut App| {
            s.canvas.menu = Some(Menu {
                at: [right - MENU_WIDTH, y],
                page,
            });
        })
}

fn scale(s: &App, zoom: f32, right: f32, y: f32) -> El {
    let name = if s.canvas.actual { "Canvas" } else { "Fit" };
    let value = format!("{:.0}%", zoom * 100.);
    trigger(
        s,
        Page::Scale,
        "canvas:zoom",
        format!("Preview scaling: {name} {value}"),
        row()
            .gap(4.)
            .items_center()
            .child(hint(name))
            .child(kit::mono(value).color(kit::dim())),
        right,
        y,
    )
}

fn view_button(s: &App, right: f32, y: f32) -> El {
    trigger(
        s,
        Page::View,
        "canvas:view",
        "View".into(),
        hint("View"),
        right,
        y,
    )
}

fn records(s: &App, canvas: CanvasId) -> bool {
    s.session
        .setup
        .as_ref()
        .and_then(|setup| setup.extra_canvas(canvas))
        .and_then(|extra| extra.recording.as_ref())
        .is_some_and(|r| r.enabled)
}

/// Full-width top stage header. Chrome padding stays inside each zero-basis
/// wing so `center` stays aligned with the midpoint of `width` even when only
/// one side holds window controls (such as macOS traffic lights).
pub(super) fn bar(width: f32, leading: f32, trailing: f32, left: El, center: El, right: El) -> El {
    let wing = |pl: f32, pr: f32, end: bool, child: El| {
        let mut inner = row()
            .w_full()
            .min_w(0.)
            .h_full()
            .pl(pl)
            .pr(pr)
            .items_center()
            .child(child);
        if end {
            inner = inner.justify_end();
        }
        row()
            .flex_basis(0.)
            .grow(1.)
            .min_w(0.)
            .h_full()
            .clip_soft(0.)
            .child(inner)
    };
    row()
        .absolute(0., 0.)
        .size(width, HEAD)
        .items_center()
        .clip_soft(0.)
        .child(wing(EDGE + leading, 8., false, left))
        .child(center)
        .child(wing(8., EDGE + trailing, true, right))
}

pub(super) fn header(
    s: &App,
    m: &Monitor<'_>,
    scale_factor: f32,
    stage_w: f32,
    chrome: ChromeInsets,
) -> El {
    let slot = m.slot;
    let c = &m.setup.canvas;
    let format = format!("{}×{}", c.width, c.height);
    let covered = crate::cover::on(s).is_some() && (m.role != Role::Editor || !s.session.studio);
    let name = if covered { "Covered" } else { m.name() };
    let zoom = slot.zoom * scale_factor;
    let label = s.session.canvas_label(m.canvas);
    let prefix = if m.canvas.is_main() {
        String::new()
    } else {
        format!("{label} · ")
    };
    let info = format!("{prefix}{format} · {}p", c.fps);
    let base = row()
        .key(format!("{}:head", m.role.key()))
        .role("group")
        .items_center()
        .clip_soft(0.)
        .h(HEAD);
    if m.role == Role::Editor && !s.session.studio {
        let width = slot.w + 2. * slot.x;
        let trailing = if width < stage_w - 1. {
            0.
        } else {
            chrome.trailing
        };
        let format = format!("{info} · Rec. 709");
        return bar(
            width,
            chrome.leading,
            trailing,
            hint(&format)
                .key("canvas:editor:format")
                .shrink()
                .min_w(0.)
                .truncate(),
            kit::label(name)
                .key("canvas:editor:name")
                .font(NAME)
                .max_w(width / 3.)
                .align(Align::Center)
                .truncate(),
            row()
                .items_center()
                .gap(10.)
                .child(scale(s, zoom, width - 82. - trailing, HEAD))
                .child(view_button(s, width - EDGE - trailing, HEAD)),
        )
        .key(format!("{}:head", m.role.key()))
        .role("group")
        .label(format!("{name} · {format}"));
    }
    let (tag, tint) = match m.role {
        Role::Editor => ("PREVIEW".into(), Color::srgb(0x62d983)),
        Role::Program => ("PROGRAM".into(), Color::srgb(0xff6f67)),
        Role::Extra => {
            let mut word = label.to_uppercase();
            if records(s, m.canvas) {
                if slot.w > 170. {
                    word.push_str(" · REC");
                } else {
                    word = "REC".into();
                }
            }
            (
                word,
                if live(s, m.canvas) {
                    Color::srgb(0xff6f67)
                } else {
                    Color::srgb(0x8f8f8f)
                },
            )
        }
    };
    let description = format!("{tag} · {name} · {info}");
    let mut line = base
        .absolute(slot.x, slot.y - HEAD)
        .w(slot.w)
        .gap(6.)
        .px(2.)
        .label(&description)
        .help(description)
        .child(
            kit::label(tag).font(TAG).color(tint).truncate().max_w(
                (slot.w
                    - if m.role == Role::Extra && slot.w >= 230. {
                        123.
                    } else {
                        42.
                    })
                .max(0.),
            ),
        )
        .child(
            kit::label(name)
                .font(NAME)
                .grow(1.)
                .flex_basis(0.)
                .min_w(0.)
                .truncate_fade(),
        );
    let right = slot.x + slot.w;
    match m.role {
        Role::Editor if slot.w >= 220. => {
            line.push_child(scale(s, zoom, right, slot.y));
        }
        Role::Program if slot.w >= 310. => {
            line.push_child(hint(info).max_w(slot.w * 0.48).truncate());
        }
        Role::Extra if slot.w >= 42. => {
            let face = if slot.w >= 230. {
                hint(&format)
            } else {
                el().w(0.)
            };
            line.push_child(trigger(
                s,
                Page::Extra,
                "canvas:choose",
                format!("{label} canvas · {format} · {name}"),
                face,
                right,
                slot.y,
            ));
        }
        _ => {}
    }
    line
}

pub(super) fn empty_icon() -> El {
    let color = Color::srgb(0x555555);
    let mut shape = Shape::new()
        .rounded_rect([4., 6., 32., 28.], 5., color)
        .rounded_rect([6., 8., 28., 24.], 3., Color::BLACK);
    for (a, b) in [
        ([5., 15.], [35., 15.]),
        ([13., 7.], [13., 15.]),
        ([27., 7.], [27., 15.]),
        ([20., 21.], [20., 28.]),
        ([16.5, 24.5], [23.5, 24.5]),
    ] {
        shape = shape.segment(a, b, 2., LineCap::Round, color);
    }
    el().size(40., 40.).shape(shape).a11y_hidden()
}

fn available(button: El, enabled: bool) -> El {
    if enabled {
        button
    } else {
        button.disabled(true).inert().opacity(0.4)
    }
}

pub(super) fn studio(s: &App, m: &Monitor<'_>, height: f32) -> El {
    let x = m.slot.x + m.slot.w + GAP;
    let enabled = m.scene.is_some();
    let ms = s
        .session
        .setup_json()
        .and_then(|v| v["transition"]["duration_ms"].as_u64())
        .unwrap_or(300) as u32;
    let mut quick = col()
        .key("canvas:quick")
        .role("group")
        .label("Quick transitions")
        .w_full()
        .radius(6.)
        .fill(kit::control())
        .gap(1.);
    let black = Transition {
        kind: TransitionKind::FadeToColor(Default::default()),
        ..Transition::fade(ms)
    };
    for (id, label, transition) in [
        ("cut", "Cut", Transition::default()),
        ("fade", "Fade", Transition::fade(ms)),
        ("black", "Fade to Black", black),
    ] {
        let mut button = row()
            .key(format!("canvas:take:{id}"))
            .role("button")
            .label(format!("Put the preview on air with {label}"))
            .focusable(true)
            .tab_always(true)
            .press_on_return()
            .focus_ring(1., -1., kit::accent())
            .h(28.)
            .w_full()
            .px(8.)
            .items_center()
            .justify_between()
            .cursor(Cursor::Pointer)
            .hover_fill(Color::srgb(0x343434))
            .press_fill(Color::srgb(0x3e3e3e))
            .child(kit::label(label).font(TextStyle::new(12., 400.)));
        if id != "cut" {
            button.push_child(hint(format!("{ms} ms")).color(kit::dim()));
        }
        quick.push_child(available(
            button.on_press(move |s: &mut App| s.take(Some(transition.clone()))),
            enabled,
        ));
    }
    let room = (height - HEAD - 2. * GAP).max(0.);
    let mut column = col()
        .key("canvas:takes")
        .absolute(x, HEAD + GAP)
        .size(COLUMN, room)
        .items_center()
        .gap(12.);
    if room >= 172. {
        column = column.justify_center();
    } else {
        column = column.scroll(Default::default());
    }
    column = column
        .child(available(
            kit::primary("canvas:take", "Transition", |s| s.take(None))
                .help("Put the preview on air with the current transition (Return)")
                .w_full()
                .h(34.),
            enabled,
        ))
        .child(quick)
        .child(
            kit::icon(
                "canvas:transition",
                "settings",
                "Choose scene transition",
                |s| {
                    s.open_dialog("controls:choose", "");
                },
            )
            .size(28., 28.)
            .radius(14.)
            .fill(kit::control()),
        );
    el().absolute(0., 0.)
        .w_full()
        .h_full()
        .child(
            row()
                .absolute(x, GAP)
                .size(COLUMN, HEAD)
                .justify_center()
                .items_center()
                .child(view_button(s, x + COLUMN, HEAD + GAP)),
        )
        .child(column)
}

/// Choosing the side monitor leaves Main selected; choosing while editing
/// an extra canvas moves the editor too. Switching canvases must discard
/// selection and captured geometry before staging its independent preview.
fn choose(s: &mut App, canvas: CanvasId, edit: bool) {
    let before = s.session.edit_canvas();
    if !canvas.is_main() {
        if !s.session.extra_canvases().contains(&canvas) {
            return;
        }
        s.session.extra_choice = Some(canvas);
    }
    s.session.extra_edit = edit && !canvas.is_main();
    s.session.refresh_extra();
    if before != s.session.edit_canvas() {
        s.session.selection = None;
        s.canvas.editor = Default::default();
        s.canvas.pan = Default::default();
        s.stage_extra_preview();
    }
}

pub(super) fn entry(
    key: impl Into<String>,
    label: impl Into<String>,
    checked: Option<bool>,
    f: impl Fn(&mut App) + 'static,
) -> El {
    let label = label.into();
    let mut item = row()
        .key(format!("canvas:menu:{}", key.into()))
        .w_full()
        .h(ROW)
        .px(8.)
        .radius(4.)
        .gap(6.)
        .items_center()
        .label(&label)
        .role("menuitem")
        .cursor(Cursor::Pointer)
        .focusable(true)
        .tab_always(true)
        .press_on_return()
        .focus_ring(1., -1., kit::accent())
        .hover_fill(kit::control())
        .child(kit::label(label).shrink().grow(1.).truncate())
        .on_press(move |s: &mut App| {
            s.canvas.menu = None;
            f(s);
        });
    if let Some(checked) = checked {
        item = item.role("menuitemcheckbox").checked(checked);
        if checked {
            item = item.child(el().size(14., 14.).shape(Shape::new().stroke(
                [[2., 7.], [5., 10.], [12., 3.]],
                1.7,
                kit::accent(),
            )));
        }
    }
    item
}

fn extra_entries(s: &App) -> Vec<El> {
    let Some(chosen) = s.session.extra_canvas() else {
        return vec![entry(
            "settings",
            "Canvas Settings…",
            None,
            crate::settings::open,
        )];
    };
    let editing = s.session.editing_extra();
    let name = s.session.canvas_label(chosen);
    let mut items = Vec::new();
    let canvases = s.session.extra_canvases();
    if canvases.len() > 1 {
        for id in canvases {
            let name = s.session.canvas_label(id);
            items.push(entry(
                format!("choose:{id}"),
                name,
                Some(id == chosen),
                move |s| {
                    s.canvas.hide_extra = false;
                    choose(s, id, editing);
                },
            ));
        }
    }
    items.push(entry(
        "show",
        "Show Canvas Monitor",
        Some(!s.canvas.hide_extra && !editing),
        |s| {
            if s.session.editing_extra() {
                s.canvas.hide_extra = false;
                choose(s, CanvasId::Main, false);
            } else {
                s.canvas.hide_extra ^= true;
            }
        },
    ));
    items.push(entry(
        "wide",
        "Large Canvas Monitor",
        Some(s.canvas.wide_extra),
        |s| s.canvas.wide_extra ^= true,
    ));
    items.push(entry("main", "Edit Main Canvas", Some(!editing), |s| {
        choose(s, CanvasId::Main, false)
    }));
    items.push(entry(
        "edit",
        format!("Edit {name} Canvas"),
        Some(editing),
        move |s| choose(s, chosen, true),
    ));
    if let Some(scene) = s.session.editing_scene()
        && s.session
            .setup
            .as_deref()
            .and_then(|setup| model::find_scene(setup, &scene))
            .is_some_and(|sc| sc.arrangement(chosen).is_some())
    {
        items.push(entry(
            "reset",
            "Use Main Layout for This Scene",
            None,
            move |s| {
                s.select("");
                s.edit(model::drop_arrangement(&scene, chosen));
            },
        ));
    }
    let recording = s.session.record_busy()
        || s.session.status.as_ref().is_some_and(|status| {
            matches!(status.state, EngineState::Starting | EngineState::Recording)
        });
    let record = records(s, chosen);
    items.push(available(
        entry(
            "record",
            format!("Record {name} Canvas"),
            Some(record),
            move |s| {
                s.edit(model::canvas_patch(
                    chosen,
                    json!({"recording": {"enabled": !record}}),
                ));
            },
        ),
        !recording,
    ));
    let active = stream(s, chosen).is_some_and(|st| st.is_active());
    let configured = s
        .session
        .setup
        .as_deref()
        .and_then(|setup| setup.extra_canvas(chosen))
        .is_some_and(|v| v.stream.is_some());
    let action = if active {
        "Stop"
    } else if configured {
        "Start"
    } else {
        "Set Up"
    };
    items.push(available(
        entry(
            "stream",
            format!("{action} {name} Stream"),
            None,
            move |s| {
                if !active && !configured {
                    crate::settings::open(s);
                    return;
                }
                let params = Some(StreamStartParams {
                    canvas: chosen,
                    ..Default::default()
                });
                let method = if active {
                    Method::StreamStop(params)
                } else {
                    Method::StreamStart(params)
                };
                s.session.busy_canvas_stream = true;
                s.call(method, move |s, result| {
                    s.session.busy_canvas_stream = false;
                    match result {
                        Ok(reply) if !active => {
                            if let Ok(reply) =
                                serde_json::from_value::<isocast_protocol::api::Streaming>(reply)
                            {
                                crate::controls::started_notes(s, &reply.notes);
                            }
                        }
                        Ok(_) => {}
                        Err(error) => s.error(error.message),
                    }
                    s.refresh_status();
                });
            },
        ),
        !s.session.busy_canvas_stream && !s.session.busy_stream,
    ));
    items.push(entry(
        "projectors",
        "Projectors and Multiview…",
        None,
        crate::projectors::open,
    ));
    items.push(entry(
        "settings",
        "Canvas Settings…",
        None,
        crate::settings::open,
    ));
    items
}

pub(super) fn popup(s: &App, menu: &Menu, viewport: Viewport) -> El {
    let at = menu.at;
    let actual = s.canvas.actual;
    let mut items = match menu.page {
        Page::Item => super::transforms::entries(s),
        Page::Extra => extra_entries(s),
        _ => Vec::new(),
    };
    if menu.page != Page::Extra {
        if menu.page == Page::View {
            items.push(entry(
                "studio",
                "Studio Mode",
                Some(s.session.studio),
                |s| {
                    s.canvas.editor = Default::default();
                    s.set_studio(!s.session.studio);
                },
            ));
            if s.session.extra_canvas().is_some() {
                items.push(entry("canvases", "Canvases…", None, move |s| {
                    s.canvas.menu = Some(Menu::extra(at))
                }));
            }
        }
        if menu.page != Page::Item {
            items.push(entry("fit", "Scale to Window", Some(!actual), |s| {
                s.canvas.actual = false;
                s.canvas.pan = Default::default();
            }));
            items.push(entry("actual", "Canvas (100%)", Some(actual), |s| {
                s.canvas.actual = true
            }));
        }
        if menu.page != Page::Scale {
            items.push(entry("lock", "Lock Preview", Some(s.canvas.locked), |s| {
                s.canvas.locked ^= true
            }));
            items.push(entry(
                "snap",
                "Snap to Edges and Center",
                Some(s.layout.preview.snapping),
                |s| s.layout.preview.snapping ^= true,
            ));
            items.push(entry("add", "Add Source…", None, crate::sources::add));
        }
        if menu.page == Page::View {
            items.push(entry(
                "source-toolbar",
                "Source Toolbar",
                Some(s.layout.transport),
                |s| s.layout.transport ^= true,
            ));
            items.push(entry(
                "status-bar",
                "Status Bar",
                Some(s.layout.status),
                |s| s.layout.status ^= true,
            ));
            items.push(entry(
                "projectors",
                "Projectors and Multiview…",
                None,
                crate::projectors::open,
            ));
        }
    }
    let width = MENU_WIDTH.min(viewport.w);
    let height = (8. + ROW * items.len() as f32).min(viewport.h);
    let x = at[0].clamp(0., viewport.w - width);
    let y = at[1].clamp(0., viewport.h - height);
    let title = match menu.page {
        Page::View => "View",
        Page::Scale => "Preview Scaling",
        Page::Extra => "Canvases",
        Page::Item => "Source",
    };
    let mut panel = col()
        .key(format!("canvas:popup:{title}"))
        .role("menu")
        .label(title)
        .focus_group()
        .absolute(x, y)
        .size(width, height)
        .padding(4.)
        .fill(kit::header())
        .radius(7.)
        .border(1., kit::control())
        .scroll(Default::default())
        .modal(true, |s: &mut App| s.canvas.menu = None);
    for item in items {
        panel.push_child(item);
    }
    panel
}
