//! Scene switching and editing. A row is addressed by the scene id even when
//! it isn't the scene in preview (for example, a secondary click on program).
use crate::{App, kit, model};
use isocast_protocol::{Scene, stream::StreamState};
use rune::{El, Key, Phase, TextStyle, col, el, row};
use serde_json::{Value, json};

#[derive(Default)]
pub struct State {
    name: String,
    serial: u64,
    saving: bool,
    drop_at: Option<usize>,
}

pub(super) const ROW: f32 = 30.0;

pub(super) fn tool(
    key: &'static str,
    icon: &str,
    label: &str,
    enabled: bool,
    action: impl Fn(&mut App) + 'static,
) -> El {
    let button = kit::icon(key, icon, label, action).size(22.0, 22.0);
    if enabled {
        button
    } else {
        button.disabled(true).inert().opacity(0.38)
    }
}

pub(super) fn list_row(selected: bool) -> El {
    let base = row()
        .w_full()
        .min_w(0.0)
        .h(ROW)
        .items_center()
        .radius(6.0)
        .focus_ring(1.0, -1.0, kit::accent());
    if selected {
        base.fill(kit::selected())
    } else {
        base.hover_fill(kit::hover())
    }
}

pub(super) fn drop_line(mut face: El, index: usize, count: usize, at: Option<usize>) -> El {
    let y = if at == Some(index) {
        0.0
    } else if at == Some(count) && index + 1 == count {
        ROW - 2.0
    } else {
        return face;
    };
    face.push_child(
        el().absolute(0.0, y)
            .w_full()
            .h(2.0)
            .fill(kit::accent())
            .inert(),
    );
    face
}

pub(super) fn drop_index(index: usize, y: f32, count: usize) -> usize {
    (index as f32 + y / ROW + 0.5)
        .floor()
        .clamp(0.0, count as f32) as usize
}

fn key(id: &str) -> String {
    format!("scene:{id}")
}

fn choose(s: &mut App, id: &str) {
    let active = if s.session.studio {
        s.session.staged()
    } else {
        s.session.on_air()
    };
    if active.is_none_or(|current| current != id) {
        s.choose_scene(id);
    }
}

fn scene_row(s: &App, scene: &Scene, index: usize, count: usize, selected: bool) -> El {
    let id = &scene.id;
    let name = model::scene_name(scene);
    let program = s.session.on_air() == Some(id);
    let preview = s.session.studio && s.session.staged() == Some(id);
    let live = s.session.stream.as_ref().is_some_and(|status| {
        matches!(status.state, StreamState::Live | StreamState::Reconnecting)
    });
    let mut face = list_row(selected)
        .key(key(id))
        .role("option")
        .focusable(true)
        .tab_always(true)
        .a11y_selected(selected)
        .label(name)
        .help(if index < 9 {
            format!("{name} ({})", index + 1)
        } else {
            name.to_owned()
        })
        .px(6.0)
        .gap(6.0)
        .child(
            kit::icon(format!("scene:glyph:{id}"), "scene-card", name, {
                let id = id.clone();
                move |s| choose(s, &id)
            })
            .size(16.0, 16.0)
            .inert()
            .a11y_hidden(),
        )
        .child(kit::label(name).grow(1.0).truncate_fade())
        .on_press({
            let id = id.clone();
            move |s: &mut App| choose(s, &id)
        })
        .on_double_press({
            let id = id.clone();
            move |s: &mut App| open(s, "scenes:rename", &id)
        })
        .on_secondary_press({
            let id = id.clone();
            move |s: &mut App, _, _| open(s, "scenes:actions", &id)
        })
        .on_key({
            let id = id.clone();
            move |s: &mut App, ev, tx| {
                match ev.key {
                    Key::Up | Key::Down if ev.mods.alt => step(s, &id, ev.key == Key::Up),
                    Key::Up | Key::Down | Key::Home | Key::End if ev.mods.is_empty() => {
                        let Some(setup) = &s.session.setup else {
                            return false;
                        };
                        let Some(from) = setup.scenes.iter().position(|sc| sc.id == id) else {
                            return false;
                        };
                        let last = setup.scenes.len() - 1;
                        let next = match ev.key {
                            Key::Home => 0,
                            Key::End => last,
                            Key::Up => from.saturating_sub(1),
                            _ => (from + 1).min(last),
                        };
                        let target = setup.scenes[next].id.clone();
                        choose(s, &target);
                        tx.focus(key(&target), true);
                        tx.scroll_into_view(key(&target));
                    }
                    Key::Function(2) => open(s, "scenes:rename", &id),
                    Key::Command('d') => open(s, "scenes:duplicate", &id),
                    Key::Delete | Key::Backspace => remove(s, &id),
                    Key::Enter => choose(s, &id),
                    _ => return false,
                }
                true
            }
        })
        .on_drag({
            let id = id.clone();
            move |s: &mut App, drag, _| match drag.phase {
                Phase::Down => s.scenes.drop_at = None,
                Phase::Move if drag.dy.abs() > 4.0 => {
                    s.scenes.drop_at = Some(drop_index(index, drag.y, count));
                }
                Phase::Move => s.scenes.drop_at = None,
                Phase::Up => {
                    if s.scenes.drop_at.take().is_some() && !drag.cancelled() {
                        move_before(s, &id, drop_index(index, drag.y, count));
                    }
                }
            }
        });

    if program || preview {
        let (tag, description, tint) = if program && crate::cover::on(s).is_some() {
            ("PGM", "Comes back when you uncover", kit::dim())
        } else if program {
            (
                if live { "LIVE" } else { "PGM" },
                "On air",
                kit::danger_color(),
            )
        } else {
            ("PVW", "In preview", kit::onair())
        };
        face = face.description(description).child(
            row()
                .h(18.0)
                .px(5.0)
                .center()
                .radius(9.0)
                .fill(tint.alpha(0.15))
                .child(
                    kit::label(tag)
                        .font(TextStyle::new(10.0, 600.0))
                        .color(tint),
                ),
        );
    }
    drop_line(face, index, count, s.scenes.drop_at)
}

pub fn dock(s: &App) -> El {
    let scenes = s
        .session
        .setup
        .as_ref()
        .map_or(&[][..], |setup| &setup.scenes[..]);
    let editing = s.session.editing_scene();
    let current = scenes
        .iter()
        .position(|sc| Some(&sc.id) == editing.as_ref());
    let mut list = col()
        .key("scenes:list")
        .role("listbox")
        .label("Scenes")
        .w_full()
        .min_w(0.0)
        .min_h(0.0)
        .grow(1.0)
        .padding(6.0)
        .scroll(Default::default())
        .on_secondary_press(|s: &mut App, _, _| add(s));
    if scenes.is_empty() {
        list = list.center().child(kit::muted("No scenes yet"));
    } else {
        for (i, scene) in scenes.iter().enumerate() {
            list.push_child(scene_row(s, scene, i, scenes.len(), current == Some(i)));
        }
    }
    let footer = row()
        .w_full()
        .items_center()
        .justify_between()
        .child(
            row()
                .items_center()
                .child(tool(
                    "scenes:add",
                    "plus",
                    "Add a scene",
                    s.session.setup.is_some(),
                    add,
                ))
                .child(tool(
                    "scenes:remove",
                    "minus",
                    "Remove scene",
                    current.is_some(),
                    |s| {
                        if let Some(id) = s.session.editing_scene() {
                            remove(s, &id);
                        }
                    },
                ))
                .child(tool(
                    "scenes:more",
                    "more",
                    "Scene actions",
                    current.is_some(),
                    |s| {
                        if let Some(id) = s.session.editing_scene() {
                            open(s, "scenes:actions", &id);
                        }
                    },
                )),
        )
        .child(
            row()
                .items_center()
                .child(tool(
                    "scenes:up",
                    "chevron-up",
                    "Move scene up",
                    current.is_some_and(|i| i > 0),
                    |s| {
                        if let Some(id) = s.session.editing_scene() {
                            step(s, &id, true);
                        }
                    },
                ))
                .child(tool(
                    "scenes:down",
                    "chevron-down",
                    "Move scene down",
                    current.is_some_and(|i| i + 1 < scenes.len()),
                    |s| {
                        if let Some(id) = s.session.editing_scene() {
                            step(s, &id, false);
                        }
                    },
                )),
        );
    kit::dock("Scenes", list, footer)
}

fn step(s: &mut App, id: &str, up: bool) {
    let Some(setup) = &s.session.setup else {
        return;
    };
    if let Some(i) = setup.scenes.iter().position(|scene| scene.id == id) {
        move_before(s, id, if up { i.saturating_sub(1) } else { i + 2 });
    }
}

// Scenes merge by id. Replacing the raw setup here preserves omitted fields,
// transition overrides and every canvas's own arrangement.
fn move_before(s: &mut App, id: &str, to: usize) {
    let Some(mut setup) = s.session.setup_json().cloned() else {
        return;
    };
    let Some(scenes) = setup["scenes"].as_array_mut() else {
        return;
    };
    let Some(from) = scenes.iter().position(|sc| sc["id"] == id) else {
        return;
    };
    if to > scenes.len() || from == to || from + 1 == to {
        return;
    }
    let scene = scenes.remove(from);
    scenes.insert(if to > from { to - 1 } else { to }, scene);
    s.replace_setup(setup);
}

fn prune(items: Option<&mut Value>, id: &str) {
    if let Some(items) = items.and_then(Value::as_array_mut) {
        items.retain(|item| item["scene"] != id);
        for item in items {
            prune(item.get_mut("children"), id);
        }
    }
}

fn remove(s: &mut App, id: &str) {
    let Some(scene) = s
        .session
        .setup
        .as_deref()
        .and_then(|setup| model::find_scene(setup, id))
    else {
        return;
    };
    let name = model::scene_name(scene);
    let id = id.to_owned();
    s.confirm(
        format!("Remove “{name}”?"),
        "This also removes it from scenes that show it.",
        move |s| {
            let Some(mut next) = s.session.setup_json().cloned() else {
                return;
            };
            let Some(scenes) = next["scenes"].as_array_mut() else {
                return;
            };
            if !scenes.iter().any(|sc| sc["id"] == id) {
                return;
            }
            scenes.retain(|sc| sc["id"] != id);
            for scene in scenes {
                prune(scene.get_mut("items"), &id);
                if let Some(vertical) = scene.get_mut("vertical") {
                    prune(vertical.get_mut("items"), &id);
                }
                if let Some(others) = scene.get_mut("canvases").and_then(Value::as_object_mut) {
                    for layout in others.values_mut() {
                        prune(layout.get_mut("items"), &id);
                    }
                }
            }
            s.replace_setup(next);
        },
    );
}

pub fn add(s: &mut App) {
    open(s, "scenes:add", "");
}

fn open(s: &mut App, kind: &str, id: &str) {
    let Some(setup) = &s.session.setup else {
        s.error("Open a setup to add a scene.");
        return;
    };
    let names = setup.scenes.iter().map(model::scene_name);
    let name = match kind {
        "scenes:add" => model::next_name("Scene", names),
        _ => {
            let Some(scene) = model::find_scene(setup, id) else {
                return;
            };
            let name = model::scene_name(scene);
            if kind == "scenes:duplicate" {
                model::next_name(name, names)
            } else {
                name.to_owned()
            }
        }
    };
    s.scenes.name = name;
    s.scenes.saving = false;
    s.scenes.serial = s.scenes.serial.wrapping_add(1);
    s.open_dialog(kind, id);
}

fn save(s: &mut App) {
    if s.scenes.saving {
        return;
    }
    let name = s.scenes.name.trim();
    if name.is_empty() {
        s.error("Enter a scene name.");
        return;
    }
    let Some(setup) = &s.session.setup else {
        return;
    };
    let kind = s.dialog.clone();
    let id = s.arg.clone();
    let mut scene = match kind.as_str() {
        "scenes:add" => json!({"items": []}),
        "scenes:duplicate" => {
            let Some(original) = s
                .session
                .setup_json()
                .and_then(|v| v["scenes"].as_array())
                .and_then(|scenes| scenes.iter().find(|sc| sc["id"] == id))
            else {
                s.error("The scene was removed.");
                return;
            };
            original.clone()
        }
        "scenes:rename" if model::find_scene(setup, &id).is_some() => json!({}),
        _ => return,
    };
    let created = kind != "scenes:rename";
    let target = if created {
        model::new_id(name, model::taken_ids(setup))
    } else {
        id.clone()
    };
    scene["id"] = json!(target);
    scene["name"] = json!(name);
    let serial = s.scenes.serial;
    s.scenes.saving = true;
    s.edit_then(json!({"scenes": [scene]}), move |s, applied| {
        if s.dialog != kind || s.arg != id || s.scenes.serial != serial {
            return;
        }
        s.scenes.saving = false;
        if applied {
            s.close_dialog();
            if created {
                s.choose_scene(&target);
            }
        }
    });
}

pub fn dialog(s: &App) -> Option<El> {
    let (title, action) = match s.dialog.as_str() {
        "scenes:add" => ("Add scene", "Add"),
        "scenes:rename" => ("Rename scene", "Save"),
        "scenes:duplicate" => ("Duplicate scene", "Duplicate"),
        "scenes:actions" => {
            let actions = col()
                .gap(6.0)
                .child(kit::title(&s.scenes.name).truncate_fade())
                .child(kit::button("scenes:rename", "Rename…", |s| {
                    let id = s.arg.clone();
                    open(s, "scenes:rename", &id);
                }))
                .child(kit::button("scenes:duplicate", "Duplicate…", |s| {
                    let id = s.arg.clone();
                    open(s, "scenes:duplicate", &id);
                }))
                .child(kit::button("scenes:later", "Switch Later…", |s| {
                    let id = s.arg.clone();
                    crate::cues::open_for(s, Some(&id));
                }))
                .child(kit::danger("scenes:delete", "Remove…", |s| {
                    let id = s.arg.clone();
                    s.close_dialog();
                    remove(s, &id);
                }));
            return Some(kit::sheet(
                "Scene actions",
                300.0,
                actions,
                kit::quiet("scenes:cancel", "Cancel", App::close_dialog),
            ));
        }
        _ => return None,
    };
    let body = col().gap(6.0).child(kit::muted("Scene name")).child(
        kit::field("scenes:name", &s.scenes.name, "Scene name", |s, v| {
            s.scenes.name = v
        })
        .select_all_on_focus(true)
        .on_mount(|_: &mut App, tx| tx.focus("scenes:name", true))
        .on_submit(|s: &mut App, _| save(s)),
    );
    let footer = row()
        .gap(8.0)
        .child(kit::quiet("scenes:cancel", "Cancel", App::close_dialog))
        .child(kit::primary(
            "scenes:save",
            if s.scenes.saving { "Saving…" } else { action },
            save,
        ));
    Some(kit::sheet(title, 348.0, body, footer))
}
