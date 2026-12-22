//! Source-wide settings and filter chains, and the selected occurrence's placement.
//! Keep edits local until Apply: closing the sheet (including Escape) never needs a
//! compensating edit, and a file or mask can be configured before it goes live.
use std::collections::BTreeMap;

use isocast_protocol::api::SourceRun;
use rune::{El, col, el, row};
use serde_json::{Map, Value, json};

use crate::{App, kit, model};

mod devices;
mod fields;
mod filters;
#[path = "../../isocast-ui/src/form/schema.rs"]
mod schema;
pub(crate) use schema::humanize;
mod transform;

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Tab {
    #[default]
    Properties,
    Filters,
    Transform,
}

#[derive(Default)]
pub struct State {
    generation: u64,
    tab: Tab,
    original: Value,
    source: Value,
    fields: Vec<schema::Field>,
    paragraph: rune::TextEdit,
    video: bool,
    audio: bool,
    filter: Option<filters::Selection>,
    renames: BTreeMap<(&'static str, String), String>,
    clipboard: Option<(&'static str, Value)>,
    item: Option<transform::Item>,
    menu: String,
    // A field can temporarily hold "-", "1." or incomplete JSON. Only its
    // parsed value belongs in the draft; don't lose the user's spelling.
    inputs: BTreeMap<String, (String, Option<String>)>,
    /// What the countdown switches to when it ends, once changed here.
    cue: Option<Value>,
    saving: bool,
    picking: bool,
    error: String,
}

fn source<'a>(s: &'a App, id: &str) -> Option<&'a Value> {
    s.session.setup_json()?["sources"]
        .as_array()?
        .iter()
        .find(|src| src["id"] == id)
}

impl State {
    fn kind(&self) -> &str {
        self.source["kind"].as_str().unwrap_or_default()
    }

    pub(crate) fn is_camera(&self) -> bool {
        self.kind() == "camera"
    }

    fn has_audio(&self) -> bool {
        if self.kind() == "browser" {
            self.source["control_audio"] == true
        } else {
            self.audio
        }
    }

    fn scope(&self) -> String {
        match (self.tab, &self.filter) {
            (Tab::Filters, Some(f)) => format!("properties/{}/{}/", f.list, f.key),
            (Tab::Transform, _) => "properties/item/".into(),
            _ => "properties/source/".into(),
        }
    }

    fn discard_inputs(&mut self, prefix: &str) {
        self.inputs.retain(|k, _| !k.starts_with(prefix));
        self.menu.clear();
        self.error.clear();
    }

    fn dirty(&self) -> bool {
        self.source != self.original
            || !self.renames.is_empty()
            || self.cue.is_some()
            || self.item.as_ref().is_some_and(transform::Item::dirty)
            || self.inputs.values().any(|(_, error)| error.is_some())
    }

    fn defaults(&mut self) {
        self.discard_inputs(&self.scope());
        match self.tab {
            Tab::Properties => {
                let kind = self.kind().to_owned();
                if let Some(obj) = self.source.as_object_mut() {
                    for f in &self.fields {
                        // These are optional individually, required as a group.
                        if f.optional
                            && !matches!(
                                (kind.as_str(), f.name.as_str()),
                                (_, "name" | "audio" | "filters" | "audio_filters")
                                    | ("text", "text" | "file" | "data" | "countdown_seconds")
                                    | ("browser", "url" | "file")
                            )
                        {
                            obj.remove(&f.name);
                        }
                    }
                    obj.remove("encoder");
                }
                fields::seed_paragraph(self);
            }
            Tab::Filters => filters::defaults(self),
            Tab::Transform => {
                if let Some(item) = &mut self.item {
                    item.reset();
                }
            }
        }
    }
}

/// An empty id opens just the selected item's transform (including groups
/// and nested scenes). A source id also offers it when that source is selected.
pub fn open(s: &mut App, source_id: &str) {
    let item = transform::Item::selected(s, source_id);
    let mut state = State {
        generation: s.properties.generation.wrapping_add(1),
        item,
        ..State::default()
    };
    if source_id.is_empty() {
        if state.item.is_none() {
            s.error("Select a scene item to edit its transform.");
            return;
        }
        state.tab = Tab::Transform;
    } else {
        let Some((src, typed)) = source(s, source_id).zip(
            s.session
                .setup
                .as_deref()
                .and_then(|x| model::find_source(x, source_id)),
        ) else {
            s.error("This source is no longer in the setup.");
            return;
        };
        state.source = src.clone();
        state.original = src.clone();
        state.video = typed.kind.has_video();
        state.audio = typed.kind.has_audio();
        state.fields = schema::kind_fields("Source", typed.kind.label());
        fields::seed_paragraph(&mut state);
        state.filter = filters::first(&state);
    }
    state.clipboard = s.properties.clipboard.take();
    s.properties = state;
    s.open_dialog("properties", source_id);
    if devices::uses_devices(s.properties.kind()) {
        s.load_devices();
    }
    if s.properties.is_camera() {
        s.refresh_status();
    }
}

/// Included alongside the monitor targets in the window's shared feed pool.
pub fn target(s: &App) -> Option<(String, u32, u32, u32)> {
    (s.dialog == "properties"
        && s.properties.video
        && s.properties.tab != Tab::Transform
        && !s.arg.is_empty())
    .then(|| (s.arg.clone(), 960, 540, 30))
}

/// Sparse object edits. Sending the whole typed object would materialize
/// defaults and overwrite unrelated changes (notably the mixer).
fn changes(before: &Value, after: &Value) -> Map<String, Value> {
    let mut patch = Map::new();
    if let Some(old) = before.as_object() {
        for key in old.keys().filter(|k| after.get(*k).is_none()) {
            patch.insert(key.clone(), Value::Null);
        }
    }
    if let Some(new) = after.as_object() {
        for (key, value) in new {
            let old = &before[key];
            if old != value {
                let delta = if old.is_object() && value.is_object() {
                    Value::Object(changes(old, value))
                } else {
                    value.clone()
                };
                patch.insert(key.clone(), delta);
            }
        }
    }
    patch
}

fn patch(s: &App) -> Result<Value, String> {
    let p = &s.properties;
    if let Some(error) = p.inputs.values().find_map(|(_, error)| error.as_ref()) {
        return Err(error.clone());
    }
    let mut patch = json!({});
    if p.source != p.original || !p.renames.is_empty() {
        let current = source(s, &s.arg).ok_or("This source is no longer in the setup.")?;
        let mut draft = p.source.clone();
        filters::rename(p, &mut draft)?;
        fields::pair_size(s, &mut draft);
        let mut changed = changes(&p.original, &draft);
        if current["kind"] != draft["kind"] {
            return Err("This source changed elsewhere. Revert to reload its settings.".into());
        }
        // The post-Apply read may have filled omitted filter defaults. Only
        // count a difference in the typed values as a concurrent edit.
        if current != &p.original {
            let normalized = |src: &Value| {
                serde_json::from_value::<isocast_protocol::Source>(src.clone())
                    .map(|source| json!(source))
                    .unwrap_or_else(|_| src.clone())
            };
            let now = normalized(current);
            let before = normalized(&p.original);
            if changed
                .keys()
                .any(|k| now[k] != before[k] && current[k] != draft[k])
            {
                return Err("This source changed elsewhere. Revert to reload its settings.".into());
            }
        }
        for list in filters::LISTS {
            if changed.contains_key(list) {
                changed.insert(list.into(), filters::patch(&p.original[list], &draft[list]));
            }
        }
        if !changed.is_empty() {
            changed.insert("id".into(), json!(s.arg));
            patch["sources"] = json!([changed]);
        }
    }
    if let Some(item) = p.item.as_ref().filter(|item| item.dirty()) {
        patch["scenes"] = item.patch(s)?["scenes"].clone();
    }
    Ok(patch)
}

fn reload(s: &mut App) {
    let tab = s.properties.tab;
    let selection = filters::selection_after_reload(&s.properties, source(s, &s.arg));
    let id = s.arg.clone();
    open(s, &id);
    let p = &mut s.properties;
    if tab != Tab::Transform || p.item.is_some() {
        p.tab = tab;
    }
    if let Some((list, key)) = selection {
        filters::select(p, list, &key);
    }
}

fn apply(s: &mut App, close: bool) {
    if s.properties.saving {
        return;
    }
    let patch = match patch(s) {
        Ok(patch) => patch,
        Err(message) => {
            s.properties.error = message;
            return;
        }
    };
    let cue = s.properties.cue.clone();
    let id = s.arg.clone();
    let set_cue = move |s: &mut App| {
        if let Some(scene) = &cue {
            crate::cues::set_after_countdown(s, &id, scene);
        }
    };
    if patch == json!({}) {
        set_cue(s);
        s.properties.cue = None;
        if close {
            s.close_dialog();
        } else {
            reload(s);
        }
        return;
    }
    if !s.connected() {
        s.properties.error = "Reconnect to the engine to apply changes.".into();
        return;
    }
    let generation = s.properties.generation;
    let id = s.arg.clone();
    s.properties.saving = true;
    s.properties.error.clear();
    s.edit_then(patch, move |s, ok| {
        // It may be the change that made it a countdown.
        if ok {
            set_cue(s);
        }
        if s.dialog != "properties" || s.arg != id || s.properties.generation != generation {
            return;
        }
        s.properties.saving = false;
        if ok {
            if close {
                s.close_dialog();
            } else {
                reload(s);
            }
        }
    });
}

fn width(s: &App) -> f32 {
    (s.width - 36.).clamp(410., 770.)
}

fn picture_size(s: &App, id: &str) -> Option<[u32; 2]> {
    if let Some(r) = s.session.running.get(id)
        && let (Some(w), Some(h)) = (r.width, r.height)
        && w > 0
        && h > 0
    {
        return Some([w, h]);
    }
    let src = source(s, id)?;
    let setup = s.session.setup.as_deref()?;
    match (src["width"].as_u64(), src["height"].as_u64()) {
        (Some(w), Some(h)) if w > 0 && h > 0 => Some([w as u32, h as u32]),
        _ if src["kind"] == "color" => Some([setup.canvas.width, setup.canvas.height]),
        _ if src["kind"] == "browser" => Some([800, 600]),
        _ if src["kind"] == "chat" => Some([480, 720]),
        _ if src["kind"] == "test_pattern" => Some([1920, 1080]),
        _ => None,
    }
}

fn preview(s: &App) -> El {
    let p = &s.properties;
    let status = s.session.running.get(&s.arg);
    let mut view = col().w_full().fill(kit::stage());
    if let Some((target, ..)) = target(s) {
        let note = match status {
            Some(r) if r.needs_pick => Some("Choose a screen or window to start capture."),
            Some(r) if r.state == SourceRun::Failed => Some("Source unavailable"),
            _ if s.feeds.has_picture(&target) => None,
            _ => Some(s.feeds.error(&target).unwrap_or("Waiting for video…")),
        };
        let height = (s.height * 0.23).clamp(90., 200.);
        let picture = match note {
            Some(message) => col()
                .w_full()
                .h_full()
                .center()
                .child(kit::muted(message).wrap()),
            None => {
                let [w, h] = picture_size(s, &target)
                    .unwrap_or([16, 9])
                    .map(|v| v as f32);
                let scale = ((width(s) - 58.) / w).min((height - 16.) / h);
                s.feeds.picture(&target).size(w * scale, h * scale)
            }
        };
        view = view.child(col().h(height).w_full().center().padding(8.).child(picture));
    }
    let mut info = row()
        .w_full()
        .center_y()
        .gap(12.)
        .px(14.)
        .h(30.)
        .child(kit::muted(model::kind_info(p.kind()).label))
        .child(el().grow(1.));
    if let Some(r) = status {
        info = info.child(kit::mono(model::source_format(r)));
    }
    if let Some(level) = s.session.levels.get(&s.arg) {
        info = info.child(kit::mono(model::db_text(level.peak_db)));
    }
    view = view.child(info);
    if let Some(note) = status.and_then(|r| {
        r.error
            .as_ref()
            .or(r.warning.as_ref())
            .or(r.detail.as_ref())
    }) {
        view = view.child(kit::muted(note).wrap().px(14.).max_h(48.).clip_soft(0.));
    }
    view
}

pub fn dialog(s: &App) -> Option<El> {
    if s.dialog != "properties" {
        return None;
    }
    let p = &s.properties;
    let only_item = s.arg.is_empty();
    let name = if only_item {
        p.item.as_ref().map_or("", |i| i.name.as_str())
    } else {
        p.original["name"].as_str().unwrap_or(&s.arg)
    };
    let heading = if only_item {
        "Edit Transform"
    } else {
        "Properties"
    };
    let mut body = col()
        .w_full()
        .h((s.height - 154.).clamp(240., 710.))
        .min_h(0.);
    if !only_item {
        let mut tabs = row()
            .role("tablist")
            .label("Source settings")
            .w_full()
            .h(42.)
            .px(12.)
            .gap(4.)
            .center_y()
            .fill(kit::header());
        for (tab, title) in [
            (Tab::Properties, "Properties"),
            (Tab::Filters, "Filters"),
            (Tab::Transform, "Transform"),
        ] {
            if tab == Tab::Transform && p.item.is_none() {
                continue;
            }
            let active = tab == p.tab;
            tabs = tabs.child(
                kit::quiet(format!("properties/tab/{title}"), title, move |s| {
                    s.properties.menu.clear();
                    s.properties.tab = tab;
                })
                .fill(if active {
                    kit::selected()
                } else {
                    kit::header()
                })
                .role("tab")
                .checked(active),
            );
        }
        if p.tab == Tab::Properties && devices::uses_devices(p.kind()) {
            tabs = tabs.child(el().grow(1.)).child(kit::icon(
                "properties/rescan",
                "refresh",
                "Refresh devices",
                |s| s.load_devices(),
            ));
        }
        body = body.child(tabs);
        if p.tab != Tab::Transform {
            body = body.child(preview(s));
        }
    }
    let editor = if p.saving {
        col()
            .grow(1.)
            .center()
            .child(kit::muted("Applying changes…"))
    } else {
        match p.tab {
            Tab::Properties => scroll("properties/settings", fields::properties(s)),
            Tab::Filters => filters::editor(s),
            Tab::Transform => scroll("properties/transform", transform::editor(s)),
        }
    };
    body = body.child(editor);
    if !p.error.is_empty() {
        body = body.child(
            kit::label(&p.error)
                .color(kit::danger_color())
                .wrap()
                .px(14.)
                .py(6.),
        );
    }
    let mut footer = row().w_full().center_y().gap(8.);
    if !p.saving {
        let defaults = match p.tab {
            Tab::Transform if p.item.as_ref().is_some_and(|i| !i.locked) => Some("Reset Transform"),
            Tab::Filters if p.filter.is_some() => Some("Reset Filter"),
            Tab::Properties => Some("Defaults"),
            _ => None,
        };
        if let Some(label) = defaults {
            footer = footer.child(kit::button("properties/defaults", label, |s| {
                s.properties.defaults()
            }));
        }
        let dirty = p.dirty();
        if dirty {
            footer = footer.child(kit::quiet("properties/revert", "Revert", reload));
        }
        footer =
            footer
                .child(el().grow(1.))
                .child(kit::button("properties/cancel", "Cancel", |s| {
                    s.close_dialog()
                }));
        if dirty {
            footer = footer.child(kit::button("properties/apply", "Apply", |s| {
                apply(s, false)
            }));
        }
        footer = footer.child(kit::primary("properties/ok", "OK", |s| apply(s, true)));
    }
    Some(kit::sheet(
        &format!("{heading} for “{name}”"),
        width(s),
        body,
        footer,
    ))
}

fn scroll(key: impl Into<String>, body: El) -> El {
    let key: String = key.into();
    col()
        .key(key)
        .grow(1.)
        .flex_basis(0.)
        .min_h(0.)
        .min_w(0.)
        .scroll(Default::default())
        .child(body.w_full().shrink_by(0.))
}

fn form() -> El {
    col().w_full().px(16.).py(12.).gap(8.)
}

fn line(label: &str, control: El) -> El {
    row()
        .w_full()
        .gap(12.)
        .items_start()
        .child(
            row()
                .w(142.)
                .min_h(28.)
                .center_y()
                .justify_end()
                .child(kit::muted(label).shrink().wrap()),
        )
        .child(col().grow(1.).flex_basis(0.).min_w(0.).child(control))
}

fn section(title: &str) -> El {
    row()
        .center_y()
        .gap(10.)
        .h(26.)
        .child(
            kit::title(title)
                .shrink()
                .truncate()
                .help_when_truncated(title),
        )
        .child(el().grow(1.).h(1.).fill(kit::line()))
}

type Options = Vec<(Value, String)>;

/// An inline picker works with the same keyboard and pointer controls on
/// Linux as on macOS and Windows, including in a modal sheet.
fn choice(
    s: &App,
    key: &str,
    label: &str,
    current: &Value,
    options: Options,
    pick: impl Fn(&mut App, Value) + 'static,
) -> El {
    let key = format!("{}{key}", s.properties.scope());
    let open = s.properties.menu == key;
    let shown = options
        .iter()
        .find(|(v, _)| v == current)
        .map(|(_, name)| name.clone())
        .unwrap_or_else(|| {
            if current.is_null() {
                "Choose…".into()
            } else {
                fields::text(current)
            }
        });
    if options.is_empty() {
        return kit::muted(shown).wrap().py(5.);
    }
    let menu_key = key.clone();
    let trigger = row()
        .key(key.clone())
        .role("button")
        .focusable(true)
        .tab_always(true)
        .focus_ring(2., 1., kit::accent())
        .press_on_return()
        .cursor(rune::Cursor::Pointer)
        .label(format!("{label}: {shown}"))
        .w_full()
        .h(28.)
        .center_y()
        .gap(8.)
        .px(9.)
        .fill(kit::control())
        .radius(6.)
        .hover_fill(kit::hover())
        .child(
            kit::label(&shown)
                .truncate()
                .shrink()
                .grow(1.)
                .help_when_truncated(shown),
        )
        .child(kit::muted(if open { "▴" } else { "▾" }))
        .on_press(move |s: &mut App| {
            s.properties.menu = if open {
                String::new()
            } else {
                menu_key.clone()
            }
        });
    let mut view = col().w_full().gap(2.).child(trigger);
    if open {
        let height = (options.len() as f32 * 28.).min(168.);
        let pick = std::rc::Rc::new(pick);
        let mut list = col().w_full().shrink_by(0.);
        for (i, (value, name)) in options.into_iter().enumerate() {
            let selected = current == &value;
            let pick = pick.clone();
            list = list.child(
                row()
                    .key(format!("{key}/{i}"))
                    .h(28.)
                    .px(9.)
                    .center_y()
                    .role("option")
                    .focusable(true)
                    .checked(selected)
                    .label(&name)
                    .tab_always(true)
                    .focus_ring(2., 1., kit::accent())
                    .press_on_return()
                    .cursor(rune::Cursor::Pointer)
                    .fill(if selected {
                        kit::selected()
                    } else {
                        kit::inset()
                    })
                    .hover_fill(kit::hover())
                    .child(
                        kit::label(&name)
                            .shrink()
                            .truncate()
                            .help_when_truncated(name),
                    )
                    .on_press(move |s: &mut App| {
                        s.properties.menu.clear();
                        pick(s, value.clone());
                    }),
            );
        }
        view = view.child(
            col()
                .key(format!("{key}/choices"))
                .role("listbox")
                .label(label)
                .h(height)
                .scroll(Default::default())
                .child(list),
        );
    }
    view
}

fn input(
    s: &App,
    key: &str,
    label: &str,
    value: &str,
    placeholder: &str,
    update: impl Fn(&mut App, &str) -> Result<(), String> + 'static,
) -> El {
    let key = format!("{}{key}", s.properties.scope());
    let current = s.properties.inputs.get(&key);
    let value = current.map_or(value, |(text, _)| text.as_str());
    let id = key.clone();
    let field = kit::field(key.clone(), value, placeholder, move |s, text| {
        let error = update(s, &text).err();
        s.properties.inputs.insert(id.clone(), (text, error));
        s.properties.error.clear();
    })
    .label(label)
    .chain_on_focus_change(move |s: &mut App, focused, _| {
        if !focused
            && s.properties
                .inputs
                .get(&key)
                .is_some_and(|(_, e)| e.is_none())
        {
            s.properties.inputs.remove(&key);
        }
    });
    if let Some((_, Some(error))) = current {
        col()
            .grow(1.)
            .min_w(0.)
            .gap(3.)
            .child(row().child(field))
            .child(kit::muted(error).color(kit::danger_color()).wrap())
    } else {
        field
    }
}
