//! The active profile's shortcuts. Each edit patches exactly one binding at
//! the revision shown; a capture is never replayed into another profile.
mod input;
mod rows;

use std::collections::BTreeMap;

use isocast_protocol::api::Method;
use isocast_protocol::hotkeys::{Binding, Catalogue, Chord, Hotkeys, SetParams};
use rune::{Cursor, El, Tx, WakeKey, col, el, row};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{App, daemon::CallError, kit};
pub use input::{focus, key, key_up, modifiers};
use rows::{Row, rows};

#[derive(Default)]
pub struct State {
    keyboard: input::Keyboard,
    catalogue: Option<Catalogue>,
    current: Option<Hotkeys>,
    recording: Option<String>,
    refusal: Option<(String, String)>,
    problem: String,
    request: u64,
    busy: bool,
    recheck: Option<f64>,
}

/// The keys bound to `action`, as people read them.
pub fn chord(setup: &isocast_protocol::Setup, action: &str) -> Option<String> {
    let (bindings, _) = setup.hotkeys.usable();
    let keys = &bindings.values().find(|b| b.action == action)?.keys;
    let between = if cfg!(target_os = "macos") { "" } else { "+" };
    Some(input::keycaps(keys).join(between))
}

struct Edit {
    row: String,
    id: String,
    binding: Option<Binding>,
}

pub fn open(s: &mut App) {
    s.open_dialog("hotkeys", "");
    s.hotkeys.current = None;
    s.hotkeys.busy = false;
    reload(s);
}

fn decode<T: DeserializeOwned>(result: Result<Value, CallError>) -> Result<T, String> {
    serde_json::from_value(result.map_err(|e| e.message)?)
        .map_err(|e| format!("Invalid hotkey reply: {e}"))
}

fn reload(s: &mut App) {
    let page = &mut s.hotkeys;
    if s.dialog != "hotkeys" || page.busy {
        return;
    }
    page.recording = None;
    page.refusal = None;
    page.problem.clear();
    page.recheck = None;
    page.busy = true;
    page.request += 1;
    if page.catalogue.is_some() {
        read(s, None);
        return;
    }
    let request = page.request;
    s.call(Method::HotkeysActions, move |s, result| {
        if request != s.hotkeys.request || s.dialog != "hotkeys" {
            return;
        }
        match decode(result) {
            Ok(catalogue) => {
                s.hotkeys.catalogue = Some(catalogue);
                read(s, None);
            }
            Err(message) => {
                s.hotkeys.problem = message;
                s.hotkeys.busy = false;
            }
        }
    });
}

fn install(s: &mut App, current: Hotkeys) {
    s.hotkeys.recheck = current.pending.then_some(s.now + 0.5);
    s.hotkeys.current = Some(current);
    s.hotkeys.problem.clear();
    s.hotkeys.busy = false;
}

fn read(s: &mut App, retry: Option<Edit>) {
    let request = s.hotkeys.request;
    s.call(Method::HotkeysGet, move |s, result| {
        if request != s.hotkeys.request || s.dialog != "hotkeys" {
            return;
        }
        let current = match decode::<Hotkeys>(result) {
            Ok(current) => current,
            Err(message) => {
                s.hotkeys.busy = false;
                s.hotkeys.problem = message;
                s.hotkeys.current = None;
                return;
            }
        };
        let unchanged = s.hotkeys.current.as_ref().is_some_and(|old| {
            old.profile == current.profile && old.configured == current.configured
        });
        install(s, current);
        if let Some(edit) = retry {
            if unchanged {
                send(s, edit, false);
            } else {
                s.hotkeys.problem =
                    "The profile or its shortcuts changed. Review them and try again.".into();
            }
        }
    });
}

// Use the session's live revision for changes from other clients. A native
// registration can finish later without another setup change.
pub fn poll(s: &mut App, now: f64, tx: &mut Tx) -> bool {
    const WAKE: WakeKey = WakeKey::new(u64::from_be_bytes(*b"isokeys1"));
    if !s.connected() {
        // The old connection owns its holds. No release or pending edit
        // from it should be sent to the next engine.
        if s.hotkeys.recheck.is_some() {
            tx.cancel_wake(WAKE);
        }
        s.hotkeys = State {
            request: s.hotkeys.request,
            ..State::default()
        };
        return false;
    }
    if s.dialog != "hotkeys" {
        if s.hotkeys.recheck.take().is_some() {
            tx.cancel_wake(WAKE);
        }
        return false;
    }
    if s.hotkeys.busy || (s.hotkeys.current.is_none() && !s.hotkeys.problem.is_empty()) {
        return false;
    }
    let stale = s
        .hotkeys
        .current
        .as_ref()
        .is_none_or(|h| h.revision < s.session.revision);
    if stale || s.hotkeys.recheck.is_some_and(|due| due <= now) {
        reload(s);
        return true;
    }
    if let Some(due) = s.hotkeys.recheck {
        tx.wake_at_key(WAKE, due);
    }
    false
}

fn bind(s: &mut App, key: &str, chord: Option<Chord>) {
    if s.hotkeys.busy || s.dialog != "hotkeys" {
        return;
    }
    s.hotkeys.recording = None;
    s.hotkeys.refusal = None;
    s.hotkeys.problem.clear();
    let (Some(current), Some(catalogue)) = (&s.hotkeys.current, &s.hotkeys.catalogue) else {
        return;
    };
    let all = rows(s.session.setup.as_deref(), catalogue, current);
    let Some(target) = all.iter().find(|r| r.key == key) else {
        s.hotkeys.problem = "That action is no longer available.".into();
        return;
    };
    let binding = if let Some(chord) = chord {
        if let Some(other) = all
            .iter()
            .find(|r| r.id.is_some() && Chord::parse(&r.binding.keys).as_ref() == Ok(&chord))
        {
            if other.key != key {
                s.hotkeys.refusal = Some((
                    key.into(),
                    format!("Already assigned to “{}”.", other.label),
                ));
            }
            return;
        }
        Some(Binding {
            keys: chord.canonical(),
            ..target.binding.clone()
        })
    } else if target.id.is_some() {
        None
    } else {
        return;
    };
    let id = target.binding_id(current);
    send(
        s,
        Edit {
            row: key.into(),
            id,
            binding,
        },
        true,
    );
}

fn send(s: &mut App, edit: Edit, retry: bool) {
    let Some(current) = &s.hotkeys.current else {
        return;
    };
    let params = SetParams {
        revision: Some(current.revision),
        patch: Some(BTreeMap::from([(edit.id.clone(), edit.binding.clone())])),
        bindings: None,
    };
    let request = s.hotkeys.request;
    s.hotkeys.busy = true;
    s.call(Method::HotkeysSet(Box::new(params)), move |s, result| {
        let active = request == s.hotkeys.request && s.dialog == "hotkeys";
        if active && retry && result.as_ref().is_err_and(|e| e.is_stale()) {
            read(s, Some(edit));
            return;
        }
        match decode::<Hotkeys>(result) {
            Ok(current) => {
                if request == s.hotkeys.request {
                    install(s, current);
                }
                s.reload();
            }
            Err(message) if active => {
                s.hotkeys.busy = false;
                s.hotkeys.refusal = Some((edit.row, message));
            }
            Err(message) => s.error(message),
        }
    });
}

fn chord_field(s: &App, action: &Row) -> El {
    let key = action.key.clone();
    let recording = s.hotkeys.recording.as_ref() == Some(&key);
    let keys = &action.binding.keys;
    let description = if recording {
        "Type a shortcut, Escape to cancel"
    } else if keys.is_empty() {
        "Record shortcut"
    } else {
        keys
    };
    let mut field = row()
        .key(format!("hotkeys:record:{key}"))
        .role("button")
        .label(format!("{}: {description}", action.label))
        .focusable(true)
        .focus_ring(2.0, 1.0, kit::accent())
        .focus_on_press()
        .tab_always(true)
        .press_on_return()
        .cursor(Cursor::Pointer)
        .w(264.0)
        .h(28.0)
        .px(8.0)
        .gap(4.0)
        .center_y()
        .radius(6.0)
        .fill(kit::inset())
        .hover_fill(kit::control())
        .on_key_preview(|s: &mut App, e, tx| s.hotkeys.recording.is_some() && input::key(s, e, tx))
        .on_press(move |s: &mut App| {
            if !s.hotkeys.busy {
                s.hotkeys.refusal = None;
                s.hotkeys.recording = Some(key.clone());
            }
        });
    if recording {
        let key = action.key.clone();
        field = field
            .border(1.0, kit::accent())
            .on_focus_change(move |s: &mut App, focused, _| {
                if !focused && s.hotkeys.recording.as_ref() == Some(&key) {
                    s.hotkeys.recording = None;
                }
            })
            .child(kit::muted("Type a shortcut… (Esc cancels)").color(kit::accent()));
    } else if keys.is_empty() {
        field.push_child(kit::muted("Record Shortcut"));
    } else {
        for cap in input::keycaps(keys) {
            field.push_child(
                kit::muted(cap)
                    .color(kit::ink())
                    .px(4.0)
                    .py(2.0)
                    .fill(kit::control())
                    .radius(4.0),
            );
        }
    }
    field
}

fn action_row(s: &App, current: &Hotkeys, action: &Row) -> El {
    let key = action.key.clone();
    let value = chord_field(s, action);
    let clear = if action.id.is_some() {
        kit::icon(
            format!("hotkeys:clear:{key}"),
            "x",
            format!("Clear shortcut for {}", action.label),
            move |s| bind(s, &key, None),
        )
    } else {
        el().size(24.0, 24.0)
    };
    let line = row()
        .w_full()
        .center_y()
        .gap(6.0)
        .child(
            kit::label(&action.label)
                .grow(1.0)
                .truncate_fade()
                .help_when_truncated(&action.label),
        )
        .child(value)
        .child(clear);
    let mut body = col()
        .key(format!("hotkeys:row:{}", action.key))
        .w_full()
        .px(10.0)
        .py(5.0)
        .gap(4.0)
        .fill(kit::panel())
        .child(line);
    if let Some((_, message)) = s.hotkeys.refusal.as_ref().filter(|(k, _)| k == &action.key) {
        body.push_child(
            kit::muted(message)
                .role("alert")
                .color(kit::danger_color())
                .wrap_anywhere(),
        );
    } else if let Some(id) = &action.id
        && let Some(reg) = current.registrations.iter().find(|r| &r.binding == id)
        && let Some(message) = reg
            .warning
            .as_deref()
            .or_else(|| (!reg.global).then_some("Works while Isocast is in front."))
    {
        body.push_child(kit::muted(message).color(kit::accent()).wrap_anywhere());
    }
    if s.hotkeys.busy { body.inert() } else { body }
}

pub fn dialog(s: &App) -> Option<El> {
    if s.dialog != "hotkeys" {
        return None;
    }
    let page = &s.hotkeys;
    let mut body = col()
        .key("hotkeys:list")
        .w_full()
        .gap(1.0)
        .max_h((s.height - 170.0).clamp(120.0, 540.0))
        .scroll(Default::default());
    if !s.connected() {
        body.push_child(kit::muted("Waiting for the engine…"));
    } else if !page.problem.is_empty() {
        body.push_child(
            kit::label(&page.problem)
                .role("alert")
                .color(kit::danger_color())
                .wrap_anywhere()
                .pb(8.0),
        );
    }
    if let (Some(catalogue), Some(current)) = (&page.catalogue, &page.current) {
        if s.session.setup.is_none() {
            body.push_child(kit::muted("Open a profile to set its shortcuts."));
        } else {
            let note = current.profile.as_deref().map_or_else(
                || "Changes apply immediately.".to_string(),
                |id| format!("Changes apply immediately to profile “{id}”."),
            );
            body.push_child(kit::muted(note).wrap_anywhere().pb(8.0));
            if current.pending {
                body.push_child(kit::muted("Registering shortcuts…").pb(8.0));
            }
            for message in &current.warnings {
                // Registration warnings already sit below the affected row.
                let on_row = message
                    .strip_prefix("hotkeys.")
                    .and_then(|text| text.split_once(".keys: "))
                    .is_some_and(|(id, text)| {
                        current
                            .registrations
                            .iter()
                            .any(|r| r.binding == id && r.warning.as_deref() == Some(text))
                    });
                if !on_row {
                    body.push_child(
                        kit::muted(message)
                            .color(kit::accent())
                            .wrap_anywhere()
                            .pb(8.0),
                    );
                }
            }
            let mut group = "";
            for action in rows(s.session.setup.as_deref(), catalogue, current) {
                if action.group != group {
                    group = action.group;
                    body.push_child(
                        kit::title(group)
                            .w_full()
                            .px(10.0)
                            .py(7.0)
                            .fill(kit::header()),
                    );
                }
                body.push_child(action_row(s, current, &action));
            }
        }
    } else if page.busy {
        body.push_child(kit::muted("Reading shortcuts…").py(12.0));
    }
    let footer = row()
        .gap(8.0)
        .child(kit::quiet("hotkeys:refresh", "Refresh", reload))
        .child(kit::primary("hotkeys:done", "Done", App::close_dialog));
    Some(kit::sheet("Hotkeys", 640.0, body, footer))
}
