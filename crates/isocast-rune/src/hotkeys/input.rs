//! Focused keyboard input uses the same persistent client for both edges.
//! The daemon owns registration, de-duplication with global input and holds.
use std::collections::HashMap;

use isocast_protocol::api::Method;
use isocast_protocol::hotkeys::{Chord, Config, InputParams, Phase};
use rune::{Key, KeyEvent, MediaKey, Mods, PhysicalKeyCode, Tx};

use crate::App;

#[derive(Default)]
pub(super) struct Keyboard {
    config: Config,
    chords: Vec<Chord>,
    /// The cover's, which go ahead of everything else.
    covers: Vec<Chord>,
    // Key -> original modifiers, or None for a press taken by the recorder.
    held: HashMap<String, Option<u32>>,
}

impl Keyboard {
    fn matches(&mut self, config: &Config, chord: &Chord) -> bool {
        if &self.config != config {
            self.config = config.clone();
            self.chords.clear();
            self.covers.clear();
            for binding in config.usable().0.values() {
                if let Ok(chord) = Chord::parse(&binding.keys) {
                    if binding.action.starts_with("cover.") {
                        self.covers.push(chord.clone());
                    }
                    self.chords.push(chord);
                }
            }
        }
        self.chords.contains(chord)
    }
}

fn bits(mods: Mods) -> u32 {
    // Rune's `cmd` means the primary modifier, while the protocol's `cmd`
    // is the physical logo key on all three platforms.
    u32::from(mods.ctrl || (mods.cmd && !cfg!(target_os = "macos")))
        | (u32::from(mods.alt) << 1)
        | (u32::from(mods.shift) << 2)
        | (u32::from(mods.logo || (mods.cmd && cfg!(target_os = "macos"))) << 3)
}

fn input(s: &mut App, chord: Chord, phase: Phase) {
    let method = Method::HotkeysInput(InputParams {
        keys: chord.canonical(),
        phase,
    });
    let reply = |s: &mut App, result: Result<serde_json::Value, crate::daemon::CallError>| {
        if let Err(error) = result {
            s.error(error.message);
        }
    };
    if s.hotkeys.keyboard.covers.contains(&chord) {
        s.call_now(method, reply);
    } else {
        s.call(method, reply);
    }
}

fn release(s: &mut App, name: &str) -> bool {
    let Some(held) = s.hotkeys.keyboard.held.remove(name) else {
        return false;
    };
    if let Some(modifiers) = held {
        input(
            s,
            Chord {
                key: name.to_owned(),
                modifiers,
            },
            Phase::Release,
        );
    }
    true
}

/// Window capture, before the desktop's Escape handler or shortcuts.
pub fn key(s: &mut App, event: &KeyEvent, tx: &mut Tx) -> bool {
    if s.confirmation.is_some() || crate::projectors::active(s) {
        return false;
    }
    let recording = s.dialog == "hotkeys" && s.hotkeys.recording.is_some();
    if matches!(event.key, Key::Modifier { .. }) {
        return recording;
    }
    let Some(name) = key_name(event, tx) else {
        if recording
            && !tx.key_repeat()
            && let Some(key) = s.hotkeys.recording.take()
        {
            s.hotkeys.refusal = Some((key, "This key can’t be used as a shortcut.".into()));
        }
        return recording;
    };
    if tx.key_repeat() {
        return recording || s.hotkeys.keyboard.held.contains_key(&name);
    }
    // AppKit may omit an up for a Command chord. A new, distinct press
    // always ends a previous hold of this physical key.
    release(s, &name);
    let chord = Chord {
        key: name,
        modifiers: bits(event.mods),
    };
    if recording && let Some(key) = s.hotkeys.recording.take() {
        s.hotkeys.keyboard.held.insert(chord.key.clone(), None);
        if chord.key != "escape" || chord.modifiers != 0 {
            match Chord::parse(&chord.canonical()) {
                Ok(chord) => super::bind(s, &key, Some(chord)),
                Err(message) => s.hotkeys.refusal = Some((key, message)),
            }
        }
        return true;
    }
    if tx.text_focused() || !s.connected() {
        return false;
    }
    // The session supplies saved bindings even before the editor first
    // opens. A SET reply can be one revision ahead of the next live setup.
    let config = s
        .hotkeys
        .current
        .as_ref()
        .filter(|current| current.revision > s.session.revision)
        .map(|current| &current.configured)
        .or_else(|| s.session.setup.as_ref().map(|setup| &setup.hotkeys));
    if !config.is_some_and(|config| s.hotkeys.keyboard.matches(config, &chord)) {
        return false;
    }
    s.hotkeys
        .keyboard
        .held
        .insert(chord.key.clone(), Some(chord.modifiers));
    input(s, chord, Phase::Press);
    true
}

pub fn key_up(s: &mut App, event: &KeyEvent, tx: &mut Tx) -> bool {
    !s.hotkeys.keyboard.held.is_empty() && key_name(event, tx).is_some_and(|name| release(s, &name))
}

/// End a hold if a required modifier is released before the main key.
pub fn modifiers(s: &mut App, mods: Mods, _: &mut Tx) {
    let held = bits(mods);
    let gone: Vec<_> = s
        .hotkeys
        .keyboard
        .held
        .iter()
        .filter(|(_, needs)| needs.is_some_and(|mask| mask & held != mask))
        .map(|(key, _)| key.clone())
        .collect();
    for name in gone {
        release(s, &name);
    }
}

pub fn focus(s: &mut App, focused: bool, _: &mut Tx) {
    if focused {
        // The desktop portal may have settled registration in another window.
        super::reload(s);
    } else {
        s.hotkeys.recording = None;
        for (key, modifiers) in std::mem::take(&mut s.hotkeys.keyboard.held) {
            if let Some(modifiers) = modifiers {
                input(s, Chord { key, modifiers }, Phase::Release);
            }
        }
    }
}

fn key_name(event: &KeyEvent, tx: &Tx) -> Option<String> {
    if let Some(code) = tx.physical_key() {
        return physical(code).map(str::to_owned);
    }
    // Media events and Rune scripts may have no physical code.
    Some(
        match &event.key {
            Key::Media(MediaKey::PlayPause) => "media_play_pause",
            Key::Media(MediaKey::Next) => "media_next",
            Key::Media(MediaKey::Previous) => "media_previous",
            Key::Function(n @ 1..=20) => return Some(format!("f{n}")),
            Key::Enter => "return",
            Key::Tab => "tab",
            Key::Escape => "escape",
            Key::Backspace => "backspace",
            Key::Delete => "delete",
            Key::Left => "left",
            Key::Right => "right",
            Key::Up => "up",
            Key::Down => "down",
            Key::Home => "home",
            Key::End => "end",
            Key::PageUp => "pageup",
            Key::PageDown => "pagedown",
            Key::Command(' ') => "space",
            Key::Text(text) if text == " " => "space",
            Key::Command(c) => {
                physical(c.to_string().parse::<rune::Shortcut>().ok()?.physical_key())?
            }
            Key::Text(text) if text.len() == 1 => {
                physical(text.parse::<rune::Shortcut>().ok()?.physical_key())?
            }
            _ => return None,
        }
        .to_owned(),
    )
}

pub(super) fn keycaps(chord: &str) -> Vec<String> {
    let mut caps = Vec::new();
    let parts: Vec<&str> = chord.split('+').collect();
    let Some((key, modifiers)) = parts.split_last() else {
        return caps;
    };
    let modifiers_shown = if cfg!(target_os = "macos") {
        [("ctrl", "⌃"), ("alt", "⌥"), ("shift", "⇧"), ("cmd", "⌘")]
    } else {
        [
            ("ctrl", "Ctrl"),
            ("alt", "Alt"),
            ("shift", "Shift"),
            ("cmd", SUPER),
        ]
    };
    for (name, glyph) in modifiers_shown {
        if modifiers.iter().any(|m| m.eq_ignore_ascii_case(name)) {
            caps.push(glyph.to_string());
        }
    }
    caps.push(key_label(&key.to_ascii_lowercase()));
    caps
}

/// The logo key's name off macOS.
const SUPER: &str = if cfg!(windows) { "Win" } else { "Super" };

fn key_label(key: &str) -> String {
    if !cfg!(target_os = "macos") {
        match key {
            "return" => return "Enter".into(),
            "tab" => return "Tab".into(),
            "backspace" => return "Backspace".into(),
            "delete" => return "Delete".into(),
            _ => {}
        }
    }
    let named = match key {
        "space" => "Space",
        "return" => "↩",
        "tab" => "⇥",
        "escape" => "Esc",
        "backspace" => "⌫",
        "delete" => "⌦",
        "left" => "←",
        "right" => "→",
        "up" => "↑",
        "down" => "↓",
        "home" => "Home",
        "end" => "End",
        "pageup" => "Page Up",
        "pagedown" => "Page Down",
        "minus" => "-",
        "equal" => "=",
        "left_bracket" => "[",
        "right_bracket" => "]",
        "backslash" => "\\",
        "semicolon" => ";",
        "quote" => "'",
        "comma" => ",",
        "period" => ".",
        "slash" => "/",
        "grave" => "`",
        "numpad_decimal" => "Num .",
        "numpad_multiply" => "Num *",
        "numpad_plus" => "Num +",
        "numpad_clear" => "Num Clear",
        "numpad_divide" => "Num /",
        "numpad_enter" => "Num Enter",
        "numpad_minus" => "Num -",
        "numpad_equal" => "Num =",
        "media_play_pause" => "Play/Pause",
        "media_next" => "Next Track",
        "media_previous" => "Previous Track",
        "media_volume_up" => "Volume Up",
        "media_volume_down" => "Volume Down",
        "media_mute" => "Mute",
        _ => "",
    };
    if !named.is_empty() {
        return named.to_string();
    }
    if let Some(n) = key.strip_prefix("numpad_") {
        return format!("Num {n}");
    }
    key.to_uppercase()
}

fn physical(code: PhysicalKeyCode) -> Option<&'static str> {
    use PhysicalKeyCode::*;
    // Match physical US positions; KeyEvent::text / logical_key change with
    // layout and modifiers. Only names from the protocol's catalogue are used.
    macro_rules! names { ($($code:ident: $name:literal),* $(,)?) => {
        match code { $($code => Some($name),)* _ => None }
    }; }
    names! {
        KeyA:"a", KeyB:"b", KeyC:"c", KeyD:"d", KeyE:"e", KeyF:"f", KeyG:"g",
        KeyH:"h", KeyI:"i", KeyJ:"j", KeyK:"k", KeyL:"l", KeyM:"m", KeyN:"n",
        KeyO:"o", KeyP:"p", KeyQ:"q", KeyR:"r", KeyS:"s", KeyT:"t", KeyU:"u",
        KeyV:"v", KeyW:"w", KeyX:"x", KeyY:"y", KeyZ:"z",
        Digit0:"0", Digit1:"1", Digit2:"2", Digit3:"3", Digit4:"4", Digit5:"5",
        Digit6:"6", Digit7:"7", Digit8:"8", Digit9:"9",
        F1:"f1", F2:"f2", F3:"f3", F4:"f4", F5:"f5", F6:"f6", F7:"f7", F8:"f8", F9:"f9", F10:"f10",
        F11:"f11", F12:"f12", F13:"f13", F14:"f14", F15:"f15", F16:"f16", F17:"f17", F18:"f18", F19:"f19", F20:"f20",
        Space:"space", Enter:"return", Tab:"tab", Escape:"escape", Backspace:"backspace", Delete:"delete",
        ArrowLeft:"left", ArrowRight:"right", ArrowUp:"up", ArrowDown:"down", Home:"home", End:"end", PageUp:"pageup", PageDown:"pagedown",
        Minus:"minus", Equal:"equal", BracketLeft:"left_bracket", BracketRight:"right_bracket", Backslash:"backslash",
        Semicolon:"semicolon", Quote:"quote", Comma:"comma", Period:"period", Slash:"slash", Backquote:"grave",
        Numpad0:"numpad_0", Numpad1:"numpad_1", Numpad2:"numpad_2", Numpad3:"numpad_3", Numpad4:"numpad_4",
        Numpad5:"numpad_5", Numpad6:"numpad_6", Numpad7:"numpad_7", Numpad8:"numpad_8", Numpad9:"numpad_9",
        NumpadDecimal:"numpad_decimal", NumpadMultiply:"numpad_multiply", NumpadAdd:"numpad_plus", NumpadClear:"numpad_clear",
        NumpadDivide:"numpad_divide", NumpadEnter:"numpad_enter", NumpadSubtract:"numpad_minus", NumpadEqual:"numpad_equal",
        MediaPlayPause:"media_play_pause", MediaTrackNext:"media_next", MediaTrackPrevious:"media_previous",
        AudioVolumeUp:"media_volume_up", AudioVolumeDown:"media_volume_down", AudioVolumeMute:"media_mute",
    }
}
