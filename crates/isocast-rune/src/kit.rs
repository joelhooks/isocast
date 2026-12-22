//! Console controls. Sizes, type and colours follow isocast-ui/ui/theme.slint.

mod icons;

use std::{cell::Cell, collections::HashMap, rc::Rc};

use rune::{
    Align, Color, Cursor, Cx, El, Family, Provided, TextEdit, TextStyle, col, edit_access, el,
    provided, row, text, text_input,
};

use crate::App;

pub fn stage() -> Color {
    Color::srgb(0x080808)
}
pub fn inset() -> Color {
    Color::srgb(0x0b0b0b)
}
pub fn panel() -> Color {
    Color::srgb(0x141414)
}
pub fn header() -> Color {
    Color::srgb(0x1a1a1a)
}
pub fn chrome() -> Color {
    Color::srgb(0x1e1e1e)
}
pub fn line() -> Color {
    Color::srgb(0x242424)
}
pub fn control() -> Color {
    Color::srgb(0x2a2a2a)
}
pub fn hover() -> Color {
    Color::srgb(0x1f1f1f)
}
pub fn selected() -> Color {
    Color::srgb(0x28251b)
}
pub fn accent() -> Color {
    Color::srgb(0xf2c14e)
}
pub fn danger_color() -> Color {
    Color::srgb(0xff4d43)
}
pub fn onair() -> Color {
    Color::srgb(0x3dcb63)
}
pub fn ink() -> Color {
    Color::srgb(0xf5f5f5)
}
pub fn dim() -> Color {
    Color::srgb(0xbbbbbb)
}
/// A primary button's fill, and the text on it.
pub fn solid_fill() -> Color {
    Color::srgb(0xedb93e)
}
pub fn on_solid() -> Color {
    Color::srgb(0x1a1408)
}

const BODY: TextStyle = TextStyle::new(13.0, 300.0).lh(18.0);
const SMALL: TextStyle = TextStyle::new(12.0, 300.0).lh(16.0);
const BUTTON: TextStyle = TextStyle::new(13.0, 400.0).lh(18.0);
const HEADING: TextStyle = TextStyle::new(13.0, 500.0)
    .family(Family::Named("Hubot Sans"))
    .lh(18.0);
const MONO: TextStyle = TextStyle::new(11.0, 200.0).mono().lh(14.0);

pub fn label(value: impl Into<String>) -> El {
    text(value.into())
        .font(BODY)
        .color(ink())
        .align_y(Align::Center)
}

pub fn muted(value: impl Into<String>) -> El {
    text(value.into())
        .font(SMALL)
        .color(dim())
        .align_y(Align::Center)
}

pub fn title(value: impl Into<String>) -> El {
    let value = value.into();
    // The heading font's only zero has a bar through it, so a time looks
    // struck out. Numbers use the text font's.
    let digits: Vec<_> = value
        .char_indices()
        .filter(|(_, c)| c.is_ascii_digit())
        .map(|(at, _)| (at..at + 1, "Mona Sans"))
        .collect();
    label(value)
        .font(HEADING)
        .role("heading")
        .span_families(digits)
}

pub fn mono(value: impl Into<String>) -> El {
    label(value).font(MONO)
}

/// The engine's words as a sentence of their own.
pub fn sentence(text: &str) -> String {
    let mut chars = text.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

fn focusable(control: El) -> El {
    control
        .focusable(true)
        .focus_ring(2.0, 1.0, Color::srgb(0xf6d27a))
}

fn pressable(key: String, label: &str, action: impl Fn(&mut App) + 'static) -> El {
    focusable(row().key(key).role("button").label(label))
        .tab_always(true)
        .press_on_return()
        .cursor(Cursor::Pointer)
        .radius(6.0)
        .on_press(action)
}

enum Button {
    Secondary,
    Quiet,
    Primary,
    Danger,
}

fn action_button(
    key: String,
    label: String,
    action: impl Fn(&mut App) + 'static,
    kind: Button,
) -> El {
    let button = pressable(key, &label, action).center().h(28.0).px(14.0);
    let content = text(label).font(BUTTON).align(Align::Center).truncate();
    match kind {
        Button::Quiet => button
            .px(10.0)
            .hover_group()
            .hover_fill(hover())
            .press_fill(Color::srgb(0x343434))
            .child(content.color(dim()).group_color(ink())),
        Button::Primary => button
            .min_w(72.0)
            .fill(solid_fill())
            .hover_fill(Color::srgb(0xf3c552))
            .press_fill(Color::srgb(0xd9a52e))
            .child(
                content
                    .font(TextStyle::new(13.0, 500.0).lh(18.0))
                    .color(on_solid()),
            ),
        Button::Secondary | Button::Danger => button
            .fill(control())
            .hover_fill(Color::srgb(0x343434))
            .press_fill(Color::srgb(0x3e3e3e))
            .child(content.color(if matches!(kind, Button::Danger) {
                Color::srgb(0xff6f67)
            } else {
                ink()
            })),
    }
}

pub fn button(
    key: impl Into<String>,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    action_button(key.into(), label.into(), action, Button::Secondary)
}

pub fn quiet(
    key: impl Into<String>,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    action_button(key.into(), label.into(), action, Button::Quiet)
}

pub fn primary(
    key: impl Into<String>,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    action_button(key.into(), label.into(), action, Button::Primary)
}

pub fn danger(
    key: impl Into<String>,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    action_button(key.into(), label.into(), action, Button::Danger)
}

pub fn icon(
    key: impl Into<String>,
    icon: &str,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    let label = label.into();
    let Some(glyph) = icons::get(icon) else {
        return quiet(key, label, action);
    };
    let glyph = match icon {
        "drive-led" | "film-play" => rune::icon(glyph, 16.0).color(accent()),
        "plus-12" => rune::icon(glyph, 12.0).color(dim()).group_color(ink()),
        _ => rune::icon(glyph, 16.0).color(dim()).group_color(ink()),
    };
    pressable(key.into(), &label, action)
        .size(24.0, 24.0)
        .center()
        .help(label)
        .hover_group()
        .hover_fill(Color::srgb(0x343434))
        .press_fill(Color::srgb(0x3e3e3e))
        .child(glyph.a11y_hidden())
}

/// An icon on its own, beside words that say it.
pub fn glyph(name: &str, color: Color) -> El {
    icons::get(name)
        .map_or_else(el, |glyph| rune::icon(glyph, 16.0).color(color))
        .shrink_by(0.0)
        .a11y_hidden()
}

/// A button with an icon and a word.
pub fn labelled(
    key: impl Into<String>,
    glyph: &str,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    let label = label.into();
    pressable(key.into(), &label, action)
        .center()
        .h(28.0)
        .px(10.0)
        .gap(6.0)
        .fill(control())
        .hover_fill(Color::srgb(0x343434))
        .press_fill(Color::srgb(0x3e3e3e))
        .children(icons::get(glyph).map(|glyph| rune::icon(glyph, 16.0).color(dim()).a11y_hidden()))
        .child(
            text(label)
                .font(BUTTON)
                .color(ink())
                .truncate()
                .a11y_hidden(),
        )
}

/// [`solid`] where only the icon fits.
pub fn solid_icon(
    key: impl Into<String>,
    glyph: &str,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    let label = label.into();
    pressable(key.into(), &label, action)
        .center()
        .help(label)
        .fill(solid_fill())
        .hover_fill(Color::srgb(0xf3c552))
        .press_fill(Color::srgb(0xd9a52e))
        .children(
            icons::get(glyph).map(|glyph| rune::icon(glyph, 16.0).color(on_solid()).a11y_hidden()),
        )
}

/// The one that matters most: the colour of a primary button.
pub fn solid(
    key: impl Into<String>,
    glyph: &str,
    label: impl Into<String>,
    action: impl Fn(&mut App) + 'static,
) -> El {
    let label = label.into();
    pressable(key.into(), &label, action)
        .center()
        .gap(6.0)
        .fill(solid_fill())
        .hover_fill(Color::srgb(0xf3c552))
        .press_fill(Color::srgb(0xd9a52e))
        .children(
            icons::get(glyph).map(|glyph| rune::icon(glyph, 16.0).color(on_solid()).a11y_hidden()),
        )
        .child(
            text(label)
                .font(TextStyle::new(13.0, 600.0).lh(18.0))
                .color(on_solid())
                .truncate()
                .a11y_hidden(),
        )
}

pub fn toggle(
    key: impl Into<String>,
    label: impl Into<String>,
    checked: bool,
    action: impl Fn(&mut App) + 'static,
) -> El {
    let label = label.into();
    let mark = el().size(14.0, 14.0).radius(6.0).center().a11y_hidden();
    let mark = if checked {
        mark.fill(accent())
            .group_fill(Color::srgb(0xf6cd6a))
            .children(
                icons::get("check")
                    .map(|glyph| rune::icon(glyph, 12.0).color(Color::srgb(0x1a1408))),
            )
    } else {
        mark.fill(inset())
            .border(1.0, Color::srgb(0x707070))
            .group_border(dim())
    };
    let control = pressable(key.into(), &label, action)
        .role("checkbox")
        .checked(checked)
        .min_h(22.0)
        .center_y()
        .gap(8.0)
        .hover_group()
        .child(el().w(16.0).center().child(mark));
    if label.is_empty() {
        control
    } else {
        control.child(text(label).font(BODY).color(ink()).shrink().wrap())
    }
}

// A view receives strings, but Rune edits a persistent model. Share a read-only
// snapshot while composing; Rune's edit lens writes to the owning window's state.
#[derive(Clone, Default)]
pub struct State {
    fields: Rc<HashMap<Rc<str>, TextEdit>>,
}

impl State {
    pub fn scope<R>(&self, cx: &mut Cx<App>, view: impl FnOnce(&mut Cx<App>) -> R) -> R {
        if self.fields.is_empty() {
            return view(cx);
        }
        cx.provide(&Provided::new(self.clone()), view)
    }
}

fn editor(
    key: String,
    value: &str,
    placeholder: &str,
    secure: bool,
    change: impl Fn(&mut App, String) + 'static,
) -> El {
    let key: Rc<str> = key.into();
    let state = provided::<State>();
    let previous = state
        .as_ref()
        .and_then(|s| s.fields.get(&key))
        .filter(|edit| edit.is_secure() == secure);
    let mut seed = None;
    let model = match previous {
        Some(edit) if edit.text == value || edit.is_composing() => edit,
        Some(edit) => {
            // A controlled field may have reformatted the value. Preserve the
            // caret, active composition and history across that transformation.
            let updated = seed.insert(edit.clone());
            updated.amend_text(value);
            updated
        }
        None => {
            let initial = seed.insert(TextEdit::new(value));
            initial.set_secure(secure);
            initial
        }
    };
    let input = text_input(model, SMALL)
        .key(&key)
        .single_line()
        .label(if placeholder.is_empty() {
            key.as_ref()
        } else {
            placeholder
        })
        .placeholder(placeholder, Color::srgb(0x8f8f8f))
        .w_full()
        .shrink()
        .h(28.0)
        .min_h(28.0)
        .px(10.0)
        .align_y(Align::Center)
        .color(ink())
        .caret(ink(), Color::srgba(0xf2c14e40))
        .fill(inset())
        .radius(6.0)
        .border(1.0, if model.focused { accent() } else { control() })
        .hover_border(if model.focused {
            accent()
        } else {
            Color::srgb(0x444444)
        })
        .focus_border(accent())
        .cursor(Cursor::Text)
        .reveal_caret_on_focus(true);
    let input = if secure { input.secure() } else { input };

    // One view can receive several events (focus, pointer selection, typing)
    // before the next build. Seed once, never reset to the last rendered value.
    let seed = Cell::new(seed);
    let edit_key = key.clone();
    focusable(input)
        .focus_ring_always()
        .on_edit(edit_access(move |s: &mut App| {
            let edit = Rc::make_mut(&mut s.kit.fields)
                .entry(edit_key.clone())
                .or_default();
            if let Some(initial) = seed.take() {
                *edit = initial;
            }
            edit
        }))
        .on_input_change({
            let key = key.clone();
            move |s: &mut App, _| {
                if let Some(edit) = s.kit.fields.get(&key) {
                    let value = edit.text.clone();
                    change(s, value);
                }
            }
        })
        .on_focus_change(move |s: &mut App, focused, _| {
            if !focused {
                Rc::make_mut(&mut s.kit.fields).remove(&key);
            }
        })
}

pub fn field(
    key: impl Into<String>,
    value: &str,
    placeholder: &str,
    change: impl Fn(&mut App, String) + 'static,
) -> El {
    editor(key.into(), value, placeholder, false, change)
}

pub fn password(
    key: impl Into<String>,
    value: &str,
    placeholder: &str,
    change: impl Fn(&mut App, String) + 'static,
) -> El {
    editor(key.into(), value, placeholder, true, change)
}

pub fn dock_heading(title: &str) -> El {
    row()
        .h(32.0)
        .px(14.0)
        .center_y()
        .fill(header())
        .border_sides([0.0, 0.0, 1.0, 0.0], line())
        .child(
            text(title.to_owned())
                .font(TextStyle::new(12.0, 500.0).lh(16.0))
                .color(dim())
                .truncate()
                .a11y_hidden(),
        )
}

pub fn dock(title: &str, body: El, footer: El) -> El {
    dock_with(title, dock_heading(title), body, footer)
}

pub fn dock_with(title: &str, heading: El, body: El, footer: El) -> El {
    let toolbar = row()
        .h(34.0)
        .px(6.0)
        .center_y()
        .border_sides([1.0, 0.0, 0.0, 0.0], line())
        .child(footer.w_full());
    col()
        .key(format!("dock:{title}"))
        .role("region")
        .label(title)
        .w_full()
        .h_full()
        .shrink()
        .min_h(0.0)
        .clip_soft(0.0)
        .fill(panel())
        .child(heading)
        .child(body.w_full().grow(1.0).min_h(0.0).min_w(0.0))
        .child(toolbar)
}

pub fn sheet(heading: &str, width: f32, body: El, footer: El) -> El {
    let top = row()
        .center_y()
        .gap(12.0)
        .child(
            title(heading)
                .font(
                    TextStyle::new(15.0, 500.0)
                        .family(Family::Named("Hubot Sans"))
                        .lh(22.0),
                )
                .grow(1.0)
                .truncate()
                .help_when_truncated(heading),
        )
        .children(crate::cover::in_sheet())
        .child(icon("sheet:close", "x", "Close", App::close_dialog));
    col()
        .key("sheet")
        .role("dialog")
        .label(heading)
        .w(width)
        .max_w_frac(1.0)
        .max_h_frac(1.0)
        .padding(20.0)
        .gap(16.0)
        .fill(chrome())
        .radius(12.0)
        .border(1.0, Color::srgb(0x333333))
        .shadow(20.0, 60.0, Color::srgba(0x00000099))
        .child(top)
        .child(body.shrink().min_h(0.0))
        .child(row().center_y().justify_end().child(footer.shrink()))
}
