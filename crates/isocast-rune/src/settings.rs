//! Settings owns a local draft. Only Apply and OK edit the setup; stream keys
//! have their own explicit save/remove commands and never enter a setup.
mod cover;
mod output;
mod patch;
mod stream;
mod video;

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::rc::Rc;
use std::str::FromStr;

use isocast_protocol::api::{Method, RequestPermissionsParams};
use isocast_protocol::devices::{PermissionAction, PermissionKind, PermissionsReport};
use isocast_protocol::hello::EngineOs;
use isocast_protocol::mic_watch::{
    AudioAlertsSettings, DEFAULT_DEAD_MIC_SECONDS, DEFAULT_SILENT_PROGRAM_SECONDS,
    MAX_ALERT_SECONDS,
};
use isocast_protocol::{CanvasId, PanLaw, Setup, SourceKind};
use rune::{El, ScrollSpec, col, el, row};

use crate::{App, desktop::PreviewPrefs, engine, kit, model};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Page {
    #[default]
    Output,
    Video,
    Audio,
    Stream,
    Cover,
    General,
    Advanced,
}

impl Page {
    fn name(self) -> &'static str {
        match self {
            Self::Output => "Recording",
            Self::Video => "Video",
            Self::Audio => "Audio",
            Self::Stream => "Stream",
            Self::Cover => "Cover",
            Self::General => "General",
            Self::Advanced => "Advanced",
        }
    }
}

#[derive(Clone, Copy)]
struct Link {
    name: &'static str,
    open: fn(&mut App),
}

#[derive(Default)]
pub struct State {
    generation: u64,
    library: Option<(String, String)>,
    page: Page,
    draft: Option<Draft>,
    applying: bool,
    error: String,
    leaving: Option<Link>,
    permissions: Option<PermissionsReport>,
    checking: bool,
}

struct Draft {
    base: Rc<Setup>,
    original_preview: PreviewPrefs,
    updates: bool,
    original_updates: bool,
    preview: PreviewPrefs,
    setup: Setup,
    // Unfinished input must survive rendering without putting e.g. a blank
    // width or an out-of-range quality into the engine's typed data.
    invalid: BTreeMap<String, (String, String, Page)>,
    device_picker: Option<String>,
    canvas: Option<CanvasId>,
    broadcast: stream::Editor,
}

impl Draft {
    fn new(base: Rc<Setup>, preview: PreviewPrefs) -> Self {
        let updates = crate::update::automatic();
        Self {
            original_preview: preview,
            updates,
            original_updates: updates,
            preview,
            setup: (*base).clone(),
            canvas: base.extra_canvas_ids().first().copied(),
            base,
            invalid: BTreeMap::new(),
            device_picker: None,
            broadcast: stream::Editor::default(),
        }
    }

    fn dirty(&self) -> bool {
        !self.invalid.is_empty()
            || self.setup != *self.base
            || self.preview != self.original_preview
            || self.updates != self.original_updates
    }
}

pub fn open(s: &mut App) {
    s.settings = State {
        generation: s.settings.generation.wrapping_add(1),
        library: library(s).map(|(collection, profile)| (collection.into(), profile.into())),
        draft: s
            .session
            .setup
            .clone()
            .map(|base| Draft::new(base, s.layout.preview)),
        ..State::default()
    };
    s.open_dialog("settings", "");
}

fn library(s: &App) -> Option<(&str, &str)> {
    let status = s.session.status.as_ref()?;
    Some((
        &status.collection.as_ref()?.id,
        &status.profile.as_ref()?.id,
    ))
}

// A profile switch can leave the same canvas and destination IDs in view.
// Don't send pending edits or credentials to that other profile.
fn can_write(s: &mut App) -> bool {
    if !s.connected() {
        s.settings.error = "Waiting for the engine to reconnect.".into();
        return false;
    }
    if let Some((collection, profile)) = &s.settings.library
        && library(s) != Some((collection.as_str(), profile.as_str()))
    {
        s.settings.error = "The profile or scene collection changed. Reopen Settings.".into();
        return false;
    }
    true
}

fn current(s: &App, generation: u64) -> bool {
    s.dialog == "settings" && s.settings.generation == generation
}

fn cancel(s: &mut App) {
    s.settings.draft = None;
    s.close_dialog();
}

fn leave(s: &mut App, link: Link) {
    if s.settings.applying {
        return;
    }
    if s.settings
        .draft
        .as_ref()
        .is_some_and(|d| d.dirty() || d.broadcast.has_input())
    {
        s.settings.leaving = Some(link);
    } else {
        s.settings.draft = None;
        (link.open)(s);
    }
}

fn page(s: &mut App, page: Page) {
    if s.settings.applying || s.settings.page == page {
        return;
    }
    s.settings.leaving = None;
    s.settings.page = page;
    if page == Page::Audio {
        s.load_devices();
    }
    if page == Page::General && s.settings.permissions.is_none() {
        permissions(s, Method::Permissions);
    }
}

fn apply(s: &mut App, close: bool) {
    let Some(d) = s.settings.draft.as_ref() else {
        return cancel(s);
    };
    if s.settings.applying || d.broadcast.busy {
        return;
    }
    if d.broadcast.has_input() {
        page(s, Page::Stream);
        s.settings.error = "Save the stream key or clear the key field first.".into();
        return;
    }
    if let Some(invalid_page) = d.invalid.values().next().map(|v| v.2) {
        page(s, invalid_page);
        return;
    }
    if !d.dirty() {
        if close {
            cancel(s);
        }
        return;
    }
    if !can_write(s) {
        return;
    }
    let Some(d) = &s.settings.draft else { return };
    let preview = d.preview;
    let updates = d.updates;
    let apply_preferences = move |s: &mut App| {
        s.layout.preview = preview;
        if crate::update::automatic_available() && crate::update::automatic() != updates {
            crate::update::set_automatic(updates);
        }
    };
    let patch = match patch::checked(d, &s.session) {
        Ok(Some(patch)) => patch,
        Ok(None) => {
            apply_preferences(s);
            if close {
                cancel(s);
            } else {
                s.settings.draft = s
                    .session
                    .setup
                    .clone()
                    .map(|base| Draft::new(base, preview));
                s.settings.error.clear();
            }
            return;
        }
        Err(why) => {
            s.settings.error = why;
            return;
        }
    };
    let generation = s.settings.generation;
    s.settings.applying = true;
    s.settings.error.clear();
    s.session.last_refusal = None;
    s.edit_then(patch, move |s, ok| {
        if !current(s, generation) {
            return;
        }
        s.settings.applying = false;
        if !ok {
            s.settings.error = s.session.last_refusal.take().unwrap_or_else(|| {
                "The engine couldn’t apply these settings. Your changes are still here.".into()
            });
            return;
        }
        apply_preferences(s);
        if close {
            cancel(s);
        } else if let Some(d) = s.settings.draft.as_mut() {
            d.original_preview = preview;
            d.original_updates = updates;
            // Keep the page and selection; Cancel now discards only later edits.
            if let Some(setup) = s.session.setup.clone() {
                d.setup = (*setup).clone();
                d.base = setup;
                d.broadcast.reconcile(&d.setup);
            } else {
                d.base = Rc::new(d.setup.clone());
            }
        }
        s.refresh_status();
    });
}

pub fn dialog(s: &App) -> Option<El> {
    if s.dialog != "settings" {
        return None;
    }
    let st = &s.settings;
    let height = (s.height - 144.0).clamp(260.0, 544.0);
    let mut main = col().w(0.0).grow(1.0).min_w(0.0).min_h(0.0);
    let mut footer = row().w_full().center_y().justify_end().gap(8.0);
    if let Some(d) = &st.draft {
        let body = match st.page {
            Page::Output => output::view(d),
            Page::Video => video::view(s, d),
            Page::Audio => audio(s, d),
            Page::Stream => stream::view(s, d),
            Page::Cover => cover::view(s, d),
            Page::General => general(s, d),
            Page::Advanced => advanced(s, d),
        };
        if let Some((key, (_, message, invalid_page))) = d.invalid.first_key_value() {
            let key = key.clone();
            let label = format!("{}: {message}", invalid_page.name());
            main = main.child(
                row()
                    .px(24.0)
                    .pt(10.0)
                    .center_y()
                    .gap(8.0)
                    .child(
                        kit::label(label)
                            .color(kit::danger_color())
                            .grow(1.0)
                            .shrink()
                            .wrap(),
                    )
                    .child(kit::quiet("settings/reset-input", "Undo input", move |s| {
                        edit(s, |d| {
                            d.invalid.remove(&key);
                        });
                    })),
            );
        } else if !st.error.is_empty() {
            main = main.child(
                col()
                    .key("settings/error")
                    .px(24.0)
                    .pt(10.0)
                    .max_h(84.0)
                    .scroll(ScrollSpec::default())
                    .child(
                        kit::label(&st.error)
                            .color(kit::danger_color())
                            .wrap_anywhere(),
                    ),
            );
        }
        main = main.child(
            col()
                .key(format!("settings/page/{}", st.page.name()))
                .h(0.0)
                .grow(1.0)
                .min_h(0.0)
                .scroll(ScrollSpec::default())
                .scroll_edge_fade(12.0)
                .child(body.px(24.0).pt(12.0).pb(20.0).gap(10.0).min_w(0.0)),
        );
        if let Some(link) = st.leaving {
            footer = footer
                .child(kit::label(format!("Discard changes and open {}?", link.name)).grow(1.0))
                .child(kit::button("settings/stay", "Stay", |s| {
                    s.settings.leaving = None
                }))
                .child(kit::danger(
                    "settings/discard",
                    "Discard and open",
                    move |s| {
                        s.settings.draft = None;
                        (link.open)(s);
                    },
                ));
        } else if st.applying || d.broadcast.busy {
            footer = footer.child(kit::muted(if st.applying {
                "Applying changes…"
            } else {
                "Updating stream key…"
            }));
        } else {
            footer = footer
                .child(output::summary(s, d).grow(1.0).min_w(0.0))
                .child(kit::button("settings/cancel", "Cancel", cancel));
            if d.dirty() {
                footer = footer.child(kit::button("settings/apply", "Apply", |s| apply(s, false)));
            }
            footer = footer.child(kit::primary("settings/ok", "OK", |s| apply(s, true)));
        }
    } else {
        main = main
            .center()
            .gap(12.0)
            .child(kit::muted(
                "Set up your first scene to edit recording settings.",
            ))
            .child(kit::primary(
                "settings/start",
                "Set Up Isocast…",
                crate::wizard::open,
            ));
        footer = footer.child(kit::button("settings/close", "Close", cancel));
    }
    let body = row()
        .h(height)
        .w_full()
        .min_h(0.0)
        .child(rail(st))
        .child(el().w(1.0).fill(kit::line()))
        .child(main);
    let body = if st.applying || st.draft.as_ref().is_some_and(|d| d.broadcast.busy) {
        body.inert()
    } else {
        body
    };
    let generation = st.generation;
    Some(
        kit::sheet("Settings", 860.0, body, footer).on_focus_within_change(
            move |s: &mut App, within, _| {
                // The shared close button and Escape dismiss the sheet directly.
                if !within && s.dialog != "settings" && s.settings.generation == generation {
                    s.settings.draft = None;
                }
            },
        ),
    )
}

fn rail(st: &State) -> El {
    let heading = |title| row().h(26.0).px(10.0).center_y().child(kit::muted(title));
    let tab = |p: Page| {
        let active = p == st.page;
        row()
            .key(format!("settings/tab/{}", p.name()))
            .h(30.0)
            .px(10.0)
            .center_y()
            .radius(6.0)
            .fill(if active {
                kit::selected()
            } else {
                kit::panel()
            })
            .hover_fill(if active {
                kit::selected()
            } else {
                kit::hover()
            })
            .role("tab")
            .label(p.name())
            .checked(active)
            .focusable(true)
            .tab_always(true)
            .press_on_return()
            .focus_ring(1.0, -1.0, kit::accent())
            .on_press(move |s: &mut App| page(s, p))
            .child(kit::label(p.name()).color(if active { kit::accent() } else { kit::ink() }))
    };
    let link = |name: &'static str, open: fn(&mut App)| {
        let link = Link { name, open };
        kit::quiet(
            format!("settings/open/{name}"),
            format!("{name}…"),
            move |s| leave(s, link),
        )
        .h(30.0)
        .justify_start()
        .px(10.0)
    };
    let mut list = col().gap(2.0).px(8.0).py(10.0);
    if st.draft.is_some() {
        list = list
            .child(heading("Recording"))
            .child(tab(Page::Output))
            .child(tab(Page::Video))
            .child(tab(Page::Audio))
            .child(heading("Broadcast"))
            .child(tab(Page::Stream))
            .child(tab(Page::Cover))
            .child(heading("System"))
            .child(tab(Page::General))
            .child(link("Hotkeys", crate::hotkeys::open))
            .child(tab(Page::Advanced));
    }
    list = list
        .child(link("Remote", crate::remote::open))
        .child(link("Diagnostics", crate::diagnostics::open));
    col()
        .key("settings/rail")
        .w(200.0)
        .min_h(0.0)
        .fill(kit::panel())
        .scroll(ScrollSpec::default())
        .role("navigation")
        .label("Settings pages")
        .child(list)
}

// Console inspector rows: compact bands one pixel apart, with the controls
// on the right and the group title above, as in the desktop sheets.
fn group(title: &str, rows: impl IntoIterator<Item = El>) -> El {
    group_with(title, None, rows)
}

fn group_with(title: &str, action: Option<El>, rows: impl IntoIterator<Item = El>) -> El {
    col()
        .min_w(0.0)
        .child(
            row()
                .min_h(32.0)
                .center_y()
                .justify_between()
                .child(kit::title(title))
                .children(action),
        )
        .child(col().min_w(0.0).gap(1.0).clip_rounded(6.0).children(rows))
}

fn band() -> El {
    row()
        .min_h(32.0)
        .min_w(0.0)
        .px(10.0)
        .py(3.0)
        .center_y()
        .gap(8.0)
        .fill(kit::control())
}

fn setting(label: &str, control: El) -> El {
    band()
        .child(kit::muted(label).w(146.0).wrap_anywhere())
        .child(
            row()
                .w(0.0)
                .grow(1.0)
                .min_w(0.0)
                .justify_end()
                .center_y()
                .child(control),
        )
}

fn hint(text: impl Into<String>) -> El {
    kit::muted(text).wrap_anywhere().pt(6.0)
}

fn edit(s: &mut App, f: impl FnOnce(&mut Draft)) {
    let st = &mut s.settings;
    if !st.applying
        && let Some(d) = &mut st.draft
        && !d.broadcast.busy
    {
        st.error.clear();
        st.leaving = None;
        f(d);
    }
}

// Keep an unfinished number visible until it is repaired, even if the
// control that would hide it is pressed.
fn change(s: &mut App, f: impl FnOnce(&mut Draft)) {
    edit(s, |d| {
        if d.invalid.is_empty() {
            f(d);
        }
    });
}

fn toggle(
    key: &str,
    label: impl Into<String>,
    on: bool,
    set: impl Fn(&mut Draft, bool) + 'static,
) -> El {
    band().child(
        kit::toggle(format!("settings/{key}"), label, on, move |s| {
            change(s, |d| set(d, !on))
        })
        .min_w(0.0)
        .shrink(),
    )
}

fn choice(
    key: impl Into<String>,
    name: impl Into<String>,
    selected: bool,
    action: impl Fn(&mut App) + 'static,
) -> El {
    let key: String = key.into();
    let name = name.into();
    row()
        .key(key)
        .min_h(25.0)
        .max_w_frac(1.0)
        .px(8.0)
        .center_y()
        .radius(5.0)
        .fill(if selected {
            kit::selected()
        } else {
            kit::inset()
        })
        .hover_fill(if selected {
            kit::selected()
        } else {
            kit::hover()
        })
        .role("button")
        .label(name.clone())
        .checked(selected)
        .focusable(true)
        .tab_always(true)
        .press_on_return()
        .focus_ring(1.0, -1.0, kit::accent())
        .on_press(action)
        .child(
            kit::label(name)
                .color(if selected { kit::accent() } else { kit::ink() })
                .truncate(),
        )
}

fn choices<T: Copy + PartialEq + 'static, L: Into<String>>(
    key: &str,
    selected: Option<T>,
    options: impl IntoIterator<Item = (T, L)>,
    set: impl Fn(&mut Draft, T) + 'static,
) -> El {
    let set = Rc::new(set);
    row()
        .min_w(0.0)
        .shrink()
        .flex_wrap()
        .justify_end()
        .gap(3.0)
        .children(options.into_iter().enumerate().map(|(i, (value, name))| {
            let set = set.clone();
            choice(
                format!("settings/{key}/{i}"),
                name,
                Some(value) == selected,
                move |s| change(s, |d| set(d, value)),
            )
        }))
}

fn number<T>(
    d: &Draft,
    key: &str,
    label: &str,
    value: T,
    bounds: RangeInclusive<T>,
    set: impl Fn(&mut Draft, T) + 'static,
) -> El
where
    T: FromStr + PartialOrd + std::fmt::Display + 'static,
{
    let key = key.to_string();
    let raw = d
        .invalid
        .get(&key)
        .map_or_else(|| value.to_string(), |(raw, _, _)| raw.clone());
    let message = format!(
        "{label}: enter a number from {} to {}.",
        bounds.start(),
        bounds.end()
    );
    let bad = d.invalid.contains_key(&key);
    let input = kit::field(format!("settings/{key}"), &raw, label, move |s, text| {
        let page = s.settings.page;
        edit(s, |d| {
            if let Ok(n) = text.trim().parse::<T>()
                && bounds.contains(&n)
                && !text.ends_with('.')
            {
                d.invalid.remove(&key);
                set(d, n);
            } else {
                d.invalid.insert(key.clone(), (text, message.clone(), page));
            }
        })
    })
    .label(label);
    let input = if bad {
        input.border(1.0, kit::danger_color())
    } else {
        input
    };
    row().w(88.0).child(input)
}

fn units(input: El, unit: &str) -> El {
    row()
        .center_y()
        .gap(6.0)
        .child(input)
        .child(kit::muted(unit))
}

fn size(width: El, height: El) -> El {
    row()
        .center_y()
        .gap(6.0)
        .child(width)
        .child(kit::muted("×"))
        .child(height)
        .child(kit::muted("px"))
}

fn general(s: &App, d: &Draft) -> El {
    let mut setup = vec![setting(
        "Name",
        kit::field("settings/name", &d.setup.name, "Setup name", |s, text| {
            edit(s, |d| d.setup.name = text)
        })
        .label("Setup name"),
    )];
    let status = s.session.status.as_ref();
    if let Some(file) = status.and_then(|x| x.setup_file.as_ref()) {
        setup.push(setting(
            "Kept in",
            kit::mono(file.path.display().to_string()).truncate_middle(),
        ));
    }
    setup.push(setting(
        "Configuration",
        kit::button("settings/wizard", "Setup Wizard…", |s| {
            leave(
                s,
                Link {
                    name: "Setup Wizard",
                    open: crate::wizard::open,
                },
            )
        }),
    ));
    let mut page = col().child(group("Setup", setup)).child(group(
        "Preview",
        vec![
            toggle(
                "snapping",
                "Snap sources to edges and center",
                d.preview.snapping,
                |d, on| d.preview.snapping = on,
            ),
            setting(
                "Snap distance (pt)",
                number(
                    d,
                    "snap-distance",
                    "Snap distance",
                    d.preview.distance,
                    1..=40,
                    |d, n| d.preview.distance = n,
                )
                .w(70.),
            ),
            setting(
                "Frame rate",
                choices(
                    "preview-rate",
                    Some(d.preview.limit_fps),
                    [(false, "Match canvas"), (true, "Up to 30 fps")],
                    |d, limit| d.preview.limit_fps = limit,
                ),
            ),
        ],
    ));
    if crate::update::available() {
        let mut rows = vec![setting(
            "Isocast",
            kit::button("settings/check-updates", "Check for Updates…", |_| {
                crate::update::check_now()
            }),
        )];
        if crate::update::automatic_available() {
            rows.push(toggle(
                "auto-updates",
                "Check for updates automatically",
                d.updates,
                |d, on| d.updates = on,
            ));
        }
        page = page.child(group("Updates", rows));
    }
    if engine::os() == EngineOs::Macos {
        let profile = status.and_then(|x| x.machine_profile.as_ref());
        let running = profile.is_some_and(|x| x.running);
        let mut rows = vec![
            band().child(
                kit::muted(profile.map_or("Not calibrated", |p| p.summary.as_str()))
                    .wrap_anywhere()
                    .shrink()
                    .grow(1.0),
            ),
        ];
        if engine::is_local() {
            rows.push(setting(
                "Silent self-test",
                kit::button(
                    "settings/calibrate",
                    if running {
                        "Cancel Calibration"
                    } else {
                        "Calibrate"
                    },
                    move |s| {
                        s.send(if running {
                            Method::MachineCancel
                        } else {
                            Method::MachineCalibrate
                        });
                    },
                ),
            ));
        }
        page = page.child(group("Machine Profile", rows));
    }
    let mut rows = vec![];
    if let Some(report) = &s.settings.permissions {
        for detail in &report.details {
            let kind = detail.permission;
            let label = match kind {
                PermissionKind::ScreenRecording => "Screen recording",
                PermissionKind::SystemAudio => "System audio",
                PermissionKind::Camera => "Camera",
                PermissionKind::Microphone => "Microphone",
            };
            let mut right = row()
                .center_y()
                .gap(8.0)
                .child(kit::label(detail.state.label()));
            if engine::is_local() && !s.settings.checking {
                let key = format!("settings/access/{}", kind.label());
                right = match detail.action {
                    PermissionAction::Request => {
                        right.child(kit::button(key, "Request…", move |s| {
                            permissions(
                                s,
                                Method::RequestPermissions(Some(RequestPermissionsParams {
                                    permission: Some(kind),
                                })),
                            )
                        }))
                    }
                    PermissionAction::OpenSettings if engine::os() != EngineOs::Linux => right
                        .child(kit::button(key, "Open Settings…", move |s| {
                            s.send(Method::OpenPermissionSettings { permission: kind })
                        })),
                    _ => right,
                };
            }
            rows.push(setting(label, right));
            if let Some(step) = &detail.next_step {
                rows.push(
                    band().child(kit::muted(step.as_str()).wrap_anywhere().shrink().grow(1.0)),
                );
            }
        }
    }
    let action = if s.settings.checking {
        kit::muted("Checking…")
    } else {
        kit::quiet("settings/access/check", "Check Access", |s| {
            permissions(s, Method::Permissions)
        })
    };
    page.child(group_with("Permissions", Some(action), rows))
}

fn permissions(s: &mut App, method: Method) {
    if s.settings.checking {
        return;
    }
    s.settings.checking = true;
    s.settings.error.clear();
    let generation = s.settings.generation;
    s.call(method, move |s, result| {
        if !current(s, generation) {
            return;
        }
        s.settings.checking = false;
        match result {
            Ok(v) => match serde_json::from_value(v) {
                Ok(report) => s.settings.permissions = Some(report),
                Err(_) => {
                    s.settings.error = "Couldn’t read the engine’s permissions report.".into()
                }
            },
            Err(err) => s.settings.error = err.message,
        }
    });
}

fn audio(s: &App, d: &Draft) -> El {
    let devices = s.session.devices.as_ref();
    let mut inputs = vec![];
    for source in &d.setup.sources {
        if let SourceKind::Microphone(mic) = &source.kind {
            inputs.push(device(
                d,
                Some(&source.id),
                model::source_name(source),
                &mic.device,
                devices
                    .into_iter()
                    .flat_map(|v| &v.microphones)
                    .map(|m| (m.id.as_str(), m.name.as_str(), m.default)),
            ));
        }
    }
    if inputs.is_empty() {
        inputs.push(band().child(kit::muted(
            "Add an Audio Input Capture in Sources to choose a microphone.",
        )));
    }
    let audio = &d.setup.audio;
    let alerts = audio.alerts;
    let after = |key: &str, label: &str, seconds: u32, set: fn(&mut AudioAlertsSettings, u32)| {
        row()
            .center_y()
            .gap(6.0)
            .child(kit::muted("after"))
            .child(units(
                number(
                    d,
                    key,
                    label,
                    seconds,
                    1..=MAX_ALERT_SECONDS,
                    move |d, n| set(&mut d.setup.audio.alerts, n),
                )
                .w(64.0),
                "s",
            ))
    };
    let timed = |line: El, seconds: u32, field: El| {
        if seconds > 0 {
            line.justify_between().child(field)
        } else {
            line
        }
    };
    let warn = group(
        "Warn Me When",
        [
            toggle(
                "alerts/talking",
                "I talk into a muted mic",
                alerts.talking_while_muted,
                |d, on| d.setup.audio.alerts.talking_while_muted = on,
            ),
            timed(
                toggle(
                    "alerts/dead",
                    "A mic has no sound at all",
                    alerts.dead_mic_seconds > 0,
                    |d, on| {
                        d.setup.audio.alerts.dead_mic_seconds =
                            if on { DEFAULT_DEAD_MIC_SECONDS } else { 0 }
                    },
                ),
                alerts.dead_mic_seconds,
                after(
                    "alerts/dead-after",
                    "Seconds without sound from a mic",
                    alerts.dead_mic_seconds,
                    |alerts, n| alerts.dead_mic_seconds = n,
                ),
            ),
            timed(
                toggle(
                    "alerts/silent",
                    "Viewers hear nothing",
                    alerts.silent_program_seconds > 0,
                    |d, on| {
                        d.setup.audio.alerts.silent_program_seconds = if on {
                            DEFAULT_SILENT_PROGRAM_SECONDS
                        } else {
                            0
                        }
                    },
                ),
                alerts.silent_program_seconds,
                after(
                    "alerts/silent-after",
                    "Seconds of silence",
                    alerts.silent_program_seconds,
                    |alerts, n| alerts.silent_program_seconds = n,
                ),
            ),
        ],
    )
    .child(hint("Only while you stream or record."));
    col()
        .child(group_with(
            "Audio Devices",
            Some(kit::quiet("settings/refresh", "Refresh Devices", |s| {
                s.load_devices()
            })),
            inputs,
        ))
        .child(
            group(
                "Monitoring and Balance",
                [
                    device(
                        d,
                        None,
                        "Monitoring device",
                        &audio.monitoring_device,
                        devices
                            .into_iter()
                            .flat_map(|v| &v.audio_outputs)
                            .map(|m| (m.id.as_str(), m.name.as_str(), m.default)),
                    ),
                    setting(
                        "Balance law",
                        choices(
                            "pan",
                            Some(audio.pan_law),
                            [
                                (PanLaw::Sine, "Sine"),
                                (PanLaw::Square, "Constant power"),
                                (PanLaw::Linear, "Linear"),
                            ],
                            |d, value| d.setup.audio.pan_law = value,
                        ),
                    ),
                ],
            )
            .child(hint(match audio.pan_law {
                PanLaw::Sine => "At half balance, the quieter side drops by 5.3 dB.",
                PanLaw::Square => "At half balance, the quieter side drops by 3 dB.",
                PanLaw::Linear => "At half balance, the quieter side drops by 6 dB.",
            })),
        )
        .child(warn)
}

fn device<'a>(
    d: &Draft,
    source: Option<&str>,
    label: &str,
    current: &str,
    devices: impl Iterator<Item = (&'a str, &'a str, bool)>,
) -> El {
    let key = source.map_or_else(|| "monitor".into(), |id| format!("mic/{id}"));
    let open = d.device_picker.as_deref() == Some(key.as_str());
    let mut options = vec![("default", "System default".to_owned())];
    for (id, name, default) in devices {
        if default {
            options[0].1 = format!("System default · {name}");
        }
        options.push((id, name.to_string()));
    }
    let selected = options
        .iter()
        .find(|(id, name)| *id == current || name == current);
    let text = selected.map_or_else(
        || format!("{current} · unavailable"),
        |(_, name)| name.clone(),
    );
    let id = key.clone();
    let row = setting(
        label,
        choice(
            format!("settings/{key}"),
            format!("{text}  ▾"),
            open,
            move |s| {
                edit(s, |d| {
                    d.device_picker = (!open).then(|| id.clone());
                })
            },
        )
        .grow(1.0)
        .shrink()
        .justify_between()
        .label(format!("{label}: {text}")),
    );
    let mut picker = col().gap(1.0).child(row);
    if open {
        for (id, name) in options {
            let active = id == current || name == current;
            let key = format!("settings/{key}/{id}");
            let source = source.map(str::to_owned);
            let id = id.to_owned();
            picker = picker.child(
                choice(key, name, active, move |s| {
                    change(s, |d| {
                        if let Some(source) = &source {
                            if let Some(mic) = d.setup.sources.iter_mut().find(|m| &m.id == source)
                                && let SourceKind::Microphone(mic) = &mut mic.kind
                            {
                                mic.device = id.clone();
                            }
                        } else {
                            d.setup.audio.monitoring_device = id.clone();
                        }
                        d.device_picker = None;
                    })
                })
                .h(28.0)
                .ml(154.0),
            );
        }
    }
    picker
}

fn advanced(s: &App, d: &Draft) -> El {
    let mut reconnect = vec![];
    if let Some(stream) = &d.setup.stream {
        let r = &stream.reconnect;
        reconnect.push(toggle(
            "reconnect",
            "Reconnect automatically",
            r.enabled,
            |d, on| {
                if let Some(stream) = &mut d.setup.stream {
                    stream.reconnect.enabled = on;
                }
            },
        ));
        if r.enabled {
            reconnect.push(setting(
                "Retry delay",
                units(
                    number(
                        d,
                        "retry-delay",
                        "Retry delay",
                        r.delay_seconds.unwrap_or(2),
                        1..=300,
                        |d, v| {
                            if let Some(stream) = &mut d.setup.stream {
                                stream.reconnect.delay_seconds = Some(v);
                            }
                        },
                    ),
                    "s",
                ),
            ));
            reconnect.push(setting(
                "Maximum retries",
                number(
                    d,
                    "retries",
                    "Maximum retries",
                    r.max_retries.unwrap_or(25),
                    0..=1000,
                    |d, v| {
                        if let Some(stream) = &mut d.setup.stream {
                            stream.reconnect.max_retries = Some(v);
                        }
                    },
                ),
            ));
        }
    } else {
        reconnect.push(band().child(kit::muted("Set up a stream on the main canvas first.")));
    }
    let g = &d.setup.governor;
    let mut quality = vec![toggle(
        "governor",
        "Adjust automatically under load",
        g.enabled,
        |d, on| d.setup.governor.enabled = on,
    )];
    let pin = |name: &str, path: String| {
        let key = format!("pin/{path}");
        toggle(&key, name, g.pinned(&path), move |d, on| {
            let pins = &mut d.setup.governor.pins;
            pins.retain(|p| p != &path);
            if on {
                pins.push(path.clone());
            }
        })
    };
    if g.enabled {
        quality.push(pin("Keep preview refresh rate", "preview.fps".into()));
        if !d.setup.extra_canvas_ids().is_empty() {
            quality.push(pin("Keep extra canvas frame rates", "vertical.fps".into()));
        }
        if d.setup.stream.is_some() {
            quality.push(pin(
                "Keep stream bitrate",
                "stream.video_bitrate_kbps".into(),
            ));
        }
        quality.push(toggle(
            "thin",
            "Allow ISO frame thinning",
            g.allow_iso_thinning,
            |d, on| d.setup.governor.allow_iso_thinning = on,
        ));
        if g.allow_iso_thinning {
            quality.push(pin("Keep all ISO frame rates", "recording.iso.fps".into()));
            if d.setup.recording.iso.enabled && !g.pinned("recording.iso.fps") {
                for id in &d.setup.recording.iso.sources {
                    if let Some(source) = d.setup.source(id) {
                        quality.push(pin(
                            &format!("Keep {} frame rate", model::source_name(source)),
                            format!("recording.iso.sources.{id}.fps"),
                        ));
                    }
                }
            }
        }
    }
    let mut auto = group("Automatic Quality", quality);
    if g.enabled {
        auto = auto.child(hint(
            "Frame thinning skips frames in the ISO files. Skipped frames can’t be recovered.",
        ));
        if let Some(now) = s
            .session
            .status
            .as_ref()
            .and_then(|x| x.governor.as_ref())
            .filter(|x| !x.reason.is_empty())
        {
            auto = auto.child(hint(format!("Now: {}", now.reason)));
        }
    }
    let mut content = col().child(group("Main Stream", reconnect)).child(auto);
    if engine::is_local() {
        let dev = d.setup.developer;
        let mut rows = vec![toggle(
            "developer",
            "Developer mode",
            dev.enabled,
            |d, on| d.setup.developer.enabled = on,
        )];
        if dev.enabled {
            let hours = [dev.auto_off_hours, d.base.developer.auto_off_hours]
                .into_iter()
                .find(|h| *h > 0)
                .unwrap_or(isocast_protocol::developer::DEFAULT_AUTO_OFF_HOURS);
            let unit = if hours == 1 { "hour" } else { "hours" };
            rows.push(toggle(
                "auto-off",
                format!("Turn off after {hours} {unit}"),
                dev.auto_off_hours > 0,
                move |d, on| d.setup.developer.auto_off_hours = if on { hours } else { 0 },
            ));
        }
        content = content.child(group("Developer", rows).child(hint(
            "Logs engine calls, debug messages and frame timing on this computer.",
        )));
    }
    content
}
