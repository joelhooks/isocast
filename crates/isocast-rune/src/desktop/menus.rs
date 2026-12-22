//! One action table for native Mac and Windows menus and the Linux menubar.
use rune::{El, Key, KeyEvent, MenuItem, Tx, col, row};

use crate::{
    App, canvas, cues, diagnostics, history, hotkeys, kit, library, projectors, properties, remote,
    scenes, settings, shows, sources, wizard,
};

type Entry = (&'static str, fn(&mut App));
type Menu = (&'static str, &'static [Entry]);

fn recordings(s: &mut App) {
    let Some(setup) = &s.session.setup else {
        s.toast("Set up a recording folder in Settings first.");
        return;
    };
    let path = std::path::Path::new(&setup.recording.folder);
    if !crate::engine::is_local() {
        s.toast(format!("Recordings on the engine: {}", path.display()));
    } else if !path.is_dir() {
        s.toast("The recording folder will be created when recording starts.");
    } else if let Err(e) = rune::open_path(path) {
        s.error(format!("Couldn’t open the recording folder: {e}"));
    }
}

fn selected(s: &mut App) {
    let id = s
        .session
        .selected(|_, chain| chain.last()?.source.clone())
        .flatten();
    if let Some(id) = id {
        properties::open(s, &id);
    } else {
        s.toast("Select a source to edit its properties.");
    }
}

const MENUS: &[Menu] = &[
    (
        "File",
        &[
            ("Show Recordings", recordings),
            ("Past Shows…", shows::open),
            ("Add Scene…", scenes::add),
            ("Add Source…", sources::add),
            ("Profiles and Scene Collections…", library::open),
            ("Engines…", remote::open),
            ("Settings…", settings::open),
        ],
    ),
    (
        "Edit",
        &[
            ("Undo", App::undo),
            ("Redo", App::redo),
            ("History…", history::open),
            ("Source Properties…", selected),
            ("Remove Selected Source", sources::delete_selected),
        ],
    ),
    (
        "View",
        &[
            ("Studio Mode", |s| s.set_studio(!s.session.studio)),
            ("Projectors and Multiview…", projectors::open),
            ("Source Toolbar", |s| s.layout.transport ^= true),
            ("Status Bar", |s| s.layout.status ^= true),
        ],
    ),
    (
        "Docks",
        &[
            ("Lock Docks", |s| s.layout.locked ^= true),
            ("Reset Docks", |s| s.layout.reset_docks()),
            ("Scenes", |s| s.layout.visible[0] ^= true),
            ("Sources", |s| s.layout.visible[1] ^= true),
            ("Audio Mixer", |s| s.layout.visible[2] ^= true),
            ("Scene Transitions", |s| s.layout.visible[3] ^= true),
            ("Controls", |s| s.layout.visible[4] ^= true),
        ],
    ),
    (
        "Tools",
        &[
            ("Auto-Configuration Wizard…", wizard::open),
            ("Add Cue…", cues::open),
            ("Permissions…", |s| {
                s.open_dialog("wizard:permissions", "")
            }),
            ("Hotkeys…", hotkeys::open),
            ("Diagnostics and Recovery…", diagnostics::open),
        ],
    ),
];

fn run(s: &mut App, action: fn(&mut App)) {
    s.menu = None;
    if s.dialog.is_empty() && s.confirmation.is_none() && s.quit == super::Quit::Idle {
        action(s);
    }
}

pub fn menus(mut app: rune::App<App>) -> rune::App<App> {
    if !cfg!(target_os = "linux") {
        for &(name, entries) in MENUS {
            for &(label, action) in entries {
                app = app
                    .menu_item(MenuItem::with_action(label, move |s, _| run(s, action)).menu(name));
            }
        }
    }
    app
}

const ITEM_WIDTH: f32 = 54.;
const BAR_HEIGHT: f32 = 26.;

pub fn bar(s: &App) -> El {
    let mut bar = row()
        .key("menu")
        .role("menubar")
        .w_full()
        .h(BAR_HEIGHT)
        .fill(kit::chrome());
    for (index, &(title, _)) in MENUS.iter().enumerate() {
        let mut button = kit::quiet(format!("menu-{index}"), title, move |s| {
            s.menu = Some(index);
        })
        .w(ITEM_WIDTH)
        .px(5.)
        .h(BAR_HEIGHT);
        if s.menu == Some(index) {
            button = button.fill(kit::hover());
        }
        bar = bar.child(button);
    }
    bar
}

pub fn dropdown(index: usize, s: &App) -> El {
    let (title, entries) = MENUS[index];
    let mut menu = col()
        .key("dropdown")
        .label(title)
        .role("menu")
        .absolute(ITEM_WIDTH * index as f32, BAR_HEIGHT)
        .w(254.)
        .fill(kit::header())
        .padding(4.)
        .radius(4.)
        .border(1., kit::line())
        .modal(true, |s: &mut App| s.menu = None);
    for (n, &(label, action)) in entries.iter().enumerate() {
        let checked = match (title, n) {
            ("View", 0) => s.session.studio,
            ("View", 2) => s.layout.transport,
            ("View", 3) => s.layout.status,
            ("Docks", 0) => s.layout.locked,
            ("Docks", i) if i >= 2 => s.layout.visible[i - 2],
            _ => false,
        };
        let line = row()
            .key(format!("menu-{index}-{n}"))
            .w_full()
            .h(27.)
            .px(8.)
            .label(label)
            .role("menuitem")
            .center_y()
            .hover_fill(kit::hover())
            .on_press(move |s: &mut App| run(s, action))
            .child(kit::label(label))
            .child(rune::el().grow(1.));
        menu = menu.child(if checked {
            line.child(kit::label("✓"))
        } else {
            line
        });
    }
    menu
}

pub fn key(s: &mut App, e: &KeyEvent, tx: &mut Tx) -> bool {
    if projectors::active(s) {
        if e.key == Key::Escape {
            tx.close_window();
            return true;
        }
        return false;
    }
    if s.confirmation.is_some() || s.quit != super::Quit::Idle || tx.text_focused() {
        return false;
    }
    if !s.dialog.is_empty() || s.menu.is_some() {
        return false;
    }
    if e.is_command('z') && !e.mods.shift {
        s.undo();
    } else if e.is_command('z') || e.is_command('y') {
        s.redo();
    } else if e.is_command(',') {
        settings::open(s);
    } else if e.is_command('n') && e.mods.shift {
        scenes::add(s);
    } else if e.is_command('a') && e.mods.shift {
        sources::add(s);
    } else if e.mods.is_empty() && matches!(e.key, Key::Delete | Key::Backspace) {
        sources::delete_selected(s);
    } else if e.key == Key::Escape && s.session.selection.is_some() {
        s.select("");
    } else {
        return canvas::key(s, e);
    }
    true
}
