//! What viewers see and hear while covered, and the keys for it.
use super::{
    App, Draft, El, Link, choice, col, edit, group, hint, kit, leave, row, setting, toggle,
};
use crate::{cover, hotkeys, model};

pub(super) fn view(s: &App, d: &Draft) -> El {
    let setup = &d.setup;
    let current = setup.cover.scene.as_deref();
    let open = d.device_picker.as_deref() == Some("cover");
    let shown = current.map_or("Black", |id| {
        model::find_scene(setup, id).map_or(id, model::scene_name)
    });
    let mut picker = col().gap(1.0).child(setting(
        "Viewers see",
        choice(
            "settings/cover/scene",
            format!("{shown}  ▾"),
            open,
            move |s| edit(s, |d| d.device_picker = (!open).then(|| "cover".into())),
        )
        .grow(1.0)
        .shrink()
        .justify_between()
        .label(format!("Viewers see: {shown}")),
    ));
    if open {
        let option = |key: String, name: &str, id: Option<String>, active: bool| {
            choice(key, name, active, move |s| {
                edit(s, |d| {
                    d.setup.cover.scene = id.clone();
                    d.device_picker = None;
                })
            })
            .h(28.0)
            .ml(154.0)
        };
        picker = picker.child(option(
            "settings/cover/black".into(),
            "Black",
            None,
            current.is_none(),
        ));
        for scene in &setup.scenes {
            let name = model::scene_name(scene);
            let key = format!("settings/cover/scene/{}", scene.id);
            picker = picker.child(if cover::exposes(setup, scene) {
                option(key, &format!("{name} · shows a screen"), None, false)
                    .disabled(true)
                    .inert()
                    .opacity(0.4)
            } else {
                let active = current == Some(scene.id.as_str());
                option(key, name, Some(scene.id.clone()), active)
            });
        }
    }
    let keys = s
        .session
        .setup
        .as_deref()
        .and_then(|setup| hotkeys::chord(setup, "cover.toggle"));
    let hotkey = row()
        .center_y()
        .gap(8.0)
        .children(keys.as_ref().map(kit::label))
        .child(
            kit::button(
                "settings/cover/hotkey",
                if keys.is_some() {
                    "Change…"
                } else {
                    "Set…"
                },
                |s| {
                    leave(
                        s,
                        Link {
                            name: "Hotkeys",
                            open: hotkeys::open,
                        },
                    )
                },
            )
            .label("Cover hotkey")
            .fill(kit::chrome()),
        );
    let rows = [
        picker,
        toggle(
            "cover/mute",
            "Mute microphones",
            setup.cover.mute,
            |d, on| d.setup.cover.mute = on,
        ),
        setting("Hotkey", hotkey),
    ];
    col().child(group("Cover", rows)).child(hint(
        "ISO files and the replay buffer still hold what was on screen.",
    ))
}
