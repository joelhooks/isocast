//! Window composition, menu actions and key routing shared by all desktop hosts.
mod layout;
mod menus;
mod quit;

pub(crate) use layout::below_stage;
pub use layout::{Layout, PreviewPrefs};
pub(crate) use layout::{path as prefs_path, read_prefs, write_prefs};
pub use menus::{key, menus};
pub use quit::Quit;

use rune::{Color, Cx, El, col, row};

use crate::{
    App, alerts, canvas, controls, cues, daemon::Link, diagnostics, history, hotkeys, kit, library,
    mixer, projectors, properties, remote, scenes, settings, shows, sources, wizard,
};

pub fn open_panel(s: &mut App, panel: &str) {
    match panel {
        "main" | "default" => {}
        "settings" => settings::open(s),
        "diagnostics" => diagnostics::open(s),
        "hotkeys" => hotkeys::open(s),
        "library" => library::open(s),
        "history" => history::open(s),
        "shows" => shows::open(s),
        "projectors" => projectors::open(s),
        "remote" => remote::open(s),
        "scenes" | "add-scene" => scenes::add(s),
        "sources" | "add-source" => sources::add(s),
        "wizard" => wizard::open(s),
        "studio" => s.set_studio(true),
        "record" => controls::record(s),
        _ => {
            if let Some(id) = panel.strip_prefix("properties:") {
                properties::open(s, id);
            } else {
                s.error(format!("Unknown panel: {panel}"));
            }
        }
    }
}

fn dialog(s: &App) -> Option<El> {
    if s.quit != Quit::Idle {
        return Some(quit::prompt(s));
    }
    if let Some(c) = &s.confirmation {
        let footer = row()
            .gap(6.)
            .justify_end()
            .child(kit::button("cancel", "Cancel", App::close_dialog))
            .child(kit::primary("confirm", "Confirm", |s| {
                if let Some(c) = s.confirmation.take() {
                    (c.action)(s);
                }
            }));
        return Some(kit::sheet(
            &c.title,
            420.,
            kit::label(&c.body).wrap().w_full(),
            footer,
        ));
    }
    match s.dialog.split(':').next()? {
        "settings" => settings::dialog(s),
        "controls" => controls::dialog(s),
        "scenes" => scenes::dialog(s),
        "sources" => sources::dialog(s),
        "properties" => properties::dialog(s),
        "mixer" => mixer::dialog(s),
        "wizard" => wizard::dialog(s),
        "remote" => remote::dialog(s),
        "projectors" => projectors::dialog(s),
        "library" => library::dialog(s),
        "history" => history::dialog(s),
        "cues" => cues::dialog(s),
        "shows" => shows::dialog(s),
        "hotkeys" => hotkeys::dialog(s),
        "diagnostics" => diagnostics::dialog(s),
        _ => None,
    }
}

fn connection(s: &App) -> El {
    let message = match s.session.link {
        Some(Link::Failed) => "Couldn’t connect to the engine",
        Some(Link::IdentityChanged) => "Engine identity changed",
        Some(Link::Mismatch) => "Engine update required",
        Some(Link::Disconnected) => "Reconnecting to the engine…",
        _ => "Connecting to the engine…",
    };
    let mut pane = col()
        .w_full()
        .grow(1.)
        .center()
        .gap(12.)
        .child(kit::title(message));
    if !s.session.link_error.is_empty() {
        pane = pane.child(kit::muted(&s.session.link_error).w(460.).wrap());
    }
    pane.child(kit::button("choose-engine", "Engines…", remote::open))
}

fn workspace(s: &App, cx: &mut Cx<App>) -> El {
    let (width, height) = cx.window_size();
    let mut body = col().key("workspace").w_full().h_full().fill(kit::chrome());
    if cfg!(target_os = "linux") {
        body = body.child(menus::bar(s));
    }
    if s.connected() {
        if s.session.setup.is_some() {
            body = body.child(
                col()
                    .key("stage")
                    .w_full()
                    .min_h(0.)
                    .grow(1.)
                    .clip_soft(0.)
                    .fill(kit::stage())
                    .child(canvas::view(s, cx)),
            );
            body = body.children(alerts::strip(s)).children(cues::strip(s));
            if s.layout.transport {
                body = body.child(controls::bar(s));
            }
            if let Some(strip) = layout::docks(s, width, height) {
                body = body.child(strip);
            }
            if s.layout.status {
                body = body.child(controls::status(s));
            }
        } else {
            body = body.child(
                col()
                    .grow(1.)
                    .w_full()
                    .center()
                    .gap(12.)
                    .child(kit::title("Set up Isocast"))
                    .child(kit::primary("setup", "Get Started", wizard::open))
                    .child(kit::quiet("profiles", "Open Profile…", library::open)),
            );
        }
    } else {
        body = body.child(connection(s));
    }
    if let Some(index) = s.menu {
        body = body.child(menus::dropdown(index, s));
    }
    body
}

pub fn view(s: &App, cx: &mut Cx<App>) -> El {
    s.kit.scope(cx, |cx| window(s, cx))
}

fn window(s: &App, cx: &mut Cx<App>) -> El {
    let mut root = if projectors::active(s) {
        projectors::view(s, cx)
    } else {
        workspace(s, cx)
    };
    let cover = s.cover.in_sheets().clone();
    if let Some(card) = cx.provide(&cover, |_| dialog(s)) {
        let id = if s.quit != Quit::Idle {
            "quit"
        } else if s.confirmation.is_some() {
            "confirmation"
        } else {
            &s.dialog
        };
        let surface = card
            .key(format!("dialog-{id}"))
            .role("dialog")
            .modal(false, App::close_dialog);
        root = root.child(
            col()
                .key("scrim")
                .absolute(0., 0.)
                .w_full()
                .h_full()
                .center()
                .fill(Color::BLACK.alpha(0.56))
                .child(surface),
        );
    }
    if let Some(notice) = &s.notice {
        let color = if notice.error {
            kit::danger_color()
        } else {
            kit::ink()
        };
        let close = kit::icon("dismiss-notice", "x", "Dismiss", |s| s.notice = None);
        let offer = notice.offer(&s.session).filter(|_| !s.busy_with_dialog());
        let offer = offer.map(|offer| {
            let run = offer.run.clone();
            kit::button("notice-offer", offer.label, move |s| run(s)).shrink_by(0.)
        });
        // Above the docks, or, with a sheet up, in the corner away from its
        // buttons.
        let sheet = s.busy_with_dialog();
        let above = if sheet || projectors::active(s) || !s.connected() {
            34.
        } else {
            layout::below_stage(s) + 10.
        };
        let side = Some(16.);
        let (left, right) = if sheet { (side, None) } else { (None, side) };
        let banner = row()
            .key("notice")
            .role("status")
            .pin(left, None, right, Some(above))
            .max_w(520.)
            .center_y()
            .justify_between()
            .fill(kit::header())
            .border(1., kit::line())
            .radius(6.)
            .px(12.)
            .py(6.)
            .gap(8.)
            .child(
                kit::label(&notice.message)
                    .max_w(if offer.is_some() { 380. } else { 448. })
                    .wrap()
                    .color(color),
            )
            .child(row().center_y().gap(8.).children(offer).child(close));
        root = root.child(banner);
    }
    root.on_layout(|s: &mut App, [_, _, w, h]| {
        s.width = w;
        s.height = h;
    })
}

pub fn save(s: &mut App, _: &mut rune::Tx) {
    if !s.headless
        && !projectors::active(s)
        && let Err(e) = s.layout.save()
    {
        eprintln!("Cannot save window layout: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rune::{Chrome, ChromeInsets, Env, Runtime};

    fn connected_app(projector: Option<&str>, studio: bool) -> App {
        let mut app = App::new(projector, true, None, 0);
        let setup = isocast_protocol::Setup::from_toml(include_str!(
            "../../../scripts/screenshots/offscreen.toml"
        ))
        .unwrap();
        let active = setup.scenes[0].id.clone();
        let staged = setup.scenes.get(1).unwrap_or(&setup.scenes[0]).id.clone();
        app.session
            .confirm(Some(serde_json::to_value(setup).unwrap()), 1);
        app.session.recompute();
        app.session.scene = Some(active);
        app.session.preview = studio.then_some(staged);
        app.session.studio = studio;
        app.session.loaded = true;
        app.session.link = Some(Link::Connected);
        app
    }

    fn settle(rt: &mut Runtime<App>) {
        rt.frame(0.);
        rt.settle_all();
        rt.frame(1. / 60.);
    }

    fn insets_with(leading: f32, trailing: f32) -> ChromeInsets {
        let mut insets = ChromeInsets::default();
        insets.leading = leading;
        insets.trailing = trailing;
        insets
    }

    #[test]
    fn stage_header_clears_window_controls_without_shifting_the_scene_title() {
        let inset = Chrome::DEFAULT.titlebar_inset();
        assert!(inset > 0.);
        for &(w, h) in &[(1280., 800.), (960., 620.)] {
            let mut rt = Runtime::new(connected_app(None, false), view, (w, h), Env::new(true, 1.));
            settle(&mut rt);

            let fmt0 = rt.presented("canvas:editor:format").unwrap().0;
            let name0 = rt.presented("canvas:editor:name").unwrap().0;
            let view0 = rt.presented("canvas:view").unwrap().0;
            assert!((fmt0[0] - 14.).abs() <= 0.5, "{w}x{h}: {fmt0:?}");
            assert!(
                (name0[0] + name0[2] / 2. - w / 2.).abs() <= 0.5,
                "{w}x{h}: {name0:?}"
            );
            assert!(
                (view0[0] + view0[2] - (w - 14.)).abs() <= 0.5,
                "{w}x{h}: {view0:?}"
            );

            // LTR macOS traffic lights: leading clears the buttons, title stays centered.
            rt.set_chrome_insets(insets_with(inset, 0.));
            settle(&mut rt);
            let fmt_ltr = rt.presented("canvas:editor:format").unwrap().0;
            let name_ltr = rt.presented("canvas:editor:name").unwrap().0;
            let view_ltr = rt.presented("canvas:view").unwrap().0;
            assert!(
                (fmt_ltr[0] - (inset + 14.)).abs() <= 0.5,
                "{w}x{h} LTR: {fmt_ltr:?}"
            );
            assert!(
                fmt_ltr[0] + fmt_ltr[2] <= name_ltr[0] + 0.5,
                "{w}x{h} LTR overlap"
            );
            assert!(
                (name_ltr[0] + name_ltr[2] / 2. - w / 2.).abs() <= 0.5,
                "{w}x{h} LTR: {name_ltr:?}"
            );
            assert!(
                (view_ltr[0] + view_ltr[2] - (w - 14.)).abs() <= 0.5,
                "{w}x{h} LTR: {view_ltr:?}"
            );

            // RTL macOS traffic lights: trailing clears the buttons, title stays centered.
            rt.set_chrome_insets(insets_with(0., inset));
            settle(&mut rt);
            let fmt_rtl = rt.presented("canvas:editor:format").unwrap().0;
            let name_rtl = rt.presented("canvas:editor:name").unwrap().0;
            let view_rtl = rt.presented("canvas:view").unwrap().0;
            assert!((fmt_rtl[0] - 14.).abs() <= 0.5, "{w}x{h} RTL: {fmt_rtl:?}");
            assert!(
                (name_rtl[0] + name_rtl[2] / 2. - w / 2.).abs() <= 0.5,
                "{w}x{h} RTL: {name_rtl:?}"
            );
            assert!(
                (view_rtl[0] + view_rtl[2] - (w - inset - 14.)).abs() <= 0.5,
                "{w}x{h} RTL: {view_rtl:?}"
            );

            // Full screen clears insets back to the resting margin.
            rt.set_chrome_insets(ChromeInsets::default());
            settle(&mut rt);
            let fmt_fs = rt.presented("canvas:editor:format").unwrap().0;
            assert!((fmt_fs[0] - 14.).abs() <= 0.5, "{w}x{h} FS: {fmt_fs:?}");
        }
    }

    #[test]
    fn studio_headers_and_multiview_tiles_clear_the_titlebar_band_when_controls_overlap() {
        let inset = Chrome::DEFAULT.titlebar_inset();

        // Short Studio window: header drops below the 28 pt titlebar band under chrome insets.
        let mut short = Runtime::new(
            connected_app(None, true),
            view,
            (1280., 620.),
            Env::new(true, 1.),
        );
        settle(&mut short);
        let head_plain = short.presented("canvas:editor:head").unwrap().0;
        // Linux draws the menu bar in the window, above the stage.
        assert!(
            cfg!(target_os = "linux") || head_plain[1] < 28.,
            "expected tight studio header: {head_plain:?}"
        );
        short.set_chrome_insets(insets_with(inset, 0.));
        settle(&mut short);
        let head_chrome = short.presented("canvas:editor:head").unwrap().0;
        assert!(
            head_chrome[1] >= 28.,
            "studio header overlapped traffic lights: {head_chrome:?}"
        );
        let editor_rect = short.presented("canvas:editor").unwrap().0;
        let targets = canvas::targets(&short.state);
        assert!(
            (targets[0].2 as f32 - editor_rect[3]).abs() <= 1.5,
            "targets must match inset slot"
        );

        // Tall Studio window: already well below 28 pt, so layout is unchanged.
        let mut tall = Runtime::new(
            connected_app(None, true),
            view,
            (1280., 800.),
            Env::new(true, 1.),
        );
        settle(&mut tall);
        let tall_plain = tall.presented("canvas:editor:head").unwrap().0;
        assert!(
            tall_plain[1] > 28.,
            "expected roomy studio header: {tall_plain:?}"
        );
        tall.set_chrome_insets(insets_with(inset, 0.));
        settle(&mut tall);
        assert_eq!(tall.presented("canvas:editor:head").unwrap().0, tall_plain);

        // Zooming the tall Studio window to Canvas (100%) still clears the 28 pt band.
        tall.click("canvas:zoom");
        settle(&mut tall);
        tall.click("canvas:menu:actual");
        settle(&mut tall);
        let zoomed = tall.presented("canvas:editor:head").unwrap().0;
        assert!(
            zoomed[1] >= 28.,
            "100% studio header overlapped traffic lights: {zoomed:?}"
        );

        // Windowed Multiview projector pushes top tiles below the 28 pt titlebar band.
        for &(w, h) in &[(1280., 720.), (640., 360.)] {
            let mut mv = Runtime::new(
                connected_app(Some("multiview"), false),
                view,
                (w, h),
                Env::new(true, 1.),
            );
            settle(&mut mv);
            assert!((mv.presented("projector-cell-0").unwrap().0[1] - 12.).abs() <= 0.5);
            mv.set_chrome_insets(insets_with(inset, 0.));
            settle(&mut mv);
            let cell = mv.presented("projector-cell-0").unwrap().0;
            assert!(
                cell[1] >= 28.,
                "multiview {w}x{h} overlapped traffic lights: {cell:?}"
            );
            mv.set_chrome_insets(ChromeInsets::default());
            settle(&mut mv);
            assert!((mv.presented("projector-cell-0").unwrap().0[1] - 12.).abs() <= 0.5);
        }
    }

    #[test]
    fn the_minimum_window_keeps_all_docks_and_the_record_control_reachable() {
        let mut app = App::new(None, true, None, 0);
        let setup = isocast_protocol::Setup::from_toml(include_str!(
            "../../../scripts/screenshots/offscreen.toml"
        ))
        .unwrap();
        app.session
            .confirm(Some(serde_json::to_value(setup).unwrap()), 1);
        app.session.recompute();
        app.session.loaded = true;
        app.session.link = Some(Link::Connected);
        let mut rt = Runtime::new(app, view, (960., 620.), Env::new(true, 1.));
        rt.frame(0.);
        rt.settle_all();
        rt.frame(1. / 60.);
        let (x, y) = rt.find("split-0-1").unwrap();
        let controls = rt.presented("controls").unwrap().0;
        assert!(controls[0] + controls[2] <= 960.);
        assert!(controls[1] + controls[3] <= 620.);
        let before = rt.presented("sources").unwrap().0;
        rt.pointer_move(x, y);
        rt.pointer_down(x, y);
        rt.pointer_move(x + 20., y);
        rt.frame(1. / 60.);
        rt.pointer_up(x + 20., y);
        rt.frame(1. / 60.);
        let after = rt.presented("sources").unwrap().0;
        assert!(after[0] > before[0] && after[2] < before[2]);
        assert_eq!(rt.presented("controls").unwrap().0, controls);
        let (rx, ry) = rt.find("controls-record").unwrap();
        assert!(rx > controls[0] && rx < 960. && ry > controls[1] && ry < 620.);
    }

    #[test]
    fn cancelling_a_confirmation_returns_to_the_previous_sheet() {
        let mut app = App::new(None, true, None, 0);
        app.confirm("Remove source?", "One scene uses it.", |s| s.exit = true);
        app.dialog = "settings".into();
        let mut rt = Runtime::new(app, view, (960., 620.), Env::new(true, 1.));
        rt.click("cancel");
        assert!(rt.state.confirmation.is_none());
        assert_eq!(rt.state.dialog, "settings");
        assert!(!rt.state.exit);
    }

    #[test]
    fn a_failed_stop_cannot_close_a_recording_window() {
        let mut app = App::new(None, true, None, 0);
        app.session.status =
            Some(serde_json::from_value(serde_json::json!({"state":"recording"})).unwrap());
        assert!(!app.can_leave());
        let mut rt = Runtime::new(app, view, (960., 620.), Env::new(true, 1.));
        // No worker is connected. A stop fails like a dropped RPC.
        rt.click("stop-quit");
        assert!(!rt.state.exit);
        assert!(rt.state.notice.as_ref().is_some_and(|n| n.error));
        rt.update(|s, _| assert!(!s.can_leave()));
        rt.click("keep-going");
        assert!(rt.state.exit);
    }
}
