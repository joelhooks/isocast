//! Desktop shell for the same isocastd API as the CLI and the other desktop client.
#![cfg_attr(windows, windows_subsystem = "windows")]

mod alerts;
mod app;
mod canvas;
mod client;
mod compositor;
mod controls;
mod cover;
mod cues;
#[cfg(test)]
mod desk;
mod desktop;
mod diagnostics;
mod history;
mod hotkeys;
mod kit;
mod library;
mod mixer;
#[cfg(target_os = "macos")]
#[path = "../../isocast-ui/src/ns_string.rs"]
mod platform;
mod preview;
mod projectors;
mod properties;
mod remote;
mod scenes;
mod settings;
mod shows;
mod sources;
#[allow(dead_code, unused_imports)]
#[path = "../../isocast-ui/src/update.rs"]
mod update;
#[cfg(any(target_os = "macos", windows))]
mod update_host;
mod wizard;
#[cfg(target_os = "linux")]
mod x11_pick;
#[cfg(target_os = "linux")]
#[path = "../../isocast-platform-linux/src/x11_session.rs"]
mod x11_session;

// Share the toolkit-independent parts of the desktop client, including the
// actual RPC worker, watcher and session history. No Slint runtime or window.
#[allow(dead_code)]
#[path = "../../isocast-ui/src/clock.rs"]
mod clock;
#[allow(dead_code)]
#[path = "../../isocast-ui/src/daemon.rs"]
mod daemon;
#[allow(dead_code)]
#[path = "../../isocast-ui/src/engine.rs"]
mod engine;
#[allow(dead_code)]
#[path = "../../isocast-ui/src/model.rs"]
mod model;
#[allow(dead_code)]
#[path = "../../isocast-ui/src/session.rs"]
mod session;

use anyhow::{Context, Result, bail};
use app::App;
use rune::{AppSpec, CloseResponse, QuitResponse};

const FONTS: &[&[u8]] = &[
    include_bytes!("../../isocast-ui/ui/fonts/MonaSans-Regular.ttf"),
    include_bytes!("../../isocast-ui/ui/fonts/MonaSans-Light.ttf"),
    include_bytes!("../../isocast-ui/ui/fonts/MonaSans-Medium.ttf"),
    include_bytes!("../../isocast-ui/ui/fonts/MonaSans-SemiBold.ttf"),
    include_bytes!("../../isocast-ui/ui/fonts/HubotSans-Medium.ttf"),
    include_bytes!("../../isocast-ui/ui/fonts/MartianMono-ExtraLight.ttf"),
];

fn main() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        if std::env::var_os("WAYLAND_DISPLAY").is_some() && x11_session::x11_session() {
            // SAFETY: before Rune, logging or any worker threads start.
            unsafe { std::env::remove_var("WAYLAND_DISPLAY") };
        }
        if std::env::args().nth(1).as_deref() == Some("--x11-pick") {
            return x11_pick::run();
        }
    }
    #[cfg(windows)]
    if let Some(result) = update::command_line(&std::env::args().skip(1).collect::<Vec<_>>()) {
        return result;
    }
    isocast_client::set_default_by("app");
    let mut target = None;
    let mut projector = None;
    let mut state = None;
    let mut flags = Vec::new();
    let mut args = std::env::args().skip(1);
    let mut wait = 0;
    while let Some(arg) = args.next() {
        let mut value = || args.next().with_context(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--engine" => target = Some(value()?),
            "--projector" => projector = Some(value()?),
            "--state" => state = Some(value()?),
            "--wait-ms" => {
                wait = value()?
                    .parse::<u64>()
                    .context("--wait-ms expects milliseconds")?
                    .min(30_000)
            }
            "--snapshot" => flags.extend(["--snap".into(), value()?]),
            "--version" | "-V" => {
                println!("Isocast {} (Rune)", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "--help" | "-h" => {
                println!(
                    "isocast-rune [--engine TARGET] [--projector TARGET]\n\
                    Offscreen: --snapshot OUT.png [--size WxH] [--scale N] [--state PANEL] [--wait-ms MS]\n\
                    Rune: --tree OUT.json, --script INPUT.json, --at SECONDS\n\
                    Use ISOCAST_APP_TARGET=isocast-rune scripts/snapshot.sh for an isolated engine."
                );
                return Ok(());
            }
            _ => flags.push(arg),
        }
    }
    engine::select(target.as_deref())?;
    // Layout callbacks measure the canvas and dock widths. Run Rune's
    // zero-time layout passes before capturing even the very first frame.
    if flags
        .iter()
        .any(|arg| matches!(arg.as_str(), "--snap" | "--tree"))
        && !flags.iter().any(|arg| arg == "--settle")
    {
        flags.push("--settle".into());
    }
    // Rune tooling can send real input. Never replay a script or capture
    // diagnostics on the user's regular engine, including via a symlink.
    let headless = !flags.is_empty() || state.is_some();
    if headless {
        let socket = isocast_protocol::api::socket_path();
        let own = isocast_protocol::api::default_socket_path();
        let folder = |p: &std::path::Path| p.parent().and_then(|p| p.canonicalize().ok());
        let same_socket = socket
            .canonicalize()
            .ok()
            .is_some_and(|path| own.canonicalize().is_ok_and(|own| path == own));
        if !engine::is_local()
            || std::env::var_os("ISOCAST_SOCKET").is_none()
            || socket == own
            || same_socket
            || (socket.file_name() == own.file_name()
                && folder(&socket).is_some()
                && folder(&socket) == folder(&own))
        {
            bail!(
                "Rune tooling requires an isolated local ISOCAST_SOCKET. Use ISOCAST_APP_TARGET=isocast-rune scripts/snapshot.sh."
            );
        }
    }
    let spec = AppSpec {
        fonts: FONTS,
        families: ("Mona Sans", "Martian Mono"),
        min_size: Some(if projector.is_some() {
            (240., 135.)
        } else {
            (960., 620.)
        }),
        setup: Some(app::start),
        poll: Some(app::poll),
        on_key: Some(desktop::key),
        ..AppSpec::without_init("Isocast", (1280., 800.), desktop::view)
    };
    let mut window = spec
        .with_state(App::new(projector.as_deref(), headless, state, wait))
        .app_id("dev.isocast.Isocast")
        .args(flags)
        .settle_ready(std::time::Duration::from_secs(6), App::capture_ready)
        .compositor(preview::VideoCompositor::default())
        .on_key_capture(|s, event, tx| {
            s.quit == desktop::Quit::Idle && s.menu.is_none() && hotkeys::key(s, event, tx)
        })
        .on_key_up_capture(hotkeys::key_up)
        .on_modifiers(hotkeys::modifiers)
        .on_focus(hotkeys::focus)
        .media_keys()
        .on_quit(desktop::save)
        .on_close_request(|s, _| {
            if s.can_leave() {
                CloseResponse::Close
            } else {
                CloseResponse::Defer
            }
        })
        .on_quit_request(|s, _| {
            if s.can_leave() {
                QuitResponse::Quit
            } else {
                QuitResponse::Defer
            }
        });
    #[cfg(target_os = "linux")]
    {
        window = window.on_frame_drawn(|rt| rt.state.feeds.drawn());
    }
    if projector.is_none() {
        window = desktop::menus(window);
    } else {
        window = window.on_placement(projectors::placement);
    }
    #[cfg(windows)]
    {
        window = window.with_gpu(compositor::windows_gpu()?);
        // Normal quits bypass the return from try_run. Startup and display
        // errors still return, so keep the cleanup below for those paths.
        rune::fast_exit(update::cleanup);
    }
    let result = window.try_run().map_err(anyhow::Error::msg);
    #[cfg(windows)]
    update::cleanup();
    result
}
