//! What viewers miss and nobody would notice from here: something about the
//! sound, or a source on the program that stopped. The engine decides when
//! that begins and ends; until then it stays in sight under the program.
use std::collections::HashSet;
use std::time::Instant;

use isocast_protocol::api::{NO_VIDEO_FRAMES, SourceRun, SourceStatus, Status};
use isocast_protocol::mic_watch::{AudioAlert, AudioAlertKind, AudioAlertState};
use isocast_protocol::virtual_camera::{Target, VirtualCameraState};
use isocast_protocol::{CanvasId, Setup, Source, SourceKind};
use rune::{El, TextStyle, col, el, row};

use crate::controls::{programs, recording, stream_on, warning};
use crate::{App, clock, cover, kit, mixer, model};

const ROW: f32 = 36.;
/// The docks mark every source; this many fit under the program.
const MOST: usize = 3;

type Key = (AudioAlertKind, String, String);

#[derive(Default)]
pub struct State {
    /// By when each was raised, so the next one shows again.
    dismissed: HashSet<Key>,
    /// Stopped sources whose line was dismissed, until they are back.
    let_go: HashSet<String>,
    /// When the last event came. A status asked for before that is older.
    heard: Option<Instant>,
}

fn key(alert: &AudioAlert) -> Key {
    (alert.kind, alert.source.clone(), alert.since.clone())
}

/// An `audio_alert` event.
pub fn changed(s: &mut App, alert: AudioAlert, state: AudioAlertState) {
    s.alerts.heard = Some(clock::now());
    let Some(status) = s.session.status.as_mut() else {
        return;
    };
    let list = &mut status.audio_alerts;
    list.retain(|x| x.kind != alert.kind || x.source != alert.source);
    if state == AudioAlertState::Raised {
        list.push(alert);
    }
    tidy(s);
}

/// `status` was asked for at `asked`; an event since then knows better.
pub fn read(state: &State, old: Option<&Status>, status: &mut Status, asked: Instant) {
    if state.heard.is_some_and(|at| at >= asked)
        && let Some(old) = old
    {
        status.audio_alerts = old.audio_alerts.clone();
    }
}

pub fn tidy(s: &mut App) {
    let list = s.session.status.as_ref().map(|x| &x.audio_alerts);
    let now: HashSet<_> = list.into_iter().flatten().map(key).collect();
    s.alerts.dismissed.retain(|old| now.contains(old));
    let running = &s.session.running;
    s.alerts
        .let_go
        .retain(|id| running.get(id).is_some_and(stopped));
}

fn stopped(run: &SourceStatus) -> bool {
    match run.state {
        SourceRun::Failed | SourceRun::WaitingForPermission => true,
        SourceRun::Running => run.warning.as_deref() == Some(NO_VIDEO_FRAMES),
        SourceRun::Opening | SourceRun::Paused => false,
    }
}

/// What the outputs running now show, and what is placed where a program can
/// hear it (which only matters for sound that follows the scene).
#[derive(Default)]
struct Air<'a> {
    seen: Vec<&'a str>,
    heard: Vec<&'a str>,
    /// Whether a program goes out or is kept: a virtual camera has no sound.
    sound: bool,
}

/// The engine draws each canvas in its own arrangement. Covered, whatever an
/// output showed, it shows its canvas's cover.
fn on_air<'a>(s: &'a App, setup: &'a Setup) -> Air<'a> {
    let find = |id: Option<&'a String>| id.and_then(|id| model::find_scene(setup, id));
    let cover = cover::on(s);
    let program = |canvas| match cover {
        Some(cover) => find(cover.scene.as_ref()),
        None => find(s.session.scene_on(canvas)).or_else(|| setup.scenes.first()),
    };
    let mut air = Air::default();
    for canvas in programs(s) {
        air.sound = true;
        if let Some(scene) = program(canvas) {
            air.seen
                .extend(scene.video_sources_on(&setup.scenes, canvas));
            air.heard
                .extend(scene.shown_sources_on(&setup.scenes, canvas));
        }
    }
    let camera = s.session.vcam.as_ref();
    if let Some(camera) = camera.filter(|x| x.state == VirtualCameraState::Running) {
        let camera = &camera.settings;
        let canvas = camera.target_canvas().unwrap_or(CanvasId::Main);
        let scene = match camera.target {
            Target::Source if cover.is_none() => {
                air.seen.extend(camera.source.as_deref());
                None
            }
            Target::Scene if cover.is_none() => find(camera.scene.as_ref()),
            Target::Preview if cover.is_none() => find(s.session.preview_on(canvas)),
            _ => program(canvas),
        };
        if let Some(scene) = scene {
            air.seen
                .extend(scene.video_sources_on(&setup.scenes, canvas));
        }
    } else if !air.sound
        && let Some(live) = s.session.status.as_ref().and_then(|x| x.live.as_ref())
    {
        // Nobody is watching and no program is kept: the sources' own files
        // are all there will be.
        air.seen
            .extend(live.files.iter().map(|x| x.source.as_str()));
    }
    air
}

/// The sources that have stopped where someone should see or hear them.
fn lost(s: &App) -> Vec<(&Source, String)> {
    let Some(setup) = s.session.setup.as_deref() else {
        return Vec::new();
    };
    let air = on_air(s, setup);
    let mix = &setup.recording.program.audio;
    let mut lost = Vec::new();
    for src in &setup.sources {
        let id = src.id.as_str();
        let (wanted, stopped_what) = match src.kind {
            SourceKind::Camera(_)
            | SourceKind::Display(_)
            | SourceKind::Window(_)
            | SourceKind::Application(_)
            | SourceKind::Media(_)
            | SourceKind::Browser(_)
            | SourceKind::TestPattern(_) => (air.seen.contains(&id), "stopped sending pictures"),
            SourceKind::Microphone(_) => (
                air.sound
                    && mix.contains(&src.id)
                    && src.audio.in_program()
                    && !src.audio.muted
                    && !cover::mutes(s, id)
                    && (!src.audio.follow_scene || air.heard.contains(&id))
                    && mark(s, id).is_none(),
                "stopped sending sound",
            ),
            _ => continue,
        };
        let Some(run) = s
            .session
            .running
            .get(id)
            .filter(|run| wanted && stopped(run))
        else {
            continue;
        };
        let why = run.error.as_deref().unwrap_or_default();
        let gone = ["disconnected", "no camera matches", "no microphone matches"]
            .iter()
            .any(|words| why.contains(words))
            && !why.contains("already used");
        let what = match run.state {
            SourceRun::WaitingForPermission if run.needs_pick => {
                "is waiting for you to choose a screen or window"
            }
            SourceRun::WaitingForPermission => "is waiting for permission",
            _ if gone => "is disconnected",
            _ => stopped_what,
        };
        // The engine opens a failed source again every few seconds, but not a
        // screen or window that a recording is showing.
        let screen = matches!(
            src.kind,
            SourceKind::Display(_) | SourceKind::Window(_) | SourceKind::Application(_)
        );
        let retried = run.state == SourceRun::Failed && !(screen && recording(s));
        let more = if retried { ". Trying again." } else { "" };
        lost.push((src, format!("{} {what}{more}", model::source_name(src))));
    }
    lost
}

fn active(s: &App) -> impl Iterator<Item = &AudioAlert> {
    let status = s.session.status.as_ref();
    status.into_iter().flat_map(|x| &x.audio_alerts)
}

fn shown(s: &App) -> impl Iterator<Item = &AudioAlert> {
    active(s)
        .filter(|alert| !s.alerts.dismissed.contains(&key(alert)))
        .take(MOST)
}

/// The words on a source's mixer strip, and the short ones.
pub fn mark(s: &App, id: &str) -> Option<[&'static str; 2]> {
    active(s)
        .find(|alert| alert.source == id)
        .and_then(|alert| match alert.kind {
            AudioAlertKind::TalkingWhileMuted => Some(["You’re talking", "Talking"]),
            AudioAlertKind::DeadMic => Some(["No sound"; 2]),
            AudioAlertKind::SilentProgram => None,
        })
}

pub fn height(s: &App) -> f32 {
    rows(s).len() as f32 * ROW
}

/// A line with room for a button after `text`, and the cross that ends it.
fn line(id: &str, text: &str, button: Option<El>, dismiss: impl Fn(&mut App) + 'static) -> El {
    row()
        .key(id)
        .role("alert")
        .label(text)
        .w_full()
        .h(ROW)
        .px(14.)
        .gap(10.)
        .center_y()
        .fill(warning().alpha(0.14))
        .border_sides([1., 0., 0., 0.], kit::stage())
        .child(kit::glyph("warning", warning()))
        .child(
            kit::label(text)
                .font(TextStyle::new(13., 500.).lh(18.))
                .shrink()
                .min_w(0.)
                .truncate()
                .help_when_truncated(text)
                .a11y_hidden(),
        )
        .children(button)
        .child(el().grow(1.))
        .child(kit::icon(format!("{id}:dismiss"), "x", "Dismiss", dismiss).shrink_by(0.))
}

fn alert_row(s: &App, alert: &AudioAlert) -> El {
    let src = s
        .session
        .setup
        .as_deref()
        .and_then(|setup| setup.source(&alert.source));
    let name = src.map_or(alert.source.as_str(), model::source_name);
    let text = match alert.kind {
        AudioAlertKind::TalkingWhileMuted => format!("You’re talking, but {name} is muted"),
        AudioAlertKind::DeadMic => format!("No sound from {name}"),
        AudioAlertKind::SilentProgram if stream_on(s) => "Viewers hear nothing".into(),
        AudioAlertKind::SilentProgram => "The recording has no sound".into(),
    };
    let id = format!("alert:{}:{}", alert.kind.as_str(), alert.source);
    // Held muted by a key, or by the scene, there is no switch to press.
    let unmute = (alert.kind == AudioAlertKind::TalkingWhileMuted
        && src.is_some_and(|src| src.audio.muted))
    .then(|| {
        let source = alert.source.clone();
        kit::button(format!("{id}:unmute"), "Unmute", move |s| {
            mixer::unmute(s, &source)
        })
        .label(format!("Unmute {name}"))
        .h(26.)
        .shrink_by(0.)
    });
    let gone = key(alert);
    line(&id, &text, unmute, move |s| {
        s.alerts.dismissed.insert(gone.clone());
    })
}

fn rows(s: &App) -> Vec<El> {
    let lost = lost(s)
        .into_iter()
        .filter(|(src, _)| !s.alerts.let_go.contains(&src.id));
    shown(s)
        .map(|alert| alert_row(s, alert))
        .chain(lost.map(|(src, text)| {
            let id = src.id.clone();
            line(&format!("alert:stopped:{id}"), &text, None, move |s| {
                s.alerts.let_go.insert(id.clone());
            })
        }))
        .take(MOST)
        .collect()
}

pub fn strip(s: &App) -> Option<El> {
    let rows = rows(s);
    (!rows.is_empty()).then(|| {
        col()
            .key("alerts")
            .w_full()
            .shrink_by(0.)
            .fill(kit::chrome())
            .children(rows)
    })
}
