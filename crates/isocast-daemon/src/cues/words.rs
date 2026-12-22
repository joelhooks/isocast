//! Cues in words, as the plan is read to a person: names instead of ids and
//! times on this computer's clock.

use std::time::Duration;

use chrono::{DateTime, Local, NaiveTime, TimeZone, Utc};
use isocast_protocol::cues::{Cue, CueAction, CueWhen, MAX_AHEAD_SECONDS};
use isocast_protocol::hotkeys::Arguments;
use isocast_protocol::{CanvasId, SceneItem, Setup, SourceKind};

/// `M:SS`, or `H:MM:SS` from an hour, as countdowns show it.
pub(super) fn length(time: Duration) -> String {
    let seconds = time.as_millis().div_ceil(1000) as u64;
    match (seconds / 3600, seconds / 60 % 60, seconds % 60) {
        (0, m, s) => format!("{m}:{s:02}"),
        (h, m, s) => format!("{h}:{m:02}:{s:02}"),
    }
}

/// A time as people here read it, with the date unless it is today.
fn clock(at: DateTime<Local>, now: DateTime<Local>) -> String {
    if at.date_naive() == now.date_naive() {
        at.format("%H:%M:%S").to_string()
    } else {
        at.format("%H:%M:%S on %-d %B").to_string()
    }
}

pub(super) fn scene(setup: &Setup, id: &str) -> String {
    let Some((index, scene)) = setup.scenes.iter().enumerate().find(|(_, s)| s.id == id) else {
        return "the selected scene".into();
    };
    scene
        .name
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map_or_else(
            || format!("scene {}", index + 1),
            |name| format!("{name:?}"),
        )
}

fn source(setup: &Setup, id: &str) -> String {
    let Some(source) = setup.source(id) else {
        return "the selected source".into();
    };
    let name = source
        .name
        .as_deref()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or(&source.id);
    format!("{name:?}")
}

/// Only the labels this cue needs. If a target disappears, keep saying
/// which one it was without keeping a copy of the setup.
#[derive(Default)]
pub(super) struct Names {
    pub scene: String,
    pub source: String,
    pub guard: String,
    pub countdown: String,
}

impl Names {
    pub fn of(setup: &Setup, cue: &Cue) -> Self {
        fn item<'a>(items: &'a [SceneItem], id: &str) -> Option<&'a SceneItem> {
            items.iter().find_map(|i| {
                if i.key() == Some(id) {
                    Some(i)
                } else {
                    item(&i.children, id)
                }
            })
        }
        let mut names = Self::default();
        match cue.action.arguments() {
            Ok(Arguments::Scene(args)) => names.scene = scene(setup, &args.scene),
            Ok(Arguments::Source(args)) => names.source = source(setup, &args.source),
            Ok(Arguments::Item(args)) => {
                names.scene = scene(setup, &args.scene);
                let target = setup
                    .scenes
                    .iter()
                    .find(|s| s.id == args.scene)
                    .and_then(|s| item(&s.items, &args.item));
                names.source = match target {
                    Some(i) if let Some(id) = &i.source => source(setup, id),
                    Some(i) if let Some(id) = &i.scene => scene(setup, id),
                    _ => "the selected item".into(),
                };
            }
            _ => {}
        }
        if let Some(id) = &cue.only_if_scene {
            names.guard = scene(setup, id);
        }
        if let CueWhen::CountdownEnds(id) = &cue.when {
            names.countdown = source(setup, id);
        }
        names
    }
}

/// The scenes that show source `id`, nested scenes included.
pub(super) fn scenes_showing<'a>(setup: &'a Setup, id: &str, cue: &Cue) -> Vec<&'a str> {
    let arguments = cue.action.arguments();
    let canvases = match arguments.as_ref().ok().and_then(super::canvas_of) {
        Some(canvas) => vec![canvas],
        None => setup.canvas_ids(),
    };
    setup
        .scenes
        .iter()
        .filter(|scene| {
            canvases
                .iter()
                .any(|&canvas| scene.shown_sources_on(&setup.scenes, canvas).contains(&id))
        })
        .map(|scene| scene.id.as_str())
        .collect()
}

/// How long source `id` counts down, if it is a countdown.
pub(super) fn countdown(setup: &Setup, id: &str) -> Option<Duration> {
    match &setup.source(id)?.kind {
        SourceKind::Text(text) => text
            .countdown_seconds
            .map(|seconds| Duration::from_secs(seconds.into())),
        _ => None,
    }
}

fn on(canvas: CanvasId) -> String {
    if canvas.is_main() {
        String::new()
    } else {
        format!(" on the {canvas} canvas")
    }
}

/// What an action does: `switch to "Live"`.
pub(super) fn action(names: &Names, action: &CueAction) -> String {
    let Ok(arguments) = action.arguments() else {
        return action.action.clone();
    };
    match (action.action.as_str(), arguments) {
        ("scene.preview", Arguments::Scene(args)) => {
            format!("put {} in the preview{}", names.scene, on(args.canvas))
        }
        (_, Arguments::Scene(args)) => {
            format!("switch to {}{}", names.scene, on(args.canvas))
        }
        (_, Arguments::Take(args)) => format!("put the preview on air{}", on(args.canvas)),
        (_, Arguments::TakeWith(args)) => format!(
            "put the preview on air{} with a {} transition",
            on(args.canvas),
            args.transition.kind.label()
        ),
        (_, Arguments::Transition(args)) => {
            format!(
                "make {} the default transition",
                args.transition.kind.label()
            )
        }
        ("audio.mute", Arguments::Source(_)) => format!("mute {}", names.source),
        (_, Arguments::Source(_)) => format!("unmute {}", names.source),
        (id, Arguments::Item(_)) => format!(
            "{} {} in {}",
            if id == "item.hide" { "hide" } else { "show" },
            names.source,
            names.scene
        ),
        (_, Arguments::Marker(args)) => format!("add the marker {:?}", args.label),
        (_, Arguments::Stream(args)) => format!("end the stream{}", on(args.canvas)),
        (id, Arguments::Replay(args)) => format!(
            "{}{}",
            match id {
                "replay.start" => "start the replay buffer",
                "replay.stop" => "stop the replay buffer",
                _ => "save the replay",
            },
            on(args.canvas)
        ),
        (_, Arguments::Screenshot(args)) => {
            format!("save a picture of the program to {}", args.path.display())
        }
        ("recording.start", _) => "start recording".into(),
        ("recording.stop", _) => "stop recording".into(),
        ("recording.pause", _) => "pause the recording".into(),
        ("recording.resume", _) => "resume the recording".into(),
        ("recording.split", _) => "start a new take".into(),
        ("cover.on", _) => "cover the program".into(),
        (id, _) => id.into(),
    }
}

/// When a cue is expected to fire.
pub(super) enum Expected {
    /// In this long.
    In(Duration),
    /// This long after its countdown next starts.
    AfterStart(Duration),
    /// Skipped in this long, unless its countdown is back on air.
    Lost(Duration),
    /// Its countdown isn't one any more, or isn't there.
    Unknown,
}

/// Countdown `id` as people know it, with the scenes that show it: `the
/// countdown in "Starting soon"`, by name only if there are several.
pub(super) fn the_countdown(setup: &Setup, id: &str, cue: &Cue, names: &Names) -> String {
    let several = setup
        .sources
        .iter()
        .filter(|source| countdown(setup, &source.id).is_some())
        .count()
        > 1;
    let name = if several || countdown(setup, id).is_none() {
        format!(" {}", names.countdown)
    } else {
        String::new()
    };
    match scenes(setup, id, cue) {
        Some(scenes) => format!("the countdown{name} in {scenes}"),
        None => format!("the countdown{name}"),
    }
}

/// The names of the scenes that show source `id`, if any do.
pub(super) fn scenes(setup: &Setup, id: &str, cue: &Cue) -> Option<String> {
    let names: Vec<String> = scenes_showing(setup, id, cue)
        .into_iter()
        .map(|id| scene(setup, id))
        .collect();
    (!names.is_empty()).then(|| names.join(" or "))
}

/// The whole cue in words.
pub(super) fn cue(
    setup: &Setup,
    cue: &Cue,
    names: &Names,
    expected: &Expected,
    now: DateTime<Local>,
) -> String {
    let time = |left: Duration| {
        let at = now + chrono::Duration::from_std(left).unwrap_or_default();
        format!("{} (in {})", clock(at, now), length(left))
    };
    let mut what = action(names, &cue.action);
    if cue.only_if_scene.is_some() {
        what.push_str(&format!(", only if {} is on air", names.guard));
    }
    let sentence = match (&cue.when, expected) {
        (CueWhen::CountdownEnds(id), expected) => {
            let ends = format!("When {} ends", the_countdown(setup, id, cue, names));
            match expected {
                Expected::In(left) => format!(
                    "{ends}, at {}, {what}, unless the show has moved on by then.",
                    time(*left)
                ),
                Expected::AfterStart(whole) => format!(
                    "{ends}, {} after it next goes on air, {what}, unless the show has moved on \
                     by then.",
                    length(*whole)
                ),
                Expected::Lost(left) => format!(
                    "{ends}, {what}. It is off air now: this is skipped at {} unless it comes \
                     back.",
                    time(*left)
                ),
                Expected::Unknown => format!("{ends}, {what}."),
            }
        }
        (_, Expected::In(left) | Expected::AfterStart(left) | Expected::Lost(left)) => {
            format!("At {}, {what}.", time(*left))
        }
        (_, Expected::Unknown) => format!("At {}, {what}.", time(Duration::ZERO)),
    };
    match &cue.label {
        Some(label) => format!("{label}: {sentence}"),
        None => sentence,
    }
}

/// `when.at` as a moment within the next 24 hours: RFC 3339, or a time of
/// day here.
pub(super) fn parse_at(text: &str, now: DateTime<Local>) -> Result<DateTime<Utc>, String> {
    let of_day = ["%H:%M", "%H:%M:%S"]
        .iter()
        .find_map(|format| NaiveTime::parse_from_str(text, format).ok());
    if let Some(time) = of_day {
        // Today's, or tomorrow's once that has passed. A time the clocks
        // skip that day doesn't exist; one they repeat means the first.
        let today = now.date_naive();
        return [today, today + chrono::Days::new(1)]
            .into_iter()
            .filter_map(|day| Local.from_local_datetime(&day.and_time(time)).earliest())
            .find(|at| *at > now)
            .map(|at| at.to_utc())
            .ok_or_else(|| {
                format!("there is no {text} on this computer's clock today or tomorrow")
            });
    }
    let at = DateTime::parse_from_rfc3339(text).map_err(|_| {
        format!(
            "{text:?} isn't a time: give RFC 3339 with its offset, like \"{}\", or a time of day \
             on the engine computer's clock, like \"20:00\"",
            now.to_rfc3339_opts(chrono::SecondsFormat::Secs, false)
        )
    })?;
    let ahead = at.signed_duration_since(now);
    let allowed = "give a time in the next 24 hours";
    match ahead.to_std() {
        Err(_) => Err(format!(
            "that was {} ago (it is {} now); {allowed}",
            length((-ahead).to_std().unwrap_or_default()),
            now.to_rfc3339_opts(chrono::SecondsFormat::Secs, false)
        )),
        Ok(ahead) if ahead > Duration::from_secs(MAX_AHEAD_SECONDS.into()) => Err(format!(
            "that is {} hours ahead; {allowed}",
            ahead.as_secs() / 3600
        )),
        Ok(_) => Ok(at.to_utc()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn at_takes_a_moment_or_a_time_of_day_within_a_day() {
        let now = Local.with_ymd_and_hms(2026, 6, 15, 19, 30, 0).unwrap();
        let read = |text: &str| parse_at(text, now).map(|at| at.with_timezone(&Local));
        let day = |day, h, m, s| Local.with_ymd_and_hms(2026, 6, day, h, m, s).unwrap();
        assert_eq!(read("20:00"), Ok(day(15, 20, 0, 0)));
        assert_eq!(read("19:30:05"), Ok(day(15, 19, 30, 5)));
        assert_eq!(read("19:29"), Ok(day(16, 19, 29, 0)));
        let moment = day(16, 1, 0, 0);
        assert_eq!(read(&moment.to_utc().to_rfc3339()), Ok(moment));
        for (text, expected) in [
            (day(15, 19, 27, 0).to_rfc3339(), "3:00 ago"),
            (day(17, 19, 30, 0).to_rfc3339(), "48 hours ahead"),
            ("2026-06-15T20:00:00".into(), "with its offset"),
            ("8pm".into(), "isn't a time"),
        ] {
            let error = read(&text).unwrap_err();
            assert!(error.contains(expected), "{text}: {error}");
        }
    }

    #[test]
    fn lengths_read_like_the_countdown() {
        for (ms, expected) in [
            (300_000, "5:00"),
            (299_001, "5:00"),
            (4_000, "0:04"),
            (3_725_000, "1:02:05"),
        ] {
            assert_eq!(length(Duration::from_millis(ms)), expected);
        }
    }
}
