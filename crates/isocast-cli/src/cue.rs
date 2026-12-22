//! `isocast cue`: actions the engine runs by itself at a time, after a
//! while, or when an on-screen countdown ends. Thin client of `cue_*`.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use isocast_protocol::CanvasId;
use isocast_protocol::api::Method;
use isocast_protocol::cues::{
    Cue, CueAction, CueCancelParams, CueHoldParams, CueList, CueOutcome, CueSetParams, CueWhen,
    FinishedCue,
};
use serde_json::{Value, json};

use crate::client::Client;

#[derive(clap::Subcommand)]
pub enum CueCommand {
    /// Queue an action for the engine to run by itself, once: when an
    /// on-screen countdown ends, after a while, or at a time. You can close
    /// everything but the engine. Take the show live when Starting soon's
    /// countdown hits 0:00, unless you already did:
    ///
    ///   isocast cue set --when-countdown-ends countdown --switch live
    ///
    /// With --dry-run, nothing is set and the whole plan is printed in
    /// order. Several at once: --file plan.json.
    #[command(verbatim_doc_comment)]
    Set(Box<SetArgs>),
    /// The waiting cues in order, and what became of the latest ones.
    List {
        #[arg(long)]
        json: bool,
    },
    /// Cancel a waiting cue, or all of them.
    Cancel {
        /// The cue's id.
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        id: Option<String>,
        /// Cancel every waiting cue, whoever set it.
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
    },
    /// Hold every cue: nothing fires until `cue release`. Times and
    /// countdowns keep running, and a cue whose moment comes meanwhile is
    /// skipped, never fired late.
    Hold {
        #[arg(long)]
        json: bool,
    },
    /// Let the cues still waiting fire again.
    Release {
        #[arg(long)]
        json: bool,
    },
}

#[derive(clap::Args)]
#[command(group(clap::ArgGroup::new("when").required(true)
    .args(["when_countdown_ends", "after", "at", "file"])))]
#[command(group(clap::ArgGroup::new("what").required(true).args(["switch", "action", "file"])))]
pub struct SetArgs {
    /// A name to cancel or replace it by (lowercase letters, digits and
    /// dashes). Made from the action if absent, like switch-live.
    #[arg(conflicts_with = "file")]
    id: Option<String>,
    /// When this countdown reaches 0:00 on air: the id of a text source
    /// with countdown_seconds. Skipped if the show has moved on by then.
    #[arg(long, value_name = "SOURCE")]
    when_countdown_ends: Option<String>,
    /// After this long: 90, 90s, 5m, 1h30m or 5:00.
    #[arg(long, value_name = "TIME", value_parser = parse_length)]
    after: Option<u32>,
    /// At this time in the next 24 hours: 20:00 or 20:00:30 on the engine
    /// computer's clock, or RFC 3339 (2026-12-21T20:00:00+01:00).
    #[arg(long, value_name = "TIME")]
    at: Option<String>,
    /// Put this scene (its id) on air, with its usual transition.
    #[arg(long, value_name = "SCENE")]
    switch: Option<String>,
    /// Which canvas --switch switches: main, or one that doesn't follow it.
    #[arg(long, value_parser = crate::parse_canvas, default_value = "main", requires = "switch")]
    canvas: CanvasId,
    /// Or another action, like audio.unmute or recording.stop (`isocast
    /// hotkeys actions` lists them; a cue can't start a stream or toggle).
    #[arg(long = "do", value_name = "ACTION")]
    action: Option<String>,
    /// The --do action's arguments as JSON, like '{"source":"mic"}'.
    #[arg(long, value_name = "JSON", requires = "action")]
    args: Option<String>,
    /// Only if this scene is on air at that moment.
    #[arg(long, value_name = "SCENE", conflicts_with = "file")]
    only_if_scene: Option<String>,
    /// What people see it called.
    #[arg(long, conflicts_with = "file")]
    label: Option<String>,
    /// Several cues from a JSON file ("-" for stdin): a list of
    /// {"id", "when", "do"}, as cue_set takes them.
    #[arg(long, value_name = "FILE")]
    file: Option<PathBuf>,
    /// Replace waiting cues with the same ids, which is refused otherwise.
    #[arg(long)]
    replace: bool,
    /// Set nothing: check it and print the whole plan as it would be.
    #[arg(long)]
    dry_run: bool,
    /// Who sets it, shown beside the cue.
    #[arg(long, value_name = "NAME", default_value = "cli")]
    by: String,
    #[arg(long)]
    json: bool,
}

/// `90`, `90s`, `5m`, `1h30m` or `5:00`, in seconds.
fn parse_length(text: &str) -> Result<u32, String> {
    let bad = || format!("{text:?} isn't a length of time; give 90, 90s, 5m, 1h30m or 5:00");
    let number = |digits: &str| digits.parse::<u32>().map_err(|_| bad());
    let mut total: u32 = 0;
    if text.contains(':') {
        for part in text.split(':') {
            let next = total.checked_mul(60).ok_or_else(bad)?;
            total = next.checked_add(number(part)?).ok_or_else(bad)?;
        }
        return Ok(total);
    }
    let mut rest = text;
    while !rest.is_empty() {
        let end = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        let value = number(&rest[..end])?;
        let mut after = rest[end..].chars();
        let unit = match after.next() {
            Some('h') => 3600,
            Some('m') => 60,
            Some('s') | None => 1,
            Some(_) => return Err(bad()),
        };
        let part = value.checked_mul(unit).ok_or_else(bad)?;
        total = total.checked_add(part).ok_or_else(bad)?;
        rest = after.as_str();
    }
    if text.is_empty() {
        Err(bad())
    } else {
        Ok(total)
    }
}

fn read_cues(file: &PathBuf) -> Result<Vec<Cue>> {
    let text = if file.as_os_str() == "-" {
        std::io::read_to_string(std::io::stdin())?
    } else {
        std::fs::read_to_string(file).with_context(|| file.display().to_string())?
    };
    let value: Value = serde_json::from_str(&text).context("the cues aren't JSON")?;
    let cues = match value {
        Value::Array(_) => json!({ "cues": value }),
        value => value,
    };
    let params: CueSetParams =
        isocast_protocol::located::from_value(&cues).map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(params.cues)
}

/// An id for an action given without one: `switch-live`, `audio-mute-mic`.
fn made_id(action: &str, args: &Value) -> String {
    let subject = ["scene", "source", "item"]
        .iter()
        .find_map(|key| args.get(key).and_then(Value::as_str));
    let name = match (action, subject) {
        ("scene.switch", Some(scene)) => format!("switch-{scene}"),
        (action, Some(subject)) => format!("{action}-{subject}"),
        (action, None) => action.into(),
    };
    name.to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .take(64)
        .collect()
}

pub fn run(command: CueCommand) -> Result<ExitCode> {
    let by = Some("cli".to_string());
    let (method, json) = match command {
        CueCommand::Set(args) => {
            let json = args.json;
            (Method::CueSet(Box::new(params(*args)?)), json)
        }
        CueCommand::List { json } => (Method::CueList, json),
        CueCommand::Cancel { id, all, json } => {
            (Method::CueCancel(CueCancelParams { id, all, by }), json)
        }
        CueCommand::Hold { json } => (Method::CueHold(CueHoldParams { on: true, by }), json),
        CueCommand::Release { json } => (Method::CueHold(CueHoldParams { on: false, by }), json),
    };
    let listing = matches!(method, Method::CueList);
    let list: CueList = Client::connect_or_launch()?.call(method)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&list)?);
        return Ok(ExitCode::SUCCESS);
    }
    println!("{}", list.text);
    for note in &list.notes {
        println!("Note: {note}");
    }
    if listing && !list.recent.is_empty() {
        println!("Over (the latest; --json has more):");
        for cue in list.recent.iter().rev().take(8).rev() {
            println!("  {}", over(cue));
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn params(args: SetArgs) -> Result<CueSetParams> {
    let cues = match &args.file {
        Some(file) => read_cues(file)?,
        None => {
            let when = match (args.when_countdown_ends, args.after, args.at) {
                (Some(source), None, None) => CueWhen::CountdownEnds(source),
                (None, Some(seconds), None) => CueWhen::AfterSeconds(seconds),
                (None, None, Some(at)) => CueWhen::At(at),
                _ => bail!("give one of --when-countdown-ends, --after and --at"),
            };
            let action = match (args.switch, args.action) {
                (Some(scene), None) => CueAction {
                    action: "scene.switch".into(),
                    args: if args.canvas.is_main() {
                        json!({ "scene": scene })
                    } else {
                        json!({ "scene": scene, "canvas": args.canvas })
                    },
                },
                (None, Some(action)) => CueAction {
                    action,
                    args: match &args.args {
                        Some(args) => {
                            serde_json::from_str(args).context("--args: expected a JSON object")?
                        }
                        None => json!({}),
                    },
                },
                _ => bail!("give one of --switch and --do"),
            };
            vec![Cue {
                id: args
                    .id
                    .unwrap_or_else(|| made_id(&action.action, &action.args)),
                when,
                action,
                only_if_scene: args.only_if_scene,
                label: args.label,
            }]
        }
    };
    Ok(CueSetParams {
        cues,
        dry_run: args.dry_run,
        replace: args.replace,
        by: Some(args.by),
    })
}

/// A finished cue on one line.
pub(crate) fn over(cue: &FinishedCue) -> String {
    let outcome = match cue.outcome {
        CueOutcome::Fired => "fired",
        CueOutcome::Failed => "failed",
        CueOutcome::Skipped => "skipped",
        CueOutcome::Cancelled => "cancelled",
    };
    let late = match cue.late_ms {
        Some(ms) => format!(", {ms} ms after its moment"),
        None => String::new(),
    };
    let why = match &cue.why {
        Some(why) => format!(": {why}"),
        None => String::new(),
    };
    format!(
        "{} ({}) {outcome} at {}{late}{why}",
        cue.id, cue.words, cue.at
    )
}

/// One cue event, for `isocast watch`.
pub fn print_event(event: &isocast_protocol::api::Event) {
    use isocast_protocol::api::Event;
    match event {
        Event::CueFired {
            id,
            error,
            words,
            late_ms,
            ..
        } => match error {
            Some(error) => println!("cue {id} failed ({words}): {error}"),
            None => println!("cue {id} fired, {late_ms} ms after its moment: {words}"),
        },
        Event::CueSkipped { id, why, words, .. } => {
            println!("cue {id} skipped ({words}): {why}");
        }
        Event::CuesChanged { waiting, held, .. } => println!(
            "cues: {waiting} waiting{}",
            if *held { ", held" } else { "" }
        ),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths_are_read_as_people_write_them() {
        for (text, seconds) in [
            ("90", 90),
            ("90s", 90),
            ("5m", 300),
            ("1h30m", 5400),
            ("1h", 3600),
            ("5:00", 300),
            ("1:02:05", 3725),
        ] {
            assert_eq!(parse_length(text), Ok(seconds), "{text}");
        }
        for text in ["", "5x", "m", "-5", "1:x", "99999999999", "5 m", ":"] {
            assert!(parse_length(text).is_err(), "{text}");
        }
    }

    #[test]
    fn an_action_makes_its_own_id() {
        assert_eq!(
            made_id("scene.switch", &json!({"scene": "live"})),
            "switch-live"
        );
        assert_eq!(
            made_id("audio.unmute", &json!({"source": "mic"})),
            "audio-unmute-mic"
        );
        assert_eq!(made_id("recording.stop", &json!({})), "recording-stop");
    }
}
