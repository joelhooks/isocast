//! `isocast cover`: hide everything viewers see at once, and put it back.

use super::*;
use isocast_protocol::cover::{CoverParams, CoverStatus, Covered};

#[derive(clap::Subcommand)]
pub enum Command {
    /// Hide everything viewers see, now: every canvas cuts to the setup's
    /// [cover] scene (or black) and the microphones are muted, whatever is
    /// on air and in Studio Mode too. Returns once every running canvas
    /// shows it.
    On {
        /// Why, for whoever looks at `isocast status` (never shown to
        /// viewers).
        #[arg(long)]
        reason: Option<String>,
        #[arg(long, help = "Print JSON")]
        json: bool,
    },
    /// Show what each canvas has on air again, and lift the mute.
    Off {
        #[arg(long, help = "Print JSON")]
        json: bool,
    },
    /// Whether it is covered, since when and why, and what viewers see.
    Status {
        #[arg(long, help = "Print JSON")]
        json: bool,
    },
}

pub fn run(command: Command) -> Result<ExitCode> {
    let (params, json) = match command {
        Command::On { reason, json } => (CoverParams { on: true, reason }, json),
        Command::Off { json } => (
            CoverParams {
                on: false,
                reason: None,
            },
            json,
        ),
        Command::Status { json } => {
            let status: Status = Client::connect_or_launch()?.call(Method::Status)?;
            let cover = status
                .cover
                .context("this engine is older than `cover`; update and restart it")?;
            if json {
                println!("{}", serde_json::to_string_pretty(&cover)?);
            } else {
                print(&cover);
            }
            return Ok(ExitCode::SUCCESS);
        }
    };
    let covered: Covered = Client::connect_or_launch()?.call(Method::Cover(params))?;
    if json {
        println!("{}", serde_json::to_string_pretty(&covered)?);
        return Ok(ExitCode::SUCCESS);
    }
    print(&covered.cover);
    if let Some(ms) = covered.shown_after_ms {
        println!("  every running output shows it, {ms:.0} ms after the call");
    }
    for warning in &covered.warnings {
        eprintln!("warning: {warning}");
    }
    Ok(ExitCode::SUCCESS)
}

pub fn print(cover: &CoverStatus) {
    let sees = match &cover.scene {
        Some(scene) => format!("scene {scene:?}"),
        None => "black".into(),
    };
    if cover.on {
        let mut line = format!("covered: viewers see {sees}");
        if let Some(since) = &cover.since {
            line.push_str(&format!(", since {since}"));
        }
        if let Some(by) = &cover.by {
            line.push_str(&format!(", by {by}"));
        }
        if let Some(reason) = &cover.reason {
            line.push_str(&format!(" ({reason})"));
        }
        println!("{line}");
        if !cover.muted.is_empty() {
            println!("  muted: {}", cover.muted.join(", "));
        }
    } else {
        println!("not covered (`isocast cover on` would show {sees})");
    }
    if let Some(note) = &cover.note {
        println!("  {note}");
    }
}
