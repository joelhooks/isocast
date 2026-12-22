//! Thin show log client (`isocast show list|get|chapters`).

use std::process::ExitCode;

use anyhow::{Result, bail};
use clap::{Args, Subcommand};
use isocast_protocol::api::Method;
use isocast_protocol::show_log::{
    ChapterSource, ShowChapters, ShowChaptersParams, ShowClockKind, ShowGetParams, ShowList,
    ShowListParams, ShowStatus, ShowSummary,
};

use crate::client::Client;

#[derive(Args)]
pub struct ShowArgs {
    #[command(subcommand)]
    command: ShowCommand,
    /// Print the engine's JSON result.
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum ShowCommand {
    /// List recent shows, newest first.
    List {
        /// Maximum number of shows to return (1–200; default 20).
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Print a post-stream (or live) summary: length, time per scene, markers,
    /// saved replays, dropped frames, outages, warnings and alerts.
    Get {
        /// Show id from `isocast show list`; defaults to the live or most recent show.
        show: Option<String>,
    },
    /// Print YouTube-ready chapters generated from scenes and markers.
    Chapters {
        /// Show id from `isocast show list`; defaults to the live or most recent show.
        show: Option<String>,
        /// Output clock to align timestamps to: a stream destination id (such as
        /// "main" or "youtube") or a recording take (such as "take-1").
        #[arg(long)]
        clock: Option<String>,
        /// Which events to include: comma-separated combination of "markers" and
        /// "scenes" (default: markers,scenes).
        #[arg(long, value_delimiter = ',')]
        include: Vec<String>,
        /// Minimum length of each chapter in seconds (default: 10).
        #[arg(long = "min-seconds")]
        min_seconds: Option<f64>,
    },
}

fn parse_include(values: Vec<String>) -> Result<Option<Vec<ChapterSource>>> {
    if values.is_empty() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(values.len());
    for raw in values {
        match raw.trim().to_ascii_lowercase().as_str() {
            "markers" => out.push(ChapterSource::Markers),
            "scenes" => out.push(ChapterSource::Scenes),
            other => bail!("--include: unknown value {other:?}; valid options: markers, scenes"),
        }
    }
    Ok(Some(out))
}

fn fmt_hms(seconds: f64) -> String {
    let total = seconds.max(0.0).round() as u64;
    let h = total / 3600;
    let m = (total % 3600) / 60;
    let s = total % 60;
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m:02}:{s:02}")
    }
}

fn status_label(status: ShowStatus) -> &'static str {
    match status {
        ShowStatus::Live => "live",
        ShowStatus::Finished => "finished",
        ShowStatus::Interrupted => "interrupted",
    }
}

fn print_summary(s: &ShowSummary) {
    println!(
        "Show {} ({}) — {}",
        s.id,
        status_label(s.status),
        fmt_hms(s.duration_seconds)
    );
    match &s.ended_at {
        Some(end) => println!("  Started: {}  Ended: {}", s.started_at, end),
        None => println!("  Started: {}", s.started_at),
    }
    if let Some(setup) = &s.setup {
        println!("  Setup: {setup}");
    }
    if !s.clocks.is_empty() {
        println!("Outputs:");
        for c in &s.clocks {
            let kind = match c.kind {
                ShowClockKind::Stream => "stream",
                ShowClockKind::Take => "take",
            };
            let mut details = vec![format!("len {}", fmt_hms(c.duration_seconds))];
            if c.start_offset_seconds > 0.05 {
                details.push(format!("started +{}", fmt_hms(c.start_offset_seconds)));
            }
            if c.paused_seconds > 0.05 {
                details.push(format!("paused {}", fmt_hms(c.paused_seconds)));
            }
            if let Some(frames) = c.frames_sent {
                details.push(format!("{frames} frames"));
            }
            if c.dropped_frames > 0 {
                details.push(format!("{} dropped", c.dropped_frames));
            }
            if c.reconnects > 0 {
                details.push(format!(
                    "{} reconnect(s) ({:.1} s outage)",
                    c.reconnects, c.outage_seconds
                ));
            }
            if let Some(why) = &c.ended_reason {
                details.push(format!("ended: {why}"));
            }
            println!(
                "  {} [{}] ({}) — {}",
                c.id,
                kind,
                c.label,
                details.join(", ")
            );
        }
    }
    if !s.scenes.is_empty() {
        println!("Scenes:");
        for sc in &s.scenes {
            let pct = if s.duration_seconds > 0.0 {
                (sc.seconds / s.duration_seconds * 100.0).clamp(0.0, 100.0)
            } else {
                0.0
            };
            println!(
                "  {} ({}) — {} ({pct:.0}%, {} switch{})",
                sc.name,
                sc.scene,
                fmt_hms(sc.seconds),
                sc.switches,
                if sc.switches == 1 { "" } else { "es" }
            );
        }
    }
    if !s.markers.is_empty() {
        println!("Markers ({}):", s.markers.len());
        for m in &s.markers {
            let back = m
                .back_seconds
                .map(|b| format!(" (back {b:.0} s)"))
                .unwrap_or_default();
            println!("  {}  {}{back}", fmt_hms(m.time_seconds), m.label);
        }
    }
    if !s.replays.is_empty() {
        println!("Saved replays ({}):", s.replays.len());
        for r in &s.replays {
            println!(
                "  {}  {} ({:.1} s)",
                fmt_hms(r.time_seconds),
                r.path,
                r.seconds
            );
        }
    }
    println!(
        "Health: {} dropped frame(s) (stream {}, recording {}), {} audio dropout(s), {} outage(s), {} warning(s)",
        s.dropped_frames.total,
        s.dropped_frames.stream,
        s.dropped_frames.recording,
        s.dropped_frames.audio_dropouts,
        s.outages.len(),
        s.warnings.len(),
    );
    if !s.outages.is_empty() {
        println!("Outages:");
        for o in &s.outages {
            let state = if o.recovered {
                "recovered"
            } else {
                "unrecovered"
            };
            let reason = o
                .reason
                .as_deref()
                .map(|r| format!(" — {r}"))
                .unwrap_or_default();
            println!(
                "  {} at {} for {:.1} s ({state}){reason}",
                o.destination,
                fmt_hms(o.started_at_seconds),
                o.duration_seconds
            );
        }
    }
    if !s.alerts.is_empty() {
        println!("Alerts ({}):", s.alerts.len());
        for a in &s.alerts {
            println!("  {}  [{}] {}", fmt_hms(a.time_seconds), a.kind, a.summary);
        }
    }
    if !s.warnings.is_empty() {
        println!("Warnings ({}):", s.warnings.len());
        for w in &s.warnings {
            println!("  {}  {}", fmt_hms(w.time_seconds), w.message);
        }
    }
    for note in &s.notes {
        println!("Note: {note}");
    }
}

pub fn run(args: ShowArgs) -> Result<ExitCode> {
    let mut client = Client::connect_or_launch()?;
    match args.command {
        ShowCommand::List { limit } => {
            let list: ShowList = client.call(Method::ShowList(Some(ShowListParams { limit })))?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&list)?);
            } else if list.shows.is_empty() {
                println!("No shows recorded yet.");
            } else {
                for s in &list.shows {
                    let mut outputs = Vec::new();
                    if !s.destinations.is_empty() {
                        outputs.push(format!("streams: {}", s.destinations.join(",")));
                    }
                    if !s.takes.is_empty() {
                        outputs.push(format!("takes: {}", s.takes.join(",")));
                    }
                    let outs = if outputs.is_empty() {
                        String::new()
                    } else {
                        format!("  [{}]", outputs.join("; "))
                    };
                    println!(
                        "{}  {:11}  {}  {}  {} marker(s), {} drop(s){outs}",
                        s.id,
                        status_label(s.status),
                        s.started_at,
                        fmt_hms(s.duration_seconds),
                        s.marker_count,
                        s.dropped_frames
                    );
                }
                if list.total > list.shows.len() {
                    println!(
                        "Showing {} of {} show(s) (retention limit: {}).",
                        list.shows.len(),
                        list.total,
                        list.retention_limit
                    );
                }
            }
        }
        ShowCommand::Get { show } => {
            let summary: ShowSummary =
                client.call(Method::ShowGet(Some(ShowGetParams { show })))?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                print_summary(&summary);
            }
        }
        ShowCommand::Chapters {
            show,
            clock,
            include,
            min_seconds,
        } => {
            let include = parse_include(include)?;
            let chapters: ShowChapters =
                client.call(Method::ShowChapters(Some(ShowChaptersParams {
                    show,
                    clock,
                    include,
                    min_seconds,
                })))?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&chapters)?);
            } else if chapters.text.is_empty() {
                for note in &chapters.notes {
                    println!("{note}");
                }
                if chapters.notes.is_empty() {
                    println!("No chapters available for clock {}.", chapters.clock);
                }
            } else {
                // Keep stdout strictly YouTube-ready chapter text; send notes to stderr.
                println!("{}", chapters.text);
                for note in &chapters.notes {
                    eprintln!("Note: {note}");
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}
