//! Console transport and status. Render counters reported by isocastd; a
//! paused take, the stream, and the live engine all have different clocks.

use std::path::Path;

use isocast_protocol::CanvasId;
use isocast_protocol::api::EngineState;
use isocast_protocol::stream::{StreamService, StreamState, StreamStatus};
use rune::{Color, Cursor, El, Family, TextStyle, Tx, col, el, row};

use super::{
    can_mark, can_pause, can_record, can_split, can_stream, close_button, enabled, extra_streams,
    live, live_on_twitch, marker, pause, ready, record, record_label, recording, replay_on, sheet,
    split, stream, stream_label, stream_on, warning,
};
use crate::{App, engine, kit, model};

const DIGITS: TextStyle = TextStyle::new(18., 200.).mono().lh(21.);
const CAPTION: TextStyle = TextStyle::new(10., 500.)
    .family(Family::Named("Hubot Sans"))
    .lh(12.)
    .tracking(0.6);

fn clock(seconds: f64) -> String {
    let s = seconds as u64;
    format!("{:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60)
}

fn count(value: u64) -> String {
    let raw = value.to_string();
    let mut out = String::new();
    for (i, digit) in raw.chars().enumerate() {
        if i > 0 && (raw.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn rate(kbps: f64) -> String {
    if kbps >= 1000. {
        format!("{:.1} Mb/s", kbps / 1000.)
    } else {
        format!("{kbps:.0} kb/s")
    }
}

fn paused(s: &App) -> bool {
    recording(s) && live(s).is_some_and(|l| l.paused)
}

fn starting(s: &App) -> bool {
    (s.session.busy_record && s.controls.starting_record)
        || s.session
            .status
            .as_ref()
            .is_some_and(|x| x.state == EngineState::Starting)
}

fn live_stream(s: &App) -> Option<&StreamStatus> {
    s.session
        .stream
        .iter()
        .chain(extra_streams(s).flat_map(|(_, streams)| streams))
        .find(|x| matches!(x.state, StreamState::Live | StreamState::Reconnecting))
}

fn dropped(s: &App) -> u64 {
    if recording(s) || s.session.finalizing() {
        live(s).map_or(0, |l| l.files.iter().map(|x| x.dropped_frames).sum())
    } else {
        live_stream(s).map_or(0, |x| x.dropped_frames)
    }
}

fn drop_percent(x: &StreamStatus) -> f64 {
    100. * x.dropped_frames as f64 / (x.frames_sent + x.dropped_frames).max(1) as f64
}

fn stream_badge(x: &StreamStatus) -> (&'static str, Color) {
    if x.state == StreamState::Reconnecting {
        ("RECONNECTING", warning())
    } else {
        ("LIVE", kit::onair())
    }
}

fn health(x: &StreamStatus) -> &'static str {
    match x.state {
        StreamState::Offline => "Offline",
        StreamState::Failed => "Failed",
        StreamState::Connecting => "Connecting…",
        StreamState::Reconnecting => "Reconnecting…",
        StreamState::Live if drop_percent(x) > 5. || x.congestion > 0.8 => "Poor connection",
        StreamState::Live if drop_percent(x) > 1. || x.congestion > 0.5 => "Unstable connection",
        StreamState::Live => "Live",
    }
}

fn recording_info(s: &mut App) {
    s.open_dialog("controls:recording", "");
}

fn stream_info(s: &mut App) {
    s.open_dialog("controls:stream", "");
}

fn clickable(node: El, key: &str, title: &str, action: fn(&mut App)) -> El {
    node.key(key)
        .role("button")
        .label(title)
        .cursor(Cursor::Pointer)
        .focusable(true)
        .focus_ring(2., 1., kit::accent())
        .tab_always(true)
        .press_on_return()
        .hover_fill(kit::control())
        .press_fill(kit::line())
        .on_press(action)
}

fn cell(label: &str, digits: String, dim: usize, ink: Color, width: f32) -> El {
    let (lead, number) = digits.split_at(dim);
    let font = if digits.len() > 6 && width < 105. {
        TextStyle::new(14., 200.).mono().lh(21.)
    } else {
        DIGITS
    };
    let mut face = row().center().h(21.);
    if !lead.is_empty() {
        face.push_child(kit::mono(lead).font(font).color(ink.alpha(0.35)));
    }
    if !number.is_empty() {
        face.push_child(kit::mono(number).font(font).color(ink));
    }
    col()
        .center()
        .h(38.)
        .min_w(width)
        .label(format!("{label}: {digits}"))
        .child(face.a11y_hidden())
        .child(
            kit::muted(label)
                .font(CAPTION)
                .color(if ink == warning() { ink } else { kit::dim() })
                .a11y_hidden(),
        )
}

fn lcd(s: &App) -> El {
    let status = s.session.status.as_ref();
    let engine = status.and_then(|x| x.engine.as_ref());
    let stream = live_stream(s);
    let streaming = !recording(s) && !s.session.finalizing() && stream.is_some();
    let (label, ink) = if s.session.finalizing() {
        ("FINISHING", kit::danger_color())
    } else if paused(s) {
        ("PAUSED", warning())
    } else if recording(s) {
        ("REC", kit::danger_color())
    } else if let Some(x) = stream {
        stream_badge(x)
    } else if starting(s) {
        ("STARTING", kit::accent())
    } else {
        ("REC", kit::ink())
    };
    let elapsed = if streaming {
        stream.map_or(0., |x| x.elapsed_seconds)
    } else {
        live(s).map_or(0., |x| x.elapsed_seconds)
    };
    let time = clock(elapsed);
    let leading = time
        .find(['1', '2', '3', '4', '5', '6', '7', '8', '9'])
        .unwrap_or(time.len());
    let desc = format!(
        "{label} {time} · {}",
        if streaming {
            "Stream details"
        } else {
            "Recording details"
        }
    );
    let timer = clickable(
        cell(label, time, leading, ink, 122.),
        "lcd-time",
        &desc,
        if streaming {
            stream_info
        } else {
            recording_info
        },
    )
    .help(desc);
    let fps = engine.map_or(0., |e| e.fps);
    let target = engine.map_or(0, |e| e.canvas.fps);
    let lagging = fps > 0. && fps < f64::from(target) * 0.95;
    let fps_text = format!("{fps:05.2}");
    let lead = if engine.is_none() {
        fps_text.len()
    } else {
        usize::from(fps_text.starts_with('0'))
    };
    let fps_cell = cell(
        "FPS",
        fps_text,
        lead,
        if lagging { warning() } else { kit::ink() },
        84.,
    )
    .help(engine.map_or_else(
        || "The engine isn’t running".to_string(),
        |e| {
            format!(
                "{fps:.2} of {target} fps · {} frames missed since startup",
                count(e.missed_frames)
            )
        },
    ));
    let drops = dropped(s);
    let drop_cell = clickable(
        cell(
            "DROPPED",
            count(drops),
            usize::from(engine.is_none() && drops == 0),
            if drops > 0 { warning() } else { kit::ink() },
            88.,
        ),
        "lcd-dropped",
        &format!("{drops} frames dropped"),
        if streaming {
            stream_info
        } else {
            recording_info
        },
    )
    .help(if streaming {
        "Frames dropped by the stream"
    } else {
        "Frames dropped in this take"
    });
    let cpu = status.and_then(|x| x.cpu_percent);
    let cpu_text = format!("{:.1}%", cpu.unwrap_or(0.));
    let lead = if cpu.is_none() || engine.is_none() {
        cpu_text.len()
    } else {
        0
    };
    let cpu_cell =
        cell("CPU", cpu_text, lead, kit::ink(), 86.).help("Engine CPU usage across all cores");
    let divider = || el().w(1.).h(38.).fill(kit::line());
    row()
        .key("transport-lcd")
        .role("group")
        .label("Recording status")
        .h(40.)
        .items_center()
        .clip_rounded(8.)
        .fill(kit::inset())
        .border(1., kit::control())
        .child(timer)
        .child(divider())
        .child(fps_cell)
        .child(divider())
        .child(drop_cell)
        .child(divider())
        .child(cpu_cell)
}

fn source_tools(s: &App) -> El {
    let selected = s
        .session
        .selected(|_, chain| {
            let item = chain.last()?;
            let setup = s.session.edited_setup()?;
            Some((
                model::item_label(setup, item),
                item.source.clone().unwrap_or_default(),
            ))
        })
        .flatten();
    let mut tools = row().grow(1.).min_w(0.).gap(8.).items_center();
    if let Some((name, id)) = selected {
        let description = s
            .session
            .running
            .get(&id)
            .map(model::source_format)
            .unwrap_or_default();
        let mut label = col()
            .grow(1.)
            .min_w(0.)
            .child(kit::title(&name).truncate().help_when_truncated(name));
        if !description.is_empty() {
            label.push_child(
                kit::muted(&description)
                    .truncate()
                    .help_when_truncated(description),
            );
        }
        let action = if id.is_empty() {
            "Transform"
        } else {
            "Properties"
        };
        tools.push_child(label);
        tools.push_child(
            kit::button("transport-properties", action, move |s| {
                crate::properties::open(s, &id)
            })
            .px(9.)
            .help("Edit the selected scene item"),
        );
    } else {
        tools.push_child(kit::muted("No source selected").truncate());
    }
    tools
}

pub fn bar(s: &App) -> El {
    let active = recording(s) || s.session.finalizing();
    let mut stream_button =
        kit::icon("transport-stream", "broadcast", stream_label(s), stream).size(32., 32.);
    if stream_on(s) {
        stream_button = stream_button
            .fill(kit::onair().alpha(0.2))
            .border(1., kit::onair())
            .help("Stop Streaming")
            .label("Stop Streaming");
    }
    let record_button = kit::icon(
        "transport-record",
        if active { "square" } else { "record" },
        record_label(s),
        record,
    )
    .size(32., 32.)
    .fill(if active {
        kit::danger_color().alpha(0.7)
    } else {
        kit::control()
    })
    .border(
        1.,
        kit::danger_color().alpha(if active { 1. } else { 0.52 }),
    );
    let pause_button = kit::icon(
        "transport-pause",
        if paused(s) { "play" } else { "pause" },
        if paused(s) {
            "Resume recording"
        } else {
            "Pause recording"
        },
        pause,
    )
    .size(30., 30.);
    let mut tools = row()
        .grow(1.)
        .min_w(0.)
        .items_center()
        .justify_end()
        .gap(5.)
        .child(enabled(stream_button, can_stream(s)))
        .child(enabled(record_button, can_record(s)))
        .child(enabled(
            if paused(s) {
                pause_button.fill(warning().alpha(0.25))
            } else {
                pause_button
            },
            can_pause(s),
        ))
        .child(enabled(
            kit::icon(
                "transport-split",
                "scissors",
                "Split into a new take",
                split,
            )
            .size(30., 30.),
            can_split(s),
        ))
        .child(enabled(
            kit::icon("transport-marker", "flag", "Add marker", |s| {
                marker(s, false)
            })
            .size(30., 30.),
            can_mark(s),
        ));
    if s.width >= 1090. {
        tools.push_child(crate::mixer::master(s, "transport:master").w(80.));
    }
    let studio = kit::icon("transport-studio", "studio", "Studio Mode", |s| {
        s.set_studio(!s.session.studio)
    })
    .size(30., 30.)
    .role("switch")
    .checked(s.session.studio);
    tools.push_child(enabled(
        if s.session.studio {
            studio.fill(kit::selected()).border(1., kit::accent())
        } else {
            studio
        },
        ready(s),
    ));
    if let Some(cover) = crate::cover::tool(s) {
        tools.push_child(cover);
    }
    row()
        .key("transport")
        .role("toolbar")
        .label("Transport")
        .w_full()
        .h(52.)
        .px(14.)
        .gap(12.)
        .items_center()
        .fill(kit::chrome())
        .border_sides([1., 0., 1., 0.], kit::stage())
        .child(source_tools(s))
        .child(lcd(s))
        .child(tools)
}

fn pending(s: &App) -> impl Iterator<Item = &str> {
    s.session
        .status
        .as_ref()
        .and_then(|x| x.diagnostics.as_ref())
        .and_then(|d| d["metadata_pending"].as_array())
        .into_iter()
        .flatten()
        .filter_map(|x| x.as_str())
}

fn folder(s: &App) -> String {
    let Some(setup) = s.session.setup.as_deref() else {
        return String::new();
    };
    let path = &setup.recording.folder;
    let iso = &setup.recording.iso;
    if !iso.enabled || iso.sources.is_empty() {
        return path.clone();
    }
    let n = iso.sources.len();
    format!("{path} · {n} ISO file{}", if n == 1 { "" } else { "s" })
}

fn summary(s: &App) -> (String, bool) {
    let session = &s.session;
    let status = session.status.as_ref();
    let mut warn = false;
    let mut parts = Vec::new();
    if !s.connected() {
        return (session.link_error.clone(), true);
    } else if session.finalizing() {
        parts.push("Finishing recording files".to_string());
        if let Some(why) = pending(s).next() {
            parts.push(why.to_owned());
            warn = true;
        }
    } else if paused(s) {
        parts.push(format!(
            "Recording paused · {} excluded",
            clock(live(s).map_or(0., |l| l.paused_seconds))
        ));
    } else if recording(s) {
        parts.push(format!("Recording to {}", folder(s)));
    } else if starting(s) {
        parts.push("Starting recording…".into());
    }
    if let Some(x) = live_stream(s) {
        let n = session
            .streams
            .iter()
            .filter(|x| x.state == StreamState::Live)
            .count();
        let all = session
            .streams
            .iter()
            .filter(|x| x.enabled || x.is_active())
            .count();
        let target = if all > 1 {
            format!(" to {n} of {all} destinations")
        } else {
            String::new()
        };
        if x.state == StreamState::Live {
            parts.push(format!(
                "Streaming{target} for {}",
                clock(x.elapsed_seconds)
            ));
        }
        if x.outage_frames > 0 {
            parts.push(match x.outage_frames {
                1 => "1 frame lost to outages".into(),
                n => format!("{} frames lost to outages", count(n)),
            });
        }
    } else if stream_on(s) || (s.session.busy_stream && s.controls.starting_stream) {
        parts.push("Connecting the stream…".into());
    }
    if let Some((x, vod)) = live_on_twitch(s).find_map(|x| Some((x, x.vod_warning.as_ref()?))) {
        parts.insert(0, format!("{} · {vod}", x.id));
        warn = true;
    }
    let issue = session
        .streams
        .iter()
        .chain(extra_streams(s).flat_map(|(_, streams)| streams))
        .filter(|x| x.enabled || x.is_active())
        .find(|x| {
            matches!(x.state, StreamState::Failed | StreamState::Reconnecting)
                || (x.state == StreamState::Live && health(x) != "Live")
        });
    if let Some(x) = issue {
        let said = match x.next_retry_in_seconds {
            Some(wait) if wait > 0. => {
                format!("Reconnecting, next try in {:.0} s", wait.ceil())
            }
            _ => health(x).to_owned(),
        };
        // Its id only helps when there are others.
        let others = session
            .streams
            .iter()
            .chain(extra_streams(s).flat_map(|(_, streams)| streams))
            .any(|y| y.id != x.id && (y.enabled || y.is_active()));
        parts.insert(
            0,
            if others {
                format!("{} · {said}", x.id)
            } else {
                said
            },
        );
        warn = true;
    }
    if let Some(cut) = status.and_then(|x| x.interrupted_streams.first()) {
        let at = chrono::DateTime::parse_from_rfc3339(&cut.cut_off_at)
            .map_or_else(|_| String::new(), |t| format!(" at {}", t.format("%H:%M")));
        parts.insert(0, format!("The stream was cut off{at}. Start it again"));
        warn = true;
    }
    if let Some(cover) = crate::cover::line(s) {
        parts.insert(0, cover);
        warn = true;
    }
    if parts.is_empty() {
        parts.push(if session.setup.is_some() {
            format!("Records to {}", folder(s))
        } else {
            "No setup loaded".into()
        });
    }
    for (id, streams) in extra_streams(s) {
        if let Some(x) = streams.iter().find(|x| x.is_active()) {
            parts.push(format!("{} · {}", session.canvas_label(id), health(x)));
        }
    }
    if let Some(engine) = status.and_then(|x| x.engine.as_ref()) {
        for canvas in engine.canvases.iter().filter(|x| x.stopped.is_some()) {
            warn = true;
            parts.push(format!("{} stopped", session.canvas_label(canvas.id)));
        }
    }
    if let Some(warning) = status.and_then(|x| x.load_warning.as_ref()) {
        parts.push(warning.message.clone());
        warn = true;
    }
    if let Some(g) = status.and_then(|x| x.governor.as_ref()) {
        if let Some(e) = &g.error {
            parts.push(e.clone());
            warn = true;
        } else if g.enabled
            && (g.limited_by_pins
                || g.preview_fps.is_some()
                || g.iso_percent < 100
                || g.vertical_percent < 100
                || g.stream_bitrate_percent < 100)
        {
            parts.push(format!("Automatic Quality · {}", g.reason));
            warn |= g.limited_by_pins;
        }
    }
    (parts.join(" · "), warn)
}

fn badge(key: &str, label: &str, color: Color, action: fn(&mut App)) -> El {
    clickable(
        row()
            .h(18.)
            .px(6.)
            .center()
            .radius(4.)
            .fill(color.alpha(0.12))
            .child(kit::label(label).font(CAPTION).color(color)),
        key,
        label,
        action,
    )
}

fn readout(key: &str, text: String, color: Color, help: &str, action: fn(&mut App)) -> El {
    clickable(
        row()
            .h(18.)
            .px(4.)
            .items_center()
            .child(kit::mono(&text).color(color)),
        key,
        &text,
        action,
    )
    .help(help)
}

pub fn status(s: &App) -> El {
    let st = s.session.status.as_ref();
    let live = live(s);
    let drops = dropped(s);
    let stream = live_stream(s);
    let by_stream = !recording(s) && !s.session.finalizing() && stream.is_some();
    let info = if by_stream {
        stream_info
    } else {
        recording_info
    };
    let (label, ink) = if s.session.finalizing() {
        ("FINISHING", kit::danger_color())
    } else if paused(s) {
        ("PAUSED", warning())
    } else if recording(s) {
        ("REC", kit::danger_color())
    } else if starting(s) {
        ("STARTING", kit::accent())
    } else if let Some(x) = stream {
        stream_badge(x)
    } else if !ready(s) || st.is_none() {
        ("IDLE", kit::dim())
    } else {
        ("READY", kit::dim())
    };
    let mut line = row()
        .key("output-status")
        .role("group")
        .label("Output status")
        .w_full()
        .h(24.)
        .px(12.)
        .items_center()
        .gap(6.)
        .fill(kit::chrome())
        .border_sides([1., 0., 0., 0.], kit::stage())
        .child(badge("status-rec", label, ink, info).help(if by_stream {
            "Stream details"
        } else {
            "Recording details"
        }));
    if stream_on(s) && !matches!(label, "LIVE" | "RECONNECTING") {
        let (word, color) = stream.map_or(("CONNECTING", warning()), stream_badge);
        line.push_child(badge("status-stream", word, color, stream_info).help("Stream details"));
    }
    if crate::cover::on(s).is_some() {
        line.push_child(
            row()
                .key("status-covered")
                .h(18.)
                .px(6.)
                .center()
                .radius(4.)
                .fill(kit::solid_fill())
                .child(kit::label("COVERED").font(CAPTION).color(kit::on_solid())),
        );
    }
    if replay_on(s) {
        line.push_child(
            badge("status-replay", "REPLAY", kit::accent(), recording_info)
                .help("Replay buffer details"),
        );
    }
    if s.controls.codec.is_some() {
        line.push_child(
            badge("status-codec", "H.264", warning(), |s| {
                s.open_dialog("controls:codec", "")
            })
            .help("OpenH264 needs attention"),
        );
    }
    let (message, warn) = summary(s);
    line.push_child(
        kit::muted(&message)
            .color(if warn { warning() } else { kit::dim() })
            .grow(1.)
            .min_w(0.)
            .truncate()
            .help(message),
    );
    let drop_text = match stream.filter(|_| by_stream) {
        Some(x) => format!("{} dropped ({:.1}%)", count(drops), drop_percent(x)),
        None => format!("{} dropped", count(drops)),
    };
    line.push_child(readout(
        "status-drops",
        drop_text,
        if drops > 0 { warning() } else { kit::dim() },
        "Dropped frames",
        info,
    ));
    let kbps = if let Some(x) = stream {
        x.total_kbps
    } else {
        live.and_then(|l| l.disk.as_ref())
            .map_or(0., |d| d.write_bytes_per_second * 8. / 1000.)
    };
    let rule = || el().size(1., 12.).fill(kit::control());
    line.push_child(rule());
    line.push_child(readout(
        "status-rate",
        format!("{:.1} Mb/s", kbps / 1000.),
        kit::dim(),
        if stream.is_some() {
            "Streaming bitrate"
        } else {
            "Recording write rate"
        },
        if stream.is_some() {
            stream_info
        } else {
            recording_info
        },
    ));
    if let Some(free) = st.and_then(|x| x.recording_free_bytes) {
        line.push_child(rule());
        line.push_child(readout(
            "status-space",
            model::gigabytes_free(free),
            kit::dim(),
            "Free space on the recording disk",
            recording_info,
        ));
    }
    line.push_child(rule());
    let name = engine::hello().filter(|_| !engine::is_local()).map_or_else(
        || {
            if engine::is_local() {
                "This computer".to_string()
            } else {
                "Remote engine".to_string()
            }
        },
        |h| h.name,
    );
    line.push_child(
        clickable(
            row()
                .h(18.)
                .max_w(134.)
                .items_center()
                .child(kit::muted(&name).shrink().truncate()),
            "status-engine",
            &name,
            crate::remote::open,
        )
        .help("Choose engine"),
    );
    line
}

fn detail(label: &str, value: impl Into<String>) -> El {
    row()
        .w_full()
        .items_center()
        .gap(10.)
        .child(kit::muted(label).w(116.))
        .child(kit::label(value).grow(1.).min_w(0.).wrap_anywhere())
}

fn issue(msg: impl Into<String>) -> El {
    kit::label(msg).color(warning()).w_full().wrap_anywhere()
}

fn path_row(path: &Path) -> El {
    let name = path.to_string_lossy().into_owned();
    let mut item = row()
        .items_center()
        .gap(6.)
        .child(kit::muted(&name).grow(1.).min_w(0.).truncate().help(&name));
    if engine::is_local() {
        let path = path.to_path_buf();
        item.push_child(
            kit::icon(
                format!("reveal:{name}"),
                "folder-open",
                "Show in folder",
                |_| {},
            )
            .on_press(move |s: &mut App, tx: &mut Tx| {
                if let Err(e) = tx.reveal_path(&path) {
                    s.error(format!("Couldn’t show the file: {e}"));
                }
            }),
        );
    } else {
        item.push_child(
            kit::icon(
                format!("copy:{name}"),
                "copy",
                "Copy path on engine",
                |_| {},
            )
            .on_press(move |s: &mut App, tx: &mut Tx| {
                tx.copy(name.clone());
                s.toast("Path copied.");
            }),
        );
    }
    item
}

fn file_row(s: &App, source: &str, frames: u64, dropped: u64, gaps: u64) -> El {
    let label = if source == "program" {
        "Program"
    } else {
        s.session
            .setup
            .as_deref()
            .and_then(|x| model::find_source(x, source))
            .map_or(source, model::source_name)
    };
    let mut details = format!(
        "{} frames · {} dropped · {gaps} audio gaps",
        count(frames),
        count(dropped)
    );
    if gaps == 1 {
        details.pop();
    }
    row()
        .w_full()
        .items_center()
        .gap(8.)
        .child(
            kit::label(label)
                .min_w(0.)
                .grow(1.)
                .truncate()
                .help_when_truncated(label),
        )
        .child(kit::muted(details).color(if dropped > 0 || gaps > 0 {
            warning()
        } else {
            kit::dim()
        }))
}

fn replay_details(s: &App) -> Option<El> {
    let r = s.session.replay.as_ref()?;
    if !replay_on(s) && r.last_error.is_none() && r.last_saved.is_none() {
        return None;
    }
    let mut box_ = col().gap(6.).child(kit::title("Replay Buffer"));
    if replay_on(s) {
        box_.push_child(detail(
            "Buffered",
            format!(
                "{:.1} of {} s · {:.0} MB held",
                r.buffered_seconds.min(f64::from(r.seconds)),
                r.seconds,
                r.memory_bytes as f64 / 1e6
            ),
        ));
        if r.memory_limited {
            box_.push_child(issue("The memory limit shortened the replay. Lower its bitrate or increase its memory limit."));
        }
        if r.dropped_frames > 0 || r.audio_dropouts > 0 {
            box_.push_child(issue(format!(
                "{} frames dropped · {} audio gaps",
                r.dropped_frames, r.audio_dropouts
            )));
        }
        box_.push_child(enabled(
            kit::button("details-save", "Save Replay", super::save_replay),
            s.connected() && !s.session.busy_replay && !s.session.saving_replay,
        ));
    }
    if let Some(error) = &r.last_error {
        box_.push_child(issue(error));
    }
    if let Some(saved) = &r.last_saved {
        box_.push_child(path_row(Path::new(&saved.path)));
    }
    Some(box_)
}

pub(super) fn recording_details(s: &App) -> El {
    let st = s.session.status.as_ref();
    let mut body = col().w_full().gap(7.);
    if s.session.finalizing() {
        body.push_child(kit::title("Finishing recording files…"));
        for why in pending(s) {
            body.push_child(issue(why));
        }
    } else if recording(s) {
        let mut actions = row().items_center().gap(6.);
        actions.push_child(enabled(
            kit::field("marker-name", &s.controls.marker, "Marker name", |s, v| {
                s.controls.marker = v
            })
            .grow(1.)
            .min_w(0.)
            .on_submit(|s: &mut App, _| marker(s, true)),
            can_mark(s),
        ));
        actions.push_child(enabled(
            kit::button("details-mark", "Mark", |s| marker(s, true)),
            can_mark(s),
        ));
        actions.push_child(enabled(
            kit::button("details-split", "Split", split),
            can_split(s),
        ));
        body.push_child(actions);
    } else if starting(s) {
        body.push_child(kit::title("Starting recording…"));
    }
    if let Some(l) = live(s).filter(|_| recording(s) || s.session.finalizing()) {
        body.push_child(detail(
            if l.paused { "Paused at" } else { "Elapsed" },
            clock(l.elapsed_seconds),
        ));
        if l.paused || l.paused_seconds > 0. {
            body.push_child(detail("Time excluded", clock(l.paused_seconds)));
        }
        if l.handover {
            body.push_child(kit::muted("Switching takes…"));
        }
        for f in &l.files {
            body.push_child(file_row(
                s,
                &f.source,
                f.frames,
                f.dropped_frames,
                f.audio_dropouts,
            ));
            if let Some(seconds) = f.committed_seconds {
                body.push_child(kit::muted(format!(
                    "Written and flushed through {:.1} s",
                    seconds
                )));
            }
        }
        if let Some(disk) = &l.disk {
            body.push_child(detail(
                "Writing",
                format!("{:.1} MB/s", disk.write_bytes_per_second / 1e6),
            ));
        }
    }
    if recording(s) || s.session.finalizing() {
        for path in st.into_iter().flat_map(|x| &x.files) {
            body.push_child(path_row(path));
        }
    } else if !starting(s) {
        if let Some(e) = st.and_then(|x| x.last_error.as_ref()) {
            body.push_child(issue(e));
        } else if let Some(last) = st.and_then(|x| x.last.as_ref()) {
            body.push_child(kit::title(format!(
                "Last recording · {}",
                clock(last.duration_seconds)
            )));
            for message in last.errors.iter().chain(&last.warnings) {
                body.push_child(issue(message));
            }
            for f in &last.files {
                body.push_child(file_row(
                    s,
                    &f.source,
                    f.frames,
                    f.dropped_frames,
                    f.audio_dropouts,
                ));
                body.push_child(path_row(&f.path));
            }
        }
        body.push_child(detail("Records to", folder(s)));
    }
    if let Some(bytes) = st.and_then(|x| x.recording_free_bytes) {
        body.push_child(detail("Disk space", model::gigabytes_free(bytes)));
    }
    if let Some(replay) = replay_details(s) {
        body.push_child(replay);
    }
    let mut footer = row().gap(8.).justify_end().child(close_button());
    if recording(s) && !s.session.finalizing() {
        footer.push_child(enabled(
            kit::button(
                "details-pause",
                if paused(s) { "Resume" } else { "Pause" },
                pause,
            ),
            can_pause(s),
        ));
    }
    let button = if recording(s) || s.session.finalizing() {
        kit::danger("details-record", record_label(s), record)
    } else {
        kit::button("details-record", record_label(s), record)
    };
    footer.push_child(enabled(button, can_record(s)));
    sheet(s, "Recording", 520., body, footer)
}

fn destination(s: &App, id: CanvasId, x: &StreamStatus) -> El {
    let service = match x.service {
        StreamService::Custom => "Custom",
        StreamService::Youtube => "YouTube",
        StreamService::Twitch => "Twitch",
        StreamService::Kick => "Kick",
        StreamService::Facebook => "Facebook",
    };
    let name = if id.is_main() {
        format!("{service} · {}", x.id)
    } else {
        format!("{} · {service} · {}", s.session.canvas_label(id), x.id)
    };
    let mut node = col()
        .w_full()
        .gap(5.)
        .padding(10.)
        .radius(6.)
        .fill(kit::panel())
        .child(kit::title(name).wrap());
    let state = if x.enabled || x.is_active() {
        health(x)
    } else {
        "Disabled"
    };
    node.push_child(detail("Status", state));
    if x.is_active() {
        node.push_child(detail("Elapsed", clock(x.elapsed_seconds)));
        if x.width > 0 {
            node.push_child(detail(
                "Picture",
                format!("{} × {} at {} fps", x.width, x.height, x.fps),
            ));
        }
        node.push_child(detail(
            "Video",
            format!(
                "{} of {}",
                rate(x.video_kbps),
                rate(f64::from(x.target_video_kbps))
            ),
        ));
        node.push_child(detail(
            "Audio",
            format!(
                "{} of {}",
                rate(x.audio_kbps),
                rate(f64::from(x.target_audio_kbps))
            ),
        ));
        node.push_child(detail(
            "Frames",
            format!(
                "{} sent · {} dropped ({:.1}%)",
                count(x.frames_sent),
                count(x.dropped_frames),
                drop_percent(x)
            ),
        ));
        node.push_child(detail(
            "Connection",
            format!(
                "{:.0}% congestion · {} reconnects",
                100. * x.congestion,
                x.reconnects
            ),
        ));
        if x.audio_dropouts > 0 {
            node.push_child(issue(format!("{} audio gaps", x.audio_dropouts)));
        }
        if let Some(warning) = &x.vod_warning {
            node.push_child(if x.service == StreamService::Twitch {
                issue(warning)
            } else {
                kit::muted("Only Twitch keeps separate VOD audio. This gets the full live mix.")
                    .wrap()
            });
        } else if x.vod_track {
            node.push_child(detail("VOD audio", "Separate mix"));
        }
    } else if x.enabled && !x.key_set && x.key_problem.is_none() {
        node.push_child(issue("Add a stream key in Settings › Stream."));
    }
    if x.outage_frames > 0 || x.outage_seconds > 0.0 {
        node.push_child(detail(
            "Network outages",
            format!(
                "{} frames lost · {:.1} s reconnecting",
                count(x.outage_frames),
                x.outage_seconds
            ),
        ));
    }
    for message in [&x.bitrate_warning, &x.last_error, &x.key_problem]
        .into_iter()
        .flatten()
    {
        node.push_child(issue(message));
    }
    node
}

pub(super) fn stream_details(s: &App) -> El {
    let mut body = col().w_full().gap(8.);
    if s.session.streams.is_empty() {
        body.push_child(kit::muted("No main stream destination is configured.").wrap());
    }
    for x in &s.session.streams {
        body.push_child(destination(s, CanvasId::Main, x));
    }
    for (id, streams) in extra_streams(s) {
        for x in streams {
            body.push_child(destination(s, id, x));
        }
    }
    if let Some(engine) = s.session.status.as_ref().and_then(|x| x.engine.as_ref()) {
        for x in &engine.canvases {
            if let Some(why) = &x.stopped {
                let name = s.session.canvas_label(x.id);
                body.push_child(issue(format!(
                    "{name} stopped: {why}. {}",
                    model::canvas_recovery(why, &name)
                )));
            }
        }
    }
    let footer = row()
        .gap(8.)
        .justify_end()
        .child(close_button())
        .child(kit::button(
            "stream-settings",
            "Settings",
            crate::settings::open,
        ))
        .child(enabled(
            kit::button(
                "stream-toggle",
                if stream_on(s) {
                    "Stop Streaming"
                } else {
                    stream_label(s)
                },
                stream,
            ),
            can_stream(s),
        ));
    sheet(s, "Streaming", 492., body, footer)
}

pub(super) fn codec(s: &App) -> El {
    let (reason, fix) = s
        .controls
        .codec
        .as_deref()
        .and_then(|e| e.rsplit_once("; fix: "))
        .unwrap_or_default();
    let mut body = col().gap(8.).child(kit::label(reason).wrap());
    if !engine::is_local() {
        body.push_child(kit::muted("Apply this fix on the engine’s computer.").wrap());
    }
    body.push_child(kit::mono(fix).wrap_anywhere());
    let footer = row()
        .gap(8.)
        .child(kit::quiet("codec-dismiss", "Dismiss", |s| {
            s.controls.codec = None;
            s.close_dialog();
        }))
        .child(kit::button("codec-copy", "Copy Fix", |_| {}).on_press(
            |s: &mut App, tx: &mut Tx| {
                if let Some((_, fix)) = s
                    .controls
                    .codec
                    .as_deref()
                    .and_then(|e| e.rsplit_once("; fix: "))
                {
                    tx.copy(fix.trim());
                    s.toast("Copied.");
                }
            },
        ));
    sheet(s, "OpenH264", 464., body, footer)
}
