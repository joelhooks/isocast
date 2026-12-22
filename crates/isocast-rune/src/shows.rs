//! Past shows: how each stream or recording went, and its chapters. The
//! engine keeps the log and works out every time in it.
#[cfg(test)]
mod tests;

use chrono::{DateTime, Local};
use isocast_protocol::api::Method;
use isocast_protocol::show_log::{
    DISCONNECT_PROTECTION_SECONDS, MAX_LIST_LIMIT, ShowChapters, ShowChaptersParams, ShowClockInfo,
    ShowClockKind, ShowGetParams, ShowList, ShowListItem, ShowListParams, ShowStatus, ShowSummary,
};
use isocast_protocol::stream::StreamService;
use rune::{Cursor, El, Key, Tx, col, el, row};

use crate::controls::warning;
use crate::daemon::CallError;
use crate::{App, history, kit};

/// How often a show that is still going is read again.
const LIVE: f64 = 5.;

#[derive(Default)]
pub struct State {
    /// Replies to an earlier view are dropped.
    request: u64,
    list: Vec<ShowListItem>,
    loading: bool,
    problem: String,
    selected: String,
    focus: bool,
    show: Option<ShowSummary>,
    /// The output whose times are shown: a stream or a take.
    clock: String,
    chapters: Option<ShowChapters>,
    read: f64,
}

fn shown(s: &App) -> bool {
    s.dialog == "shows"
}

fn ask<T: serde::de::DeserializeOwned>(
    s: &mut App,
    method: Method,
    done: impl FnOnce(&mut App, Result<T, CallError>) + 'static,
) {
    let request = s.shows.request;
    s.call(method, move |s, reply| {
        if !shown(s) || s.shows.request != request {
            return;
        }
        let result = reply.and_then(|value| {
            serde_json::from_value(value).map_err(|e| CallError {
                message: format!("Unexpected engine reply: {e}"),
                code: None,
            })
        });
        done(s, result);
    });
}

fn explain(error: &CallError) -> String {
    if error.is_unknown_method() {
        "This engine is too old to keep shows. Update Isocast on its computer.".into()
    } else {
        error.message.clone()
    }
}

pub fn open(s: &mut App) {
    s.open_dialog("shows", "");
    s.shows = State {
        request: s.shows.request + 1,
        focus: true,
        ..State::default()
    };
    list(s);
}

fn list(s: &mut App) {
    s.shows.loading = true;
    s.shows.problem.clear();
    let params = ShowListParams {
        limit: Some(MAX_LIST_LIMIT),
    };
    ask::<ShowList>(s, Method::ShowList(Some(params)), |s, result| {
        s.shows.loading = false;
        match result {
            Ok(list) => {
                s.shows.list = list.shows;
                if let Some(first) = s.shows.list.first().map(|show| show.id.clone())
                    && s.shows.selected.is_empty()
                {
                    select(s, &first);
                }
            }
            Err(error) => {
                s.shows.problem = format!("Couldn’t read the past shows. {}", explain(&error));
            }
        }
    });
}

fn select(s: &mut App, id: &str) {
    if s.shows.selected == id {
        return;
    }
    s.shows.selected = id.to_owned();
    s.shows.show = None;
    s.shows.chapters = None;
    s.shows.clock.clear();
    s.shows.problem.clear();
    read(s);
}

fn read(s: &mut App) {
    s.shows.read = s.now;
    let id = s.shows.selected.clone();
    let params = ShowGetParams {
        show: Some(id.clone()),
    };
    ask::<ShowSummary>(s, Method::ShowGet(Some(params)), move |s, result| {
        if s.shows.selected != id {
            return;
        }
        match result {
            Ok(show) => {
                if !show.clocks.iter().any(|clock| clock.id == s.shows.clock) {
                    // A stream first: that is where chapters are pasted.
                    let stream = |clock: &&ShowClockInfo| clock.kind == ShowClockKind::Stream;
                    let clock = show.clocks.iter().find(stream).or(show.clocks.first());
                    s.shows.clock = clock.map(|clock| clock.id.clone()).unwrap_or_default();
                }
                s.shows.show = Some(show);
                chapters(s);
            }
            Err(error) => {
                s.shows.problem = format!("Couldn’t read this show. {}", explain(&error));
            }
        }
    });
}

fn chapters(s: &mut App) {
    if s.shows.clock.is_empty() {
        return;
    }
    let (show, clock) = (s.shows.selected.clone(), s.shows.clock.clone());
    let params = ShowChaptersParams {
        show: Some(show.clone()),
        clock: Some(clock.clone()),
        include: None,
        min_seconds: None,
    };
    ask::<ShowChapters>(s, Method::ShowChapters(Some(params)), move |s, result| {
        if s.shows.selected == show && s.shows.clock == clock {
            match result {
                Ok(chapters) => s.shows.chapters = Some(chapters),
                Err(error) => s.shows.problem = explain(&error),
            }
        }
    });
}

fn choose_clock(s: &mut App, id: &str) {
    if s.shows.clock != id {
        s.shows.clock = id.to_owned();
        s.shows.chapters = None;
        chapters(s);
    }
}

pub fn poll(s: &mut App, now: f64, tx: &mut Tx) {
    if !shown(s) {
        return;
    }
    if s.shows.focus && !s.shows.selected.is_empty() {
        s.shows.focus = false;
        tx.focus_when_shown(key(&s.shows.selected), false);
    }
    let live = |show: &ShowSummary| show.status == ShowStatus::Live;
    if s.shows.show.as_ref().is_some_and(live) {
        let due = s.shows.read + LIVE;
        if now >= due {
            read(s);
        } else {
            tx.wake_after(std::time::Duration::from_secs_f64(due - now));
        }
    }
}

fn copy(s: &mut App, tx: &mut Tx) {
    if let Some(chapters) = s.shows.chapters.as_ref().filter(|c| !c.text.is_empty()) {
        tx.copy(chapters.text.clone());
        s.toast("Chapters copied.");
    }
}

/// `0:56`, `1:02:10`.
fn length(seconds: f64) -> String {
    let s = seconds.max(0.) as u64;
    match (s / 3600, s / 60 % 60, s % 60) {
        (0, m, s) => format!("{m}:{s:02}"),
        (h, m, s) => format!("{h}:{m:02}:{s:02}"),
    }
}

fn count(n: u64, one: &str) -> String {
    format!("{n} {one}{}", if n == 1 { "" } else { "s" })
}

fn started(at: &str) -> Option<DateTime<Local>> {
    let at = DateTime::parse_from_rfc3339(at).ok()?;
    Some(at.with_timezone(&Local))
}

fn day(at: Option<DateTime<Local>>) -> String {
    at.map_or_else(
        || "Unknown date".into(),
        |at| history::day(at.date_naive(), Local::now().date_naive()),
    )
}

fn kind(show: &ShowListItem) -> &'static str {
    match (show.destinations.is_empty(), show.takes.is_empty()) {
        (false, false) => "Stream and recording",
        (false, true) => "Stream",
        _ => "Recording",
    }
}

fn service(service: StreamService) -> &'static str {
    match service {
        StreamService::Custom => "Custom",
        StreamService::Youtube => "YouTube",
        StreamService::Twitch => "Twitch",
        StreamService::Kick => "Kick",
        StreamService::Facebook => "Facebook",
    }
}

/// An output by what it is, told apart only if there are several.
fn output(show: &ShowSummary, clock: &ShowClockInfo) -> String {
    let alike = |other: &&ShowClockInfo| {
        other.kind == clock.kind
            && (clock.kind == ShowClockKind::Take || other.service == clock.service)
    };
    let several = show.clocks.iter().filter(alike).count() > 1;
    match (clock.kind, several) {
        (ShowClockKind::Take, false) => "Recording".into(),
        (ShowClockKind::Take, true) => clock.label.clone(),
        (ShowClockKind::Stream, several) => {
            let name = clock.service.map_or("Stream", service);
            if several {
                format!("{name} · {}", clock.id)
            } else {
                name.into()
            }
        }
    }
}

fn key(id: &str) -> String {
    format!("shows:show:{id}")
}

fn show_row(show: &ShowListItem, chosen: bool) -> El {
    let time =
        started(&show.started_at).map_or_else(String::new, |at| at.format("%H:%M").to_string());
    let mut under = length(show.duration_seconds);
    if show.marker_count > 0 {
        under.push_str(&format!(" · {}", count(show.marker_count as u64, "marker")));
    }
    if show.outage_count > 0 {
        under.push_str(&format!(" · {}", count(show.outage_count.into(), "outage")));
    }
    let state = match show.status {
        ShowStatus::Live => Some(("Now", kit::accent())),
        ShowStatus::Interrupted => Some(("Cut off", warning())),
        ShowStatus::Finished => None,
    };
    let mut foot = row()
        .w_full()
        .center_y()
        .gap(8.)
        .child(kit::muted(&under).grow(1.).min_w(0.).truncate_fade());
    if let Some((word, color)) = state {
        foot.push_child(kit::muted(word).color(color));
    }
    let id = show.id.clone();
    let spoken = format!(
        "{} at {time}{}",
        kind(show),
        state.map_or_else(String::new, |(word, _)| format!(
            ", {}",
            word.to_lowercase()
        ))
    );
    let line = col()
        .key(key(&show.id))
        .role("option")
        .label(spoken)
        .description(under)
        .a11y_selected(chosen)
        .focusable(true)
        .tab_always(true)
        .press_on_return()
        .focus_ring(1., -1., kit::accent())
        .cursor(Cursor::Pointer)
        .w_full()
        .min_w(0.)
        .px(10.)
        .py(6.)
        .gap(2.)
        .child(
            row()
                .w_full()
                .center_y()
                .gap(6.)
                .child(kit::label(kind(show)).grow(1.).min_w(0.).truncate_fade())
                .child(kit::muted(time)),
        )
        .child(foot)
        .on_press({
            let id = id.clone();
            move |s: &mut App| select(s, &id)
        })
        .on_key(move |s: &mut App, ev, tx| {
            if !ev.mods.is_empty() {
                return false;
            }
            let all = &s.shows.list;
            let Some(from) = all.iter().position(|show| show.id == id) else {
                return false;
            };
            let to = match ev.key {
                Key::Up => from.saturating_sub(1),
                Key::Down => (from + 1).min(all.len() - 1),
                Key::Home => 0,
                Key::End => all.len() - 1,
                _ => return false,
            };
            let to = all[to].id.clone();
            select(s, &to);
            tx.focus(key(&to), true);
            tx.scroll_into_view(key(&to));
            true
        });
    if chosen {
        line.fill(kit::selected())
    } else {
        line.fill(kit::panel()).hover_fill(kit::hover())
    }
}

fn shows(s: &App) -> El {
    let mut view = col()
        .key("shows:list")
        .role("listbox")
        .label("Shows")
        .w(if s.width < 1000. { 260. } else { 300. })
        .min_h(0.)
        .gap(1.)
        .scroll(Default::default())
        .scroll_edge_fade(12.)
        .scroll_margin(36.);
    let mut last = None;
    for show in &s.shows.list {
        let day = day(started(&show.started_at));
        if last.as_ref() != Some(&day) {
            view.push_child(
                kit::title(&day)
                    .w_full()
                    .px(10.)
                    .py(7.)
                    .fill(kit::header())
                    .sticky_top(0.),
            );
            last = Some(day);
        }
        view.push_child(show_row(show, show.id == s.shows.selected));
    }
    view
}

fn group(title: &str, rows: impl IntoIterator<Item = El>) -> El {
    col()
        .w_full()
        .gap(1.)
        .child(
            kit::title(title)
                .w_full()
                .px(10.)
                .py(7.)
                .fill(kit::header()),
        )
        .children(rows)
}

fn line(lead: impl Into<String>, text: impl Into<String>, end: impl Into<String>) -> El {
    let (lead, end) = (lead.into(), end.into());
    let mut line = row()
        .w_full()
        .items_start()
        .gap(12.)
        .px(10.)
        .py(6.)
        .fill(kit::panel());
    if !lead.is_empty() {
        line.push_child(kit::mono(lead).color(kit::dim()).w(58.).h(18.));
    }
    line.push_child(kit::label(text).grow(1.).w(0.).min_w(0.).wrap_anywhere());
    if !end.is_empty() {
        line.push_child(kit::muted(end).h(18.));
    }
    line
}

fn chapters_view(s: &App, show: &ShowSummary) -> El {
    let mut head = row()
        .w_full()
        .min_h(32.)
        .center_y()
        .gap(8.)
        .px(10.)
        .fill(kit::header())
        .child(kit::title("Chapters").grow(1.));
    if show.clocks.len() > 1 {
        let mut choices = row().gap(3.).flex_wrap().justify_end();
        for clock in &show.clocks {
            let id = clock.id.clone();
            let name = output(show, clock);
            let on = s.shows.clock == clock.id;
            let choice = kit::quiet(format!("shows:clock:{id}"), &name, move |s| {
                choose_clock(s, &id)
            })
            .role("radio")
            .checked(on)
            .label(format!("Times on {name}"))
            .h(24.)
            .px(8.);
            choices.push_child(if on {
                choice.fill(kit::selected())
            } else {
                choice
            });
        }
        head.push_child(choices);
    }
    let mut view = col().w_full().gap(1.).child(head);
    let Some(chapters) = &s.shows.chapters else {
        return view;
    };
    let note = |text: String| {
        kit::muted(text)
            .w_full()
            .px(10.)
            .py(6.)
            .fill(kit::panel())
            .wrap_anywhere()
    };
    if chapters.text.is_empty() {
        view.push_child(note(format!(
            "YouTube needs at least 3 chapters of 10 seconds or more. This has {}. Scene changes \
             and markers make them.",
            chapters.chapters.len()
        )));
    }
    let sections = chapters.chapters.iter().any(|c| c.section.is_some());
    for chapter in &chapters.chapters {
        let end = match chapter.section {
            Some(n) if sections => format!("Part {n}"),
            _ => String::new(),
        };
        view.push_child(line(length(chapter.time_seconds), &chapter.label, end));
    }
    // The engine's own notes are for programs: ids, and how it merged them.
    let gap: f64 = show
        .outages
        .iter()
        .filter(|outage| outage.recovered && outage.destination == chapters.clock)
        .map(|outage| outage.duration_seconds)
        .filter(|seconds| *seconds <= DISCONNECT_PROTECTION_SECONDS)
        .sum();
    if sections {
        view.push_child(note(
            "Each part is a video of its own, after an outage of more than 90 seconds.".into(),
        ));
    }
    if gap >= 1. {
        view.push_child(note(format!(
            "Chapter times after the outage may be about {gap:.0} s late if the service removed the gap."
        )));
    }
    view
}

/// When something happened on the chosen output, or in the show if it
/// wasn't running then.
fn on_clock(s: &App, show: &ShowSummary, seconds: f64) -> String {
    let clock = show.clocks.iter().find(|clock| clock.id == s.shows.clock);
    match clock {
        Some(clock) if clock.kind == ShowClockKind::Stream => {
            length(seconds - clock.start_offset_seconds)
        }
        // A take leaves its pauses out, which only the engine knows.
        _ => length(seconds),
    }
}

fn problems(s: &App, show: &ShowSummary) -> Vec<El> {
    let mut rows = Vec::new();
    for clock in &show.clocks {
        let mut lost = Vec::new();
        if clock.dropped_frames > 0 {
            lost.push(format!("{} dropped", count(clock.dropped_frames, "frame")));
        }
        if clock.audio_dropouts > 0 {
            lost.push(count(clock.audio_dropouts, "audio gap"));
        }
        if let Some(why) = &clock.ended_reason {
            lost.push(why.clone());
        }
        if !lost.is_empty() {
            rows.push(line("", output(show, clock), lost.join(" · ")));
        }
    }
    for outage in &show.outages {
        let clock = show.clocks.iter().find(|c| c.id == outage.destination);
        let name = clock.map_or_else(|| outage.destination.clone(), |c| output(show, c));
        let mut text = if outage.recovered {
            format!("{name} was off for {:.0} s", outage.duration_seconds)
        } else {
            format!("{name} went off and didn’t come back")
        };
        if let Some(why) = &outage.reason {
            text.push_str(&format!(". {}", kit::sentence(why)));
        }
        rows.push(line(on_clock(s, show, outage.started_at_seconds), text, ""));
    }
    rows
}

fn about(s: &App) -> El {
    let view = col()
        .key(format!("shows:about:{}", s.shows.selected))
        .role("region")
        .label("Selected show")
        .w(0.)
        .grow(1.)
        .min_w(0.)
        .min_h(0.)
        .pl(20.)
        .gap(16.)
        .scroll(Default::default())
        .scroll_edge_fade(12.);
    let mut view = if s.shows.problem.is_empty() {
        view
    } else {
        view.child(problem(s))
    };
    let Some(show) = &s.shows.show else {
        return view;
    };
    let at = started(&show.started_at);
    let title = format!(
        "{} at {}",
        day(at),
        at.map_or_else(String::new, |at| at.format("%H:%M").to_string())
    );
    let mut facts = vec![length(show.duration_seconds)];
    facts.extend(show.setup.clone());
    let mut top = col()
        .w_full()
        .gap(4.)
        .child(kit::title(title).wrap_anywhere())
        .child(kit::muted(facts.join(" · ")).wrap_anywhere());
    match show.status {
        ShowStatus::Live => {
            top.push_child(kit::muted("Still going").color(kit::accent()));
        }
        ShowStatus::Interrupted => {
            top.push_child(
                kit::muted("Cut off: the engine stopped before it ended")
                    .color(warning())
                    .wrap(),
            );
        }
        ShowStatus::Finished => {}
    }
    view.push_child(top);
    if !show.clocks.is_empty() {
        view.push_child(chapters_view(s, show));
    }
    if !show.scenes.is_empty() {
        view.push_child(group(
            "Time in Each Scene",
            show.scenes.iter().map(|scene| {
                let end = if scene.switches > 1 {
                    format!("{} times", scene.switches)
                } else {
                    String::new()
                };
                line(length(scene.seconds), &scene.name, end)
            }),
        ));
    }
    if !show.markers.is_empty() {
        view.push_child(group(
            "Markers",
            show.markers.iter().map(|marker| {
                let (at, end) = match marker.clocks.get(&s.shows.clock) {
                    Some(at) => (length(*at), ""),
                    None => ("–".into(), "Not in this one"),
                };
                line(at, &marker.label, end)
            }),
        ));
    }
    let lost = problems(s, show);
    if lost.is_empty() {
        view.push_child(group("Dropped Frames and Outages", [line("", "None", "")]));
    } else {
        view.push_child(group("Dropped Frames and Outages", lost));
    }
    if !show.warnings.is_empty() {
        view.push_child(group(
            "Warnings",
            show.warnings.iter().map(|w| {
                line(
                    on_clock(s, show, w.time_seconds),
                    kit::sentence(&w.message),
                    "",
                )
            }),
        ));
    }
    view
}

fn problem(s: &App) -> El {
    col()
        .items_start()
        .gap(8.)
        .child(
            kit::label(&s.shows.problem)
                .role("alert")
                .color(kit::danger_color())
                .wrap_anywhere(),
        )
        .child(kit::button("shows:retry", "Try Again", |s| {
            s.shows.problem.clear();
            if s.shows.list.is_empty() {
                list(s);
            } else {
                read(s);
            }
        }))
}

pub fn dialog(s: &App) -> Option<El> {
    if !shown(s) {
        return None;
    }
    let height = (s.height - 144.).clamp(260., 544.);
    let body = if s.shows.list.is_empty() {
        let empty = col().w_full().center();
        if !s.shows.problem.is_empty() {
            empty.child(problem(s).max_w(460.))
        } else if s.shows.loading {
            empty
        } else {
            empty.child(kit::muted(
                "No shows yet. Each stream or recording is kept here.",
            ))
        }
    } else {
        row().w_full().min_h(0.).child(shows(s)).child(about(s))
    }
    .h(height);
    let ready = s
        .shows
        .chapters
        .as_ref()
        .is_some_and(|c| !c.text.is_empty());
    let button = kit::primary("shows:copy", "Copy Chapters", |_| {}).on_press(copy);
    let footer = row()
        .w_full()
        .center_y()
        .gap(8.)
        .child(el().grow(1.))
        .child(kit::button("shows:close", "Close", App::close_dialog))
        .child(if ready {
            button
        } else {
            button.disabled(true).inert().opacity(0.4)
        });
    Some(kit::sheet("Past Shows", 860., body, footer))
}
