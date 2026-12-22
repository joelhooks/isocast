//! Setup history: what changed, who changed it, and putting it back. The
//! engine keeps the versions and checks every restore; this window only
//! asks, so a refusal (while recording, say) is always the engine's own.
mod notice;
#[cfg(test)]
mod tests;
mod words;

use std::collections::{HashSet, VecDeque};
use std::rc::Rc;
use std::time::Duration;

use chrono::Local;
use isocast_protocol::api::Method;
use isocast_protocol::history::{
    HistoryChange, HistoryCheckpoint, HistoryCheckpointParams, HistoryDiff, HistoryDiffParams,
    HistoryList, HistoryListParams, HistoryOnly, HistoryRestoreParams, HistoryRestored,
    HistoryVersion,
};
use isocast_protocol::library::Library;
use rune::{Cursor, El, Key, col, el, row};

use crate::daemon::CallError;
use crate::{App, kit};

pub use notice::changed;
pub(crate) use words::day;

const PAGE: usize = 50;
/// The engine's own limit on a page.
const MOST: usize = 2_000;
/// Below this a check of what a restore changes needs no "Checking…".
const PATIENCE: f64 = 0.25;

#[derive(Default)]
pub struct State {
    page: Page,
    own: Own,
    heard: notice::Heard,
}

#[derive(Default)]
struct Page {
    /// Replies to an earlier list (another collection, a reopened view)
    /// are dropped.
    request: u64,
    versions: Vec<HistoryVersion>,
    more: bool,
    loading: bool,
    asked: f64,
    stale: bool,
    problem: String,
    everything: bool,
    collections: Vec<(String, String)>,
    selected: String,
    /// Arrow keys work as soon as the list is there.
    focus: bool,
    checking: Option<f64>,
    check: Option<Check>,
    busy: bool,
    refusal: String,
    name: String,
    note: String,
}

struct Check {
    version: String,
    revision: u64,
    /// From the live setup to the restored one.
    changes: Vec<HistoryChange>,
    /// What stays as it is while live, such as a muted microphone.
    notes: Vec<String>,
    /// Why the whole version can't be restored now.
    refused: Option<String>,
}

/// Versions this window made. The engine names the client only for plain
/// edits, so a restore made here is known by the id it answered with, and
/// a drag's by the revision it ended on.
#[derive(Default)]
struct Own {
    ids: HashSet<String>,
    revisions: VecDeque<u64>,
    /// What a remote engine calls this computer, once one of its own
    /// changes came back.
    name: Option<String>,
}

impl Own {
    fn made(&self, v: &HistoryVersion) -> bool {
        self.ids.contains(&v.id) || (v.name.is_none() && self.revisions.contains(&v.revision))
    }
}

impl State {
    /// An edit of this window's, as the engine confirmed it.
    pub fn made(&mut self, version: Option<&str>, revision: u64) {
        self.own.ids.extend(version.map(str::to_owned));
        self.own.revisions.push_back(revision);
        if self.own.revisions.len() > 400 {
            self.own.revisions.pop_front();
        }
    }
}

fn shown(s: &App) -> bool {
    s.dialog.split(':').next() == Some("history")
}

fn here<'a>(s: &'a App, v: &HistoryVersion) -> bool {
    let current: Option<&'a str> = s.client.collection();
    current.is_none_or(|id| id == v.collection)
}

fn collection_name<'a>(s: &'a App, v: &'a HistoryVersion) -> &'a str {
    let all = &s.history.page.collections;
    all.iter()
        .find(|(id, _)| *id == v.collection)
        .map_or(&v.collection, |(_, name)| name)
}

fn selected(s: &App) -> Option<&HistoryVersion> {
    let page = &s.history.page;
    page.versions.iter().find(|v| v.id == page.selected)
}

/// The version that is live: the newest of the collection in use.
fn current(s: &App) -> Option<&HistoryVersion> {
    s.history.page.versions.iter().find(|v| here(s, v))
}

fn ask<T: serde::de::DeserializeOwned>(
    s: &mut App,
    method: Method,
    done: impl FnOnce(&mut App, Result<T, CallError>) + 'static,
) {
    s.call(method, move |s, reply| {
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
        return "This engine is too old to keep history. Update Isocast on its computer.".into();
    }
    words::refusal(&error.message)
}

pub fn open(s: &mut App) {
    s.open_dialog("history", "");
    read(s, false);
    s.history.page.focus = true;
}

/// Start over, on this scene collection's versions or everything's.
fn read(s: &mut App, everything: bool) {
    let page = &mut s.history.page;
    *page = Page {
        request: page.request + 1,
        everything,
        collections: std::mem::take(&mut page.collections),
        ..Page::default()
    };
    collections(s);
    list(s, false);
}

/// An engine that restarted counts its revisions afresh.
pub fn reconnected(s: &mut App) {
    s.history.own.revisions.clear();
    reload(s);
}

/// After a switch to another collection or profile.
pub fn reload(s: &mut App) {
    s.history.heard = notice::Heard::default();
    if shown(s) {
        s.open_dialog("history", "");
        read(s, s.history.page.everything);
    }
}

fn collections(s: &mut App) {
    let request = s.history.page.request;
    ask::<Library>(s, Method::Library, move |s, result| {
        // Without the names the list still works, for the one in use.
        if let Ok(library) = result
            && s.history.page.request == request
        {
            s.history.page.collections = library
                .collections
                .into_iter()
                .map(|c| (c.id.clone(), if c.name.is_empty() { c.id } else { c.name }))
                .collect();
        }
    });
}

/// Read the newest versions again (as many as are shown), or the next
/// page of older ones.
fn list(s: &mut App, older: bool) {
    let collection = s.client.collection().map(str::to_owned);
    let now = s.now;
    let page = &mut s.history.page;
    if page.loading {
        page.stale |= !older;
        return;
    }
    let before = if older {
        if !page.more {
            return;
        }
        page.versions.last().map(|v| v.id.clone())
    } else {
        None
    };
    page.loading = true;
    page.asked = now;
    page.stale = false;
    let request = page.request;
    let params = HistoryListParams {
        limit: Some(if older {
            PAGE
        } else {
            page.versions.len().clamp(PAGE, MOST)
        }),
        before,
        collection: collection.filter(|_| !page.everything),
    };
    ask::<HistoryList>(s, Method::HistoryList(Some(params)), move |s, result| {
        if s.history.page.request != request || !shown(s) {
            return;
        }
        let problem = result.as_ref().err().map(explain);
        let page = &mut s.history.page;
        page.loading = false;
        page.problem =
            problem.map_or_else(String::new, |why| format!("Couldn’t read history. {why}"));
        if let Ok(list) = result {
            if older {
                page.versions.extend(list.versions);
            } else {
                page.versions = list.versions;
            }
            page.more = list.more;
            if !page.versions.iter().any(|v| v.id == page.selected) {
                page.selected = page
                    .versions
                    .first()
                    .map(|v| v.id.clone())
                    .unwrap_or_default();
                page.check = None;
            }
        }
        if page.stale {
            list(s, false);
        }
        check(s);
    });
}

fn select(s: &mut App, id: &str) {
    let page = &mut s.history.page;
    if page.busy || page.selected == id {
        return;
    }
    page.selected = id.to_owned();
    page.refusal.clear();
    check(s);
}

/// Ask what restoring the selected version would change. One question at
/// a time: a held arrow key passes many versions and wants the last.
fn check(s: &mut App) {
    let revision = s.session.revision;
    let Some(version) = selected(s).filter(|v| here(s, v)).map(|v| v.id.clone()) else {
        return;
    };
    let page = &mut s.history.page;
    if page.checking.is_some()
        || page
            .check
            .as_ref()
            .is_some_and(|c| c.version == version && c.revision == revision)
    {
        return;
    }
    page.checking = Some(s.now);
    let request = page.request;
    let params = HistoryRestoreParams {
        version: version.clone(),
        expected: None,
        revision: None,
        dry_run: true,
        only: None,
    };
    ask::<HistoryRestored>(s, Method::HistoryRestore(params), move |s, result| {
        match result {
            Ok(plan) => checked(
                s,
                request,
                Check {
                    version,
                    revision,
                    changes: plan.changes,
                    notes: plan.notes,
                    refused: None,
                },
            ),
            // The whole version is refused, but one source or scene of it
            // may not be. A plain comparison still says what differs.
            Err(error) => {
                let refused = Some(explain(&error));
                let params = HistoryDiffParams {
                    from: version.clone(),
                    to: None,
                };
                ask::<HistoryDiff>(s, Method::HistoryDiff(params), move |s, diff| {
                    let changes = diff.map_or_else(
                        |_| Vec::new(),
                        |diff| {
                            diff.changes
                                .into_iter()
                                .map(|c| HistoryChange {
                                    before: c.after,
                                    after: c.before,
                                    path: c.path,
                                })
                                .collect()
                        },
                    );
                    checked(
                        s,
                        request,
                        Check {
                            version,
                            revision,
                            changes,
                            notes: Vec::new(),
                            refused,
                        },
                    );
                });
            }
        }
    });
}

fn checked(s: &mut App, request: u64, result: Check) {
    let page = &mut s.history.page;
    if page.request != request {
        return;
    }
    page.checking = None;
    page.check = Some(result);
    if shown(s) {
        // Another version, or another setup, since it was asked.
        check(s);
    }
}

/// Put a version back as a change of this window's own, so ⌘Z takes it
/// back like any other edit.
fn put_back(
    s: &mut App,
    version: String,
    revision: u64,
    only: Option<HistoryOnly>,
    done: impl FnOnce(&mut App, Result<HistoryRestored, CallError>) + 'static,
) {
    s.session.remember(None);
    s.history.heard = notice::Heard::default();
    let params = HistoryRestoreParams {
        version,
        expected: None,
        revision: Some(revision),
        dry_run: false,
        only,
    };
    ask::<HistoryRestored>(s, Method::HistoryRestore(params), move |s, result| {
        if let Ok(restored) = &result
            && restored.applied
        {
            s.history.made(restored.version.as_deref(), revision + 1);
            s.reload();
        }
        done(s, result);
    });
}

/// `only` is one source or scene of the selected version, and its name.
fn restore(s: &mut App, only: Option<(HistoryOnly, String)>) {
    let Some(version) = selected(s) else { return };
    let point = words::point(version, None);
    let version = version.id.clone();
    let Some(before) = current(s).map(|v| v.id.clone()) else {
        return;
    };
    let page = &mut s.history.page;
    if page.busy {
        return;
    }
    let Some(revision) = page
        .check
        .as_ref()
        .filter(|c| c.version == version)
        .map(|c| c.revision)
    else {
        return;
    };
    page.busy = true;
    page.refusal.clear();
    let request = page.request;
    let (only, what) = only.map_or((None, "the setup".into()), |(only, name)| {
        (Some(only), name)
    });
    put_back(s, version, revision, only, move |s, result| {
        let open = shown(s) && s.history.page.request == request;
        if open {
            s.history.page.busy = false;
        }
        match result {
            Ok(restored) if restored.applied => {
                if open {
                    s.close_dialog();
                }
                s.offer(
                    noted(
                        format!("Restored {} from {point}", words::short(&what, 60)),
                        &restored.notes,
                    ),
                    "Undo",
                    Some(revision + 1),
                    Rc::new(move |s| undo(s, before.clone(), revision + 1, "Restore undone")),
                );
            }
            // It already matched. Say so from a fresh check.
            Ok(_) => s.history.page.check = None,
            Err(error) => {
                let message = if error.is_stale() {
                    "The setup just changed. Check what restoring changes now.".into()
                } else {
                    explain(&error)
                };
                if open {
                    s.history.page.refusal = message;
                    s.reload();
                    list(s, false);
                } else {
                    s.error(format!("Couldn’t restore: {message}"));
                }
            }
        }
    });
}

fn noted(said: String, notes: &[String]) -> String {
    if notes.is_empty() {
        return said;
    }
    format!("{said}. {}", notes.join(". "))
}

/// The notice's Undo: only onto the setup it was offered for.
fn undo(s: &mut App, version: String, revision: u64, said: &'static str) {
    s.notice = None;
    put_back(s, version, revision, None, move |s, result| match result {
        Ok(undone) => s.toast(noted(said.into(), &undone.notes)),
        Err(error) if error.is_stale() => {
            s.error("The setup changed again, so nothing was undone. See Edit › History.");
        }
        Err(error) => {
            let message = explain(&error);
            s.error(format!("Couldn’t undo: {message}"));
        }
    });
}

pub fn poll(s: &mut App, now: f64, tx: &mut rune::Tx) -> bool {
    let changed = notice::poll(s, now, tx);
    if shown(s) {
        // The live setup may have moved on since the last check.
        check(s);
        if s.dialog == "history" && s.history.page.focus && selected(s).is_some() {
            s.history.page.focus = false;
            tx.focus_when_shown(key(&s.history.page.selected), false);
        }
    }
    let page = &s.history.page;
    let asked = page.loading.then_some(page.asked);
    for since in [page.checking, asked].into_iter().flatten() {
        if shown(s) && now < since + PATIENCE {
            tx.wake_after(Duration::from_secs_f64(since + PATIENCE - now));
        }
    }
    changed
}

fn name_checkpoint(s: &mut App) {
    s.history.page.name.clear();
    s.history.page.note.clear();
    s.history.page.refusal.clear();
    s.open_dialog("history:checkpoint", "");
}

fn back(s: &mut App) {
    s.history.page.refusal.clear();
    s.open_dialog("history", "");
    check(s);
}

fn fits(text: &str, max: usize) -> bool {
    text.trim().chars().count() <= max
}

fn valid(page: &Page) -> bool {
    !page.name.trim().is_empty() && fits(&page.name, 80) && fits(&page.note, 500)
}

fn save_checkpoint(s: &mut App) {
    let page = &mut s.history.page;
    if page.busy || !valid(page) {
        return;
    }
    page.busy = true;
    page.refusal.clear();
    let request = page.request;
    let note = page.note.trim();
    let params = HistoryCheckpointParams {
        name: page.name.trim().into(),
        note: (!note.is_empty()).then(|| note.into()),
    };
    ask::<HistoryCheckpoint>(s, Method::HistoryCheckpoint(params), move |s, result| {
        let open = shown(s) && s.history.page.request == request;
        if open {
            s.history.page.busy = false;
        }
        match result {
            Ok(saved) => {
                s.history.own.ids.insert(saved.version.clone());
                if open {
                    s.history.page.selected = saved.version;
                    s.history.page.check = None;
                    back(s);
                    list(s, false);
                }
            }
            Err(error) => {
                let message = explain(&error);
                if open {
                    s.history.page.refusal = message;
                } else {
                    s.error(format!("Couldn’t save the checkpoint: {message}"));
                }
            }
        }
    });
}

fn checkpoint_dialog(s: &App) -> El {
    let page = &s.history.page;
    let name = kit::field("history:name", &page.name, "Name", |s, text| {
        s.history.page.name = text
    })
    .autofocus()
    .on_submit(|s: &mut App, _| save_checkpoint(s));
    let note = kit::field("history:note", &page.note, "Optional", |s, text| {
        s.history.page.note = text
    })
    .label("Note")
    .on_submit(|s: &mut App, _| save_checkpoint(s));
    let mut body = col()
        .gap(6.0)
        .child(kit::muted("Name"))
        .child(name)
        .child(kit::muted("Note").pt(6.0))
        .child(note);
    let long = if !fits(&page.name, 80) {
        "Use a name of up to 80 characters."
    } else if !fits(&page.note, 500) {
        "Use a note of up to 500 characters."
    } else {
        &page.refusal
    };
    if !long.is_empty() {
        body.push_child(
            kit::muted(long)
                .role("alert")
                .color(kit::danger_color())
                .wrap_anywhere(),
        );
    }
    let save = kit::primary(
        "history:save",
        if page.busy { "Saving…" } else { "Save" },
        save_checkpoint,
    );
    let footer = row()
        .gap(8.0)
        .child(kit::quiet("history:cancel", "Cancel", back))
        .child(if valid(page) {
            save.default_button()
        } else {
            off(save)
        });
    let (body, footer) = if page.busy {
        (body.inert(), footer.inert())
    } else {
        (body, footer)
    };
    kit::sheet("Save Checkpoint", 400.0, body, footer)
}

fn off(button: El) -> El {
    button.disabled(true).inert().opacity(0.4)
}

fn key(id: &str) -> String {
    format!("history:version:{id}")
}

fn version_row(s: &App, v: &HistoryVersion, chosen: bool, live: bool) -> El {
    let setup = s.session.setup.as_deref();
    let title = words::title(
        v,
        &s.history.page.versions,
        &s.history.page.collections,
        setup,
        words::ROW,
    );
    let mut under = words::who(v, s.history.own.made(v));
    if !here(s, v) {
        under = format!("{under} · {}", collection_name(s, v));
    }
    let detail = words::detail(v, setup);
    if !detail.is_empty() {
        under = format!("{under} · {detail}");
    }
    let time = words::time(v);
    let spoken = format!(
        "{}{title}, {time}{}",
        if v.name.is_some() { "Checkpoint: " } else { "" },
        if live { ", current setup" } else { "" }
    );
    let mut head = row().w_full().center_y().gap(6.0);
    if v.name.is_some() {
        head.push_child(
            kit::icon(
                format!("history:flag:{}", v.id),
                "flag",
                "Checkpoint",
                |_| {},
            )
            .size(16.0, 16.0)
            .inert()
            .a11y_hidden(),
        );
    }
    head.push_child(kit::label(&title).grow(1.0).min_w(0.0).truncate_fade());
    head.push_child(kit::muted(time));
    let mut foot = row()
        .w_full()
        .center_y()
        .gap(8.0)
        .child(kit::muted(&under).grow(1.0).min_w(0.0).truncate_fade());
    if live {
        foot.push_child(kit::muted("Current").color(kit::accent()));
    }
    let id = v.id.clone();
    let line = col()
        .key(key(&v.id))
        .role("option")
        .label(spoken)
        .description(under)
        .a11y_selected(chosen)
        .focusable(true)
        .tab_always(true)
        .press_on_return()
        .focus_ring(1.0, -1.0, kit::accent())
        .cursor(Cursor::Pointer)
        .w_full()
        .min_w(0.0)
        .px(10.0)
        .py(6.0)
        .gap(2.0)
        .child(head)
        .child(foot)
        .on_press({
            let id = id.clone();
            move |s: &mut App| select(s, &id)
        })
        .on_key(move |s: &mut App, ev, tx| {
            if !ev.mods.is_empty() {
                return false;
            }
            let all = &s.history.page.versions;
            let Some(from) = all.iter().position(|v| v.id == id) else {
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

fn problem(page: &Page) -> El {
    col()
        .gap(8.0)
        .child(
            kit::label(&page.problem)
                .role("alert")
                .color(kit::danger_color())
                .wrap_anywhere(),
        )
        .child(kit::button("history:retry", "Try Again", |s| {
            s.history.page.problem.clear();
            list(s, false);
        }))
}

/// Nothing to list: still reading, unreadable, or no history yet.
fn nothing(s: &App) -> El {
    let page = &s.history.page;
    let view = col().w_full().center();
    if !page.problem.is_empty() {
        view.child(problem(page).max_w(460.0).center())
    } else if !page.loading {
        view.child(kit::muted("No history yet"))
    } else if s.now >= page.asked + PATIENCE {
        view.child(kit::muted("Reading history…"))
    } else {
        view
    }
}

fn versions(s: &App) -> El {
    let page = &s.history.page;
    let mut view = col()
        .key("history:list")
        .role("listbox")
        .label("Versions")
        .w(340.0)
        .min_h(0.0)
        .gap(1.0)
        .scroll(Default::default())
        .scroll_edge_fade(12.0)
        // Clear of the day that stays at the top.
        .scroll_margin(36.0)
        .on_scroll_tail_gap(240.0, |s: &mut App, far| {
            if !far {
                list(s, true);
            }
        });
    if !page.problem.is_empty() {
        view.push_child(problem(page).items_start().pb(8.0));
    }
    let today = Local::now().date_naive();
    let live = current(s).map(|v| v.id.as_str());
    let mut day = None;
    for v in &page.versions {
        let date = words::local(v).map(|at| at.date_naive());
        if date != day {
            day = date;
            let name = date.map_or_else(|| "Unknown date".into(), |d| words::day(d, today));
            view.push_child(
                kit::title(name)
                    .w_full()
                    .px(10.0)
                    .py(7.0)
                    .fill(kit::header())
                    .sticky_top(0.0),
            );
        }
        let chosen = v.id == page.selected;
        let live = live == Some(v.id.as_str());
        let version = (
            s.history.own.made(v),
            chosen,
            live,
            s.session.revision,
            page.versions.len(),
            page.collections.len(),
        );
        view.push_child(rune::memo(key(&v.id), version, || {
            version_row(s, v, chosen, live)
        }));
    }
    if page.more {
        view.push_child(kit::muted("Reading older versions…").px(10.0).py(8.0));
    }
    view
}

fn change_row(change: &words::Row) -> El {
    let mut value = row().w(0.0).grow(1.0).min_w(0.0).flex_wrap().gap(6.0);
    if !change.before.is_empty() {
        value = value
            .child(
                kit::muted(&change.before)
                    .shrink()
                    .min_w(0.0)
                    .wrap_anywhere(),
            )
            .child(kit::muted("→"));
    }
    value = value.child(
        kit::muted(&change.after)
            .color(kit::ink())
            .shrink()
            .min_w(0.0)
            .wrap_anywhere(),
    );
    row()
        .w_full()
        .items_start()
        .gap(12.0)
        .px(10.0)
        .py(6.0)
        .fill(kit::panel())
        .child(kit::muted(&change.label).w(150.0).wrap_anywhere())
        .child(value)
}

fn group(s: &App, at: usize, group: &words::Group, alone: bool) -> El {
    let mut head = row()
        .w_full()
        .min_h(32.0)
        .center_y()
        .gap(8.0)
        .px(10.0)
        .fill(kit::header());
    if let Some(icon) = group.icon {
        head.push_child(
            kit::icon(format!("history:glyph:{at}"), icon, &group.name, |_| {})
                .size(16.0, 16.0)
                .inert()
                .a11y_hidden(),
        );
    }
    head.push_child(
        kit::title(&group.name)
            .grow(1.0)
            .min_w(0.0)
            .truncate_fade()
            .help_when_truncated(&group.name),
    );
    if let Some(only) = group.place.only().filter(|_| !alone) {
        let name = group.name.clone();
        let button = kit::quiet(
            format!("history:only:{at}"),
            "Restore Only This",
            move |s| restore(s, Some((only.clone(), name.clone()))),
        )
        .label(format!("Restore only {}", group.name))
        .mr(-10.0);
        head.push_child(if s.history.page.busy {
            off(button)
        } else {
            button
        });
    }
    col()
        .w_full()
        .gap(1.0)
        .child(head)
        .children(group.rows.iter().map(change_row))
}

fn about(s: &App) -> El {
    let page = &s.history.page;
    let view = col()
        .key(format!("history:about:{}", page.selected))
        .role("region")
        .label("Selected version")
        .w(0.0)
        .grow(1.0)
        .min_w(0.0)
        .min_h(0.0)
        .pl(20.0)
        .gap(16.0)
        .scroll(Default::default())
        .scroll_edge_fade(12.0);
    let Some(v) = selected(s) else { return view };
    let setup = s.session.setup.as_deref();
    let title = words::title(v, &page.versions, &page.collections, setup, words::WHOLE);
    let mut top = col()
        .w_full()
        .gap(4.0)
        .child(kit::title(&title).wrap_anywhere())
        .child(
            kit::muted(format!(
                "{} · {}",
                words::who(v, s.history.own.made(v)),
                words::when(v)
            ))
            .wrap_anywhere(),
        );
    let (mut lines, unlisted) = words::summary(v, setup, words::WHOLE);
    if v.name.is_some() {
        // A checkpoint changes nothing. Its note says why it's kept.
        lines = vec![v.message.clone()];
    } else {
        if unlisted > 0 {
            lines.push(words::more(unlisted));
        } else if lines.len() == 1 && lines[0] == title {
            lines.clear();
        }
        // A switch to another collection has nothing else to say.
        lines.retain(|line| *line != v.message);
    }
    lines.retain(|line| !line.is_empty());
    if !lines.is_empty() {
        top.push_child(
            col().w_full().gap(2.0).pt(6.0).children(
                lines
                    .into_iter()
                    .map(|line| kit::label(line).wrap_anywhere()),
            ),
        );
    }
    let mut view = view.child(top);
    let refused = |why: &str| {
        kit::label(why)
            .role("alert")
            .color(kit::danger_color())
            .wrap_anywhere()
    };
    if !page.refusal.is_empty() {
        view.push_child(refused(&page.refusal));
    }
    if !here(s, v) {
        let name = collection_name(s, v);
        view.push_child(
            col()
                .items_start()
                .gap(8.0)
                .child(kit::label(format!("Switch to “{name}” to restore it.")).wrap())
                .child(kit::button(
                    "history:library",
                    "Scene Collections…",
                    crate::library::open,
                )),
        );
        return view;
    }
    let Some(check) = page.check.as_ref().filter(|c| c.version == v.id) else {
        if page.checking.is_some_and(|since| s.now >= since + PATIENCE) {
            view.push_child(kit::muted("Checking what restoring changes…"));
        }
        return view;
    };
    if let Some(why) = &check.refused {
        view.push_child(refused(why));
    }
    if !check.notes.is_empty() {
        view.push_child(kit::muted(check.notes.join(". ")).wrap());
    }
    if check.changes.is_empty() {
        if check.refused.is_none() {
            view.push_child(
                kit::label(if current(s).is_some_and(|x| x.id == v.id) {
                    "This is the current setup. Choose an earlier version to restore it."
                } else {
                    "Same as the current setup."
                })
                .wrap(),
            );
        }
        return view;
    }
    let groups = words::groups(&check.changes, setup);
    let alone = groups.len() == 1;
    view.child(
        col()
            .w_full()
            .gap(8.0)
            .child(kit::title("What restoring changes"))
            .children(
                groups
                    .iter()
                    .enumerate()
                    .map(|(at, g)| group(s, at, g, alone)),
            ),
    )
}

pub fn dialog(s: &App) -> Option<El> {
    match s.dialog.as_str() {
        "history" => {}
        "history:checkpoint" => return Some(checkpoint_dialog(s)),
        _ => return None,
    }
    let page = &s.history.page;
    let height = (s.height - 144.0).clamp(260.0, 544.0);
    let body = if page.versions.is_empty() {
        nothing(s)
    } else {
        row().w_full().min_h(0.0).child(versions(s)).child(about(s))
    }
    .h(height);
    let ready = selected(s).is_some_and(|v| {
        page.check
            .as_ref()
            .is_some_and(|c| c.version == v.id && c.refused.is_none() && !c.changes.is_empty())
    }) && !page.busy
        && s.connected();
    let mut footer =
        row()
            .w_full()
            .center_y()
            .gap(8.0)
            .child(if s.connected() && s.session.setup.is_some() {
                kit::button("history:checkpoint", "Save Checkpoint…", name_checkpoint)
            } else {
                off(kit::button(
                    "history:checkpoint",
                    "Save Checkpoint…",
                    |_| {},
                ))
            });
    if page.collections.len() > 1 {
        footer.push_child(
            kit::toggle(
                "history:everything",
                "All scene collections",
                page.everything,
                |s| read(s, !s.history.page.everything),
            )
            .ml(8.0),
        );
    }
    let restore_button = kit::primary(
        "history:restore",
        if page.busy { "Restoring…" } else { "Restore" },
        |s| restore(s, None),
    );
    footer = footer
        .child(el().grow(1.0))
        .child(kit::button("history:close", "Close", App::close_dialog))
        .child(if ready {
            restore_button
        } else {
            off(restore_button)
        });
    Some(kit::sheet("History", 860.0, body, footer))
}
