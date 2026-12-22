//! History in the words the rest of the window uses. The engine names
//! things by id and setup path; people know them by the names in the docks.
use chrono::{DateTime, Local, NaiveDate};
use isocast_protocol::history::{HistoryChange, HistoryOnly, HistoryVersion};
use isocast_protocol::{CanvasId, SceneItem, Setup};
use serde_json::Value;

use crate::{engine, mixer::balance_text, model, properties::humanize};

/// Who made a change. The label is the client's own; only `origin` comes
/// from the engine, so a paired computer never reads as this window.
pub(super) fn who(v: &HistoryVersion, own: bool) -> String {
    let remote = v.origin == "remote";
    let paired = |name: &str| {
        if remote {
            format!("{name} on a paired computer")
        } else {
            name.to_owned()
        }
    };
    if v.origin == "obs-websocket" {
        return "obs-websocket app".into();
    }
    if own {
        return "You".into();
    }
    match v.by.as_str() {
        "app" if remote => "A paired computer".into(),
        "app" if engine::is_local() => "You".into(),
        "cli" => paired("Command line"),
        "mcp" => paired("An agent"),
        // The engine labels a change with itself when the client gave no
        // name (hotkeys, imports, and every restore and checkpoint).
        "engine" if remote => "A paired computer".into(),
        "app" | "engine" | "" => {
            if engine::is_local() {
                "This computer".into()
            } else {
                engine::hello().map_or_else(|| "The engine’s computer".into(), |h| h.name)
            }
        }
        by => by.strip_prefix("mcp:").map_or_else(|| by.into(), paired),
    }
}

/// An author's label inside a sentence. Names keep their capitals.
pub(super) fn inside(who: &str) -> String {
    if ["Command line", "An agent", "A paired", "This computer"]
        .iter()
        .any(|label| who.starts_with(label))
    {
        lower(who)
    } else {
        who.into()
    }
}

/// Name lengths in a row, and where there's room to wrap.
pub(super) const ROW: usize = 24;
pub(super) const WHOLE: usize = 160;

pub(super) fn local(v: &HistoryVersion) -> Option<DateTime<Local>> {
    DateTime::parse_from_rfc3339(&v.at)
        .ok()
        .map(|at| at.with_timezone(&Local))
}

pub(crate) fn day(date: NaiveDate, today: NaiveDate) -> String {
    match (today - date).num_days() {
        0 => "Today".into(),
        1 => "Yesterday".into(),
        2..=300 => date.format("%A, %B %-d").to_string(),
        _ => date.format("%B %-d, %Y").to_string(),
    }
}

pub(super) fn time(v: &HistoryVersion) -> String {
    local(v).map_or_else(|| v.at.clone(), |at| at.format("%H:%M").to_string())
}

pub(super) fn when(v: &HistoryVersion) -> String {
    local(v).map_or_else(
        || v.at.clone(),
        |at| {
            format!(
                "{} at {}",
                day(at.date_naive(), Local::now().date_naive()),
                at.format("%H:%M:%S")
            )
        },
    )
}

/// A version as the point in time it stands for: its checkpoint name or
/// its time, with the day unless that is `today`'s.
pub(super) fn point(v: &HistoryVersion, today: Option<NaiveDate>) -> String {
    let today = today.unwrap_or_else(|| Local::now().date_naive());
    match (&v.name, local(v)) {
        (Some(name), _) => format!("“{name}”"),
        (_, Some(at)) if at.date_naive() == today => at.format("%H:%M").to_string(),
        (_, Some(at)) => at.format("%b %-d, %H:%M").to_string(),
        _ => "an earlier version".into(),
    }
}

/// The line that names a version: its checkpoint name, the reason given
/// for it, or what it did.
pub(super) fn title(
    v: &HistoryVersion,
    all: &[HistoryVersion],
    collections: &[(String, String)],
    setup: Option<&Setup>,
    names: usize,
) -> String {
    if let Some(name) = &v.name {
        return name.clone();
    }
    if let Some(from) = &v.restored_from {
        let place = all.iter().find(|old| old.id == *from).map_or_else(
            || "an earlier version".into(),
            |old| point(old, local(v).map(|at| at.date_naive())),
        );
        return if v.message.starts_with("Undo") {
            format!("Undid changes back to {place}")
        } else {
            format!("Restored from {place}")
        };
    }
    if let Some(pair) = v.message.strip_prefix("Switched to collection ")
        && let Some((id, _)) = pair.split_once(" and profile ")
        && let Some((_, name)) = collections.iter().find(|(known, _)| known == id)
    {
        return format!("Switched to “{name}”");
    }
    if !v.message.is_empty() {
        return one_line(&v.message);
    }
    summary(v, setup, names)
        .0
        .into_iter()
        .next()
        .unwrap_or_else(|| "Setup changed".into())
}

/// What stands under the title, after who made it.
pub(super) fn detail(v: &HistoryVersion, setup: Option<&Setup>) -> String {
    if v.name.is_some() {
        return one_line(&v.message);
    }
    let (lines, unlisted) = summary(v, setup, ROW);
    let rest = lines.len().saturating_sub(1) + unlisted;
    if v.message.is_empty() && v.restored_from.is_none() {
        return if rest > 0 { more(rest) } else { String::new() };
    }
    match lines.first() {
        Some(first) if *first == v.message => String::new(),
        Some(first) if rest > 0 => format!("{first} and {}", more(rest)),
        Some(first) => first.clone(),
        None => String::new(),
    }
}

pub(super) fn more(n: usize) -> String {
    format!("{n} more change{}", if n == 1 { "" } else { "s" })
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(super) fn short(text: &str, max: usize) -> String {
    let text = one_line(text);
    if text.chars().count() <= max {
        return text;
    }
    let cut: String = text.chars().take(max).collect();
    // At a word, unless that loses much of the line.
    let end = cut.rfind(' ').filter(|at| at * 4 > cut.len() * 3);
    let cut = &cut[..end.unwrap_or(cut.len())];
    format!("{}…", cut.trim_end_matches([' ', ',', ';', ':']))
}

/// The engine's refusal for someone reading, not composing a patch. Its
/// paths count into the version, whose order needn't be the live setup's,
/// so they can say what kind of thing is wrong but not name it.
pub(super) fn refusal(message: &str) -> String {
    if message.contains("omits private data") {
        return "Part of this version was private, like a key in a web address, so history didn’t \
                keep it. Restore only the other sources and scenes, or set it up again first."
            .into();
    }
    let problems = message
        .strip_prefix("the change leaves problems, so nothing was applied:")
        .unwrap_or(message);
    let lines: Vec<_> = problems
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(|line| match line.split_once(": ") {
            Some((path, why)) if !path.contains(' ') => {
                let all = parts(path.strip_prefix("setup.").unwrap_or(path));
                let kind = match all.first() {
                    Some(part) if part.name == "sources" && part.id.is_some() => "A source’s",
                    Some(part) if part.name == "scenes" && part.id.is_some() => "A scene’s",
                    _ => return upper(why),
                };
                match all.last() {
                    Some(last) if all.len() > 1 => {
                        format!("{kind} {}: {why}", lower(&humanize(last.name)))
                    }
                    _ => format!("{kind} settings: {why}"),
                }
            }
            _ => upper(line),
        })
        .collect();
    lines.join("\n")
}

struct Part<'a> {
    name: &'a str,
    id: Option<&'a str>,
}

/// `scenes[live].items[cam].rect.x` as its parts. Ids can hold dots.
fn parts(path: &str) -> Vec<Part<'_>> {
    let mut out = Vec::new();
    let mut rest = path;
    while !rest.is_empty() {
        let end = rest.find(['.', '[']).unwrap_or(rest.len());
        let name = &rest[..end];
        rest = &rest[end..];
        let mut id = None;
        if let Some(inner) = rest.strip_prefix('[')
            && let Some((value, after)) = inner.split_once(']')
        {
            id = Some(value);
            rest = after;
        }
        out.push(Part { name, id });
        rest = rest.strip_prefix(['.', '[']).unwrap_or(rest);
    }
    out
}

fn find_item<'a>(items: &'a [SceneItem], id: &str) -> Option<&'a SceneItem> {
    items.iter().find_map(|item| {
        if model::key(item) == id {
            Some(item)
        } else {
            find_item(&item.children, id)
        }
    })
}

fn source_name(setup: Option<&Setup>, id: &str) -> Option<String> {
    let source = model::find_source(setup?, id)?;
    Some(model::source_name(source).to_owned())
}

fn scene_name(setup: Option<&Setup>, id: &str) -> Option<String> {
    let scene = model::find_scene(setup?, id)?;
    Some(model::scene_name(scene).to_owned())
}

/// An item by the name the Sources dock gives it, also when only the
/// version still has it (`saved`).
fn item_name(
    setup: Option<&Setup>,
    scene: Option<&str>,
    id: &str,
    saved: &Value,
    changes: &[HistoryChange],
) -> String {
    if let Some(setup) = setup {
        let live = scene
            .and_then(|scene| model::find_scene(setup, scene))
            .and_then(|scene| find_item(&scene.items, id));
        let old = || serde_json::from_value::<SceneItem>(saved.clone()).ok();
        if let Some(item) = live {
            return model::item_label(setup, item);
        }
        if let Some(item) = old() {
            // Its source can be coming back with it.
            let gone = item
                .source
                .as_deref()
                .filter(|id| model::find_source(setup, id).is_none());
            return gone.map_or_else(
                || model::item_label(setup, &item),
                |id| {
                    let path = format!("sources[{id}]");
                    changes
                        .iter()
                        .filter(|c| c.path == path)
                        .find_map(|c| c.after["name"].as_str().or(c.before["name"].as_str()))
                        .map_or_else(|| named(id), str::to_owned)
                },
            );
        }
    }
    source_name(setup, id).unwrap_or_else(|| named(id))
}

fn named(id: &str) -> String {
    humanize(&id.replace(['-', ' '], "_"))
}

/// A setting as Properties and the mixer label it.
fn field(parts: &[Part<'_>]) -> String {
    let path = parts.iter().map(|p| p.name).collect::<Vec<_>>().join(".");
    match path.as_str() {
        "audio.gain_db" | "gain" => return "Volume".into(),
        "audio.offset_ms" => return "Sync offset".into(),
        "audio.monitor" => return "Audio monitoring".into(),
        "audio.leave_out_of_vod" => return "Leave out of Twitch VOD".into(),
        "rect.x" => return "Position X".into(),
        "rect.y" => return "Position Y".into(),
        "rect.width" => return "Width".into(),
        "rect.height" => return "Height".into(),
        "style.radius" => return "Corner radius".into(),
        "style.transform.rotate" => return "Rotation".into(),
        "content.size" => return "Text size".into(),
        "items" | "children" => return "Layer order".into(),
        _ => {}
    }
    let words: Vec<String> = parts
        .iter()
        .enumerate()
        .filter(|(i, p)| {
            // The group these sit in says nothing on its own.
            i + 1 == parts.len() || !matches!(p.name, "audio" | "style" | "transform" | "content")
        })
        .map(|(_, p)| match (p.name, p.id) {
            ("filters" | "audio_filters", Some(id)) => format!("{} filter", named(id)),
            (name, Some(id)) => format!("{} {}", humanize(name), named(id)),
            (name, None) => humanize(name),
        })
        .collect();
    let mut out = String::new();
    for word in words {
        if out.is_empty() {
            out = word;
        } else {
            out.push(' ');
            out.push_str(&lower(&word));
        }
    }
    out
}

/// Mid-sentence, except for initials ("ISO", "URL").
fn lower(text: &str) -> String {
    let mut chars = text.chars();
    match (chars.next(), chars.next()) {
        (Some(a), Some(b)) if !b.is_uppercase() => {
            a.to_lowercase().chain([b]).chain(chars).collect()
        }
        _ => text.into(),
    }
}

fn upper(text: &str) -> String {
    let mut chars = text.chars();
    chars
        .next()
        .map(|c| c.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

/// The engine's summary in plain words, and how many changes it left out.
/// Its lines read `Main (main): items[cam].rect.x 10 → 20`; a line in any
/// other shape is shown as it came.
///
/// `names` is how much of a source's or scene's name to keep, so that a long
/// one leaves room in a row for what changed.
pub(super) fn summary(
    v: &HistoryVersion,
    setup: Option<&Setup>,
    names: usize,
) -> (Vec<String>, usize) {
    let mut out: Vec<String> = Vec::new();
    let mut unlisted = 0;
    // A drag changes four numbers and is one thing to a person.
    let mut placed: Option<(String, bool, bool)> = None;
    let settle = |out: &mut Vec<String>, placed: &mut Option<(String, bool, bool)>| {
        if let Some((what, moved, resized)) = placed.take() {
            let verb = match (moved, resized) {
                (true, true) => "Moved and resized",
                (false, true) => "Resized",
                _ => "Moved",
            };
            out.push(format!("{verb} {what}"));
        }
    };
    for line in &v.summary {
        if let Some(n) = line
            .strip_suffix(" more changes")
            .and_then(|n| n.parse::<usize>().ok())
        {
            unlisted = n;
            continue;
        }
        let read = Line::read(line, setup).map(|line| line.clip(names));
        if let Some(Line {
            item: Some(item),
            scene: Some(scene),
            parts,
            ..
        }) = &read
            && let [first, second] = parts.as_slice()
            && first.name == "rect"
        {
            let what = format!("{item} in {scene}");
            let moved = matches!(second.name, "x" | "y");
            match &mut placed {
                Some((same, m, r)) if *same == what => {
                    *m |= moved;
                    *r |= !moved;
                }
                _ => {
                    settle(&mut out, &mut placed);
                    placed = Some((what, moved, !moved));
                }
            }
            continue;
        }
        settle(&mut out, &mut placed);
        out.push(read.map_or_else(|| line.clone(), |line| line.say()));
    }
    settle(&mut out, &mut placed);
    (out, unlisted)
}

struct Line<'a> {
    verb: Option<&'a str>,
    /// The source, or the scene the item sits in.
    scene: Option<String>,
    item: Option<String>,
    parts: Vec<Part<'a>>,
    tail: &'a str,
}

impl<'a> Line<'a> {
    fn read(line: &'a str, setup: Option<&Setup>) -> Option<Self> {
        let (verb, rest) = ["Added ", "Removed ", "Changed "]
            .into_iter()
            .find_map(|verb| Some((Some(verb.trim_end()), line.strip_prefix(verb)?)))
            .unwrap_or((None, line));
        if verb.is_some() {
            for kind in ["source ", "scene ", "canvas "] {
                if let Some(label) = rest.strip_prefix(kind) {
                    let (name, _) = split_label(label);
                    return Some(Self {
                        verb,
                        scene: Some(format!("{kind}{name}")),
                        item: None,
                        parts: Vec::new(),
                        tail: "",
                    });
                }
            }
        }
        let known = |id: &str| {
            setup.is_some_and(|x| {
                model::find_source(x, id).is_some() || model::find_scene(x, id).is_some()
            })
        };
        // "Name (id): path", or "id: path" for one without a name.
        let (label, rest) = match rest.split_once("): ") {
            Some((label, after)) if label.contains(" (") => (Some(label), after),
            _ => match rest.split_once(": ") {
                Some((id, after)) if known(id) => (Some(id), after),
                _ => (None, rest),
            },
        };
        let (scene, id) = label.map_or((None, None), |label| {
            let (name, id) = match label.rsplit_once(" (") {
                Some((name, id)) => (name.to_owned(), id),
                None => (label.to_owned(), label),
            };
            (Some(name), Some(id))
        });
        let end = rest.find([' ', ':']).unwrap_or(rest.len());
        let (path, tail) = rest.split_at(end);
        if scene.is_none() && !path.contains(['.', '[']) {
            return None;
        }
        let mut item = None;
        let parts = parts(path)
            .into_iter()
            .filter(|p| match (p.name, p.id) {
                ("items" | "children", Some(key)) => {
                    item = Some(item_name(setup, id, key, &Value::Null, &[]));
                    false
                }
                _ => true,
            })
            .collect();
        Some(Self {
            verb,
            scene,
            item,
            parts,
            tail,
        })
    }

    fn clip(mut self, names: usize) -> Self {
        for name in [&mut self.scene, &mut self.item].into_iter().flatten() {
            *name = short(name, names);
        }
        self
    }

    fn say(&self) -> String {
        let what = field(&self.parts);
        // These are left out of a setup while off.
        let switch = matches!(
            self.parts.as_slice(),
            [audio, name] if audio.name == "audio" && matches!(name.name, "mono" | "follow" | "leave")
        );
        let mut tail = minus(self.tail).replacen("out of vod", "out of Twitch VOD", 1);
        let mut doing = match self.verb {
            Some("Added") => "added ",
            Some("Removed") => "cleared ",
            Some(_) => "changed ",
            None => "",
        };
        if let Some((rest, value)) = tail.split_once(": ") {
            let to = if matches!(value, "on" | "off") {
                ""
            } else {
                "set to "
            };
            tail = format!("{rest} {to}{value}");
        } else if switch && self.verb == Some("Removed") {
            doing = "";
            tail.push_str(" off");
        }
        match (&self.scene, &self.item, self.verb) {
            (Some(scene), Some(item), Some(verb)) if self.parts.is_empty() => {
                let to = if verb == "Added" { "to" } else { "from" };
                format!("{verb} {item} {to} {scene}")
            }
            (Some(label), None, Some(verb)) if self.parts.is_empty() => format!("{verb} {label}"),
            (Some(scene), Some(item), _) => {
                format!("{item} in {scene}: {doing}{}{tail}", lower(&what))
            }
            (Some(name), None, _) => format!("{name}: {doing}{}{tail}", lower(&what)),
            (None, _, Some(verb)) => format!("{verb} {}{tail}", lower(&what)),
            (None, _, None) => format!("{}{tail}", upper(&what)),
        }
    }
}

/// The window writes a true minus sign.
fn minus(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        let negative = c == '-'
            && (out.is_empty() || out.ends_with(' '))
            && chars.peek().is_some_and(char::is_ascii_digit);
        out.push(if negative { '\u{2212}' } else { c });
    }
    out
}

fn split_label(label: &str) -> (&str, Option<&str>) {
    label
        .strip_suffix(')')
        .and_then(|l| l.rsplit_once(" ("))
        .map_or((label, None), |(name, id)| (name, Some(id)))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Place {
    Source(String),
    Scene(String),
    Rest(String),
}

impl Place {
    pub fn only(&self) -> Option<HistoryOnly> {
        match self {
            Self::Source(id) => Some(HistoryOnly {
                sources: vec![id.clone()],
                scenes: Vec::new(),
            }),
            Self::Scene(id) => Some(HistoryOnly {
                sources: Vec::new(),
                scenes: vec![id.clone()],
            }),
            Self::Rest(_) => None,
        }
    }
}

pub(super) struct Row {
    pub label: String,
    pub before: String,
    pub after: String,
}

pub(super) struct Group {
    pub place: Place,
    pub name: String,
    pub icon: Option<&'static str>,
    pub rows: Vec<Row>,
}

/// What a restore changes, one group per source or scene. `before` is the
/// live setup.
pub(super) fn groups(changes: &[HistoryChange], setup: Option<&Setup>) -> Vec<Group> {
    let mut out: Vec<Group> = Vec::new();
    let mut used = vec![false; changes.len()];
    for (i, change) in changes.iter().enumerate() {
        if used[i] {
            continue;
        }
        let all = parts(&change.path);
        let Some(first) = all.first() else { continue };
        let saved = if change.after.is_null() {
            &change.before
        } else {
            &change.after
        };
        let saved_name = || saved["name"].as_str().map(str::to_owned);
        let (place, name, icon) = match (first.name, first.id) {
            ("sources", Some(id)) => (
                Place::Source(id.into()),
                source_name(setup, id)
                    .or_else(saved_name)
                    .unwrap_or_else(|| named(id)),
                Some(
                    setup
                        .and_then(|x| model::find_source(x, id))
                        .map(|src| src.kind.label())
                        .or_else(|| saved["kind"].as_str())
                        .map_or("box", |kind| model::kind_info(kind).icon),
                ),
            ),
            ("scenes", Some(id)) => (
                Place::Scene(id.into()),
                scene_name(setup, id)
                    .or_else(saved_name)
                    .unwrap_or_else(|| named(id)),
                Some("scene-card"),
            ),
            ("canvases", Some(id)) => (
                Place::Rest(change.path.split('.').next().unwrap_or_default().into()),
                CanvasId::parse(id).ok().zip(setup).map_or_else(
                    || format!("{} canvas", named(id)),
                    |(id, setup)| format!("{} canvas", model::canvas_label(setup, id)),
                ),
                None,
            ),
            (name, _) => (Place::Rest(name.into()), humanize(name), None),
        };
        let scene = match &place {
            Place::Scene(id) => Some(id.as_str()),
            _ => None,
        };
        let mut item = None;
        let mut prefix = change.path.len();
        let fields: Vec<_> = all
            .into_iter()
            .skip(1)
            .filter(|p| match (p.name, p.id) {
                ("items" | "children", Some(id)) => {
                    item = Some(item_name(setup, scene, id, saved, changes));
                    false
                }
                _ => true,
            })
            .collect();
        let pair = match fields.as_slice() {
            [rect, axis] if rect.name == "rect" => {
                prefix -= axis.name.len();
                match axis.name {
                    "x" | "y" => Some(("Position", ["x", "y"], ", ")),
                    _ => Some(("Size", ["width", "height"], " × ")),
                }
            }
            _ => None,
        };
        let row = if let Some((label, axes, between)) = pair
            && let base = &change.path[..prefix]
            && let Some([a, b]) = both(changes, base, axes)
        {
            used[a] = true;
            used[b] = true;
            let join = |x: &Value, y: &Value| format!("{}{between}{}", number(x), number(y));
            Row {
                label: label.into(),
                before: join(&changes[a].before, &changes[b].before),
                after: join(&changes[a].after, &changes[b].after),
            }
        } else if fields.is_empty() {
            Row {
                label: String::new(),
                before: String::new(),
                after: if change.after.is_null() {
                    "Removed"
                } else if change.before.is_null() {
                    "Added back"
                } else {
                    "Changed"
                }
                .into(),
            }
        } else {
            let last = fields.last().map_or("", |p| p.name);
            Row {
                label: field(&fields),
                before: value(last, &change.before, &change.after, setup),
                after: value(last, &change.after, &change.before, setup),
            }
        };
        let label = match (item, row.label.is_empty()) {
            (Some(item), true) => item,
            (Some(item), false) => format!("{item} {}", lower(&row.label)),
            (None, true) if matches!(place, Place::Source(_)) => "Source".into(),
            (None, true) if matches!(place, Place::Scene(_)) => "Scene".into(),
            (None, _) => upper(&row.label),
        };
        // Two objects, or two long values, can read the same.
        let row = Row {
            label: if label.is_empty() {
                name.clone()
            } else {
                label
            },
            before: if row.before == row.after {
                String::new()
            } else {
                row.before
            },
            after: row.after,
        };
        match out.iter_mut().find(|g| g.place == place) {
            Some(group) => group.rows.push(row),
            None => out.push(Group {
                place,
                name,
                icon,
                rows: vec![row],
            }),
        }
    }
    out
}

fn both(changes: &[HistoryChange], base: &str, axes: [&str; 2]) -> Option<[usize; 2]> {
    let find = |axis: &str| {
        changes
            .iter()
            .position(|c| c.path.strip_prefix(base) == Some(axis))
    };
    Some([find(axes[0])?, find(axes[1])?])
}

fn number(value: &Value) -> String {
    let Some(n) = value.as_f64() else {
        return "Not set".into();
    };
    let n = (n * 100.).round() / 100.;
    n.to_string().replacen('-', "\u{2212}", 1)
}

fn value(name: &str, value: &Value, other: &Value, setup: Option<&Setup>) -> String {
    match value {
        // Setups leave out what is off.
        Value::Null if *other == Value::Bool(true) => "Off".into(),
        Value::Null if other.is_object() => "None".into(),
        Value::Null => "Not set".into(),
        Value::Bool(on) => if *on { "On" } else { "Off" }.into(),
        Value::Number(n) if name.ends_with("_db") => model::db_text(n.as_f64().unwrap_or(0.)),
        Value::Number(n) if name == "balance" => balance_text(n.as_f64().unwrap_or(0.)),
        Value::Number(_) => {
            let unit = [
                ("_ms", " ms"),
                ("_kbps", " kb/s"),
                ("_seconds", " s"),
                ("_gb", " GB"),
            ]
            .into_iter()
            .find(|(suffix, _)| name.ends_with(suffix))
            .map_or("", |(_, unit)| unit);
            format!("{}{unit}", number(value))
        }
        Value::String(text) if text.is_empty() => "Empty".into(),
        Value::String(text) if name == "monitor" => humanize(text),
        Value::String(text) => short(text, 160),
        Value::Array(items) if items.is_empty() => "None".into(),
        Value::Array(items) if items.iter().all(Value::is_string) => {
            let names: Vec<_> = items
                .iter()
                .filter_map(Value::as_str)
                .map(|id| {
                    source_name(setup, id)
                        .or_else(|| scene_name(setup, id))
                        .unwrap_or_else(|| id.to_owned())
                })
                .collect();
            short(&names.join(", "), 160)
        }
        _ if other.is_null() => "Added".into(),
        _ => "Changed".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn setup() -> Setup {
        Setup::from_toml(include_str!(
            "../../../../scripts/screenshots/offscreen.toml"
        ))
        .unwrap()
    }

    fn version(summary: &[&str]) -> HistoryVersion {
        serde_json::from_value(json!({
            "id": "v", "at": "2026-12-20T10:00:00Z", "by": "cli", "origin": "local",
            "message": "", "summary": summary, "revision": 2, "collection": "main"
        }))
        .unwrap()
    }

    #[test]
    fn engine_summaries_read_as_the_docks_name_things() {
        let v = version(&[
            "Main (main): items[camera-inset].rect.height 270 → 506",
            "Main (main): items[camera-inset].rect.x 1392 → 48",
            "Main (main): items[camera-inset].style.radius 18 → 40",
            "Removed Main (main): items[lower-third]",
            "Mic (mic): gain -3.5 → 6 dB",
            "Mic (mic): audio.mono: on",
            "Removed Mic (mic): audio.leave out of vod",
            "Slides (slides): name: Deck",
            "Added source Lo-fi (late) mix (music)",
            "Changed recording.program.audio",
            "canvas.fps 30 → 60",
            "2 more changes",
        ]);
        let (lines, unlisted) = summary(&v, Some(&setup()), WHOLE);
        assert_eq!(
            lines,
            [
                "Moved and resized Camera in Main",
                "Camera in Main: corner radius 18 → 40",
                "Removed Lower third from Main",
                "Mic: volume −3.5 → 6 dB",
                "Mic: mono on",
                "Mic: leave out of Twitch VOD off",
                "Slides: name set to Deck",
                "Added source Lo-fi (late) mix",
                "Changed recording program audio",
                "Canvas frame rate 30 → 60",
            ]
        );
        assert_eq!(unlisted, 2);
        assert_eq!(detail(&v, Some(&setup())), "11 more changes");
        let long = version(&["A playlist with a name that never ends (x): gain 0 → 6 dB"]);
        assert_eq!(
            title(&long, &[], &[], None, ROW),
            "A playlist with a name…: volume 0 → 6 dB"
        );
        // Anything the engine phrases differently survives untouched.
        let other = version(&["Initial setup: 4 sources, 3 scenes"]);
        assert_eq!(
            summary(&other, Some(&setup()), WHOLE).0,
            ["Initial setup: 4 sources, 3 scenes"]
        );
    }

    #[test]
    fn a_restore_is_grouped_by_source_and_scene_in_plain_values() {
        let change = |path: &str, before: Value, after: Value| HistoryChange {
            path: path.into(),
            before,
            after,
        };
        let groups = groups(
            &[
                change("recording.program.audio", json!(["mic", "gone"]), json!([])),
                change(
                    "scenes[main].items[camera-inset].rect.x",
                    json!(48),
                    json!(1392),
                ),
                change(
                    "scenes[main].items[camera-inset].rect.y",
                    json!(-4),
                    json!(704),
                ),
                change(
                    "scenes[main].items[camera-inset].rect.width",
                    json!(900),
                    json!(480),
                ),
                change(
                    "scenes[main].items[old]",
                    json!(null),
                    json!({"id": "old", "source": "slides"}),
                ),
                change("sources[mic].audio.gain_db", json!(12), json!(-3.5)),
                change("sources[mic].audio.mono", json!(true), json!(null)),
                change(
                    "sources[music]",
                    json!({"id": "music", "name": "Lo-fi", "kind": "tone"}),
                    json!(null),
                ),
                change(
                    "scenes[brb].items[music]",
                    json!({"source": "music"}),
                    json!(null),
                ),
            ],
            Some(&setup()),
        );
        let text: Vec<_> = groups
            .iter()
            .map(|g| {
                let rows: Vec<_> = g
                    .rows
                    .iter()
                    .map(|r| format!("{}: {} > {}", r.label, r.before, r.after))
                    .collect();
                (g.name.as_str(), rows)
            })
            .collect();
        assert_eq!(
            text,
            [
                (
                    "Recording",
                    vec!["Program audio: Mic, gone > None".to_owned()]
                ),
                (
                    "Main",
                    vec![
                        "Camera position: 48, −4 > 1392, 704".into(),
                        "Camera width: 900 > 480".into(),
                        "Slides:  > Added back".into(),
                    ]
                ),
                (
                    "Mic",
                    vec!["Volume: +12.0 dB > −3.5 dB".into(), "Mono: On > Off".into()]
                ),
                ("Lo-fi", vec!["Source:  > Removed".into()]),
                ("Be Right Back", vec!["Lo-fi:  > Removed".into()]),
            ]
        );
        assert!(groups[0].place.only().is_none());
        assert_eq!(groups[1].place.only().unwrap().scenes, ["main"]);
        assert_eq!(groups[3].place.only().unwrap().sources, ["music"]);
    }

    #[test]
    fn a_refusal_keeps_the_reason_and_drops_the_path() {
        assert_eq!(
            refusal(
                "the change leaves problems, so nothing was applied:\n  canvas: the canvas stays \
                 1920×1080 while recording\n  sources[2].device: not connected"
            ),
            "The canvas stays 1920×1080 while recording\nA source’s device: not connected"
        );
        assert_eq!(refusal("no setup loaded"), "No setup loaded");
    }

    #[test]
    fn days_and_authors_are_named_for_people() {
        let today = NaiveDate::from_ymd_opt(2026, 12, 21).unwrap();
        let on = |y, m, d| day(NaiveDate::from_ymd_opt(y, m, d).unwrap(), today);
        assert_eq!(on(2026, 12, 21), "Today");
        assert_eq!(on(2026, 12, 20), "Yesterday");
        assert_eq!(on(2026, 12, 18), "Friday, December 18");
        assert_eq!(on(2025, 3, 2), "March 2, 2025");

        let mut v = version(&[]);
        let mut by = |label: &str, origin: &str, own| {
            v.by = label.into();
            v.origin = origin.into();
            who(&v, own)
        };
        assert_eq!(by("app", "local", false), "You");
        assert_eq!(by("app", "remote", false), "A paired computer");
        assert_eq!(by("cli", "local", false), "Command line");
        assert_eq!(by("mcp:Claude Code", "local", false), "Claude Code");
        assert_eq!(
            by("mcp:Claude Code", "remote", false),
            "Claude Code on a paired computer"
        );
        assert_eq!(by("Studio Mac", "remote", false), "Studio Mac");
        assert_eq!(by("engine", "local", false), "This computer");
        assert_eq!(by("engine", "local", true), "You");
        assert_eq!(
            by("obs-websocket client 127.0.0.1:5", "obs-websocket", false),
            "obs-websocket app"
        );
    }
}
