//! Cues (`cue_set`, `cue_list`, `cue_cancel`, `cue_hold`): actions the
//! engine runs by itself at a time, after a while, or when an on-screen
//! countdown ends, so whoever planned the show needn't stay connected.
//!
//! Cues never resume after a restart. The engine keeps descriptions of
//! waiting cues separately from the setup to report losses after a crash.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::hotkeys::{Arguments, Binding};

/// The most cues that can wait at once.
pub const MAX_CUES: usize = 64;
/// How far ahead a cue can be set, and how long one may wait for its
/// countdown: a day.
pub const MAX_AHEAD_SECONDS: u32 = 24 * 3600;
/// A cue this late (after the computer slept, say) is skipped, not fired.
pub const MAX_LATE_SECONDS: u64 = 5;

/// `cue_set`'s params.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CueSetParams {
    /// The cues to add to those already waiting. All of them are set, or
    /// none if one has a problem. At most 64 can wait at once.
    pub cues: Vec<Cue>,
    /// Set nothing: check the cues and return the whole plan as it would
    /// be, in order and in words (`text`), to read back to the person
    /// before setting it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    /// Replace waiting cues that have the same ids. Without it, an id
    /// already waiting is refused, so two agents can't overwrite each
    /// other's cues by accident.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replace: bool,
    /// Who sets them, shown beside each cue (at most 80 characters), like
    /// an agent's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// One action for the engine to run by itself, once.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Cue {
    /// A name of your choice to cancel or replace it by, like `go-live`:
    /// lowercase letters, digits and dashes, at most 64.
    pub id: String,
    /// When it fires. Give exactly one of the three.
    #[serde(deserialize_with = "read_when")]
    pub when: CueWhen,
    /// What it does.
    #[serde(rename = "do")]
    pub action: CueAction,
    /// Only if this scene (an id) is on air at that moment; the cue is
    /// skipped otherwise. On the canvas the action names, else the main one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub only_if_scene: Option<String>,
    /// What people see it called, at most 80 characters. Its id if absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

fn read_when<'de, D: serde::Deserializer<'de>>(d: D) -> Result<CueWhen, D::Error> {
    let value = Value::deserialize(d)?;
    if !value.as_object().is_some_and(|map| map.len() == 1) {
        return Err(serde::de::Error::custom(
            r#"give exactly one of {"after_seconds": 10}, {"at": "20:00"} or {"countdown_ends": "countdown"}"#,
        ));
    }
    crate::located::from_value(&value).map_err(|e| e.into_error())
}

/// When a cue fires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CueWhen {
    /// This many seconds from now, 1 to 86400 (a day). Changing the
    /// computer's clock doesn't move it; time asleep counts.
    AfterSeconds(u32),
    /// At this time, within the next 24 hours: RFC 3339 with its offset
    /// (`2026-12-21T20:00:00+01:00`), or `20:00` or `20:00:30` for the next
    /// time the engine computer's own clock says that.
    At(String),
    /// When this countdown reaches 0:00 on air: the id of a text source
    /// with `countdown_seconds`. It starts counting when a scene showing it
    /// goes on air, and starts again if it leaves and comes back; the cue
    /// follows it. If someone moves on to another scene before it ends,
    /// while streaming or recording, the cue is skipped at the time the
    /// countdown would have ended, unless it is back on air by then.
    CountdownEnds(String),
}

/// What a cue does: an action from `hotkeys_actions`, with its arguments.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CueAction {
    /// One of `scene.switch` (always puts the scene on air, in Studio Mode
    /// too), `scene.preview`, `transition.take`, `transition.take_with`,
    /// `transition.set`, `audio.mute`, `audio.unmute`, `item.show`,
    /// `item.hide`, `recording.start`, `recording.stop`, `recording.pause`,
    /// `recording.resume`, `recording.split`, `recording.marker`,
    /// `streaming.stop`, `replay.start`, `replay.stop`, `replay.save` and
    /// `program.screenshot`. A cue can't start a stream or toggle anything.
    pub action: String,
    /// The action's arguments as `hotkeys_actions` describes them, like
    /// `{"scene": "live"}`.
    #[serde(default = "no_args")]
    pub args: Value,
}

fn no_args() -> Value {
    json!({})
}

/// The hotkey actions a cue can run: ones that do one definite thing and
/// can be told apart from what a person did meanwhile.
pub const ACTIONS: &[&str] = &[
    "scene.switch",
    "scene.preview",
    "transition.take",
    "transition.take_with",
    "transition.set",
    "audio.mute",
    "audio.unmute",
    "item.show",
    "item.hide",
    "recording.start",
    "recording.stop",
    "recording.pause",
    "recording.resume",
    "recording.split",
    "recording.marker",
    "streaming.stop",
    "replay.start",
    "replay.stop",
    "replay.save",
    "program.screenshot",
    "cover.on",
];

impl CueAction {
    /// The arguments, if a cue can run this action; else the field
    /// (`action`, `args.scene`), what's wrong and what to give instead.
    pub fn arguments(&self) -> Result<Arguments, String> {
        let action = self.action.as_str();
        if !ACTIONS.contains(&action) {
            let why = match action {
                "streaming.start" | "streaming.toggle" => {
                    "a cue can't start a stream: going live needs a person there. Start it \
                     yourself; cues can run the show from then on, and end it with streaming.stop"
                        .to_string()
                }
                "studio.toggle" => "a cue can't turn Studio Mode on or off".into(),
                "recording.pause_toggle" => {
                    "a cue can't toggle, because someone may have done it by hand first; use \
                     recording.pause or recording.resume"
                        .into()
                }
                "audio.push_to_talk" | "audio.push_to_mute" => {
                    "only a held key can do this; use audio.mute or audio.unmute".into()
                }
                "scene.switch_index" | "scene.preview_index" => format!(
                    "positions change when scenes are reordered; use {} with the scene's id",
                    action.trim_end_matches("_index")
                ),
                "profile.switch" | "collection.switch" => {
                    "a cue can't switch the profile or scene collection: the other cues' scenes \
                     and sources would go with it"
                        .into()
                }
                _ => match action.strip_suffix(".toggle").map(|what| {
                    ACTIONS
                        .iter()
                        .filter(|a| {
                            a.strip_prefix(what).is_some_and(|rest| {
                                [".start", ".stop", ".show", ".hide", ".mute", ".unmute"]
                                    .contains(&rest)
                            })
                        })
                        .copied()
                        .collect::<Vec<_>>()
                }) {
                    Some(instead) if !instead.is_empty() => format!(
                        "a cue can't toggle, because someone may have done it by hand first; use \
                         {}",
                        instead.join(" or ")
                    ),
                    _ => format!("cues can't run {action:?}"),
                },
            };
            return Err(format!(
                "action: {why}. Cues can run: {}",
                ACTIONS.join(", ")
            ));
        }
        Binding {
            keys: String::new(),
            action: self.action.clone(),
            args: self.args.clone(),
        }
        .arguments()
    }
}

/// `cue_cancel`'s params: exactly one of `id` and `all`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CueCancelParams {
    /// The waiting cue to cancel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Or `true` to cancel every waiting cue, whoever set it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all: bool,
    /// Who cancels, for the record (at most 80 characters).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// `cue_hold`'s params.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CueHoldParams {
    /// `true`: nothing fires until released. Times and countdowns keep
    /// running, and a cue whose moment comes meanwhile is skipped, never
    /// fired late. `false`: let the cues still waiting fire again.
    pub on: bool,
    /// Who holds or releases, for the record (at most 80 characters).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// The run of show: every waiting cue in the order they are expected to
/// fire, and what became of the latest ones. What `cue_set`, `cue_list`,
/// `cue_cancel` and `cue_hold` return.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CueList {
    /// The whole plan in words, a line per cue in order, with times on the
    /// engine computer's clock: read this to the person.
    pub text: String,
    /// The waiting cues, in the same order.
    pub cues: Vec<WaitingCue>,
    /// Whether cues are held (`cue_hold`): nothing fires, and a cue whose
    /// moment comes is skipped.
    pub held: bool,
    /// Who holds them, if they said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_by: Option<String>,
    /// Nothing was set: this is the plan as `dry_run` would make it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    /// Things to know, like a countdown that is already running although
    /// nothing is streaming or recording yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    /// The last cues that fired, failed, were skipped or cancelled, oldest
    /// first (at most 64): what happened while you were away.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent: Vec<FinishedCue>,
}

/// A cue that hasn't fired yet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WaitingCue {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// `when`, `do` and `only_if_scene` as they were set.
    pub when: CueWhen,
    #[serde(rename = "do")]
    pub action: CueAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub only_if_scene: Option<String>,
    /// The whole cue in words, with names instead of ids.
    pub words: String,
    pub state: CueState,
    /// When it is expected to fire (or, for `off_air`, to be skipped): RFC
    /// 3339 on the engine computer's clock. Absent until its countdown
    /// starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fires_at: Option<String>,
    /// Seconds from now to `fires_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seconds_left: Option<f64>,
    /// Why it would be skipped if its moment came now, like a scene that
    /// was deleted. Checked again when it fires, so an undo puts it right.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub problem: Option<String>,
    /// When it was set, RFC 3339.
    pub set_at: String,
    /// Who set it: the `by` it was set with and, for a client on another
    /// computer or a plugin, that one's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// What a waiting cue is waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CueState {
    /// Its time (`fires_at`): a clock time, or a countdown that is running.
    Scheduled,
    /// Its countdown to start: no scene showing it is on air, or it has
    /// already ended and must go on air again.
    WaitingForCountdown,
    /// Someone moved on from its countdown before the end. It is skipped at
    /// `fires_at` unless the countdown is back on air by then.
    OffAir,
}

/// A cue that is over.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FinishedCue {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// What it was to do, in words.
    pub words: String,
    pub outcome: CueOutcome,
    /// When, RFC 3339.
    pub at: String,
    /// For one that fired: how long after its moment the action was done,
    /// or for actions that take a while (starting a recording), begun.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_ms: Option<u64>,
    /// Why it failed or was skipped, or who cancelled it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// Who set it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CueOutcome {
    /// Its action was done.
    Fired,
    /// It fired, but its action was refused (`why`).
    Failed,
    /// It didn't fire, on purpose (`why`).
    Skipped,
    Cancelled,
}

/// The cues in `status`: absent while none wait and nothing is held.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CuesStatus {
    /// How many cues are waiting (`cue_list` has them all).
    pub waiting: usize,
    /// Whether cues are held (`cue_hold`).
    pub held: bool,
    /// The one expected first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<Box<WaitingCue>>,
    /// The next two after that, in words. See cue_list for the full plan.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub following: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn action(action: &str, args: Value) -> CueAction {
        CueAction {
            action: action.into(),
            args,
        }
    }

    #[test]
    fn cues_run_only_definite_actions_from_the_catalogue() {
        let catalogue = crate::hotkeys::catalogue();
        for id in ACTIONS {
            assert!(catalogue.actions.iter().any(|a| a.id == *id), "{id}");
        }
        for (id, expected) in [
            ("streaming.start", "can't start a stream"),
            ("streaming.toggle", "can't start a stream"),
            ("recording.toggle", "use recording.start or recording.stop"),
            ("audio.toggle", "use audio.mute or audio.unmute"),
            ("item.toggle", "use item.show or item.hide"),
            ("recording.pause_toggle", "recording.pause or"),
            ("scene.switch_index", "use scene.switch with"),
            ("collection.switch", "can't switch the profile"),
            ("library_delete", "cues can't run \"library_delete\""),
        ] {
            let error = action(id, json!({})).arguments().unwrap_err();
            assert!(error.starts_with("action: "), "{error}");
            assert!(error.contains(expected), "{id}: {error}");
            assert!(error.contains("Cues can run: scene.switch, "), "{error}");
        }
    }

    #[test]
    fn a_cue_reads_as_the_api_spells_it_and_names_bad_fields() {
        let cue = json!({
            "id": "go-live",
            "when": {"countdown_ends": "countdown"},
            "do": {"action": "scene.switch", "args": {"scene": "live"}},
        });
        let read: Cue = serde_json::from_value(cue.clone()).unwrap();
        assert_eq!(read.when, CueWhen::CountdownEnds("countdown".into()));
        assert_eq!(serde_json::to_value(&read).unwrap(), cue);
        let bad = crate::located::from_value::<CueSetParams>(&json!({
            "cues": [{"id": "x", "when": {"in": 3}, "do": {"action": "recording.split"}}],
        }))
        .unwrap_err()
        .to_string();
        assert!(bad.starts_with("cues[0].when"), "{bad}");
        assert!(bad.contains("countdown_ends"), "{bad}");
        for when in [
            json!({}),
            json!({"at":"20:00","after_seconds":30}),
            json!(2),
        ] {
            let mut bad = cue.clone();
            bad["when"] = when;
            let error = crate::located::from_value::<Cue>(&bad).unwrap_err();
            assert_eq!(error.path, "when");
            for valid in ["after_seconds", "at", "countdown_ends"] {
                assert!(error.message.contains(valid), "{error}");
            }
        }
        let bad = action("scene.switch", json!({"scen": "live"}))
            .arguments()
            .unwrap_err();
        assert!(bad.starts_with("args.scen"), "{bad}");
    }
}
