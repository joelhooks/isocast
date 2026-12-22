//! Live audio alerts ("Mic watch"): profile settings (`[audio.alerts]`),
//! active alert status (`status.audio_alerts`), `audio_alert` event fields,
//! and actionable problem formatting for `overview.problems`.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Issues, PROGRAM, Setup, SourceKind, default_true};

/// Peak level at or below this (in dBFS) counts as digital silence, matching
/// `overview` (`isocast-engine/src/record/mix.rs` clamps zero samples to
/// `-120.0`).
pub const DIGITAL_SILENCE_DB: f64 = -119.5;

/// Default `audio.alerts.dead_mic_seconds`.
pub const DEFAULT_DEAD_MIC_SECONDS: u32 = 10;

/// Default `audio.alerts.silent_program_seconds`.
pub const DEFAULT_SILENT_PROGRAM_SECONDS: u32 = 30;

/// Upper bound on `dead_mic_seconds` and `silent_program_seconds` (1 hour).
pub const MAX_ALERT_SECONDS: u32 = 3600;

/// Profile settings under `[audio.alerts]` controlling live audio alerts.
///
/// Alerts run only while at least one stream is live or a recording is running
/// and not paused, and never unmute a source automatically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AudioAlertsSettings {
    /// Warn when speech-like audio is heard on a muted microphone (`true` by
    /// default). Skips microphones with a push-to-talk hotkey, `follow_scene`
    /// microphones that are off air, and microphones muted on a break/BRB
    /// scene; ignores steady noise (fans, hum) and brief clicks (keyboards).
    #[serde(default = "default_true")]
    pub talking_while_muted: bool,
    /// Seconds of continuous digital silence (`<= -119.5 dBFS` peak) on an
    /// active, unmuted microphone before raising a `dead_mic` alert. `0`
    /// turns this alert off. Default `10`; valid range `0` or `1` to `3600`.
    #[serde(default = "default_dead_mic_seconds")]
    pub dead_mic_seconds: u32,
    /// Seconds of continuous silence on the program mix before raising a
    /// `silent_program` alert. `0` turns this alert off. Default `30`; valid
    /// range `0` or `1` to `3600`.
    #[serde(default = "default_silent_program_seconds")]
    pub silent_program_seconds: u32,
}

fn default_dead_mic_seconds() -> u32 {
    DEFAULT_DEAD_MIC_SECONDS
}

fn default_silent_program_seconds() -> u32 {
    DEFAULT_SILENT_PROGRAM_SECONDS
}

impl Default for AudioAlertsSettings {
    fn default() -> Self {
        Self {
            talking_while_muted: true,
            dead_mic_seconds: DEFAULT_DEAD_MIC_SECONDS,
            silent_program_seconds: DEFAULT_SILENT_PROGRAM_SECONDS,
        }
    }
}

impl AudioAlertsSettings {
    /// True when every field is at its default value (omitted when serializing
    /// a profile).
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// True when all three alerts are disabled.
    pub fn is_all_off(&self) -> bool {
        !self.talking_while_muted && self.dead_mic_seconds == 0 && self.silent_program_seconds == 0
    }

    /// Validate fields, reporting errors at `<path>.<field>`.
    pub(crate) fn check(&self, path: &str, issues: &mut Issues) {
        if self.dead_mic_seconds > MAX_ALERT_SECONDS {
            issues.add(
                format!("{path}.dead_mic_seconds"),
                format!(
                    "must be 0 (off) or between 1 and {MAX_ALERT_SECONDS} seconds (got {})",
                    self.dead_mic_seconds
                ),
            );
        }
        if self.silent_program_seconds > MAX_ALERT_SECONDS {
            issues.add(
                format!("{path}.silent_program_seconds"),
                format!(
                    "must be 0 (off) or between 1 and {MAX_ALERT_SECONDS} seconds (got {})",
                    self.silent_program_seconds
                ),
            );
        }
    }
}

/// Which live audio alert condition fired or cleared.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AudioAlertKind {
    /// Speech-like audio detected on a muted microphone.
    TalkingWhileMuted,
    /// Continuous digital silence (`<= -119.5 dBFS` peak) from an active,
    /// unmuted microphone.
    DeadMic,
    /// Continuous silence on the program audio mix while live or recording.
    SilentProgram,
}

impl AudioAlertKind {
    /// Wire name of this alert kind (`talking_while_muted`, `dead_mic`,
    /// `silent_program`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TalkingWhileMuted => "talking_while_muted",
            Self::DeadMic => "dead_mic",
            Self::SilentProgram => "silent_program",
        }
    }
}

/// Whether an `audio_alert` event was raised or cleared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AudioAlertState {
    /// The condition started and the alert is now active.
    Raised,
    /// The condition ended (unmuted, audio returned, source failed/off-air,
    /// setting disabled, or output stopped/paused).
    Cleared,
}

impl AudioAlertState {
    /// Wire name of this state (`raised` or `cleared`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Raised => "raised",
            Self::Cleared => "cleared",
        }
    }
}

/// One currently active live audio alert, reported in `status.audio_alerts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AudioAlert {
    /// Which condition triggered the alert (`talking_while_muted`, `dead_mic`,
    /// or `silent_program`).
    pub kind: AudioAlertKind,
    /// The affected microphone source id, or `"program"` for `silent_program`.
    pub source: String,
    /// When the alert was raised (RFC 3339 UTC timestamp with milliseconds).
    pub since: String,
}

/// An active [`AudioAlert`] paired with its location, human-readable message,
/// and concrete fix (including a JSON merge patch when a setup edit can fix
/// it), ready to feed into `overview.problems`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AudioAlertProblem {
    /// Which condition triggered the alert.
    pub kind: AudioAlertKind,
    /// The affected source id, or `"program"` for `silent_program`.
    pub source: String,
    /// When the alert was raised (RFC 3339 UTC timestamp).
    pub since: String,
    /// Stable location path for `overview.problems[].where` (for example
    /// `sources.mic.audio.muted`, `sources.mic`, or `program`).
    #[serde(rename = "where")]
    pub location: String,
    /// Concise description of the active alert for `overview.problems[].what`.
    pub what: String,
    /// Concrete fix instruction for `overview.problems[].fix`, naming the
    /// unmute patch when applicable.
    pub fix: String,
    /// Machine-applicable JSON merge patch for `apply`, when unmuting fixes
    /// the alert (`talking_while_muted`, or `silent_program` when muted
    /// program sources exist).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_patch: Option<Value>,
}

/// Convert currently active [`AudioAlert`]s into actionable
/// [`AudioAlertProblem`]s with their fix text and unmute JSON merge patch so
/// `overview` can include them in `overview.problems`.
pub fn audio_alert_problems(
    alerts: &[AudioAlert],
    setup: Option<&Setup>,
) -> Vec<AudioAlertProblem> {
    alerts
        .iter()
        .map(|alert| match alert.kind {
            AudioAlertKind::TalkingWhileMuted => {
                let patch = json!({
                    "sources": [{
                        "id": alert.source,
                        "audio": { "muted": false },
                    }]
                });
                AudioAlertProblem {
                    kind: alert.kind,
                    source: alert.source.clone(),
                    since: alert.since.clone(),
                    location: format!("sources.{}.audio.muted", alert.source),
                    what: format!(
                        "talking into muted microphone {:?} since {}",
                        alert.source, alert.since
                    ),
                    fix: format!("unmute it with patch {patch}"),
                    fix_patch: Some(patch),
                }
            }
            AudioAlertKind::DeadMic => AudioAlertProblem {
                kind: alert.kind,
                source: alert.source.clone(),
                since: alert.since.clone(),
                location: format!("sources.{}", alert.source),
                what: format!(
                    "microphone {:?} has been sending digital silence since {}",
                    alert.source, alert.since
                ),
                fix: format!(
                    "check hardware mute or gain on microphone {:?}, verify \
                     sources[id={}].channels, or pick another microphone from `devices`",
                    alert.source, alert.source
                ),
                fix_patch: None,
            },
            AudioAlertKind::SilentProgram => {
                let muted_mics: Vec<Value> = setup
                    .map(|setup| {
                        setup
                            .sources
                            .iter()
                            .filter(|source| {
                                matches!(source.kind, SourceKind::Microphone(_))
                                    && source.audio.muted
                                    && setup.recording.program.audio.contains(&source.id)
                            })
                            .map(|source| {
                                json!({
                                    "id": source.id,
                                    "audio": { "muted": false },
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let (fix, fix_patch) = if !muted_mics.is_empty() {
                    let patch = json!({ "sources": muted_mics });
                    (
                        format!(
                            "unmute muted microphone(s) with patch {patch}, or check active \
                             audio sources in recording.program.audio"
                        ),
                        Some(patch),
                    )
                } else {
                    (
                        "check that at least one source in recording.program.audio is unmuted, \
                         routed to program (not monitor_only), and producing sound"
                            .into(),
                        None,
                    )
                };
                AudioAlertProblem {
                    kind: alert.kind,
                    source: alert.source.clone(),
                    since: alert.since.clone(),
                    location: PROGRAM.into(),
                    what: format!("program audio mix has been silent since {}", alert.since),
                    fix,
                    fix_patch,
                }
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AudioSetup;

    fn sample_setup() -> Setup {
        Setup::from_value(json!({
            "version": 1,
            "name": "test",
            "canvas": {"width": 1920, "height": 1080, "fps": 30},
            "sources": [{
                "id": "mic",
                "kind": "microphone",
                "device": "default",
                "audio": {"muted": true}
            }],
            "scenes": [],
            "recording": {
                "folder": "/tmp/isocast-test",
                "program": {"encoder": {"codec": "h264"}, "audio": ["mic"]}
            }
        }))
        .unwrap()
    }

    #[test]
    fn defaults_match_spec_and_omit_from_default_audio_setup() {
        let settings = AudioAlertsSettings::default();
        assert!(settings.talking_while_muted);
        assert_eq!(settings.dead_mic_seconds, 10);
        assert_eq!(settings.silent_program_seconds, 30);
        assert!(settings.is_default());
        assert!(!settings.is_all_off());

        let audio = AudioSetup::default();
        assert!(audio.is_default());
        let json = serde_json::to_value(&audio).unwrap();
        assert!(json.get("alerts").is_none());

        let parsed: AudioAlertsSettings = toml::from_str("").unwrap();
        assert_eq!(parsed, settings);
    }

    #[test]
    fn toml_profile_section_round_trips_and_validates_bounds() {
        let mut setup = sample_setup();
        setup.audio.alerts = AudioAlertsSettings {
            talking_while_muted: false,
            dead_mic_seconds: 0,
            silent_program_seconds: 15,
        };
        let toml_text = setup.to_toml().unwrap();
        assert!(toml_text.contains("[audio.alerts]"), "{toml_text}");
        let loaded = Setup::from_toml(&toml_text).unwrap();
        assert_eq!(loaded.audio.alerts, setup.audio.alerts);

        // Profile split keeps `[audio.alerts]` inside the profile.
        let (collection, profile) = loaded.clone().into_parts("Main");
        assert_eq!(profile.audio.alerts, setup.audio.alerts);
        let rejoined = Setup::from_parts(collection, profile);
        assert_eq!(rejoined.audio.alerts, setup.audio.alerts);

        // Out-of-range values name the field path and valid range.
        setup.audio.alerts.dead_mic_seconds = MAX_ALERT_SECONDS + 1;
        setup.audio.alerts.silent_program_seconds = MAX_ALERT_SECONDS + 5;
        let issues = setup.validate();
        let dead = issues
            .iter()
            .find(|i| i.path == "audio.alerts.dead_mic_seconds")
            .expect("dead_mic_seconds issue");
        assert!(dead.message.contains("0 (off)"));
        assert!(dead.message.contains("3600"));
        let silent = issues
            .iter()
            .find(|i| i.path == "audio.alerts.silent_program_seconds")
            .expect("silent_program_seconds issue");
        assert!(silent.message.contains("0 (off)"));
        assert!(silent.message.contains("3600"));
    }

    #[test]
    fn audio_alert_problems_returns_unmute_patch_for_talking_while_muted() {
        let setup = sample_setup();
        let alerts = vec![
            AudioAlert {
                kind: AudioAlertKind::TalkingWhileMuted,
                source: "mic".into(),
                since: "2026-12-21T23:00:00.000Z".into(),
            },
            AudioAlert {
                kind: AudioAlertKind::DeadMic,
                source: "mic".into(),
                since: "2026-12-21T23:00:10.000Z".into(),
            },
            AudioAlert {
                kind: AudioAlertKind::SilentProgram,
                source: PROGRAM.into(),
                since: "2026-12-21T23:00:30.000Z".into(),
            },
        ];

        let problems = audio_alert_problems(&alerts, Some(&setup));
        assert_eq!(problems.len(), 3);
        assert_eq!(problems[0].location, "sources.mic.audio.muted");
        assert_eq!(
            problems[0].fix_patch,
            Some(json!({"sources": [{"id": "mic", "audio": {"muted": false}}]}))
        );
        assert!(problems[0].fix.contains("\"muted\":false"));

        assert_eq!(problems[1].location, "sources.mic");
        assert!(problems[1].fix_patch.is_none());

        assert_eq!(problems[2].location, "program");
        assert_eq!(
            problems[2].fix_patch,
            Some(json!({"sources": [{"id": "mic", "audio": {"muted": false}}]}))
        );
    }
}
