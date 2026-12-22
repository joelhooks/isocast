//! Compact agent-oriented API types: [`Overview`] (`overview`) and
//! [`ApplyCheckedParams`] / [`ApplyChecked`] (`apply_checked`).

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use std::collections::HashSet;

use serde_json::Value;

use crate::api::{AudioLevel, Current, EngineState, SourceRun, SourceStatus};
use crate::change::Difference;
use crate::devices::{CameraKind, Permissions};
use crate::library::{Collection, Profile};
use crate::stream::{StreamService, StreamState};
use crate::{
    AudioSetup, Canvas, CanvasId, Encoder, IsoRecording, Issue, Keyframes, ProgramRecording,
    SETUP_VERSION, SceneItem, Setup, Source, SourceKind, Transition, VerticalCanvas,
};

/// Maximum length of `message` (change reason) in characters.
pub const MAX_MESSAGE_CHARS: usize = 500;
/// Maximum length of `by` (caller label) in characters.
pub const MAX_BY_CHARS: usize = 80;
/// Default seconds `apply_checked` waits for touched sources to settle.
pub const DEFAULT_WAIT_SECONDS: f64 = 8.0;
/// Upper bound on `wait_seconds` for `apply_checked`.
pub const MAX_WAIT_SECONDS: f64 = 60.0;

/// How urgent a [`Problem`] is.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ProblemSeverity {
    /// Blocks recording, streaming, or a configured source from working.
    Error,
    /// Worth attention (muted audio, digital silence, low disk, missing stream key).
    Warning,
}

/// One actionable problem reported by `overview` or `apply_checked`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Problem {
    pub severity: ProblemSeverity,
    /// Where the problem is, using stable ids (e.g. `sources.mic`,
    /// `permissions.camera`, `stream.main`, `recording.folder`).
    #[serde(rename = "where")]
    pub location: String,
    /// The exact error or broken condition.
    pub what: String,
    /// Concrete fix the user or agent can apply.
    pub fix: String,
}

/// Compact summary of everything the engine has set up, what is running,
/// connected devices, permissions, outputs, and actionable problems.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Overview {
    /// The live setup revision (`0` when no setup has been applied).
    pub revision: u64,
    /// Recording state (`idle`, `starting`, or `recording`).
    pub state: EngineState,
    /// A stop has been requested and files are still finalizing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub finalizing: bool,
    /// Recording is currently paused.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    /// Whether the live engine is currently running.
    pub engine_running: bool,
    /// The scene on air on the main canvas (id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    /// The scene staged in Studio Mode preview (id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    /// Current scene collection, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<Current>,
    /// Current profile, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<Current>,
    /// Main canvas dimensions and frame rate, if a setup is loaded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canvas: Option<Canvas>,
    /// Extra canvases (`vertical` and any `[[canvases]]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub canvases: Vec<OverviewCanvas>,
    /// Scenes in the live setup with their item ids/targets.
    #[serde(default)]
    pub scenes: Vec<OverviewScene>,
    /// Sources in the live setup with run state, errors, fps and audio levels.
    #[serde(default)]
    pub sources: Vec<OverviewSource>,
    /// Latest measured program mix level, absent until audio arrives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program_level: Option<AudioLevel>,
    /// Compact list of connected devices (without full camera format tables or
    /// window lists).
    pub devices: OverviewDevices,
    /// Privacy permissions on this machine.
    pub permissions: Permissions,
    /// Recording, streaming, virtual camera, replay buffer and disk headroom.
    pub outputs: OverviewOutputs,
    /// The next cues in words, while any wait or are held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cues: Option<crate::cues::CuesStatus>,
    /// When and why the program was covered, only while covered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cover: Option<crate::cover::CoverStatus>,
    /// Actionable problems, highest severity first.
    #[serde(default)]
    pub problems: Vec<Problem>,
}

/// One extra canvas in [`Overview`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewCanvas {
    pub id: CanvasId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub follow_main: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recorded: bool,
}

/// One scene in [`Overview`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewScene {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub items: Vec<OverviewSceneItem>,
}

/// One item in an [`OverviewScene`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewSceneItem {
    /// Item id (explicit `id`, else its source or scene id).
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// Omitted when visible (`true`), shown when hidden (`false`).
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub visible: bool,
}

/// One source in [`Overview`]: its kind, live run state, errors, fps and level.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewSource {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub kind: String,
    /// Configured device/target/path summary where helpful.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Present when this source is a template/init placeholder standing in for
    /// a real screen or camera.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placeholder_for: Option<crate::PlaceholderFor>,
    /// Live engine run state (absent when the live engine isn't running or
    /// the source isn't opened by any scene/output).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<SourceRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub needs_pick: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_fps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channels: Option<u32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub muted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gain_db: Option<f64>,
    /// Peak in dBFS from the last measured audio, absent until samples arrive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_db: Option<f64>,
    /// RMS in dBFS from the same samples as `peak_db`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rms_db: Option<f64>,
}

/// Compact summary of connected devices on this machine.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewDevices {
    #[serde(default)]
    pub displays: Vec<OverviewDisplay>,
    #[serde(default)]
    pub cameras: Vec<OverviewCamera>,
    #[serde(default)]
    pub microphones: Vec<OverviewMicrophone>,
    #[serde(default)]
    pub audio_outputs: Vec<OverviewAudioOutput>,
    /// Apps currently exposing audio (at most 16, playing first).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub audio_apps: Vec<String>,
    /// Number of capturable windows (`devices` returns the full list).
    #[serde(default)]
    pub window_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewDisplay {
    pub id: String,
    pub name: String,
    pub width: u32,
    pub height: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub main: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewCamera {
    pub id: String,
    pub name: String,
    pub kind: CameraKind,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub suspended: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewMicrophone {
    pub id: String,
    pub name: String,
    pub channels: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub default: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewAudioOutput {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub default: bool,
}

/// Outputs summary in [`Overview`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewOutputs {
    pub recording: OverviewRecording,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub streams: Vec<OverviewStream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub virtual_camera: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewRecording {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub program_enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub iso_sources: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_hours_free: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OverviewStream {
    pub id: String,
    #[serde(default, skip_serializing_if = "CanvasId::is_main")]
    pub canvas: CanvasId,
    pub service: StreamService,
    pub enabled: bool,
    pub state: StreamState,
    pub key_set: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Parameters for `apply_checked`: apply a change, wait event-driven for
/// touched sources to open or fail, check problems, and return a labelled
/// contact sheet of changed scenes.
///
/// Accepts raw JSON for `setup` or `patch` so the engine can report every
/// missing or invalid field at once (with its path and accepted shape/options)
/// rather than stopping at the first parse error. A `patch` on an empty engine
/// merges onto the starter setup defaults for `version`, `name`, `canvas` and
/// `recording`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplyCheckedParams {
    /// Expected live setup revision. When absent, applies on the current
    /// revision (retrying if it moves concurrently).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    /// A whole setup document replacing the live setup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<Value>,
    /// A JSON merge patch on the live setup (arrays of sources, scenes and
    /// items merge by `id`; `{id, remove: true}` deletes). On an empty engine,
    /// merges onto default `version`, `name`, `canvas` and `recording`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<Value>,
    /// Why the change was made (max 500 chars), recorded in history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Who made the change (e.g. `mcp:opencode`, max 80 chars).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    /// Seconds to wait for touched sources to reach running or failed
    /// (default 8, max 60).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_seconds: Option<f64>,
    /// Render a labelled contact sheet PNG of changed scenes (all scenes if
    /// the canvas changed). Defaults to `true`.
    #[serde(default = "default_true")]
    pub pictures: bool,
    /// Validate and diff without changing the live setup.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
}

/// A labelled PNG grid showing one or more scenes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ContactSheet {
    /// Scene ids shown in the contact sheet, left-to-right, top-to-bottom.
    pub scenes: Vec<String>,
    pub width: u32,
    pub height: u32,
    /// Base64-encoded PNG image.
    pub png_base64: String,
    /// Sources omitted from the rendered scenes and why (e.g. permission not
    /// asked, source failed, no frames delivered).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

/// What `apply_checked` returns after applying (or dry-running) a change.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ApplyChecked {
    /// `true` when applied to the live setup, `false` for `dry_run`.
    pub applied: bool,
    /// The live setup revision after the call.
    pub revision: u64,
    /// History version id created by this change, when history is active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Differences applied (or planned for `dry_run`).
    #[serde(default)]
    pub changes: Vec<Difference>,
    /// Notes from applying (save errors, cleared keys, fallbacks).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    /// Per-source live state and errors after waiting for touched sources.
    #[serde(default)]
    pub sources: Vec<SourceStatus>,
    /// Latest measured audio levels after waiting for touched sources.
    /// Sources that have yet to deliver samples are omitted.
    #[serde(default)]
    pub levels: Vec<AudioLevel>,
    /// Problems that are new or concern sources touched by this change.
    #[serde(default)]
    pub problems: Vec<Problem>,
    /// Problems that existed before this change and are now resolved.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolved_problems: Vec<Problem>,
    /// Count of unchanged problems unrelated to this change (`overview` lists all).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub other_problems_count: usize,
    /// `true` if `wait_seconds` elapsed while some touched sources were still
    /// opening.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub timed_out: bool,
    /// Labelled PNG contact sheet of changed scenes (all scenes when the
    /// canvas changed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contact_sheet: Option<ContactSheet>,
}

/// Build a sensible starter [`Setup`] for patching an empty engine, reusing the
/// engine's existing `Collection::blank` and `Profile::starter` defaults.
///
/// When `patch` provides a `scenes` array, the blank collection's placeholder
/// empty `"scene"` is cleared first so the patch's scenes become the complete
/// scene list without leaving behind a ghost scene.
pub fn starter_setup_for_patch(patch: &Value, fps: u32) -> Setup {
    let mut collection = Collection::blank("My setup", 1920, 1080);
    if patch
        .get("scenes")
        .and_then(Value::as_array)
        .is_some_and(|scenes| !scenes.is_empty())
    {
        collection.scenes.clear();
    }
    let mut profile = Profile::starter("Default");
    profile.canvas.fps = fps.clamp(1, 240);
    Setup::from_parts(collection, profile)
}

const TOP_LEVEL_FIELDS: &[&str] = &[
    "version",
    "name",
    "canvas",
    "sources",
    "scenes",
    "keyframes",
    "transition",
    "transition_presets",
    "audio",
    "recording",
    "stream",
    "vertical",
    "canvases",
    "hotkeys",
    "virtual_camera",
    "cover",
    "developer",
    "governor",
];

const CANVAS_FIELDS: &[&str] = &["width", "height", "fps"];
const RECORDING_FIELDS: &[&str] = &[
    "folder",
    "program",
    "iso",
    "keep_free_gb",
    "replay",
    "open_editor",
];
const PROGRAM_RECORDING_FIELDS: &[&str] =
    &["enabled", "filename", "encoder", "audio", "width", "height"];
const SCENE_FIELDS: &[&str] = &[
    "id",
    "name",
    "layout",
    "items",
    "transition",
    "transition_from",
    "vertical",
    "canvases",
    "filters",
];
const RECT_FIELDS: &[&str] = &["x", "y", "width", "height"];
const CODEC_NAMES: &str =
    "h264, hevc, prores_422_proxy, prores_422_lt, prores_422, prores_422_hq, prores_4444";

/// Inspect a raw setup JSON value and report EVERY missing or invalid field at
/// once (with its path and accepted shape/options), without stopping at the
/// first serde error.
///
/// Returns an empty list only when every section is structurally sound (at
/// which point `Setup::from_value` + `Setup::validate` can run cleanly).
pub fn collect_setup_value_problems(value: &Value) -> Vec<Issue> {
    collect_setup_value_problems_against(value, None)
}

/// Like [`collect_setup_value_problems`], grandfathering unchanged 0.0.11
/// legacy values already present in `previous`.
pub fn collect_setup_value_problems_against(value: &Value, previous: Option<&Setup>) -> Vec<Issue> {
    let mut issues = Vec::new();
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: String::new(),
            message: format!(
                "expected a setup JSON object with fields ({}), got {}",
                TOP_LEVEL_FIELDS.join(", "),
                json_kind(value)
            ),
        });
        return issues;
    };

    // Unknown top-level fields.
    check_unknown_keys(obj, "", TOP_LEVEL_FIELDS, &mut issues);

    // 1. version
    match obj.get("version") {
        None => issues.push(Issue {
            path: "version".into(),
            message: format!("missing required field; expected integer {SETUP_VERSION}"),
        }),
        Some(v) => match v.as_u64() {
            Some(n) if n == u64::from(SETUP_VERSION) => {}
            Some(n) => issues.push(Issue {
                path: "version".into(),
                message: format!("unsupported version {n}; expected {SETUP_VERSION}"),
            }),
            None => issues.push(Issue {
                path: "version".into(),
                message: format!("expected integer {SETUP_VERSION}, got {}", json_kind(v)),
            }),
        },
    }

    // 2. name
    match obj.get("name") {
        None => issues.push(Issue {
            path: "name".into(),
            message: "missing required field; expected a string (setup name)".into(),
        }),
        Some(v) if !v.is_string() => issues.push(Issue {
            path: "name".into(),
            message: format!("expected a string, got {}", json_kind(v)),
        }),
        Some(_) => {}
    }

    // 3. canvas
    match obj.get("canvas") {
        None => issues.push(Issue {
            path: "canvas".into(),
            message: "missing required field; expected object { width, height, fps } (e.g. { width: 1920, height: 1080, fps: 30 })".into(),
        }),
        Some(v) => check_canvas_value(v, &mut issues),
    }

    // 4. recording
    match obj.get("recording") {
        None => issues.push(Issue {
            path: "recording".into(),
            message: format!(
                "missing required field; expected object {{ folder, program: {{ encoder: {{ codec }} }} }} (valid codecs: {CODEC_NAMES})"
            ),
        }),
        Some(v) => check_recording_value(v, &mut issues),
    }

    // Collect declared source and scene ids up front so broken scene items can
    // still flag bad source/scene references in the same pass.
    let declared_sources: HashSet<String> = obj
        .get("sources")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| s.get("id").and_then(Value::as_str).map(String::from))
        .collect();
    let declared_scenes: HashSet<String> = obj
        .get("scenes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| s.get("id").and_then(Value::as_str).map(String::from))
        .collect();

    // 5. sources (each checked independently!)
    if let Some(sources_val) = obj.get("sources") {
        match sources_val.as_array() {
            None => issues.push(Issue {
                path: "sources".into(),
                message: format!(
                    "expected an array of source objects, got {}",
                    json_kind(sources_val)
                ),
            }),
            Some(list) => {
                for (i, item) in list.iter().enumerate() {
                    check_source_value(item, i, previous, &mut issues);
                }
            }
        }
    }

    // 6. scenes (each scene and each item checked independently!)
    if let Some(scenes_val) = obj.get("scenes") {
        match scenes_val.as_array() {
            None => issues.push(Issue {
                path: "scenes".into(),
                message: format!(
                    "expected an array of scene objects, got {}",
                    json_kind(scenes_val)
                ),
            }),
            Some(list) => {
                for (i, scene_val) in list.iter().enumerate() {
                    check_scene_value(
                        scene_val,
                        i,
                        &declared_sources,
                        &declared_scenes,
                        &mut issues,
                    );
                }
            }
        }
    }

    // 7. Optional top-level sections, each checked independently.
    check_opt_section::<Transition>(obj, "transition", &mut issues);
    check_opt_section::<AudioSetup>(obj, "audio", &mut issues);
    check_opt_section::<crate::stream::StreamSettings>(obj, "stream", &mut issues);
    check_opt_section::<VerticalCanvas>(obj, "vertical", &mut issues);
    check_opt_section::<crate::virtual_camera::VirtualCameraSettings>(
        obj,
        "virtual_camera",
        &mut issues,
    );
    check_opt_section::<crate::cover::CoverSettings>(obj, "cover", &mut issues);
    check_opt_section::<crate::developer::DeveloperSettings>(obj, "developer", &mut issues);
    check_opt_section::<crate::governor::GovernorSettings>(obj, "governor", &mut issues);
    check_opt_section::<crate::hotkeys::Config>(obj, "hotkeys", &mut issues);

    if let Some(canvases) = obj.get("canvases") {
        match canvases.as_array() {
            None => issues.push(Issue {
                path: "canvases".into(),
                message: format!("expected an array, got {}", json_kind(canvases)),
            }),
            Some(list) => {
                for (i, item) in list.iter().enumerate() {
                    if let Err(err) = crate::located::from_value::<VerticalCanvas>(item) {
                        issues.push(Issue {
                            path: join_path(&format!("canvases[{i}]"), &err.path),
                            message: err.message,
                        });
                    }
                }
            }
        }
    }
    if let Some(keyframes) = obj.get("keyframes") {
        match keyframes.as_array() {
            None => issues.push(Issue {
                path: "keyframes".into(),
                message: format!("expected an array, got {}", json_kind(keyframes)),
            }),
            Some(list) => {
                for (i, item) in list.iter().enumerate() {
                    if let Err(err) = crate::located::from_value::<Keyframes>(item) {
                        issues.push(Issue {
                            path: join_path(&format!("keyframes[{i}]"), &err.path),
                            message: err.message,
                        });
                    }
                }
            }
        }
    }
    if let Some(presets) = obj.get("transition_presets") {
        match presets.as_object() {
            None => issues.push(Issue {
                path: "transition_presets".into(),
                message: format!(
                    "expected an object mapping preset names to Transition objects, got {}",
                    json_kind(presets)
                ),
            }),
            Some(map) => {
                for (name, preset) in map {
                    if let Err(err) = crate::located::from_value::<Transition>(preset) {
                        issues.push(Issue {
                            path: join_path(&format!("transition_presets.{name}"), &err.path),
                            message: err.message,
                        });
                    }
                }
            }
        }
    }

    // Fallback: if all section checks passed, verify full `Setup` parse +
    // semantic `validate()` catches any remaining cross-field issues.
    if issues.is_empty() {
        match Setup::from_value(value.clone()) {
            Ok(setup) => {
                issues.extend(setup.validate_apply(previous));
            }
            Err(err) => issues.push(Issue {
                path: err.path().to_string(),
                message: err.message().to_string(),
            }),
        }
    }

    dedup_issues(issues)
}

fn check_opt_section<T: serde::de::DeserializeOwned>(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    issues: &mut Vec<Issue>,
) {
    let Some(val) = obj.get(key) else {
        return;
    };
    if val.is_null() {
        return;
    }
    if let Err(err) = crate::located::from_value::<T>(val) {
        issues.push(Issue {
            path: join_path(key, &err.path),
            message: err.message,
        });
    }
}

fn check_canvas_value(value: &Value, issues: &mut Vec<Issue>) {
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: "canvas".into(),
            message: format!(
                "expected object {{ width, height, fps }}, got {}",
                json_kind(value)
            ),
        });
        return;
    };
    check_unknown_keys(obj, "canvas", CANVAS_FIELDS, issues);
    for field in ["width", "height"] {
        match obj.get(field) {
            None => issues.push(Issue {
                path: format!("canvas.{field}"),
                message: "missing required field; expected an even integer from 16 to 8192".into(),
            }),
            Some(v) => match v.as_u64() {
                Some(n) if (16..=8192).contains(&n) && n % 2 == 0 => {}
                Some(n) => {
                    let nearest = (n & !1).clamp(16, 8192);
                    issues.push(Issue {
                        path: format!("canvas.{field}"),
                        message: format!(
                            "expected an even integer from 16 to 8192 (nearest: {nearest}), got {n}"
                        ),
                    });
                }
                None => issues.push(Issue {
                    path: format!("canvas.{field}"),
                    message: format!(
                        "expected an even integer from 16 to 8192, got {}",
                        json_kind(v)
                    ),
                }),
            },
        }
    }
    match obj.get("fps") {
        None => issues.push(Issue {
            path: "canvas.fps".into(),
            message: "missing required field; expected an integer from 1 to 240 (e.g. 30 or 60)"
                .into(),
        }),
        Some(v) => match v.as_u64() {
            Some(n) if (1..=240).contains(&n) => {}
            Some(n) => issues.push(Issue {
                path: "canvas.fps".into(),
                message: format!("expected an integer from 1 to 240, got {n}"),
            }),
            None => issues.push(Issue {
                path: "canvas.fps".into(),
                message: format!("expected an integer from 1 to 240, got {}", json_kind(v)),
            }),
        },
    }
}

fn check_recording_value(value: &Value, issues: &mut Vec<Issue>) {
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: "recording".into(),
            message: format!(
                "expected object {{ folder, program, iso?, keep_free_gb?, replay? }}, got {}",
                json_kind(value)
            ),
        });
        return;
    };
    check_unknown_keys(obj, "recording", RECORDING_FIELDS, issues);

    match obj.get("folder") {
        None => issues.push(Issue {
            path: "recording.folder".into(),
            message: format!(
                "missing required field; expected a path string (e.g. {:?})",
                crate::init::DEFAULT_FOLDER
            ),
        }),
        Some(v) if !v.is_string() => issues.push(Issue {
            path: "recording.folder".into(),
            message: format!("expected a path string, got {}", json_kind(v)),
        }),
        Some(_) => {}
    }

    match obj.get("program") {
        None => issues.push(Issue {
            path: "recording.program".into(),
            message: format!(
                "missing required field; expected object {{ enabled?, filename?, encoder: {{ codec }}, audio? }} (valid codecs: {CODEC_NAMES})"
            ),
        }),
        Some(prog_val) => check_program_recording_value(prog_val, issues),
    }

    if let Some(iso) = obj.get("iso")
        && !iso.is_null()
        && let Err(err) = crate::located::from_value::<IsoRecording>(iso)
    {
        issues.push(Issue {
            path: join_path("recording.iso", &err.path),
            message: err.message,
        });
    }
    if let Some(kf) = obj.get("keep_free_gb") {
        match kf.as_f64() {
            Some(n) if n.is_finite() && n >= 0.0 => {}
            _ => issues.push(Issue {
                path: "recording.keep_free_gb".into(),
                message: format!("expected a number >= 0 (GB), got {}", json_kind(kf)),
            }),
        }
    }
    if let Some(replay) = obj.get("replay")
        && !replay.is_null()
        && let Err(err) = crate::located::from_value::<crate::replay::ReplaySettings>(replay)
    {
        issues.push(Issue {
            path: join_path("recording.replay", &err.path),
            message: err.message,
        });
    }
}

fn check_program_recording_value(value: &Value, issues: &mut Vec<Issue>) {
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: "recording.program".into(),
            message: format!(
                "expected object {{ enabled?, filename?, encoder: {{ codec }}, audio? }}, got {}",
                json_kind(value)
            ),
        });
        return;
    };
    let before = issues.len();
    check_unknown_keys(obj, "recording.program", PROGRAM_RECORDING_FIELDS, issues);

    if let Some(enabled) = obj.get("enabled")
        && !enabled.is_boolean()
    {
        issues.push(Issue {
            path: "recording.program.enabled".into(),
            message: format!("expected a boolean, got {}", json_kind(enabled)),
        });
    }
    if let Some(filename) = obj.get("filename") {
        match filename.as_str() {
            None => issues.push(Issue {
                path: "recording.program.filename".into(),
                message: format!(
                    "expected a file name template string (e.g. \"{{date}} {{time}} program\"), got {}",
                    json_kind(filename)
                ),
            }),
            Some(name) if name.trim().is_empty() => issues.push(Issue {
                path: "recording.program.filename".into(),
                message: "filename cannot be empty (e.g. \"{date} {time} program\")".into(),
            }),
            Some(name) if name.contains('/') || name.contains('\\') => issues.push(Issue {
                path: "recording.program.filename".into(),
                message: "filename must not contain path separators; set recording.folder instead"
                    .into(),
            }),
            Some(_) => {}
        }
    }
    match obj.get("encoder") {
        None => issues.push(Issue {
            path: "recording.program.encoder".into(),
            message: format!(
                "missing required field; expected object {{ codec }} (valid codecs: {CODEC_NAMES})"
            ),
        }),
        Some(enc) => {
            if let Err(err) = crate::located::from_value::<Encoder>(enc) {
                issues.push(Issue {
                    path: join_path("recording.program.encoder", &err.path),
                    message: err.message,
                });
            }
        }
    }
    if let Some(audio) = obj.get("audio")
        && !audio.is_array()
    {
        issues.push(Issue {
            path: "recording.program.audio".into(),
            message: format!(
                "expected an array of audio source ids, got {}",
                json_kind(audio)
            ),
        });
    }
    // If all targeted field checks passed, run full ProgramRecording parse to catch width/height etc.
    if issues.len() == before
        && let Err(err) = crate::located::from_value::<ProgramRecording>(value)
    {
        issues.push(Issue {
            path: join_path("recording.program", &err.path),
            message: err.message,
        });
    }
}

fn check_source_value(
    value: &Value,
    index: usize,
    previous: Option<&Setup>,
    issues: &mut Vec<Issue>,
) {
    let base = match value
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| crate::is_valid_id(id))
    {
        Some(id) => format!("sources.{id}"),
        None => format!("sources[{index}]"),
    };
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: base,
            message: format!(
                "expected a source object with `id` and `kind` (valid kinds: {}), got {}",
                SourceKind::NAMES.join(", "),
                json_kind(value)
            ),
        });
        return;
    };

    let mut had_field_err = false;
    match obj.get("id") {
        None => {
            had_field_err = true;
            issues.push(Issue {
                path: format!("{base}.id"),
                message: "missing required field; expected a stable id (lowercase letters, digits and dashes)".into(),
            });
        }
        Some(v) => match v.as_str() {
            None => {
                had_field_err = true;
                issues.push(Issue {
                    path: format!("{base}.id"),
                    message: format!("expected a string id, got {}", json_kind(v)),
                });
            }
            Some(id) if !crate::is_valid_id(id) => {
                had_field_err = true;
                issues.push(Issue {
                    path: format!("{base}.id"),
                    message: format!(
                        "{id:?} must use lowercase letters, digits and dashes (not empty)"
                    ),
                });
            }
            Some(_) => {}
        },
    }

    let kind_ok = match obj.get("kind") {
        None => {
            had_field_err = true;
            issues.push(Issue {
                path: format!("{base}.kind"),
                message: format!(
                    "missing required field; valid kinds: {}",
                    SourceKind::NAMES.join(", ")
                ),
            });
            None
        }
        Some(v) => match v.as_str() {
            None => {
                had_field_err = true;
                issues.push(Issue {
                    path: format!("{base}.kind"),
                    message: format!(
                        "expected a string (valid kinds: {}), got {}",
                        SourceKind::NAMES.join(", "),
                        json_kind(v)
                    ),
                });
                None
            }
            Some(kind) if !SourceKind::NAMES.contains(&kind) => {
                had_field_err = true;
                issues.push(Issue {
                    path: format!("{base}.kind"),
                    message: format!(
                        "unknown source kind {kind:?}; valid kinds: {}",
                        SourceKind::NAMES.join(", ")
                    ),
                });
                None
            }
            Some(kind) => Some(kind),
        },
    };

    if let Some(kind) = kind_ok
        && let Some(err) = SourceKind::locate(kind, value)
    {
        had_field_err = true;
        issues.push(Issue {
            path: join_path(&base, &err.path),
            message: err.message,
        });
    }

    if let Some(audio) = obj.get("audio")
        && let Err(err) = crate::located::from_value::<crate::AudioSettings>(audio)
    {
        had_field_err = true;
        issues.push(Issue {
            path: join_path(&format!("{base}.audio"), &err.path),
            message: err.message,
        });
    }

    if !had_field_err {
        match crate::located::from_value::<Source>(value) {
            Ok(src) => {
                let mut src_issues = crate::Issues::default();
                let prev_src = previous.and_then(|p| p.source(&src.id));
                src.kind.check_with_previous(
                    &base,
                    &mut src_issues,
                    true,
                    prev_src.map(|s| &s.kind),
                );
                crate::fields::report(
                    &mut src_issues,
                    &base,
                    &src.unknown,
                    &format!("a {} source", src.kind.label()),
                    src.kind.fields(),
                    crate::SOURCE_FIELDS,
                );
                issues.extend(src_issues.0);
            }
            Err(err) => {
                issues.push(Issue {
                    path: join_path(&base, &err.path),
                    message: err.message,
                });
            }
        }
    }
}

fn check_scene_value(
    value: &Value,
    index: usize,
    declared_sources: &HashSet<String>,
    declared_scenes: &HashSet<String>,
    issues: &mut Vec<Issue>,
) {
    let base = match value
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| crate::is_valid_id(id))
    {
        Some(id) => format!("scenes.{id}"),
        None => format!("scenes[{index}]"),
    };
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: base,
            message: format!(
                "expected a scene object with `id` and `items`, got {}",
                json_kind(value)
            ),
        });
        return;
    };

    check_unknown_keys(obj, &base, SCENE_FIELDS, issues);

    match obj.get("id") {
        None => issues.push(Issue {
            path: format!("{base}.id"),
            message: "missing required field; expected a stable id (lowercase letters, digits and dashes)".into(),
        }),
        Some(v) => match v.as_str() {
            None => issues.push(Issue {
                path: format!("{base}.id"),
                message: format!("expected a string id, got {}", json_kind(v)),
            }),
            Some(id) if !crate::is_valid_id(id) => issues.push(Issue {
                path: format!("{base}.id"),
                message: format!(
                    "{id:?} must use lowercase letters, digits and dashes (not empty)"
                ),
            }),
            Some(_) => {}
        },
    }

    if let Some(items_val) = obj.get("items") {
        match items_val.as_array() {
            None => issues.push(Issue {
                path: format!("{base}.items"),
                message: format!(
                    "expected an array of scene items, got {}",
                    json_kind(items_val)
                ),
            }),
            Some(items) => {
                for (ii, item) in items.iter().enumerate() {
                    check_scene_item_value(
                        item,
                        &format!("{base}.items[{ii}]"),
                        declared_sources,
                        declared_scenes,
                        issues,
                    );
                }
            }
        }
    }

    if let Some(tr) = obj.get("transition")
        && !tr.is_null()
        && let Err(err) = crate::located::from_value::<Transition>(tr)
    {
        issues.push(Issue {
            path: join_path(&format!("{base}.transition"), &err.path),
            message: err.message,
        });
    }
    if let Some(layout) = obj.get("layout")
        && !layout.is_null()
        && let Err(err) = crate::located::from_value::<crate::Layout>(layout)
    {
        issues.push(Issue {
            path: join_path(&format!("{base}.layout"), &err.path),
            message: err.message,
        });
    }
    if let Some(filters) = obj.get("filters")
        && let Some(list) = filters.as_array()
    {
        for (fi, f) in list.iter().enumerate() {
            if let Err(err) = crate::located::from_value::<crate::Filter>(f) {
                issues.push(Issue {
                    path: join_path(&format!("{base}.filters[{fi}]"), &err.path),
                    message: err.message,
                });
            }
        }
    }
}

fn check_scene_item_value(
    value: &Value,
    path: &str,
    declared_sources: &HashSet<String>,
    declared_scenes: &HashSet<String>,
    issues: &mut Vec<Issue>,
) {
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: path.into(),
            message: format!(
                "expected a scene item object (with `source`, `scene`, `content`, or `children`), got {}",
                json_kind(value)
            ),
        });
        return;
    };

    let before = issues.len();

    // Check `rect` explicitly so ALL missing/wrong rect fields or wrong shapes
    // (like an array `[x, y, w, h]`) are reported clearly.
    if let Some(rect) = obj.get("rect")
        && !rect.is_null()
    {
        check_rect_value(rect, &format!("{path}.rect"), issues);
    }

    // Check references even when other fields on the item are broken.
    if let Some(src_val) = obj.get("source")
        && !src_val.is_null()
    {
        match src_val.as_str() {
            None => issues.push(Issue {
                path: format!("{path}.source"),
                message: format!("expected a source id string, got {}", json_kind(src_val)),
            }),
            Some(id) if !declared_sources.is_empty() && !declared_sources.contains(id) => {
                let mut valid: Vec<&str> = declared_sources.iter().map(String::as_str).collect();
                valid.sort_unstable();
                issues.push(Issue {
                    path: format!("{path}.source"),
                    message: format!("unknown source {id:?}; valid: {}", valid.join(", ")),
                });
            }
            Some(_) => {}
        }
    }
    if let Some(scene_val) = obj.get("scene")
        && !scene_val.is_null()
    {
        match scene_val.as_str() {
            None => issues.push(Issue {
                path: format!("{path}.scene"),
                message: format!("expected a scene id string, got {}", json_kind(scene_val)),
            }),
            Some(id) if !declared_scenes.is_empty() && !declared_scenes.contains(id) => {
                let mut valid: Vec<&str> = declared_scenes.iter().map(String::as_str).collect();
                valid.sort_unstable();
                issues.push(Issue {
                    path: format!("{path}.scene"),
                    message: format!("unknown scene {id:?}; valid: {}", valid.join(", ")),
                });
            }
            Some(_) => {}
        }
    }

    // Recurse into children independently so nested item errors are all collected.
    if let Some(children) = obj.get("children") {
        match children.as_array() {
            None => issues.push(Issue {
                path: format!("{path}.children"),
                message: format!(
                    "expected an array of scene items, got {}",
                    json_kind(children)
                ),
            }),
            Some(list) => {
                for (ci, child) in list.iter().enumerate() {
                    check_scene_item_value(
                        child,
                        &format!("{path}.children[{ci}]"),
                        declared_sources,
                        declared_scenes,
                        issues,
                    );
                }
            }
        }
    }

    // If `rect` and `children` had no structural errors, run full `SceneItem`
    // parse to catch any bad `content`, `layout`, `style`, `crop`, `fit`,
    // `align`, `blend`, or unknown field on this item.
    if issues.len() == before
        && let Err(err) = crate::located::from_value::<SceneItem>(value)
    {
        issues.push(Issue {
            path: join_path(path, &err.path),
            message: err.message,
        });
    }
}

fn check_rect_value(value: &Value, path: &str, issues: &mut Vec<Issue>) {
    let Some(obj) = value.as_object() else {
        issues.push(Issue {
            path: path.into(),
            message: format!(
                "expected object {{ x, y, width, height }}, got {}",
                json_kind(value)
            ),
        });
        return;
    };
    check_unknown_keys(obj, path, RECT_FIELDS, issues);
    for field in ["x", "y"] {
        match obj.get(field) {
            None => issues.push(Issue {
                path: format!("{path}.{field}"),
                message: "missing required field; expected an integer pixel coordinate".into(),
            }),
            Some(v) if v.as_i64().is_none() => issues.push(Issue {
                path: format!("{path}.{field}"),
                message: format!("expected an integer, got {}", json_kind(v)),
            }),
            Some(_) => {}
        }
    }
    for field in ["width", "height"] {
        match obj.get(field) {
            None => issues.push(Issue {
                path: format!("{path}.{field}"),
                message: "missing required field; expected an integer >= 1 (pixel size)".into(),
            }),
            Some(v) => match v.as_u64() {
                Some(n) if n >= 1 => {}
                Some(n) => issues.push(Issue {
                    path: format!("{path}.{field}"),
                    message: format!("expected an integer >= 1 (1 or more pixels), got {n}"),
                }),
                None => issues.push(Issue {
                    path: format!("{path}.{field}"),
                    message: format!(
                        "expected an integer >= 1 (1 or more pixels), got {}",
                        json_kind(v)
                    ),
                }),
            },
        }
    }
}

fn check_unknown_keys(
    obj: &serde_json::Map<String, Value>,
    prefix: &str,
    allowed: &[&str],
    issues: &mut Vec<Issue>,
) {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            issues.push(Issue {
                path: join_path(prefix, key),
                message: format!(
                    "unknown field {key:?}; valid fields: {}",
                    allowed.join(", ")
                ),
            });
        }
    }
}

fn join_path(outer: &str, inner: &str) -> String {
    match (outer, inner) {
        ("", inner) => inner.to_string(),
        (outer, "") => outer.to_string(),
        (outer, inner) if inner.starts_with('[') => format!("{outer}{inner}"),
        (outer, inner) => format!("{outer}.{inner}"),
    }
}

fn json_kind(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(_) => "string".into(),
        Value::Array(_) => "array".into(),
        Value::Object(_) => "object".into(),
    }
}

fn dedup_issues(issues: Vec<Issue>) -> Vec<Issue> {
    let mut seen = HashSet::new();
    issues
        .into_iter()
        .filter(|i| seen.insert((i.path.clone(), i.message.clone())))
        .collect()
}

fn default_true() -> bool {
    true
}

fn is_true(value: &bool) -> bool {
    *value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn problem_serializes_where_key() {
        let p = Problem {
            severity: ProblemSeverity::Error,
            location: "sources.cam".into(),
            what: "camera not connected".into(),
            fix: "connect camera".into(),
        };
        let v = serde_json::to_value(&p).unwrap();
        assert_eq!(v["severity"], "error");
        assert_eq!(v["where"], "sources.cam");
        assert_eq!(v["what"], "camera not connected");
        assert_eq!(v["fix"], "connect camera");
        let roundtrip: Problem = serde_json::from_value(v).unwrap();
        assert_eq!(roundtrip, p);
    }

    /// A field missing here makes every agent edit fail on a setup that uses it.
    #[test]
    fn the_field_lists_are_the_setups_own() {
        for (schema, known) in [
            (schemars::schema_for!(Setup), TOP_LEVEL_FIELDS),
            (schemars::schema_for!(crate::Scene), SCENE_FIELDS),
        ] {
            let schema = serde_json::to_value(schema).unwrap();
            let mut fields: Vec<_> = schema["properties"].as_object().unwrap().keys().collect();
            let mut known = known.to_vec();
            fields.sort();
            known.sort();
            assert_eq!(known, fields);
        }
    }

    #[test]
    fn apply_checked_params_defaults_and_rejects_unknown_fields() {
        let parsed: ApplyCheckedParams =
            serde_json::from_value(serde_json::json!({ "patch": { "name": "Studio" } })).unwrap();
        assert_eq!(parsed.revision, None);
        assert!(parsed.pictures);
        assert!(!parsed.dry_run);
        assert_eq!(parsed.wait_seconds, None);

        let err = crate::located::from_value::<ApplyCheckedParams>(&serde_json::json!({
            "patch": { "name": "Studio" },
            "bogus": 1
        }))
        .unwrap_err();
        assert!(err.to_string().contains("bogus"), "{err}");
    }

    #[test]
    fn collect_setup_value_problems_reports_all_missing_and_invalid_fields_at_once() {
        let broken = serde_json::json!({
            "sources": [
                { "id": "cam" },
                { "id": "bg", "kind": "color" }
            ],
            "scenes": [
                {
                    "id": "main",
                    "items": [
                        { "source": "typo", "rect": [0, 0, 1920, 1080] },
                        { "source": "bg", "rect": { "x": 0 } }
                    ]
                }
            ],
            "recording": {
                "program": {
                    "filename": "bad/slash"
                }
            }
        });
        let issues = collect_setup_value_problems(&broken);
        let paths: Vec<&str> = issues.iter().map(|i| i.path.as_str()).collect();

        // Every single error must appear together in ONE call (no round-trip per field):
        assert!(paths.contains(&"version"), "paths: {paths:?}");
        assert!(paths.contains(&"name"), "paths: {paths:?}");
        assert!(paths.contains(&"canvas"), "paths: {paths:?}");
        assert!(paths.contains(&"recording.folder"), "paths: {paths:?}");
        assert!(
            paths.contains(&"recording.program.filename"),
            "paths: {paths:?}"
        );
        assert!(
            paths.contains(&"recording.program.encoder"),
            "paths: {paths:?}"
        );
        assert!(paths.contains(&"sources.cam.kind"), "paths: {paths:?}");
        assert!(
            paths.iter().any(|p| p.starts_with("sources.bg")),
            "paths: {paths:?}"
        );
        assert!(
            paths.contains(&"scenes.main.items[0].rect"),
            "paths: {paths:?}"
        );
        assert!(
            paths.contains(&"scenes.main.items[0].source"),
            "paths: {paths:?}"
        );
        assert!(
            paths.contains(&"scenes.main.items[1].rect.y"),
            "paths: {paths:?}"
        );
        assert!(
            paths.contains(&"scenes.main.items[1].rect.width"),
            "paths: {paths:?}"
        );
        assert!(
            paths.contains(&"scenes.main.items[1].rect.height"),
            "paths: {paths:?}"
        );

        // Valid options/shapes must be named in messages.
        let kind_issue = issues
            .iter()
            .find(|i| i.path == "sources.cam.kind")
            .unwrap();
        assert!(
            kind_issue.message.contains("test_pattern"),
            "{}",
            kind_issue.message
        );
        let rect_issue = issues
            .iter()
            .find(|i| i.path == "scenes.main.items[0].rect")
            .unwrap();
        assert!(
            rect_issue.message.contains("width"),
            "{}",
            rect_issue.message
        );
    }

    #[test]
    fn starter_setup_for_patch_provides_valid_defaults_and_clears_placeholder_scene() {
        let patch = serde_json::json!({
            "sources": [{ "id": "bg", "kind": "color", "color": "#112233" }],
            "scenes": [{
                "id": "live",
                "items": [{ "source": "bg", "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } }]
            }]
        });
        let base = starter_setup_for_patch(&patch, 30);
        assert_eq!(base.version, SETUP_VERSION);
        assert_eq!(base.canvas.width, 1920);
        assert_eq!(base.canvas.height, 1080);
        assert_eq!(base.canvas.fps, 30);
        assert!(base.scenes.is_empty());

        let base_json = serde_json::to_value(&base).unwrap();
        let merged = crate::change::merge_patch(&base_json, &patch);
        assert!(collect_setup_value_problems(&merged).is_empty());
        let setup = Setup::from_value(merged).unwrap();
        assert!(setup.validate().is_empty());
        assert_eq!(setup.scenes.len(), 1);
        assert_eq!(setup.scenes[0].id, "live");
    }

    #[test]
    fn number_range_errors_echo_bad_value_and_allowed_range() {
        let bad = serde_json::json!({
            "version": 1,
            "name": "Bad Numbers",
            "canvas": { "width": -100, "height": 1080, "fps": -5 },
            "sources": [{ "id": "bg", "kind": "color", "color": "#111111" }],
            "scenes": [{
                "id": "main",
                "items": [{
                    "source": "bg",
                    "rect": { "x": 0, "y": 0, "width": -50, "height": 0 }
                }]
            }],
            "recording": {
                "folder": "/tmp/rec",
                "keep_free_gb": -2,
                "program": { "enabled": true, "encoder": { "codec": "hevc" } }
            }
        });
        let issues = collect_setup_value_problems(&bad);
        let msg = |path: &str| {
            issues
                .iter()
                .find(|i| i.path == path)
                .map(|i| i.message.as_str())
                .unwrap_or("")
        };
        assert!(
            msg("canvas.width").contains("16 to 8192") && msg("canvas.width").contains("-100"),
            "{issues:?}"
        );
        assert!(
            msg("canvas.fps").contains("1 to 240") && msg("canvas.fps").contains("-5"),
            "{issues:?}"
        );
        assert!(
            msg("scenes.main.items[0].rect.width").contains(">= 1")
                && msg("scenes.main.items[0].rect.width").contains("-50"),
            "{issues:?}"
        );
        assert!(
            msg("scenes.main.items[0].rect.height").contains(">= 1")
                && msg("scenes.main.items[0].rect.height").contains("0"),
            "{issues:?}"
        );
        assert!(
            msg("recording.keep_free_gb").contains(">= 0")
                && msg("recording.keep_free_gb").contains("-2"),
            "{issues:?}"
        );
    }
}
