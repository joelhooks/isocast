//! Agent-oriented engine methods: `overview` and `apply_checked`.
//!
//! `overview` produces one compact summary of everything set up, what works,
//! and what is broken. `apply_checked` delegates to the normal `apply` path,
//! waits event-driven for touched sources to settle, runs the same problem
//! diagnostics, and renders a labelled contact sheet of changed scenes without
//! disturbing what is on air.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use isocast_engine::Platform;
use isocast_engine::record::needed_source_ids;
use isocast_engine::space;
use isocast_protocol::agent::{
    DEFAULT_WAIT_SECONDS, MAX_BY_CHARS, MAX_MESSAGE_CHARS, MAX_WAIT_SECONDS,
    collect_setup_value_problems_against, starter_setup_for_patch,
};
use isocast_protocol::api::{
    ApplyChecked, ApplyCheckedParams, ApplyParams, AudioLevel, ContactSheet, Current, EngineInfo,
    EngineState, LoadWarning, Overview, OverviewAudioOutput, OverviewCamera, OverviewCanvas,
    OverviewDevices, OverviewDisplay, OverviewMicrophone, OverviewOutputs, OverviewRecording,
    OverviewScene, OverviewSceneItem, OverviewSource, OverviewStream, Problem, ProblemSeverity,
    RpcError, SetupFile, SourceRun, SourceStatus,
};
use isocast_protocol::change::{Change, merge_patch, missing_removals};
use isocast_protocol::devices::{
    Camera, Devices, Display, Microphone, Permission, PermissionKind, Permissions,
    PermissionsReport,
};
use isocast_protocol::stream::{StreamState, StreamStatus};
use isocast_protocol::{ContentKind, PROGRAM, Scene, SceneItem, Setup, Source, SourceKind};

use crate::{
    Daemon, LiveEngine, SessionControl, canvas_statuses, expand_home, free_bytes, init, native,
    permissions, plan, streams, with_graphics,
};

/// Peak level at or below this (in dBFS) is treated as digital silence
/// (`isocast-engine/src/record/mix.rs` clamps zero samples to `-120.0`).
const DIGITAL_SILENCE_DB: f64 = -119.5;
/// Recording hours threshold below which disk space gets a warning.
const COMFORTABLE_HOURS: f64 = 1.0;
/// Maximum number of retries when `apply_checked` omits `revision` and the
/// live revision moves concurrently.
const MAX_REVISION_RETRIES: usize = 5;
/// Maximum audio apps listed in `overview.devices.audio_apps`.
const MAX_OVERVIEW_AUDIO_APPS: usize = 16;

/// Snapshot of daemon and OS inputs used to assemble [`Overview`] and
/// [`Problem`] lists. Kept pure so problem detectors and size budgets can be
/// unit-tested deterministically without live hardware.
pub(crate) struct OverviewInput {
    pub revision: u64,
    pub state: EngineState,
    pub finalizing: bool,
    pub paused: bool,
    pub elapsed_seconds: Option<f64>,
    pub engine_running: bool,
    pub scene: Option<String>,
    pub preview: Option<String>,
    pub collection: Option<Current>,
    pub profile: Option<Current>,
    pub setup: Option<Setup>,
    pub setup_file: Option<SetupFile>,
    pub last_error: Option<String>,
    pub load_warning: Option<LoadWarning>,
    pub engine: Option<EngineInfo>,
    pub levels: Vec<AudioLevel>,
    /// When `Some`, authoritative set of running audio sources in sustained
    /// digital silence from `LiveEngine::silent_sources`. When `None` (unit
    /// fixtures without a live engine), falls back to `level.peak_db <= -119.5`.
    pub sustained_silence: Option<HashSet<String>>,
    pub streams: Vec<StreamStatus>,
    pub canvases: Vec<isocast_protocol::api::CanvasStatus>,
    pub virtual_camera: Option<String>,
    pub replay: Option<String>,
    pub devices: Result<Devices, String>,
    pub permissions: Option<PermissionsReport>,
    pub recording_folder: String,
    pub free_bytes: Option<u64>,
    pub program_bytes_per_second: Option<f64>,
    /// True when the caller is an MCP client (`by` is `"mcp"` or `"mcp:*"`),
    /// so `fix` strings lead with MCP tool calls.
    pub is_mcp: bool,
}

pub(crate) fn caller_is_mcp() -> bool {
    crate::callers::request_by().is_some_and(|b| b == "mcp" || b.starts_with("mcp:"))
}

impl Daemon {
    /// One compact answer to "what is set up, what works, what is broken".
    pub(crate) fn overview(&self) -> Overview {
        let input = self.collect_overview_input();
        let mut overview = build_overview(input);
        overview.problems.extend(self.waiting_cue_problems());
        overview
            .problems
            .extend(self.audio_alert_problems().into_iter().map(|p| Problem {
                severity: ProblemSeverity::Warning,
                location: p.location,
                what: p.what,
                fix: p.fix,
            }));
        if let Some(what) = self.lost_cues_warning() {
            overview.problems.push(Problem {
                severity: ProblemSeverity::Warning,
                location: "cues".into(),
                what,
                fix: "Review cue_list.recent and use cue_set to set the missing cues again.".into(),
            });
        }
        overview.cues = self.cues_status();
        if self.cover.on() {
            overview.cover = Some(self.cover.status());
            overview.problems.push(Problem {
                severity: ProblemSeverity::Warning,
                location: "cover".into(),
                what: "the program is covered: viewers don't see the scene on air".into(),
                fix: "when the person says it is safe, call `cover` with {\"on\": false}".into(),
            });
        }
        sort_problems(&mut overview.problems);
        overview
    }

    fn waiting_cue_problems(&self) -> Vec<Problem> {
        let state = self.state.read();
        self.cue_problems(&state, state.setup.as_ref())
    }

    fn collect_overview_input(&self) -> OverviewInput {
        let state = self.state.read();
        let control = state.control();
        let finalizing = state
            .session
            .as_ref()
            .is_some_and(|session| session.stop.load(std::sync::atomic::Ordering::SeqCst))
            || control
                .as_ref()
                .is_some_and(|control| control.metadata_finalizing());
        let (engine_state, live) = match &state.session {
            None => (EngineState::Idle, None),
            Some(session) => match session.files.lock().clone() {
                None => (EngineState::Starting, None),
                Some(_) => (EngineState::Recording, session.live.lock().clone()),
            },
        };
        let (paused, elapsed_seconds) = if let (Some(live), Some(control)) = (&live, &control) {
            if let Some(recording) = control.pause_status(crate::now()) {
                (recording.paused, Some(recording.elapsed_seconds))
            } else {
                (live.paused, Some(live.elapsed_seconds))
            }
        } else {
            (false, None)
        };
        let engine_running = state.engine.is_some();
        let engine_info = crate::engine_info(&state);
        let (levels, sustained_silence) = match state.engine.as_ref() {
            Some(engine) => (engine.levels(), Some(engine.silent_sources())),
            None => (Vec::new(), None),
        };
        let (collection, profile) = state.file.current_names(state.setup.as_ref());
        let recording_folder = state.setup.as_ref().map_or_else(
            || init::DEFAULT_FOLDER.to_string(),
            |s| s.recording.folder.clone(),
        );
        let expanded_folder = expand_home(&recording_folder);
        let program_bytes_per_second = state
            .setup
            .as_ref()
            .map(|setup| setup.recording.program.bytes_per_second(&setup.canvas))
            .filter(|rate| *rate > 0.0);
        let mut all_streams = streams::stream_statuses(&state);
        let extra_canvases = canvas_statuses(&state);
        for extra in &extra_canvases {
            all_streams.extend(extra.streams.iter().cloned());
        }
        let vcam = state.camera.status_for(state.setup.as_ref());
        let virtual_camera = Some(
            serde_json::to_value(vcam.state)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_else(|| "stopped".into()),
        );
        let replay_status = state.replay.status_for(state.setup.as_ref());
        let replay = Some(
            serde_json::to_value(replay_status.state)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_else(|| "stopped".into()),
        );

        let revision = state.revision;
        let scene = state.scene.clone();
        let preview = state.preview.clone();
        let setup = state.setup.clone();
        let setup_file = Some(state.file.info());
        let last_error = state.last_error.clone();
        drop(state);

        // OS queries happen outside the daemon lock so slow drivers never stall
        // status, frames, or scene switches. Reuse the short-lived overview
        // device cache (invalidated immediately on DeviceChanged /
        // request_permissions) and avoid ScreenCaptureKit window enumeration.
        const DEVICE_CACHE_TTL: Duration = Duration::from_secs(3);
        let (devices_res, perm_report) = {
            let cached = self.overview_devices_cache.lock();
            if let Some((at, devs, report)) = cached.as_ref()
                && at.elapsed() < DEVICE_CACHE_TTL
            {
                (Ok(devs.clone()), report.clone())
            } else {
                drop(cached);
                match native().overview_devices() {
                    Ok(devs) => {
                        let needs_report = PermissionKind::ALL
                            .iter()
                            .any(|&k| devs.permissions.get(k) != Permission::Granted);
                        let report = if needs_report {
                            permissions().ok()
                        } else {
                            None
                        };
                        *self.overview_devices_cache.lock() =
                            Some((std::time::Instant::now(), devs.clone(), report.clone()));
                        (Ok(devs), report)
                    }
                    Err(err) => (Err(format!("{err:#}")), permissions().ok()),
                }
            }
        };
        let free = free_bytes(&expanded_folder);
        #[cfg(target_os = "macos")]
        let load_warning = isocast_platform_macos::pressure::warning();
        #[cfg(not(target_os = "macos"))]
        let load_warning = None;

        OverviewInput {
            revision,
            state: engine_state,
            finalizing,
            paused,
            elapsed_seconds,
            engine_running,
            scene,
            preview,
            collection,
            profile,
            setup,
            setup_file,
            last_error,
            load_warning,
            engine: engine_info,
            levels,
            sustained_silence,
            streams: all_streams,
            canvases: extra_canvases,
            virtual_camera,
            replay,
            devices: devices_res,
            permissions: perm_report,
            recording_folder,
            free_bytes: free,
            program_bytes_per_second,
            is_mcp: caller_is_mcp(),
        }
    }

    /// Apply a setup change, wait event-driven until every touched source is
    /// running or failed (or `wait_seconds` expires), inspect levels and
    /// problems, and render a labelled contact sheet of changed scenes.
    pub(crate) fn apply_checked(
        self: &Arc<Self>,
        params: ApplyCheckedParams,
    ) -> Result<ApplyChecked, RpcError> {
        if let Some(msg) = &params.message
            && msg.chars().count() > MAX_MESSAGE_CHARS
        {
            return Err(RpcError {
                code: RpcError::INVALID_PARAMS,
                message: format!(
                    "message: at most {MAX_MESSAGE_CHARS} characters (got {})",
                    msg.chars().count()
                ),
            });
        }
        if let Some(by) = &params.by
            && by.chars().count() > MAX_BY_CHARS
        {
            return Err(RpcError {
                code: RpcError::INVALID_PARAMS,
                message: format!(
                    "by: at most {MAX_BY_CHARS} characters (got {})",
                    by.chars().count()
                ),
            });
        }
        let wait_seconds = params.wait_seconds.unwrap_or(DEFAULT_WAIT_SECONDS);
        if !wait_seconds.is_finite() || wait_seconds < 0.0 || wait_seconds > MAX_WAIT_SECONDS {
            return Err(RpcError {
                code: RpcError::INVALID_PARAMS,
                message: format!(
                    "wait_seconds: must be between 0 and {MAX_WAIT_SECONDS} (got {wait_seconds})"
                ),
            });
        }

        // Dry run: plan and validate without modifying live state.
        if params.dry_run {
            return self.apply_checked_dry_run(params);
        }

        let had_setup_before = self.state.read().setup.is_some();
        let before_problems = if had_setup_before {
            let mut problems = build_overview(self.collect_overview_input()).problems;
            problems.extend(self.waiting_cue_problems());
            problems
        } else {
            Vec::new()
        };

        let mut attempt = 0usize;
        let (old_setup, mut applied, new_setup) = loop {
            let (target_revision, old_setup) = {
                let state = self.state.read();
                let rev = params.revision.unwrap_or(state.revision);
                (rev, state.setup.clone())
            };
            let change = resolve_checked_change(&params, old_setup.as_ref())?;
            let apply_params = ApplyParams {
                revision: target_revision,
                change,
                live: false,
                message: params.message.clone(),
                by: params.by.clone(),
            };
            match self.apply_inner(apply_params, None) {
                Ok((applied, applied_setup)) => {
                    let new_setup = applied_setup.map(|s| (*s).clone());
                    break (old_setup, applied, new_setup);
                }
                Err(err)
                    if params.revision.is_none()
                        && err.code == RpcError::WRONG_STATE
                        && err.message.contains("revision")
                        && attempt < MAX_REVISION_RETRIES =>
                {
                    attempt += 1;
                    continue;
                }
                Err(err) => return Err(err),
            }
        };

        let Some(new_setup) = new_setup else {
            return Ok(ApplyChecked {
                applied: true,
                revision: applied.revision,
                version: applied.version,
                changes: applied.changes,
                notes: applied.notes,
                sources: Vec::new(),
                levels: Vec::new(),
                problems: Vec::new(),
                resolved_problems: Vec::new(),
                other_problems_count: 0,
                timed_out: false,
                contact_sheet: None,
            });
        };

        let touched = touched_sources(old_setup.as_ref(), &new_setup);
        let needed = needed_source_ids(&new_setup);
        let touched_needed: Vec<String> = touched
            .iter()
            .filter(|id| needed.iter().any(|n| n == *id))
            .cloned()
            .collect();

        // Use the plan at commit, even if a cue fires or another edit
        // arrives while we wait for touched sources to settle.
        let after_problems = |input| {
            let mut problems = build_overview(input).problems;
            problems.extend(applied.problems);
            sort_problems(&mut problems);
            problems
        };
        // Start (or reuse) the live engine if we have touched needed sources to
        // verify, keeping it warm for `ENGINE_IDLE` without disturbing what is
        // on air.
        let mut timed_out = false;
        let engine: Option<Arc<dyn LiveEngine>> = if !touched_needed.is_empty() {
            let existing = {
                let mut state = self.state.lock();
                state.wanted_at = Some(std::time::Instant::now());
                state.engine.clone()
            };
            match existing {
                Some(engine) => Some(engine),
                None => match self.ensure_engine() {
                    Ok(engine) => Some(engine),
                    Err(err) => {
                        let mut notes = applied.notes;
                        notes.push(format!("live engine did not start: {}", err.message));
                        let mut input = self.collect_overview_input();
                        input.setup = Some(new_setup.clone());
                        input.revision = applied.revision;
                        let all_after = after_problems(input);
                        let (problems, resolved_problems, other_problems_count) =
                            partition_apply_problems(
                                old_setup.is_some(),
                                &before_problems,
                                all_after,
                                &touched,
                            );
                        return Ok(ApplyChecked {
                            applied: true,
                            revision: applied.revision,
                            version: applied.version,
                            changes: applied.changes,
                            notes,
                            sources: Vec::new(),
                            levels: Vec::new(),
                            problems,
                            resolved_problems,
                            other_problems_count,
                            timed_out: false,
                            contact_sheet: None,
                        });
                    }
                },
            }
        } else {
            self.state.read().engine.clone()
        };

        if let Some(engine) = &engine
            && !touched_needed.is_empty()
        {
            // Sources pinned by an active ISO recording keep their old
            // capture until the recording stops, so never block `wait_sources`
            // on them; report them deferred at once.
            let mut wait_ids = Vec::with_capacity(touched_needed.len());
            for id in &touched_needed {
                if old_setup.as_ref().is_some_and(|o| o.source(id).is_some())
                    && engine.recording_uses(id)
                {
                    applied.notes.push(format!(
                        "source {id:?} is pinned by the active recording; change saved and takes effect when the recording stops"
                    ));
                } else {
                    wait_ids.push(id.clone());
                }
            }

            if !wait_ids.is_empty() {
                let target_gen = engine.reconcile_gen();
                let settled = engine.wait_sources(
                    &wait_ids,
                    target_gen,
                    Duration::from_secs_f64(wait_seconds),
                );
                timed_out = !settled;

                // If any touched audio source is now running, wait event-driven for
                // one housekeeping level measurement so `levels` and digital-silence
                // detection reflect fresh capture output.
                let statuses = engine.info().sources;
                let has_running_audio = wait_ids.iter().any(|id| {
                    new_setup.source(id).is_some_and(|s| s.kind.has_audio())
                        && statuses
                            .iter()
                            .any(|st| st.source == *id && st.state == SourceRun::Running)
                });
                if has_running_audio {
                    engine.wait_levels(Duration::from_millis(120));
                }
            }
        }

        // Check whether another caller applied a newer revision while we waited.
        // Never present a newer revision's live sources or pictures as ours.
        let mut input = self.collect_overview_input();
        let current_rev = input.revision;
        let superseded = current_rev > applied.revision;
        let (sources, levels, problems, resolved_problems, other_problems_count, contact_sheet) =
            if superseded {
                let who = self
                    .latest_history_author()
                    .unwrap_or_else(|| "another caller".into());
                applied.notes.push(format!(
                    "setup moved to revision {current_rev} (by {who}) while verifying revision {}; \
                     live sources and pictures belong to revision {current_rev} (call overview for \
                     the current live state)",
                    applied.revision
                ));
                input.setup = Some(new_setup.clone());
                input.revision = applied.revision;
                input.engine = None;
                input.levels = Vec::new();
                input.sustained_silence = None;
                let all_after = after_problems(input);
                let (problems, resolved_problems, other_problems_count) = partition_apply_problems(
                    old_setup.is_some(),
                    &before_problems,
                    all_after,
                    &touched,
                );
                (
                    Vec::new(),
                    Vec::new(),
                    problems,
                    resolved_problems,
                    other_problems_count,
                    None,
                )
            } else {
                input.setup = Some(new_setup.clone());
                let sources = input
                    .engine
                    .as_ref()
                    .map(|e| e.sources.clone())
                    .unwrap_or_default();
                let levels = input.levels.clone();
                let on_air = input.scene.clone();
                let all_after = after_problems(input);
                let (problems, resolved_problems, other_problems_count) = partition_apply_problems(
                    old_setup.is_some(),
                    &before_problems,
                    all_after,
                    &touched,
                );

                let contact_sheet = if params.pictures {
                    let scenes = changed_scenes(old_setup.as_ref(), &new_setup, &touched);
                    if scenes.is_empty() {
                        None
                    } else {
                        let control = self.state.read().control();
                        match self.render_contact_sheet(
                            &new_setup,
                            &scenes,
                            on_air.as_deref(),
                            control.as_deref(),
                        ) {
                            Ok(sheet) => {
                                let after_rev = self.state.read().revision;
                                if after_rev > applied.revision {
                                    let who = self
                                        .latest_history_author()
                                        .unwrap_or_else(|| "another caller".into());
                                    applied.notes.push(format!(
                                        "setup moved to revision {after_rev} (by {who}) while \
                                         rendering pictures for revision {}; call overview for \
                                         the current live state",
                                        applied.revision
                                    ));
                                    None
                                } else {
                                    Some(sheet)
                                }
                            }
                            Err(err) => {
                                isocast_diagnostics::diagnostic!(
                                    "warn";
                                    "apply_checked: contact sheet failed: {err:#}"
                                );
                                None
                            }
                        }
                    }
                } else {
                    None
                };

                (
                    sources,
                    levels,
                    problems,
                    resolved_problems,
                    other_problems_count,
                    contact_sheet,
                )
            };

        Ok(ApplyChecked {
            applied: true,
            revision: applied.revision,
            version: applied.version,
            changes: applied.changes,
            notes: applied.notes,
            sources,
            levels,
            problems,
            resolved_problems,
            other_problems_count,
            timed_out,
            contact_sheet,
        })
    }

    fn apply_checked_dry_run(&self, params: ApplyCheckedParams) -> Result<ApplyChecked, RpcError> {
        let state = self.state.read();
        if let Some(expected) = params.revision
            && expected != state.revision
        {
            return Err(RpcError {
                code: RpcError::WRONG_STATE,
                message: format!(
                    "the live setup is at revision {}, not {expected}; plan the change again",
                    state.revision
                ),
            });
        }
        let old = state.setup.clone();
        let revision = state.revision;
        let change = resolve_checked_change(&params, old.as_ref())?;
        let is_local = crate::callers::current().is_local();
        let planned = if is_local {
            let mut check_shader =
                |field: &str, path: &str| self.check_shader_file(field, path, old.as_ref());
            plan(&state, change, &self.plugins, Some(&mut check_shader))?
        } else {
            plan(&state, change, &self.plugins, None)?
        };
        let cue_problems = self.cue_problems(&state, planned.setup.as_ref());
        drop(state);

        if !is_local && let Some(new) = &planned.setup {
            self.check_setup(new, old.as_ref())?;
        }
        if !planned.problems.is_empty() {
            let problems: Vec<String> = planned
                .problems
                .iter()
                .map(|p| format!("{}: {}", p.path, p.message))
                .collect();
            return Err(RpcError {
                code: RpcError::FAILED,
                message: format!(
                    "the change leaves problems, so nothing was applied:\n  {}",
                    problems.join("\n  ")
                ),
            });
        }
        let input = self.collect_overview_input();
        let sources = input
            .engine
            .as_ref()
            .map(|e| e.sources.clone())
            .unwrap_or_default();
        let levels = input.levels.clone();
        let mut problems = build_overview(input).problems;
        problems.extend(cue_problems);
        sort_problems(&mut problems);
        Ok(ApplyChecked {
            applied: false,
            revision,
            version: None,
            changes: planned.changes,
            notes: planned.notes,
            sources,
            levels,
            problems,
            resolved_problems: Vec::new(),
            other_problems_count: 0,
            timed_out: false,
            contact_sheet: None,
        })
    }

    /// Render one labelled contact sheet PNG for `scene_ids`, reusing frames
    /// from the running engine where available and opening off-air sources
    /// briefly the way `snapshot --scene` does without disturbing what is on
    /// air.
    fn latest_history_author(&self) -> Option<String> {
        self.history_list(isocast_protocol::history::HistoryListParams {
            limit: Some(1),
            ..Default::default()
        })
        .ok()
        .and_then(|h| h.versions.into_iter().next())
        .map(|v| v.by)
    }

    fn render_contact_sheet(
        &self,
        setup: &Setup,
        scene_ids: &[String],
        on_air: Option<&str>,
        control: Option<&SessionControl>,
    ) -> anyhow::Result<ContactSheet> {
        // Cap tile count (prioritizing on-air scene first) so large setups
        // cannot allocate unbounded memory; list omitted scene ids by name.
        let cap = isocast_engine::snapshot::MAX_CONTACT_SHEET_SCENES;
        let (selected, omitted): (Vec<&String>, Vec<&str>) = if scene_ids.len() > cap {
            let mut ordered: Vec<&String> = Vec::with_capacity(scene_ids.len());
            if let Some(oa) = on_air
                && let Some(found) = scene_ids.iter().find(|id| id.as_str() == oa)
            {
                ordered.push(found);
            }
            for id in scene_ids {
                if !ordered.contains(&id) {
                    ordered.push(id);
                }
            }
            let omitted = ordered[cap..].iter().map(|s| s.as_str()).collect();
            ordered.truncate(cap);
            (ordered, omitted)
        } else {
            (scene_ids.iter().collect(), Vec::new())
        };

        // Collect the union of video and mask sources across selected scenes
        // so each off-air source is opened at most once.
        let mut all_sources: Vec<String> = Vec::new();
        for id in &selected {
            let Some(scene) = setup.scenes.iter().find(|s| &s.id == *id) else {
                continue;
            };
            let shown = scene.video_sources(&setup.scenes);
            let masks = setup.mask_needs(&shown);
            for src in shown.into_iter().chain(masks) {
                if !all_sources.iter().any(|existing| existing == src) {
                    all_sources.push(src.to_string());
                }
            }
        }

        let (gathered, mut notes) =
            self.gather_scene_frames_with_notes(setup, &all_sources, control);
        if !omitted.is_empty() {
            notes.push(format!(
                "contact sheet shows {} of {} changed scenes; omitted scenes: {}",
                selected.len(),
                scene_ids.len(),
                omitted.join(", ")
            ));
        }

        let tile_width = isocast_engine::snapshot::contact_sheet_tile_max_width(
            setup.canvas.width,
            setup.canvas.height,
            selected.len(),
        );

        let mut tiles: Vec<(String, bool, Vec<u8>)> = Vec::with_capacity(selected.len());
        let mut rendered_ids: Vec<String> = Vec::with_capacity(selected.len());
        with_graphics(|graphics| {
            for id in &selected {
                let id = *id;
                let Some(scene) = setup.scenes.iter().find(|s| &s.id == id) else {
                    continue;
                };
                let (png, _, _) = graphics.scene_png(
                    setup,
                    scene,
                    &gathered,
                    Some(tile_width),
                    &self.data.store,
                )?;
                let is_on_air = on_air == Some(scene.id.as_str());
                let base_label = match scene
                    .name
                    .as_deref()
                    .filter(|n| !n.is_empty() && *n != scene.id)
                {
                    Some(name) => format!("{name} ({})", scene.id),
                    None => scene.id.clone(),
                };
                let label = if is_on_air {
                    format!("{base_label}  [ON AIR]")
                } else {
                    base_label
                };
                tiles.push((label, is_on_air, png));
                rendered_ids.push(scene.id.clone());
            }
            Ok(())
        })?;

        let (png, width, height) = isocast_engine::snapshot::compose_contact_sheet(&tiles)?;
        Ok(ContactSheet {
            scenes: rendered_ids,
            width,
            height,
            png_base64: base64::engine::general_purpose::STANDARD.encode(png),
            notes,
        })
    }

    /// Gather available frames for `sources` without failing the whole scene
    /// when one source cannot deliver a picture (permission not asked/denied,
    /// source failed, camera held by engine, or timed out). Returns the
    /// frames obtained plus human-readable notes naming each omitted source
    /// and why. Shared by both `snapshot` (scene mode) and `apply_checked`'s
    /// contact sheet so both report identical omission notes.
    pub(crate) fn gather_scene_frames_with_notes(
        &self,
        setup: &Setup,
        sources: &[String],
        control: Option<&SessionControl>,
    ) -> (Vec<(String, crate::platform::Frame)>, Vec<String>) {
        let captured = control.map(SessionControl::captured).unwrap_or_default();
        let live_sources: Vec<SourceStatus> = self
            .state
            .read()
            .engine
            .as_ref()
            .map(|e| e.info().sources)
            .unwrap_or_default();
        let perms = native().permissions().ok().map(|p| p.permissions);

        let mut gathered = Vec::new();
        let mut missing = Vec::new();
        let mut notes = Vec::new();
        let mut seen = HashSet::new();

        for id in sources {
            if !seen.insert(id.as_str()) {
                continue;
            }
            let Some(source) = setup.source(id) else {
                continue;
            };
            if !source.kind.has_video() {
                continue;
            }
            if let Some(frame) = control.and_then(|c| c.newest_frame::<crate::platform::Frame>(id))
                && let Some(retained) =
                    crate::NativePlatform::retain_frame(&frame, isocast_engine::FrameUse::Auxiliary)
            {
                gathered.push((id.clone(), retained));
                continue;
            }

            // Check live engine state first so we don't wait 8 s on a source
            // that is already known to be failed, waiting for permission, or
            // running with no frames delivered.
            if let Some(live) = live_sources.iter().find(|s| s.source == *id) {
                match live.state {
                    SourceRun::WaitingForPermission => {
                        let reason = live
                            .error
                            .as_deref()
                            .unwrap_or("permission not granted yet");
                        notes.push(format!("{id}: omitted from picture ({reason})"));
                        continue;
                    }
                    SourceRun::Failed => {
                        let reason = live.error.as_deref().unwrap_or("source failed");
                        notes.push(format!("{id}: omitted from picture (failed: {reason})"));
                        continue;
                    }
                    SourceRun::Opening | SourceRun::Running | SourceRun::Paused
                        if captured.contains(id) =>
                    {
                        let perm_note = permission_omission_reason(&source.kind, perms.as_ref());
                        let reason = perm_note.unwrap_or_else(|| {
                            if live.state == SourceRun::Opening {
                                "source still opening, no frames arrived yet".into()
                            } else {
                                "no frames delivered by source".into()
                            }
                        });
                        notes.push(format!("{id}: omitted from picture ({reason})"));
                        continue;
                    }
                    _ => {}
                }
            }

            // If OS permission is explicitly not asked/denied for this device
            // source, omit immediately rather than hanging for 8 s.
            if let Some(reason) = permission_omission_reason(&source.kind, perms.as_ref()) {
                notes.push(format!("{id}: omitted from picture ({reason})"));
                continue;
            }

            // Never fight an exclusive camera while the live engine runs.
            if control.is_some()
                && !captured.contains(id)
                && matches!(source.kind, SourceKind::Camera(_))
            {
                notes.push(format!(
                    "{id}: omitted from picture (camera is not open in the running engine)"
                ));
                continue;
            }

            missing.push(id.clone());
        }

        if !missing.is_empty() {
            let (taken, skipped) = isocast_engine::snapshot::take_frames_best_effort_with_notes(
                native(),
                setup,
                &missing,
                &self.data.store,
            );
            gathered.extend(taken);
            for (id, reason) in skipped {
                notes.push(format!("{id}: omitted from picture ({reason})"));
            }
        }

        (gathered, notes)
    }

    /// Notes about any on-air video sources that are failed or waiting for
    /// permission when returning a live program snapshot.
    pub(crate) fn on_air_omission_notes(
        &self,
        setup: &Setup,
        scene_id: Option<&str>,
    ) -> Vec<String> {
        let Some(scene_id) = scene_id else {
            return Vec::new();
        };
        let Some(scene) = setup.scenes.iter().find(|s| s.id == scene_id) else {
            return Vec::new();
        };
        let shown = scene.video_sources(&setup.scenes);
        let live_sources: Vec<SourceStatus> = self
            .state
            .read()
            .engine
            .as_ref()
            .map(|e| e.info().sources)
            .unwrap_or_default();
        let mut notes = Vec::new();
        for id in shown {
            if let Some(live) = live_sources.iter().find(|s| s.source == id) {
                match live.state {
                    SourceRun::Failed => {
                        let reason = live.error.as_deref().unwrap_or("source failed");
                        notes.push(format!("{id}: omitted from picture (failed: {reason})"));
                    }
                    SourceRun::WaitingForPermission => {
                        let reason = live
                            .error
                            .as_deref()
                            .unwrap_or("permission not granted yet");
                        notes.push(format!("{id}: omitted from picture ({reason})"));
                    }
                    _ => {}
                }
            }
        }
        notes
    }
}

fn permission_omission_reason(kind: &SourceKind, perms: Option<&Permissions>) -> Option<String> {
    let perms = perms?;
    let pkind = match kind {
        SourceKind::Camera(_) => PermissionKind::Camera,
        SourceKind::Display(_) | SourceKind::Window(_) | SourceKind::Application(_) => {
            PermissionKind::ScreenRecording
        }
        _ => return None,
    };
    let state = perms.get(pkind);
    match state {
        Permission::Granted | Permission::Unknown => None,
        Permission::NotDetermined => Some(format!("{} permission not asked yet", pkind.label())),
        other => Some(format!("{} permission {}", pkind.label(), other.label())),
    }
}

fn partition_apply_problems(
    had_setup_before: bool,
    before: &[Problem],
    after: Vec<Problem>,
    touched: &[String],
) -> (Vec<Problem>, Vec<Problem>, usize) {
    if !had_setup_before {
        return (after, Vec::new(), 0);
    }
    fn key(p: &Problem) -> (&str, &str) {
        (p.location.as_str(), p.what.as_str())
    }
    let before_keys: HashSet<(&str, &str)> = before.iter().map(key).collect();
    let after_keys: HashSet<(&str, &str)> = after.iter().map(key).collect();

    let resolved: Vec<Problem> = before
        .iter()
        .filter(|p| !after_keys.contains(&key(p)))
        .cloned()
        .collect();

    let touches = |loc: &str| {
        touched.iter().any(|id| {
            let exact = format!("sources.{id}");
            loc == exact || loc.starts_with(&format!("{exact}."))
        })
    };

    let mut shown = Vec::new();
    let mut other_count = 0usize;
    for p in after {
        let is_new = !before_keys.contains(&(p.location.as_str(), p.what.as_str()));
        if is_new || touches(&p.location) {
            shown.push(p);
        } else {
            other_count += 1;
        }
    }
    (shown, resolved, other_count)
}

/// Readiness notes for `stream_start` so `overview`, `doctor`, and
/// `stream_start` agree on whether the setup is ready to go live.
pub(crate) fn stream_readiness_notes(
    setup: &Setup,
    silent: &HashSet<String>,
    destinations: &[StreamStatus],
) -> Vec<String> {
    let mut notes = Vec::new();
    let mut native_state = None;

    // Template placeholders viewers would see as grey. Listing devices can
    // take a while, so it happens only when there is one.
    for source in &setup.sources {
        if let SourceKind::Color(color) = &source.kind
            && let Some(role) = color.placeholder_for
        {
            let (devices, permissions) = native_state.get_or_insert_with(|| {
                (
                    native().overview_devices().ok(),
                    native().permissions().ok().map(|p| p.permissions),
                )
            });
            let fix = placeholder_fix(
                &source.id,
                role,
                devices.as_ref(),
                permissions.as_ref(),
                caller_is_mcp(),
            );
            notes.push(format!(
                "sources.{} is a placeholder: viewers will see grey ({fix})",
                source.id
            ));
        }
    }

    for id in &setup.recording.program.audio {
        if silent.contains(id) && setup.source(id).is_some_and(|s| !s.audio.muted) {
            notes.push(format!(
                "audio source {id:?} is running but delivering digital silence"
            ));
        }
    }

    for dest in destinations {
        if let Some(warning) = &dest.vod_warning {
            notes.push(format!("stream {:?}: {warning}", dest.id));
        }
    }
    notes
}

/// Resolve raw `setup` / `patch` JSON in [`ApplyCheckedParams`] into a
/// validated [`Change`]:
/// - On an empty engine (`current` is `None`), a `patch` merges onto
///   [`starter_setup_for_patch`] using the engine's existing init/starter
///   defaults (`version`, `name`, `canvas`, `recording`).
/// - Reports every missing or invalid field at once (with path and accepted
///   shape/options) before handing off to `plan`/`apply`.
fn resolve_checked_change(
    params: &ApplyCheckedParams,
    current: Option<&Setup>,
) -> Result<Change, RpcError> {
    let invalid = |message: String| RpcError {
        code: RpcError::INVALID_PARAMS,
        message,
    };
    let refuse = |issues: &[isocast_protocol::Issue]| RpcError {
        code: RpcError::FAILED,
        message: format!(
            "the change leaves {} problem{}, so nothing was applied:\n  {}",
            issues.len(),
            if issues.len() == 1 { "" } else { "s" },
            issues
                .iter()
                .map(|p| {
                    if p.path.is_empty() {
                        p.message.clone()
                    } else {
                        format!("{}: {}", p.path, p.message)
                    }
                })
                .collect::<Vec<_>>()
                .join("\n  ")
        ),
    };

    match (&params.setup, &params.patch) {
        (Some(setup_val), None) => {
            let problems = collect_setup_value_problems_against(setup_val, current);
            if !problems.is_empty() {
                return Err(refuse(&problems));
            }
            let setup = Setup::from_value(setup_val.clone()).map_err(|err| RpcError {
                code: RpcError::FAILED,
                message: format!("the change leaves problems, so nothing was applied:\n  {err}"),
            })?;
            Ok(Change::Setup(Box::new(setup)))
        }
        (None, Some(patch_val)) => {
            if !patch_val.is_object() {
                return Err(invalid("patch: expected a JSON object".into()));
            }
            match current {
                Some(cur) => {
                    let cur_json = crate::to_json(cur)?;
                    let missing = missing_removals(&cur_json, patch_val);
                    let proposed = merge_patch(&cur_json, patch_val);
                    let mut problems = collect_setup_value_problems_against(&proposed, Some(cur));
                    problems.extend(missing);
                    if !problems.is_empty() {
                        return Err(refuse(&problems));
                    }
                    Ok(Change::Patch(patch_val.clone()))
                }
                None => {
                    let fps = init::starting_fps(&native().machine());
                    let starter = starter_setup_for_patch(patch_val, fps);
                    let starter_json = crate::to_json(&starter)?;
                    let proposed = merge_patch(&starter_json, patch_val);
                    let problems = collect_setup_value_problems_against(&proposed, None);
                    if !problems.is_empty() {
                        return Err(refuse(&problems));
                    }
                    let mut setup = Setup::from_value(proposed).map_err(|err| RpcError {
                        code: RpcError::FAILED,
                        message: format!(
                            "the change leaves problems, so nothing was applied:\n  {err}"
                        ),
                    })?;
                    isocast_engine::layout::default_new_text_fits(&mut setup);
                    Ok(Change::Setup(Box::new(setup)))
                }
            }
        }
        _ => Err(invalid(
            "give either `setup` (a whole setup) or `patch` (a JSON merge patch), not both or \
             neither"
                .into(),
        )),
    }
}

/// Pure assembly of [`Overview`] and its [`Problem`] list from collected state.
pub(crate) fn build_overview(input: OverviewInput) -> Overview {
    let setup = input.setup.as_ref();
    let status_map: BTreeMap<&str, &SourceStatus> = input
        .engine
        .as_ref()
        .map(|e| e.sources.iter().map(|s| (s.source.as_str(), s)).collect())
        .unwrap_or_default();
    let level_map: BTreeMap<&str, &AudioLevel> = input
        .levels
        .iter()
        .map(|l| (l.source.as_str(), l))
        .collect();
    let program_level = level_map.get(PROGRAM).copied().cloned();

    let scenes: Vec<OverviewScene> = setup
        .map(|s| {
            s.scenes
                .iter()
                .map(|scene| OverviewScene {
                    id: scene.id.clone(),
                    name: scene.name.clone().filter(|n| n != &scene.id),
                    items: compact_scene_items(&scene.items),
                })
                .collect()
        })
        .unwrap_or_default();

    let legacy_warnings = setup.map(Setup::legacy_limit_warnings).unwrap_or_default();
    let mut legacy_source_warnings: BTreeMap<String, String> = BTreeMap::new();
    for issue in &legacy_warnings {
        if let Some(rest) = issue.path.strip_prefix("sources.")
            && let Some(id) = rest.split('.').next()
        {
            legacy_source_warnings
                .entry(id.to_string())
                .or_insert_with(|| issue.message.clone());
        }
    }
    let sources: Vec<OverviewSource> = setup
        .map(|s| {
            s.sources
                .iter()
                .map(|source| {
                    let live = status_map.get(source.id.as_str()).copied();
                    let level = level_map.get(source.id.as_str()).copied();
                    OverviewSource {
                        id: source.id.clone(),
                        name: source.name.clone().filter(|n| n != &source.id),
                        kind: source.kind.label().to_string(),
                        target: source_target_summary(&source.kind),
                        placeholder_for: match &source.kind {
                            SourceKind::Color(c) => c.placeholder_for,
                            _ => None,
                        },
                        state: live.map(|l| l.state),
                        error: live.and_then(|l| l.error.clone()),
                        warning: live
                            .and_then(|l| l.warning.clone())
                            .or_else(|| legacy_source_warnings.get(source.id.as_str()).cloned()),
                        detail: live.and_then(|l| l.detail.clone()),
                        needs_pick: live.is_some_and(|l| l.needs_pick),
                        width: live.and_then(|l| l.width),
                        height: live.and_then(|l| l.height),
                        fps: live.and_then(|l| l.fps),
                        received_fps: live
                            .and_then(|l| l.received_fps)
                            .map(|f| (f * 10.0).round() / 10.0),
                        channels: live.and_then(|l| l.channels),
                        muted: source.kind.has_audio() && source.audio.muted,
                        gain_db: (source.kind.has_audio() && source.audio.gain_db != 0.0)
                            .then_some(source.audio.gain_db),
                        peak_db: level.map(|l| (l.peak_db * 10.0).round() / 10.0),
                        rms_db: level.map(|l| (l.rms_db * 10.0).round() / 10.0),
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    let (compact_devices, perms) = match &input.devices {
        Ok(devs) => (
            OverviewDevices {
                displays: devs
                    .displays
                    .iter()
                    .map(|d| OverviewDisplay {
                        id: d.id.clone(),
                        name: d.name.clone(),
                        width: d.width,
                        height: d.height,
                        main: d.main,
                    })
                    .collect(),
                cameras: devs
                    .cameras
                    .iter()
                    .map(|c| OverviewCamera {
                        id: c.id.clone(),
                        name: c.name.clone(),
                        kind: c.kind,
                        suspended: c.suspended,
                    })
                    .collect(),
                microphones: devs
                    .microphones
                    .iter()
                    .map(|m| OverviewMicrophone {
                        id: m.id.clone(),
                        name: m.name.clone(),
                        channels: m.channels,
                        default: m.default,
                    })
                    .collect(),
                audio_outputs: devs
                    .audio_outputs
                    .iter()
                    .map(|o| OverviewAudioOutput {
                        id: o.id.clone(),
                        name: o.name.clone(),
                        default: o.default,
                    })
                    .collect(),
                audio_apps: devs
                    .audio_apps
                    .iter()
                    .take(MAX_OVERVIEW_AUDIO_APPS)
                    .map(|a| {
                        if a.playing {
                            format!("{} (playing)", a.name)
                        } else {
                            a.name.clone()
                        }
                    })
                    .collect(),
                window_count: devs.windows.len(),
                error: None,
            },
            devs.permissions.clone(),
        ),
        Err(err) => (
            OverviewDevices {
                error: Some(err.clone()),
                ..OverviewDevices::default()
            },
            input
                .permissions
                .as_ref()
                .map(|p| p.permissions.clone())
                .unwrap_or_default(),
        ),
    };

    let estimated_hours_free = match (input.free_bytes, input.program_bytes_per_second) {
        (Some(free), Some(rate)) if rate > 0.0 => {
            let reserve = setup.map_or(0.0, |s| s.recording.keep_free_gb * 1e9);
            let hours = (free as f64 - reserve).max(0.0) / rate / 3600.0;
            Some((hours * 10.0).round() / 10.0)
        }
        _ => None,
    };

    let outputs = OverviewOutputs {
        recording: OverviewRecording {
            folder: setup.map(|s| s.recording.folder.clone()),
            program_enabled: setup.is_some_and(|s| s.recording.program.enabled),
            iso_sources: setup
                .filter(|s| s.recording.iso.enabled)
                .map(|s| s.recording.iso.sources.clone())
                .unwrap_or_default(),
            free_bytes: input.free_bytes,
            estimated_hours_free,
            elapsed_seconds: input.elapsed_seconds.map(|s| (s * 10.0).round() / 10.0),
            active: input.state != EngineState::Idle,
        },
        streams: input
            .streams
            .iter()
            .map(|s| OverviewStream {
                id: s.id.clone(),
                canvas: s.canvas,
                service: s.service,
                enabled: s.enabled,
                state: s.state,
                key_set: s.key_set,
                error: s.last_error.clone().or_else(|| s.key_problem.clone()),
            })
            .collect(),
        virtual_camera: input.virtual_camera.clone(),
        replay: input.replay.clone(),
    };

    let canvases: Vec<OverviewCanvas> = input
        .canvases
        .iter()
        .map(|c| OverviewCanvas {
            id: c.id,
            name: (c.name != c.id.as_str()).then(|| c.name.clone()),
            width: c.canvas.width,
            height: c.canvas.height,
            fps: c.canvas.fps,
            follow_main: c.follow_main,
            scene: c.scene.clone(),
            preview: c.preview.clone(),
            recorded: c.recorded,
        })
        .collect();

    let problems = analyze_problems(&input, &status_map, &level_map, &perms);

    Overview {
        revision: input.revision,
        state: input.state,
        finalizing: input.finalizing,
        paused: input.paused,
        engine_running: input.engine_running,
        scene: input.scene,
        preview: input.preview,
        collection: input.collection,
        profile: input.profile,
        canvas: setup.map(|s| s.canvas.clone()),
        canvases,
        scenes,
        sources,
        program_level,
        devices: compact_devices,
        permissions: perms,
        outputs,
        cues: None,
        cover: None,
        problems,
    }
}

fn compact_scene_items(items: &[SceneItem]) -> Vec<OverviewSceneItem> {
    let mut out = Vec::new();
    fn push_items(items: &[SceneItem], out: &mut Vec<OverviewSceneItem>) {
        for (idx, item) in items.iter().enumerate() {
            let id = item
                .key()
                .map(str::to_string)
                .unwrap_or_else(|| format!("item-{idx}"));
            let content = item.content.as_ref().map(|c| match c.kind {
                ContentKind::Text(_) => "text".to_string(),
                ContentKind::Image(_) => "image".to_string(),
            });
            out.push(OverviewSceneItem {
                id,
                source: item.source.clone(),
                scene: item.scene.clone(),
                content,
                visible: item.visible,
            });
            if !item.children.is_empty() {
                push_items(&item.children, out);
            }
        }
    }
    push_items(items, &mut out);
    out
}

fn source_target_summary(kind: &SourceKind) -> Option<String> {
    match kind {
        SourceKind::Display(d) => Some(d.display.clone()),
        SourceKind::Window(w) => Some(match &w.title {
            Some(t) => format!("{}: {t}", w.app),
            None => w.app.clone(),
        }),
        SourceKind::Application(a) => Some(a.app.clone()),
        SourceKind::ApplicationAudio(a) => Some(a.app.clone()),
        SourceKind::Camera(c) => Some(c.device.clone()),
        SourceKind::Microphone(m) => Some(m.device.clone()),
        SourceKind::Image(i) => Some(i.path.clone()),
        SourceKind::Media(m) => m.files.first().cloned(),
        SourceKind::Browser(b) => b.url.clone().or_else(|| b.file.clone()),
        SourceKind::Color(c) => Some(c.color.0.clone()),
        SourceKind::Text(t) => t
            .data
            .as_ref()
            .map(|k| format!("data:{k}"))
            .or_else(|| t.file.clone())
            .or_else(|| {
                t.text
                    .as_ref()
                    .map(|s| s.chars().take(40).collect::<String>())
            })
            .or_else(|| {
                t.countdown_seconds
                    .map(|s| format!("countdown {}:{:02}", s / 60, s % 60))
            }),
        SourceKind::TestPattern(p) => Some(format!("{}x{}@{}", p.width, p.height, p.fps)),
        SourceKind::Tone(t) => Some(format!("{}Hz", t.frequency)),
        SourceKind::Chat(c) => Some(c.channel.clone()),
        SourceKind::SystemAudio(_) | SourceKind::Slideshow(_) => None,
    }
}

/// Detect every actionable problem across sources, devices, permissions,
/// audio routing/mute/digital silence, stream keys, disk headroom, and engine
/// health.
fn analyze_problems(
    input: &OverviewInput,
    status_map: &BTreeMap<&str, &SourceStatus>,
    level_map: &BTreeMap<&str, &AudioLevel>,
    perms: &Permissions,
) -> Vec<Problem> {
    let mut problems = Vec::new();
    let devices_ok = input.devices.as_ref().ok();

    // Setup file / engine health errors.
    if let Some(file) = &input.setup_file {
        if let Some(load_err) = &file.load_error {
            problems.push(Problem {
                severity: ProblemSeverity::Error,
                location: "setup_file".into(),
                what: format!("setup file could not be loaded: {}", load_err.message),
                fix: "fix the setup file and restart isocastd, or apply a new setup".into(),
            });
        }
        if let Some(save_err) = &file.save_error {
            problems.push(Problem {
                severity: ProblemSeverity::Warning,
                location: "setup_file".into(),
                what: format!("last setup change could not be saved: {save_err}"),
                fix: "check write permissions and disk space for the setup folder".into(),
            });
        }
    }
    if let Some(err) = &input.last_error {
        problems.push(Problem {
            severity: ProblemSeverity::Warning,
            location: "recording".into(),
            what: format!("last recording failed: {err}"),
            fix: "resolve the cause before starting the next recording".into(),
        });
    }
    if let Some(warn) = &input.load_warning {
        problems.push(Problem {
            severity: ProblemSeverity::Warning,
            location: "encoder".into(),
            what: warn.message.clone(),
            fix: "lower encoding load (fewer ISOs, lighter preset, or close competing apps)".into(),
        });
    }
    if let Some(engine) = &input.engine {
        for err in &engine.worker_errors {
            problems.push(Problem {
                severity: ProblemSeverity::Error,
                location: "engine".into(),
                what: err.clone(),
                fix: "inspect logs (`logs`) or restart isocastd once idle".into(),
            });
        }
    }
    if let Err(err) = &input.devices {
        problems.push(Problem {
            severity: ProblemSeverity::Warning,
            location: "devices".into(),
            what: format!("could not list devices: {err}"),
            fix: "check OS permissions and device subsystems".into(),
        });
    }

    let is_mcp = input.is_mcp;
    let Some(setup) = input.setup.as_ref() else {
        // Without a setup, still flag denied permissions and low disk.
        check_permissions_problems(
            None,
            perms,
            input.permissions.as_ref(),
            is_mcp,
            &mut problems,
        );
        check_disk_problems(input, None, is_mcp, &mut problems);
        sort_problems(&mut problems);
        return problems;
    };

    // 1. Sources: placeholders, failed, waiting_for_permission, opening, warnings,
    //    disconnected devices (listing connected ones), audio routing, muted,
    //    digital silence.
    let mut reported_device_missing: HashSet<&str> = HashSet::new();
    for source in &setup.sources {
        let loc = format!("sources.{}", source.id);
        let live = status_map.get(source.id.as_str()).copied();

        // Template/init placeholder colour standing in for a real screen or camera.
        if let SourceKind::Color(color) = &source.kind
            && let Some(role) = color.placeholder_for
        {
            problems.push(Problem {
                severity: ProblemSeverity::Warning,
                location: loc.clone(),
                what: format!(
                    "sources.{} is a placeholder: viewers will see grey (replace with a real {})",
                    source.id,
                    role.label()
                ),
                fix: placeholder_fix(&source.id, role, devices_ok, Some(perms), is_mcp),
            });
        }

        // Check device connection against `devices` list.
        if let Some(devs) = devices_ok
            && let Some(dev_problem) = check_source_device(source, devs, live, is_mcp)
        {
            reported_device_missing.insert(source.id.as_str());
            problems.push(dev_problem);
        }

        // Check live source run state (failed, waiting_for_permission, opening, warning).
        if let Some(live) = live {
            match live.state {
                SourceRun::Failed => {
                    if !reported_device_missing.contains(source.id.as_str()) {
                        let what = live
                            .error
                            .clone()
                            .unwrap_or_else(|| format!("source {:?} failed to open", source.id));
                        let fix =
                            source_failure_fix(source, devices_ok, live.error.as_deref(), is_mcp);
                        problems.push(Problem {
                            severity: ProblemSeverity::Error,
                            location: loc.clone(),
                            what,
                            fix,
                        });
                    }
                }
                SourceRun::WaitingForPermission => {
                    let what = live.error.clone().unwrap_or_else(|| {
                        format!("source {:?} is waiting for permission", source.id)
                    });
                    let fix = if live.needs_pick {
                        if is_mcp {
                            format!(
                                "call {{\"method\":\"screen_pick\",\"params\":{{\"source\":{:?}}}}} (a person must choose a screen or window in the system dialog)",
                                source.id
                            )
                        } else {
                            format!(
                                "call screen_pick for source {:?} (a person must choose a screen or window)",
                                source.id
                            )
                        }
                    } else if is_mcp {
                        "call {\"method\":\"request_permissions\",\"params\":{}} (a person must approve the OS permission in System Settings and restart Isocast)".into()
                    } else {
                        "grant the required OS permission (request_permissions or System Settings; a person must approve it) and restart isocastd".into()
                    };
                    problems.push(Problem {
                        severity: ProblemSeverity::Error,
                        location: loc.clone(),
                        what,
                        fix,
                    });
                }
                SourceRun::Opening => {
                    let detail = live
                        .detail
                        .as_deref()
                        .map(|d| format!(" ({d})"))
                        .unwrap_or_default();
                    let fix = if is_mcp {
                        format!(
                            "wait with run `await isocast.wait({{source:{:?},state:\"settled\"}})` or check that the device is responding",
                            source.id
                        )
                    } else {
                        "wait for source_changed or check that the device/source is responding"
                            .into()
                    };
                    problems.push(Problem {
                        severity: ProblemSeverity::Warning,
                        location: loc.clone(),
                        what: format!("source {:?} is still opening{detail}", source.id),
                        fix,
                    });
                }
                SourceRun::Running | SourceRun::Paused => {
                    if let Some(warning) = &live.warning {
                        problems.push(Problem {
                            severity: ProblemSeverity::Warning,
                            location: loc.clone(),
                            what: format!("source {:?}: {warning}", source.id),
                            fix: "review this source's settings or audio monitoring mode".into(),
                        });
                    }
                }
            }
        }

        // Missing local files for image / media sources (fast stat check).
        if !reported_device_missing.contains(source.id.as_str())
            && !live.is_some_and(|l| l.state == SourceRun::Failed)
        {
            check_source_files(source, is_mcp, &mut problems);
        }

        // Audio-specific checks: muted, not in any scene / program mix, digital silence.
        if source.kind.has_audio() {
            if source.audio.muted {
                let patch = format!(
                    "{{\"sources\":[{{\"id\":{:?},\"audio\":{{\"muted\":false}}}}]}}",
                    source.id
                );
                problems.push(Problem {
                    severity: ProblemSeverity::Warning,
                    location: format!("sources.{}.audio.muted", source.id),
                    what: format!("audio source {:?} is muted in the program mix", source.id),
                    fix: if is_mcp {
                        format!("apply {{\"patch\":{patch}}} to unmute")
                    } else {
                        format!("unmute it with patch {patch}")
                    },
                });
            }

            let in_program_audio = setup.recording.program.audio.contains(&source.id);
            let heard_in_scene = source_heard_in_any_scene(setup, &source.id);
            let hidden_only_in_scene =
                !heard_in_scene && source_present_in_any_scene(setup, &source.id);
            let in_iso_audio = setup.recording.iso.enabled
                && setup
                    .recording
                    .iso
                    .listed_audio()
                    .any(|id| *id == source.id);

            if source.audio.follow_scene && hidden_only_in_scene {
                let first_scene = setup.scenes.first().map_or("live", |s| s.id.as_str());
                let patch = format!(
                    "{{\"scenes\":[{{\"id\":{first_scene:?},\"items\":[{{\"source\":{:?},\"visible\":true}}]}}]}}",
                    source.id
                );
                problems.push(Problem {
                    severity: ProblemSeverity::Warning,
                    location: loc.clone(),
                    what: format!(
                        "audio source {:?} has follow_scene enabled but every scene item for it is hidden, so it will never be heard",
                        source.id
                    ),
                    fix: if is_mcp {
                        format!("apply {{\"patch\":{patch}}} to make it visible in a scene")
                    } else {
                        format!("set visible: true on its scene item (patch {patch})")
                    },
                });
            } else if source.audio.follow_scene && !heard_in_scene {
                let target_scene = setup
                    .scenes
                    .iter()
                    .find(|s| s.id == "live")
                    .or_else(|| setup.scenes.first())
                    .map_or("live", |s| s.id.as_str());
                let add_patch = format!(
                    "{{\"scenes\":[{{\"id\":{target_scene:?},\"items\":[{{\"source\":{:?}}}]}}]}}",
                    source.id
                );
                let global_patch = format!(
                    "{{\"sources\":[{{\"id\":{:?},\"audio\":{{\"follow_scene\":false}}}}]}}",
                    source.id
                );
                problems.push(Problem {
                    severity: ProblemSeverity::Warning,
                    location: loc.clone(),
                    what: format!(
                        "audio source {:?} has follow_scene enabled but is in no scene, so it will never be heard",
                        source.id
                    ),
                    fix: if is_mcp {
                        format!(
                            "apply {{\"patch\":{add_patch}}} to add it to a scene, or apply {{\"patch\":{global_patch}}} (warning: setting follow_scene=false means it will be heard in every scene, including Starting soon and Be right back)"
                        )
                    } else {
                        format!(
                            "add {{\"source\":{:?}}} to at least one scene, or set sources[id={}].audio.follow_scene to false (warning: it will then be heard in every scene, including Starting soon and Be right back)",
                            source.id, source.id
                        )
                    },
                });
            } else if !in_program_audio && !heard_in_scene && !in_iso_audio {
                let mut next_audio = setup.recording.program.audio.clone();
                next_audio.push(source.id.clone());
                let list_json = serde_json::to_string(&next_audio).unwrap_or_default();
                problems.push(Problem {
                    severity: ProblemSeverity::Warning,
                    location: loc.clone(),
                    what: format!(
                        "audio source {:?} is not in any scene or recording.program.audio",
                        source.id
                    ),
                    fix: if is_mcp {
                        format!(
                            "apply {{\"patch\":{{\"recording\":{{\"program\":{{\"audio\":{list_json}}}}}}}}} (and add to a scene if audio.follow_scene is true)"
                        )
                    } else {
                        format!(
                            "add {:?} to recording.program.audio (or to a scene if audio.follow_scene is true)",
                            source.id
                        )
                    },
                });
            } else if !in_program_audio && heard_in_scene {
                let mut next_audio = setup.recording.program.audio.clone();
                next_audio.push(source.id.clone());
                let list_json = serde_json::to_string(&next_audio).unwrap_or_default();
                problems.push(Problem {
                    severity: ProblemSeverity::Warning,
                    location: loc.clone(),
                    what: format!(
                        "audio source {:?} is in a scene but not listed in recording.program.audio, so it is excluded from the program mix",
                        source.id
                    ),
                    fix: if is_mcp {
                        format!(
                            "apply {{\"patch\":{{\"recording\":{{\"program\":{{\"audio\":{list_json}}}}}}}}}"
                        )
                    } else {
                        format!("add {:?} to recording.program.audio", source.id)
                    },
                });
            }

            // Capture running but delivering sustained digital silence.
            let is_silent = match &input.sustained_silence {
                Some(set) => set.contains(&source.id),
                None => level_map
                    .get(source.id.as_str())
                    .is_some_and(|level| level.peak_db <= DIGITAL_SILENCE_DB),
            };
            if let Some(live) = live
                && live.state == SourceRun::Running
                && is_silent
            {
                let peak_db = level_map
                    .get(source.id.as_str())
                    .map_or(-120.0, |level| level.peak_db);
                let fix = match &source.kind {
                    SourceKind::Microphone(_) => {
                        if is_mcp {
                            format!(
                                "a person must check hardware mute/gain on the microphone (or switch device with apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"device\":\"<id>\"}}]}}}} from overview.devices.microphones)",
                                source.id
                            )
                        } else {
                            format!(
                                "a person must check hardware mute/gain on the microphone, verify sources[id={}].channels, or select another microphone from devices.microphones",
                                source.id
                            )
                        }
                    }
                    SourceKind::SystemAudio(_) | SourceKind::ApplicationAudio(_) => {
                        "a person must play audio and ensure system audio permission is granted"
                            .into()
                    }
                    _ => format!(
                        "verify source {:?} is producing audio signal (not muted/silent at source)",
                        source.id
                    ),
                };
                problems.push(Problem {
                    severity: ProblemSeverity::Warning,
                    location: loc,
                    what: format!(
                        "audio source {:?} capture is running but level is digital silence ({:.1} dBFS peak)",
                        source.id, peak_db
                    ),
                    fix,
                });
            }
        }
    }

    // Monitoring output device check.
    if let Some(devs) = devices_ok
        && setup.monitors()
        && !setup
            .audio
            .monitoring_device
            .eq_ignore_ascii_case("default")
        && match_named(&devs.audio_outputs, &setup.audio.monitoring_device, |o| {
            (&o.id, &o.name)
        })
        .is_none()
    {
        let connected = format_device_list(&devs.audio_outputs, |o| (&o.id, &o.name));
        problems.push(Problem {
            severity: ProblemSeverity::Warning,
            location: "audio.monitoring_device".into(),
            what: format!(
                "monitoring output {:?} is not connected",
                setup.audio.monitoring_device
            ),
            fix: if is_mcp {
                if connected.is_empty() {
                    "apply {\"patch\":{\"audio\":{\"monitoring_device\":\"default\"}}} (or a person must connect an audio output)".into()
                } else {
                    format!(
                        "apply {{\"patch\":{{\"audio\":{{\"monitoring_device\":\"default\"}}}}}} or pick a connected output: {connected}"
                    )
                }
            } else if connected.is_empty() {
                "a person must connect an audio output, or set audio.monitoring_device to \"default\"".into()
            } else {
                format!(
                    "set audio.monitoring_device to \"default\" or a connected output: {connected}"
                )
            },
        });
    }

    // 2. Permissions needed by the setup.
    check_permissions_problems(
        Some(setup),
        perms,
        input.permissions.as_ref(),
        is_mcp,
        &mut problems,
    );

    // 3. Stream destinations: missing stream keys or active stream errors.
    for stream in &input.streams {
        let loc = if stream.canvas.is_main() {
            format!("stream.{}", stream.id)
        } else {
            format!("canvases.{}.stream.{}", stream.canvas, stream.id)
        };
        if stream.enabled && !stream.key_set {
            let fix = if is_mcp {
                format!(
                    "call {{\"method\":\"stream_key_set\",\"params\":{{\"destination\":{:?},\"key\":\"<key>\"}}}} (a person must provide the stream key from {}'s dashboard)",
                    stream.id,
                    stream.service.id()
                )
            } else {
                format!(
                    "store a stream key with stream_key_set (or `isocast stream key set`) for destination {:?} (a person must provide the key)",
                    stream.id
                )
            };
            problems.push(Problem {
                severity: ProblemSeverity::Warning,
                location: loc.clone(),
                what: format!(
                    "stream destination {:?} ({}) has no stream key set",
                    stream.id,
                    stream.service.id()
                ),
                fix,
            });
        }
        if let Some(warning) = &stream.vod_warning {
            problems.push(Problem {
                severity: ProblemSeverity::Warning,
                location: loc.clone(),
                what: format!("stream destination {:?}: {warning}", stream.id),
                fix: "mute the sources marked `audio.leave_out_of_vod` if their sound must not be archived".into(),
            });
        }
        if let Some(err) = stream.last_error.as_ref().or(stream.key_problem.as_ref()) {
            problems.push(Problem {
                severity: if stream.state == StreamState::Failed {
                    ProblemSeverity::Error
                } else {
                    ProblemSeverity::Warning
                },
                location: loc,
                what: format!("stream destination {:?}: {err}", stream.id),
                fix: "check the stream server URL, stream key, and network connection".into(),
            });
        }
    }

    // 3b. Grandfathered 0.0.11 settings clamped by the renderer.
    for issue in setup.legacy_limit_warnings() {
        problems.push(Problem {
            severity: ProblemSeverity::Warning,
            location: issue.path,
            what: issue.message,
            fix: "update this setting to within the current limit".into(),
        });
    }

    // 4. Disk headroom.
    check_disk_problems(input, Some(setup), is_mcp, &mut problems);

    sort_problems(&mut problems);
    problems
}

pub(crate) fn placeholder_fix(
    source_id: &str,
    role: isocast_protocol::PlaceholderFor,
    devs: Option<&Devices>,
    perms: Option<&Permissions>,
    is_mcp: bool,
) -> String {
    let (perm_kind, perm_key, patch) = match role {
        isocast_protocol::PlaceholderFor::Screen => {
            let display = devs
                .and_then(|d| {
                    d.displays
                        .iter()
                        .find(|x| x.main)
                        .or_else(|| d.displays.first())
                })
                .map_or("main", |_| "main");
            (
                PermissionKind::ScreenRecording,
                "screen_recording",
                format!(
                    "{{\"sources\":[{{\"id\":{source_id:?},\"kind\":\"display\",\"display\":{display:?}}}]}}"
                ),
            )
        }
        isocast_protocol::PlaceholderFor::Camera => {
            let device = devs
                .and_then(|d| {
                    d.cameras
                        .iter()
                        .find(|c| !c.suspended)
                        .or(d.cameras.first())
                })
                .map(|c| c.name.as_str())
                .unwrap_or("<camera name>");
            (
                PermissionKind::Camera,
                "camera",
                format!(
                    "{{\"sources\":[{{\"id\":{source_id:?},\"kind\":\"camera\",\"device\":{device:?}}}]}}"
                ),
            )
        }
    };
    let perm_missing = perms
        .map(|p| !matches!(p.get(perm_kind), Permission::Granted | Permission::Unknown))
        .unwrap_or(false);
    let perm_step = if perm_missing {
        if is_mcp {
            format!(
                "first call {{\"method\":\"request_permissions\",\"params\":{{\"permission\":{perm_key:?}}}}} (a person must approve {} permission in System Settings and restart Isocast), then ",
                perm_kind.label()
            )
        } else {
            format!(
                "a person must grant {} permission (`isocast permissions`) and restart isocastd, then ",
                perm_kind.label()
            )
        }
    } else {
        String::new()
    };
    if is_mcp {
        format!("{perm_step}apply {{\"patch\":{patch}}}")
    } else {
        format!("{perm_step}replace with patch {patch}")
    }
}

fn sort_problems(problems: &mut [Problem]) {
    problems.sort_by(|a, b| {
        a.severity
            .cmp(&b.severity)
            .then(a.location.cmp(&b.location))
    });
}

/// True when `id` is visibly placed in at least one scene (matching the
/// audio mixer's `SceneAudio::new` check via `shown_sources`, which includes
/// audio-only items without a rect/layout and nested scenes).
fn source_heard_in_any_scene(setup: &Setup, id: &str) -> bool {
    if setup
        .scenes
        .iter()
        .any(|s| s.shown_sources(&setup.scenes).contains(&id))
    {
        return true;
    }
    for canvas in setup.extra_canvas_ids() {
        if let Some(view) = setup.for_canvas(canvas)
            && view
                .scenes
                .iter()
                .any(|s| s.shown_sources(&view.scenes).contains(&id))
        {
            return true;
        }
    }
    false
}

/// True when `id` appears in any scene item (visible or hidden), including
/// audio-only items without a rect/layout.
fn source_present_in_any_scene(setup: &Setup, id: &str) -> bool {
    if setup.scenes.iter().any(|s| s.any_sources().contains(&id)) {
        return true;
    }
    for canvas in setup.extra_canvas_ids() {
        if let Some(view) = setup.for_canvas(canvas)
            && view.scenes.iter().any(|s| s.any_sources().contains(&id))
        {
            return true;
        }
    }
    false
}

fn match_named<'a, T>(
    list: &'a [T],
    query: &str,
    fields: impl Fn(&T) -> (&str, &str),
) -> Option<&'a T> {
    if query.is_empty() {
        return None;
    }
    let lower = query.to_lowercase();
    list.iter()
        .find(|d| {
            let (id, name) = fields(d);
            id == query || name == query
        })
        .or_else(|| list.iter().find(|d| fields(d).1.to_lowercase() == lower))
        .or_else(|| {
            list.iter()
                .filter(|d| fields(d).1.to_lowercase().contains(&lower))
                .min_by_key(|d| fields(d).1.len())
        })
}

fn format_device_list<T>(list: &[T], fields: impl Fn(&T) -> (&str, &str)) -> String {
    list.iter()
        .map(|d| {
            let (id, name) = fields(d);
            if id == name || id.is_empty() {
                format!("{name:?}")
            } else {
                format!("{name:?} ({id})")
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn check_source_device(
    source: &Source,
    devs: &Devices,
    live: Option<&SourceStatus>,
    is_mcp: bool,
) -> Option<Problem> {
    let loc = format!("sources.{}", source.id);
    let live_err_suffix = live
        .and_then(|l| l.error.as_deref())
        .map(|e| format!(" ({e})"))
        .unwrap_or_default();
    // A device at a new port is still found by its saved name.
    let running = live.is_some_and(|l| l.state == SourceRun::Running);
    match &source.kind {
        SourceKind::Camera(cam) => {
            let moved = running
                || devs
                    .cameras
                    .iter()
                    .any(|c| cam.device_name.as_ref() == Some(&c.name));
            match match_named(&devs.cameras, &cam.device, |c: &Camera| (&c.id, &c.name)) {
                None if moved => None,
                None => {
                    let connected = format_device_list(&devs.cameras, |c| (&c.id, &c.name));
                    let first = devs.cameras.first().map(|c| c.name.as_str());
                    Some(Problem {
                        severity: ProblemSeverity::Error,
                        location: loc,
                        what: format!(
                            "camera {:?} for source {:?} is not connected{live_err_suffix}",
                            cam.device, source.id
                        ),
                        fix: if is_mcp {
                            match first {
                                Some(name) => format!(
                                    "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"device\":{name:?}}}]}}}} (connected: {connected}), or a person must reconnect {:?}",
                                    source.id, cam.device
                                ),
                                None => format!(
                                    "a person must connect a camera, or remove source with apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"remove\":true}}]}}}}",
                                    source.id
                                ),
                            }
                        } else if connected.is_empty() {
                            format!(
                                "a person must connect a camera, or remove/replace source {:?}",
                                source.id
                            )
                        } else {
                            format!(
                                "a person must connect {:?} or set sources[id={}].device to a connected camera: {connected}",
                                cam.device, source.id
                            )
                        },
                    })
                }
                Some(found) if found.suspended => {
                    let connected = format_device_list(&devs.cameras, |c| (&c.id, &c.name));
                    Some(Problem {
                        severity: ProblemSeverity::Warning,
                        location: loc,
                        what: format!(
                            "camera {:?} for source {:?} is suspended (unavailable, e.g. lid closed)",
                            found.name, source.id
                        ),
                        fix: if is_mcp {
                            format!(
                                "a person must open the device/lid, or switch camera with apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"device\":\"<name>\"}}]}}}} (connected: {connected})",
                                source.id
                            )
                        } else {
                            format!(
                                "a person must open the device/lid or switch sources[id={}].device to another camera: {connected}",
                                source.id
                            )
                        },
                    })
                }
                Some(_) => None,
            }
        }
        SourceKind::Microphone(mic) => {
            let matched = if mic.device.eq_ignore_ascii_case("default") {
                !devs.microphones.is_empty()
            } else {
                match_named(&devs.microphones, &mic.device, |m: &Microphone| {
                    (&m.id, &m.name)
                })
                .is_some()
                    || running
                    || devs
                        .microphones
                        .iter()
                        .any(|m| mic.device_name.as_ref() == Some(&m.name))
            };
            if !matched {
                let connected = format_device_list(&devs.microphones, |m| (&m.id, &m.name));
                let first = devs.microphones.first().map(|m| m.name.as_str());
                return Some(Problem {
                    severity: ProblemSeverity::Error,
                    location: loc,
                    what: format!(
                        "microphone {:?} for source {:?} is not connected{live_err_suffix}",
                        mic.device, source.id
                    ),
                    fix: if is_mcp {
                        match first {
                            Some(name) => format!(
                                "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"device\":{name:?}}}]}}}} (connected: {connected}), or a person must reconnect {:?}",
                                source.id, mic.device
                            ),
                            None => format!(
                                "a person must connect a microphone, or remove source with apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"remove\":true}}]}}}}",
                                source.id
                            ),
                        }
                    } else if connected.is_empty() {
                        format!(
                            "a person must connect a microphone, or remove source {:?}",
                            source.id
                        )
                    } else {
                        format!(
                            "a person must connect {:?} or set sources[id={}].device to a connected microphone: {connected}",
                            mic.device, source.id
                        )
                    },
                });
            }
            None
        }
        SourceKind::Display(disp) => {
            // Linux portals may not enumerate displays ahead of time; skip the
            // missing-display check there when no displays were returned.
            if cfg!(target_os = "linux") && devs.displays.is_empty() {
                return None;
            }
            let matched = if disp.display.eq_ignore_ascii_case("main") {
                !devs.displays.is_empty()
            } else {
                match_named(&devs.displays, &disp.display, |d: &Display| {
                    (&d.id, &d.name)
                })
                .is_some()
            };
            if !matched {
                let connected = format_device_list(&devs.displays, |d| (&d.id, &d.name));
                return Some(Problem {
                    severity: ProblemSeverity::Error,
                    location: loc,
                    what: format!(
                        "display {:?} for source {:?} is not connected{live_err_suffix}",
                        disp.display, source.id
                    ),
                    fix: if is_mcp {
                        if connected.is_empty() {
                            format!(
                                "a person must connect a display, or replace source {:?}",
                                source.id
                            )
                        } else {
                            format!(
                                "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"display\":\"main\"}}]}}}} (connected: {connected})",
                                source.id
                            )
                        }
                    } else if connected.is_empty() {
                        format!(
                            "a person must connect a display or replace source {:?}",
                            source.id
                        )
                    } else {
                        format!(
                            "set sources[id={}].display to \"main\" or a connected display: {connected}",
                            source.id
                        )
                    },
                });
            }
            None
        }
        _ => None,
    }
}

fn source_failure_fix(
    source: &Source,
    devs: Option<&Devices>,
    error: Option<&str>,
    is_mcp: bool,
) -> String {
    match &source.kind {
        SourceKind::Camera(_) => {
            let connected = devs
                .map(|d| format_device_list(&d.cameras, |c| (&c.id, &c.name)))
                .unwrap_or_default();
            if connected.is_empty() {
                "a person must check camera connection and permissions".into()
            } else if is_mcp {
                format!(
                    "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"device\":\"<name>\"}}]}}}} (connected: {connected}), or a person must check camera connection",
                    source.id
                )
            } else {
                format!("check camera connection or pick a connected camera: {connected}")
            }
        }
        SourceKind::Microphone(_) => {
            let connected = devs
                .map(|d| format_device_list(&d.microphones, |m| (&m.id, &m.name)))
                .unwrap_or_default();
            if connected.is_empty() {
                "a person must check microphone connection and permissions".into()
            } else if is_mcp {
                format!(
                    "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"device\":\"<name>\"}}]}}}} (connected: {connected}), or a person must check microphone connection",
                    source.id
                )
            } else {
                format!("check microphone connection or pick a connected microphone: {connected}")
            }
        }
        SourceKind::Display(_) => {
            let connected = devs
                .map(|d| format_device_list(&d.displays, |x| (&x.id, &x.name)))
                .unwrap_or_default();
            if connected.is_empty() {
                "a person must check display connection and screen recording permission".into()
            } else if is_mcp {
                format!(
                    "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"display\":\"main\"}}]}}}} (connected: {connected})",
                    source.id
                )
            } else {
                format!("pick a connected display: {connected}")
            }
        }
        SourceKind::Image(img) => {
            if is_mcp {
                format!(
                    "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"path\":\"<existing-file>\"}}]}}}} (missing: {:?})",
                    source.id, img.path
                )
            } else {
                format!("verify image file exists and is readable: {:?}", img.path)
            }
        }
        SourceKind::Media(_) => {
            if is_mcp {
                format!(
                    "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"files\":[\"<existing-file>\"]}}]}}}} with readable media paths",
                    source.id
                )
            } else {
                "verify media file paths exist and codecs are supported".into()
            }
        }
        SourceKind::Browser(_) => "check the browser URL/file and helper availability".into(),
        _ => {
            if let Some(err) = error
                && err.to_lowercase().contains("permission")
            {
                if is_mcp {
                    "call {\"method\":\"request_permissions\",\"params\":{}} (a person must approve in System Settings and restart Isocast)".into()
                } else {
                    "a person must grant the required OS permission and restart isocastd".into()
                }
            } else {
                format!("fix source {:?} settings and re-apply", source.id)
            }
        }
    }
}

fn check_source_files(source: &Source, is_mcp: bool, problems: &mut Vec<Problem>) {
    let check_path = |raw: &str, field: &str, problems: &mut Vec<Problem>| {
        let expanded = expand_home(raw);
        if expanded.is_absolute() && !Path::new(&expanded).exists() {
            let fix = if is_mcp {
                if field == "files" {
                    format!(
                        "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},\"files\":[\"<existing-file>\"]}}]}}}}",
                        source.id
                    )
                } else {
                    format!(
                        "apply {{\"patch\":{{\"sources\":[{{\"id\":{:?},{field:?}:\"<existing-file>\"}}]}}}}",
                        source.id
                    )
                }
            } else {
                format!(
                    "provide an existing file path in sources[id={}].{field}",
                    source.id
                )
            };
            problems.push(Problem {
                severity: ProblemSeverity::Error,
                location: format!("sources.{}.{field}", source.id),
                what: format!("file {raw:?} for source {:?} does not exist", source.id),
                fix,
            });
        }
    };
    match &source.kind {
        SourceKind::Image(img) => check_path(&img.path, "path", problems),
        SourceKind::Media(media) => {
            for file in &media.files {
                check_path(file, "files", problems);
            }
        }
        SourceKind::Slideshow(show) => {
            for file in &show.files {
                check_path(file, "files", problems);
            }
        }
        SourceKind::Text(text) => {
            if let Some(file) = &text.file {
                check_path(file, "file", problems);
            }
        }
        SourceKind::Browser(browser) => {
            if let Some(file) = &browser.file {
                check_path(file, "file", problems);
            }
        }
        _ => {}
    }
}

fn check_permissions_problems(
    setup: Option<&Setup>,
    perms: &Permissions,
    report: Option<&PermissionsReport>,
    is_mcp: bool,
    problems: &mut Vec<Problem>,
) {
    let sources_for = |pred: fn(&SourceKind) -> bool| -> Vec<&str> {
        setup
            .map(|s| {
                s.sources
                    .iter()
                    .filter(|src| pred(&src.kind))
                    .map(|src| src.id.as_str())
                    .collect()
            })
            .unwrap_or_default()
    };
    let screen_srcs = sources_for(|k| {
        matches!(
            k,
            SourceKind::Display(_) | SourceKind::Window(_) | SourceKind::Application(_)
        )
    });
    let played_srcs = sources_for(|k| {
        matches!(
            k,
            SourceKind::ApplicationAudio(_) | SourceKind::SystemAudio(_)
        )
    });
    let camera_srcs = sources_for(|k| matches!(k, SourceKind::Camera(_)));
    let mic_srcs = sources_for(|k| matches!(k, SourceKind::Microphone(_)));

    let ok_perm = |p: Permission| matches!(p, Permission::Granted | Permission::Unknown);
    let played_missing =
        !played_srcs.is_empty() && !ok_perm(perms.screen_recording) && !ok_perm(perms.system_audio);

    for kind in PermissionKind::ALL {
        let state = perms.get(kind);
        if ok_perm(state) {
            continue;
        }
        let affected: &[&str] = match kind {
            PermissionKind::ScreenRecording => &screen_srcs,
            PermissionKind::Camera => &camera_srcs,
            PermissionKind::Microphone => &mic_srcs,
            PermissionKind::SystemAudio => {
                if played_missing {
                    &played_srcs
                } else {
                    &[]
                }
            }
        };
        let needed = !affected.is_empty();
        // When a setup exists, only flag permissions it actually needs (keeps
        // synthetic-only setups clean). Without a setup, warn on explicitly
        // denied/restricted permissions.
        if !needed && (setup.is_some() || state == Permission::NotDetermined) {
            continue;
        }
        let kind_key = match kind {
            PermissionKind::ScreenRecording => "screen_recording",
            PermissionKind::Camera => "camera",
            PermissionKind::Microphone => "microphone",
            PermissionKind::SystemAudio => "system_audio",
        };
        let fix = if is_mcp {
            match state {
                Permission::NotDetermined => format!(
                    "call {{\"method\":\"request_permissions\",\"params\":{{\"permission\":{kind_key:?}}}}} (a person must approve the {} permission prompt, and for screen recording restart Isocast)",
                    kind.label()
                ),
                _ => format!(
                    "call {{\"method\":\"open_permission_settings\",\"params\":{{\"permission\":{kind_key:?}}}}} (a person must grant {} permission in System Settings and restart Isocast)",
                    kind.label()
                ),
            }
        } else {
            let detail_fix = report
                .and_then(|r| r.details.iter().find(|d| d.permission == kind))
                .and_then(|d| d.next_step.clone());
            detail_fix.unwrap_or_else(|| match state {
                Permission::NotDetermined => format!(
                    "call request_permissions({{\"permission\":{kind_key:?}}}); a person must grant {} in System Settings",
                    kind.label()
                ),
                _ => format!(
                    "a person must grant {} permission in System Settings (open_permission_settings) and restart isocastd",
                    kind.label()
                ),
            })
        };
        let severity = if needed && state != Permission::NotDetermined {
            ProblemSeverity::Error
        } else {
            ProblemSeverity::Warning
        };
        let what = if needed {
            format!(
                "{} permission is {} and needed by sources: {}",
                kind.label(),
                state.label(),
                affected.join(", ")
            )
        } else {
            format!("{} permission is {}", kind.label(), state.label())
        };
        problems.push(Problem {
            severity,
            location: format!("permissions.{kind_key}"),
            what,
            fix,
        });
    }
}

fn check_disk_problems(
    input: &OverviewInput,
    setup: Option<&Setup>,
    is_mcp: bool,
    problems: &mut Vec<Problem>,
) {
    let Some(free) = input.free_bytes else {
        return;
    };
    let reserve_gb = setup.map_or(2.0, |s| s.recording.keep_free_gb);
    let reserve_bytes = reserve_gb * 1e9;
    let usable = (free as f64 - reserve_bytes).max(0.0);
    let fix = if is_mcp {
        "apply {\"patch\":{\"recording\":{\"folder\":\"<path-with-more-space>\"}}} or a person must free disk space".to_string()
    } else {
        "a person must free disk space, or change recording.folder to a drive with more room"
            .to_string()
    };
    if let Some(rate) = input.program_bytes_per_second
        && rate > 0.0
    {
        let seconds = usable / rate;
        let hours = seconds / 3600.0;
        if seconds < space::MIN_OPEN_ENDED_SECONDS {
            problems.push(Problem {
                severity: ProblemSeverity::Error,
                location: "recording.folder".into(),
                what: format!(
                    "low disk space on {} ({} free, {:.1} GB reserve; holds ~{:.1} min at {}/min)",
                    input.recording_folder,
                    space::human(free as f64),
                    reserve_gb,
                    seconds / 60.0,
                    space::human(rate * 60.0),
                ),
                fix,
            });
        } else if hours < COMFORTABLE_HOURS {
            problems.push(Problem {
                severity: ProblemSeverity::Warning,
                location: "recording.folder".into(),
                what: format!(
                    "low disk space on {} ({} free, {:.1} GB reserve; holds ~{:.1} h at {}/min)",
                    input.recording_folder,
                    space::human(free as f64),
                    reserve_gb,
                    hours,
                    space::human(rate * 60.0),
                ),
                fix,
            });
        }
    } else if (free as f64) <= reserve_bytes + 1e9 {
        problems.push(Problem {
            severity: ProblemSeverity::Error,
            location: "recording.folder".into(),
            what: format!(
                "low disk space on {} ({} free, {:.1} GB reserve)",
                input.recording_folder,
                space::human(free as f64),
                reserve_gb
            ),
            fix,
        });
    }
}

/// Sources added, modified, newly needed, or reopened by a canvas fps change.
pub(crate) fn touched_sources(old: Option<&Setup>, new: &Setup) -> Vec<String> {
    let Some(old) = old else {
        return new.sources.iter().map(|s| s.id.clone()).collect();
    };
    let old_needed = needed_source_ids(old);
    let new_needed = needed_source_ids(new);
    let fps_changed = old.canvas.fps != new.canvas.fps;
    let mut touched = Vec::new();
    for src in &new.sources {
        let changed = match old.source(&src.id) {
            None => true,
            Some(prev) => prev != src,
        };
        let newly_needed =
            new_needed.iter().any(|id| id == &src.id) && !old_needed.iter().any(|id| id == &src.id);
        let reopened_by_fps =
            fps_changed && src.kind.has_video() && !matches!(src.kind, SourceKind::TestPattern(_));
        if changed || newly_needed || reopened_by_fps {
            touched.push(src.id.clone());
        }
    }
    touched
}

/// Scenes affected by a setup change (all scenes when the setup is new or
/// canvas/keyframes changed; otherwise scenes added, modified, or referencing
/// any touched source directly, through nested scenes, or through masks).
pub(crate) fn changed_scenes(
    old: Option<&Setup>,
    new: &Setup,
    touched_source_ids: &[String],
) -> Vec<String> {
    let Some(old) = old else {
        return new.scenes.iter().map(|s| s.id.clone()).collect();
    };
    if old.canvas != new.canvas || old.keyframes != new.keyframes {
        return new.scenes.iter().map(|s| s.id.clone()).collect();
    }
    let touched_set: HashSet<&str> = touched_source_ids.iter().map(String::as_str).collect();
    let mut out = Vec::new();
    for scene in &new.scenes {
        let prev = old.scenes.iter().find(|s| s.id == scene.id);
        let direct_change = prev != Some(scene);
        let uses_touched_source = if touched_set.is_empty() {
            false
        } else {
            let shown = scene.video_sources(&new.scenes);
            let masks = new.mask_needs(&shown);
            shown
                .iter()
                .chain(masks.iter())
                .any(|id| touched_set.contains(*id))
        };
        if direct_change || uses_touched_source {
            out.push(scene.id.clone());
        }
    }
    // Also include parent scenes that nest a scene whose visual definition changed.
    let mut changed_set: HashSet<String> = out.iter().cloned().collect();
    loop {
        let before = changed_set.len();
        for scene in &new.scenes {
            if !changed_set.contains(&scene.id) && scene_references_any(scene, &changed_set) {
                changed_set.insert(scene.id.clone());
            }
        }
        if changed_set.len() == before {
            break;
        }
    }
    new.scenes
        .iter()
        .filter(|s| changed_set.contains(&s.id))
        .map(|s| s.id.clone())
        .collect()
}

fn scene_references_any(scene: &Scene, targets: &HashSet<String>) -> bool {
    fn walk(items: &[SceneItem], targets: &HashSet<String>) -> bool {
        items.iter().any(|item| {
            item.scene.as_ref().is_some_and(|s| targets.contains(s))
                || walk(&item.children, targets)
        })
    }
    walk(&scene.items, targets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use isocast_protocol::devices::{AudioOutput, CameraKind};
    use isocast_protocol::stream::StreamService;

    fn sample_devices() -> Devices {
        Devices {
            displays: vec![Display {
                id: "disp-1".into(),
                name: "Studio Display".into(),
                main: true,
                built_in: false,
                width: 5120,
                height: 2880,
                refresh_rate: 60.0,
            }],
            windows: Vec::new(),
            cameras: vec![Camera {
                id: "cam-usb".into(),
                name: "Sony A7IV".into(),
                model: "UVC".into(),
                manufacturer: "Sony".into(),
                kind: CameraKind::External,
                formats: Vec::new(),
                suspended: false,
            }],
            microphones: vec![Microphone {
                id: "mic-usb".into(),
                name: "Shure SM7B".into(),
                model: "USB".into(),
                manufacturer: "Shure".into(),
                default: true,
                sample_rates: vec![48000.0],
                channels: 2,
                channel_names: Vec::new(),
            }],
            audio_outputs: vec![AudioOutput {
                id: "out-1".into(),
                name: "Headphones".into(),
                default: true,
                sample_rate: 48000.0,
                channels: 2,
            }],
            audio_apps: Vec::new(),
            permissions: Permissions {
                screen_recording: Permission::Granted,
                camera: Permission::Granted,
                microphone: Permission::Granted,
                system_audio: Permission::Granted,
            },
            notes: Vec::new(),
        }
    }

    fn base_input(setup: Setup, devs: Devices) -> OverviewInput {
        OverviewInput {
            revision: 3,
            state: EngineState::Idle,
            finalizing: false,
            paused: false,
            elapsed_seconds: None,
            engine_running: true,
            scene: setup.scenes.first().map(|s| s.id.clone()),
            preview: None,
            collection: Some(Current {
                id: "default".into(),
                name: "Studio".into(),
            }),
            profile: Some(Current {
                id: "default".into(),
                name: "1080p60".into(),
            }),
            setup: Some(setup),
            setup_file: None,
            last_error: None,
            load_warning: None,
            engine: None,
            levels: Vec::new(),
            sustained_silence: None,
            streams: Vec::new(),
            canvases: Vec::new(),
            virtual_camera: Some("stopped".into()),
            replay: Some("stopped".into()),
            devices: Ok(devs),
            permissions: None,
            recording_folder: "/tmp/recordings".into(),
            free_bytes: Some(500 * 1_000_000_000),
            program_bytes_per_second: Some(5_000_000.0),
            is_mcp: false,
        }
    }

    #[test]
    fn six_scene_ten_source_overview_is_under_12kb() {
        let mut sources = Vec::new();
        for i in 1..=8 {
            sources.push(serde_json::json!({
                "id": format!("src-{i}"),
                "name": format!("Source {i}"),
                "kind": "test_pattern",
                "width": 1920,
                "height": 1080,
                "fps": 30
            }));
        }
        sources.push(serde_json::json!({
            "id": "mic",
            "name": "Main Mic",
            "kind": "tone",
            "frequency": 440
        }));
        sources.push(serde_json::json!({
            "id": "music",
            "name": "Music Bed",
            "kind": "tone",
            "frequency": 220
        }));

        let mut scenes = Vec::new();
        for s in 1..=6 {
            scenes.push(serde_json::json!({
                "id": format!("scene-{s}"),
                "name": format!("Scene {s}"),
                "items": [
                    { "id": "bg", "source": format!("src-{s}"), "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } },
                    { "id": "pip", "source": "src-7", "rect": { "x": 1400, "y": 760, "width": 480, "height": 270 } },
                    { "id": "title", "content": { "kind": "text", "text": format!("Scene {s}") }, "rect": { "x": 40, "y": 40, "width": 400, "height": 60 } }
                ]
            }));
        }

        let setup = Setup::from_value(serde_json::json!({
            "version": 1,
            "name": "Six Scene Show",
            "canvas": { "width": 1920, "height": 1080, "fps": 30 },
            "sources": sources,
            "scenes": scenes,
            "recording": {
                "folder": "/tmp/recordings",
                "program": { "enabled": true, "encoder": { "codec": "hevc" }, "audio": ["mic", "music"] }
            }
        }))
        .unwrap();

        let mut input = base_input(setup, sample_devices());
        input.levels = vec![
            AudioLevel {
                source: "mic".into(),
                peak_db: -18.2,
                rms_db: -24.5,
                channels: None,
            },
            AudioLevel {
                source: "music".into(),
                peak_db: -22.0,
                rms_db: -28.0,
                channels: None,
            },
            AudioLevel {
                source: PROGRAM.into(),
                peak_db: -16.1,
                rms_db: -22.0,
                channels: None,
            },
        ];

        let overview = build_overview(input);
        let bytes = serde_json::to_vec(&overview).unwrap();
        assert!(
            bytes.len() < 12 * 1024,
            "6-scene 10-source overview must be under 12 KB, got {} bytes",
            bytes.len()
        );
        assert_eq!(overview.scenes.len(), 6);
        assert_eq!(overview.sources.len(), 10);
        assert!(
            overview.problems.is_empty(),
            "unexpected problems: {:?}",
            overview.problems
        );
    }

    #[test]
    fn overview_reports_all_required_problem_classes() {
        let setup = Setup::from_value(serde_json::json!({
            "version": 1,
            "name": "Broken Rig",
            "canvas": { "width": 1920, "height": 1080, "fps": 30 },
            "sources": [
                { "id": "missing-cam", "kind": "camera", "device": "Unplugged Cam" },
                { "id": "opening-cam", "kind": "camera", "device": "Sony A7IV" },
                { "id": "broken-img", "kind": "image", "path": "/nonexistent/isocast-missing.png" },
                { "id": "silent-mic", "kind": "microphone", "device": "Shure SM7B" },
                { "id": "muted-mic", "kind": "tone", "frequency": 440, "audio": { "muted": true } },
                { "id": "orphan-audio", "kind": "tone", "frequency": 880 },
                { "id": "scoped-orphan", "kind": "tone", "frequency": 660, "audio": { "follow_scene": true } }
            ],
            "scenes": [
                {
                    "id": "main",
                    "items": [
                        { "source": "missing-cam", "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } },
                        { "source": "opening-cam", "rect": { "x": 0, "y": 0, "width": 640, "height": 360 } }
                    ]
                }
            ],
            "recording": {
                "folder": "/tmp/recordings",
                "keep_free_gb": 5.0,
                "program": { "enabled": true, "encoder": { "codec": "hevc" }, "audio": ["silent-mic", "muted-mic", "scoped-orphan"] }
            },
            "stream": {
                "service": "twitch"
            }
        }))
        .unwrap();

        let mut devs = sample_devices();
        devs.permissions.camera = Permission::Denied;

        let mut input = base_input(setup, devs);
        input.free_bytes = Some(5_100_000_000); // Only ~100 MB above 5 GB reserve -> low disk!
        input.streams = vec![StreamStatus {
            id: "main".into(),
            canvas: isocast_protocol::CanvasId::Main,
            enabled: true,
            state: StreamState::Offline,
            service: StreamService::Twitch,
            server: "rtmp://live.twitch.tv/app".into(),
            key_set: false,
            since: None,
            elapsed_seconds: 0.0,
            video_kbps: 0.0,
            audio_kbps: 0.0,
            total_kbps: 0.0,
            width: 0,
            height: 0,
            fps: 0,
            target_video_kbps: 6000,
            target_audio_kbps: 160,
            frames_sent: 0,
            dropped_frames: 0,
            outage_frames: 0,
            outage_seconds: 0.0,
            audio_dropouts: 0,
            bitrate_warning: None,
            congestion: 0.0,
            reconnects: 0,
            bytes_sent: 0,
            last_error: None,
            key_problem: None,
            vod_track: false,
            vod_warning: None,
            next_retry_at: None,
            next_retry_in_seconds: None,
        }];
        input.engine = Some(EngineInfo {
            vertical: None,
            canvases: Vec::new(),
            clocks: Vec::new(),
            worker_errors: Vec::new(),
            uptime_seconds: 10.0,
            canvas: isocast_protocol::Canvas {
                width: 1920,
                height: 1080,
                fps: 30,
            },
            sources: vec![
                SourceStatus {
                    source: "opening-cam".into(),
                    state: SourceRun::Opening,
                    detail: Some("waiting for first frame".into()),
                    capture_mode: None,
                    warning: None,
                    error: None,
                    needs_pick: false,
                    width: None,
                    height: None,
                    fps: None,
                    received_fps: None,
                    channels: None,
                },
                SourceStatus {
                    source: "silent-mic".into(),
                    state: SourceRun::Running,
                    detail: None,
                    capture_mode: None,
                    warning: None,
                    error: None,
                    needs_pick: false,
                    width: None,
                    height: None,
                    fps: None,
                    received_fps: None,
                    channels: Some(2),
                },
                SourceStatus {
                    source: "broken-img".into(),
                    state: SourceRun::Failed,
                    detail: None,
                    capture_mode: None,
                    warning: None,
                    error: Some("file not found".into()),
                    needs_pick: false,
                    width: None,
                    height: None,
                    fps: None,
                    received_fps: None,
                    channels: None,
                },
            ],
            program_frames: 100,
            missed_frames: 0,
            fps: 30.0,
            outputs: vec!["held".into()],
            compositor: Default::default(),
            scenes: Default::default(),
            audio_filters: Vec::new(),
        });
        input.levels = vec![AudioLevel {
            source: "silent-mic".into(),
            peak_db: -120.0,
            rms_db: -120.0,
            channels: None,
        }];

        let overview = build_overview(input);
        let has = |where_sub: &str, what_sub: &str, fix_sub: &str| {
            overview.problems.iter().any(|p| {
                p.location.contains(where_sub)
                    && p.what.to_lowercase().contains(what_sub)
                    && p.fix.to_lowercase().contains(fix_sub)
            })
        };

        // 1. Failed source
        assert!(
            has("sources.broken-img", "file not found", "image"),
            "{:?}",
            overview.problems
        );
        // 2. Still-opening source
        assert!(
            has("sources.opening-cam", "still opening", "wait"),
            "{:?}",
            overview.problems
        );
        // 3. Disconnected device listing what IS connected
        assert!(
            has("sources.missing-cam", "not connected", "sony a7iv"),
            "{:?}",
            overview.problems
        );
        // 4. Missing permissions
        assert!(
            has("permissions.camera", "denied", "camera"),
            "{:?}",
            overview.problems
        );
        // 5. Audio source muted
        assert!(
            has("sources.muted-mic", "muted", "unmute"),
            "{:?}",
            overview.problems
        );
        // 6. Audio source in no scene / not routed
        assert!(
            has(
                "sources.orphan-audio",
                "not in any scene",
                "recording.program.audio"
            ),
            "{:?}",
            overview.problems
        );
        assert!(
            has("sources.scoped-orphan", "in no scene", "follow_scene"),
            "{:?}",
            overview.problems
        );
        // 7. Audio capture running but digital silence
        assert!(
            has("sources.silent-mic", "digital silence", "microphone"),
            "{:?}",
            overview.problems
        );
        // 8. Missing stream key
        assert!(
            has("stream.main", "no stream key", "stream_key_set"),
            "{:?}",
            overview.problems
        );
        // 9. Low disk
        assert!(
            has("recording.folder", "low disk", "recording.folder"),
            "{:?}",
            overview.problems
        );
    }

    #[test]
    fn changed_scenes_returns_all_on_canvas_change_and_subset_otherwise() {
        let base = Setup::from_value(serde_json::json!({
            "version": 1,
            "name": "Test",
            "canvas": { "width": 1280, "height": 720, "fps": 30 },
            "sources": [
                { "id": "a", "kind": "color", "color": "#112233" },
                { "id": "b", "kind": "color", "color": "#445566" }
            ],
            "scenes": [
                { "id": "s1", "items": [{ "source": "a", "rect": { "x": 0, "y": 0, "width": 1280, "height": 720 } }] },
                { "id": "s2", "items": [{ "source": "b", "rect": { "x": 0, "y": 0, "width": 1280, "height": 720 } }] }
            ],
            "recording": { "folder": "/tmp/recordings", "program": { "enabled": true, "encoder": { "codec": "hevc" } } }
        }))
        .unwrap();

        // Only source `b` changes -> only scene `s2` should be rendered.
        let mut only_b = base.clone();
        only_b.sources[1].kind = SourceKind::Color(isocast_protocol::ColorSource {
            color: isocast_protocol::Color("#abcdef".into()),
            width: None,
            height: None,
            placeholder_for: None,
        });
        let touched = touched_sources(Some(&base), &only_b);
        assert_eq!(touched, vec!["b"]);
        assert_eq!(changed_scenes(Some(&base), &only_b, &touched), vec!["s2"]);

        // Canvas changes -> all scenes rendered.
        let mut resized = base.clone();
        resized.canvas.width = 1920;
        resized.canvas.height = 1080;
        assert_eq!(changed_scenes(Some(&base), &resized, &[]), vec!["s1", "s2"]);
    }

    #[test]
    fn apply_checked_refuses_invalid_change_with_all_problems_at_once() {
        let daemon = Arc::new(Daemon::default());
        let bad = ApplyCheckedParams {
            revision: None,
            setup: Some(serde_json::json!({
                "sources": [
                    { "id": "bg", "kind": "color", "color": "#112233" },
                    { "id": "nokind" }
                ],
                "scenes": [
                    {
                        "id": "main",
                        "items": [
                            {
                                "source": "nonexistent-source",
                                "rect": [0, 0, 1920, 1080]
                            }
                        ]
                    }
                ],
                "recording": {
                    "program": {
                        "filename": "bad/name"
                    }
                }
            })),
            patch: None,
            message: Some("test invalid".into()),
            by: Some("test".into()),
            wait_seconds: Some(2.0),
            pictures: false,
            dry_run: false,
        };
        let err = daemon.apply_checked(bad).unwrap_err();
        assert_eq!(err.code, RpcError::FAILED);
        for needle in [
            "version:",
            "name:",
            "canvas:",
            "sources.nokind.kind:",
            "scenes.main.items[0].rect:",
            "scenes.main.items[0].source:",
            "bg",
            "recording.folder:",
            "recording.program.filename:",
            "recording.program.encoder:",
        ] {
            assert!(
                err.message.contains(needle),
                "expected {needle:?} in refusal error:\n{}",
                err.message
            );
        }
        assert_eq!(daemon.state.read().revision, 0);
        assert!(daemon.state.read().setup.is_none());
    }

    #[test]
    fn apply_checked_patch_on_empty_engine_uses_starter_defaults() {
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test(init::DEFAULT_FOLDER);
        let applied = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [
                        { "id": "bg", "kind": "color", "color": "#223344" }
                    ],
                    "scenes": [
                        {
                            "id": "intro",
                            "name": "Intro",
                            "items": [
                                { "source": "bg", "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } }
                            ]
                        }
                    ]
                })),
                message: Some("create from patch".into()),
                by: Some("mcp:test".into()),
                wait_seconds: Some(4.0),
                pictures: false,
                dry_run: false,
            })
            .unwrap();
        assert!(applied.applied);
        assert_eq!(applied.revision, 1);
        let live = daemon
            .state
            .read()
            .setup
            .clone()
            .expect("live setup created");
        assert_eq!(live.version, isocast_protocol::SETUP_VERSION);
        assert_eq!(live.name, "My setup");
        assert_eq!(live.canvas.width, 1920);
        assert_eq!(live.canvas.height, 1080);
        assert_eq!(live.recording.folder, init::DEFAULT_FOLDER);
        assert_eq!(live.scenes.len(), 1);
        assert_eq!(live.scenes[0].id, "intro");
        daemon.stop_engine();
    }

    #[test]
    fn apply_checked_dry_run_and_apply_wait_event_driven_on_synthetic_sources() {
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test("/tmp/isocast-test-synth");
        let setup_val = serde_json::json!({
            "version": 1,
            "name": "Synthetic Rig",
            "canvas": { "width": 640, "height": 360, "fps": 30 },
            "sources": [
                { "id": "bg", "kind": "color", "color": "#1a2b3c" },
                { "id": "pat", "kind": "test_pattern", "width": 320, "height": 180, "fps": 30 },
                { "id": "beep", "kind": "tone", "frequency": 440 }
            ],
            "scenes": [
                {
                    "id": "s1",
                    "name": "Scene One",
                    "items": [
                        { "source": "bg", "rect": { "x": 0, "y": 0, "width": 640, "height": 360 } }
                    ]
                },
                {
                    "id": "s2",
                    "name": "Scene Two",
                    "items": [
                        { "source": "pat", "rect": { "x": 0, "y": 0, "width": 640, "height": 360 } }
                    ]
                }
            ],
            "recording": {
                "folder": "/tmp/isocast-test-synth",
                "program": { "enabled": true, "encoder": { "codec": "hevc" }, "audio": ["beep"] }
            }
        });

        let dry = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: Some(setup_val.clone()),
                patch: None,
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(2.0),
                pictures: false,
                dry_run: true,
            })
            .unwrap();
        assert!(!dry.applied);
        assert_eq!(dry.revision, 0);
        assert!(!dry.changes.is_empty());
        assert!(daemon.state.read().setup.is_none());

        let applied = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: Some(setup_val),
                patch: None,
                message: Some("initial setup".into()),
                by: Some("mcp:test".into()),
                wait_seconds: Some(5.0),
                pictures: true,
                dry_run: false,
            })
            .unwrap();
        assert!(applied.applied);
        assert_eq!(applied.revision, 1);
        assert!(!applied.timed_out);
        for id in ["bg", "pat", "beep"] {
            let st = applied
                .sources
                .iter()
                .find(|s| s.source == id)
                .unwrap_or_else(|| panic!("missing source status for {id}"));
            assert_eq!(st.state, SourceRun::Running, "source {id} state: {st:?}");
        }
        assert_eq!(daemon.state.read().scene.as_deref(), Some("s1"));
        let sheet = applied.contact_sheet.expect("contact sheet expected");
        assert_eq!(sheet.scenes, vec!["s1", "s2"]);
        assert!(sheet.width > 0 && sheet.height > 0);
        assert!(!sheet.png_base64.is_empty());

        daemon.stop_engine();
    }

    #[test]
    fn template_placeholders_surface_in_overview_survive_rename_and_clear_on_real_kind() {
        let mut devs = sample_devices();
        devs.permissions.screen_recording = Permission::Denied;
        let canvases = isocast_protocol::template::Canvases {
            width: 1920,
            height: 1080,
            others: Vec::new(),
        };
        let made = isocast_protocol::template::build(
            &devs,
            &isocast_protocol::template::TemplateOptions {
                music: Some("~/song.m4a".into()),
                ..Default::default()
            },
            &canvases,
        )
        .unwrap();
        let blank = isocast_protocol::Setup::from_parts(
            isocast_protocol::library::Collection::blank("Stream", 1920, 1080),
            isocast_protocol::library::Profile::starter("Default"),
        );
        let col = made.into_collection("Stream", &canvases, Some(&blank));
        let mut setup = isocast_protocol::Setup::from_parts(col, blank.into_parts("Default").1);

        // Save/round-trip + rename preserves `placeholder_for`.
        let serialized = serde_json::to_value(&setup).unwrap();
        setup = isocast_protocol::Setup::from_value(serialized).unwrap();
        setup.sources[0].name = Some("Renamed Screen".into());

        // 1. Placeholder triggers overview warning with MCP fix & permission step.
        // 2. stream-starter's mic (audio-only item) and music produce NO false follow_scene problem!
        let mut input = base_input(setup.clone(), devs.clone());
        input.is_mcp = true;
        let ov = build_overview(input);
        let screen_src = ov.sources.iter().find(|s| s.id == "screen").unwrap();
        assert_eq!(
            screen_src.placeholder_for,
            Some(isocast_protocol::PlaceholderFor::Screen)
        );
        let ph = ov
            .problems
            .iter()
            .find(|p| p.location == "sources.screen" && p.what.contains("placeholder"))
            .expect("placeholder problem expected");
        assert!(
            ph.what
                .contains("sources.screen is a placeholder: viewers will see grey"),
            "{}",
            ph.what
        );
        assert!(ph.fix.contains("request_permissions"), "{}", ph.fix);
        assert!(ph.fix.contains("a person must"), "{}", ph.fix);
        assert!(ph.fix.contains("\"kind\":\"display\""), "{}", ph.fix);

        // Zero false follow_scene problem for mic or music!
        assert!(
            ov.problems.iter().all(|p| !p.what.contains("follow_scene")),
            "false follow_scene problem: {:?}",
            ov.problems
        );

        // Patching screen to real display removes placeholder_for cleanly.
        let cur = serde_json::to_value(&setup).unwrap();
        let replaced = merge_patch(
            &cur,
            &serde_json::json!({
                "sources": [{ "id": "screen", "kind": "display", "display": "main" }]
            }),
        );
        let after_setup = isocast_protocol::Setup::from_value(replaced).unwrap();
        devs.permissions.screen_recording = Permission::Granted;
        let ov_after = build_overview(base_input(after_setup, devs));
        assert!(
            ov_after
                .problems
                .iter()
                .all(|p| !p.what.contains("placeholder")),
            "placeholder problem should clear once real kind is applied: {:?}",
            ov_after.problems
        );
    }

    #[test]
    fn mcp_fixes_lead_with_mcp_calls_and_warn_about_follow_scene_false() {
        let mut devs = sample_devices();
        devs.permissions.camera = Permission::NotDetermined;
        let setup = Setup::from_value(serde_json::json!({
            "version": 1,
            "name": "MCP Fixes",
            "canvas": { "width": 1920, "height": 1080, "fps": 30 },
            "sources": [
                { "id": "cam", "kind": "camera", "device": "Sony A7IV" },
                { "id": "mic", "kind": "microphone", "device": "Shure SM7B", "audio": { "follow_scene": true } }
            ],
            "scenes": [{ "id": "live", "items": [{ "source": "cam", "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } }] }],
            "recording": { "folder": "/tmp/recordings", "program": { "enabled": true, "encoder": { "codec": "hevc" }, "audio": ["mic"] } },
            "stream": { "service": "twitch" }
        }))
        .unwrap();
        let stream_status = StreamStatus::offline(setup.stream.as_ref().unwrap(), false);
        let mut input = base_input(setup, devs);
        input.is_mcp = true;
        input.streams = vec![stream_status];
        let ov = build_overview(input);
        let mic_p = ov
            .problems
            .iter()
            .find(|p| p.location == "sources.mic")
            .unwrap();
        assert!(mic_p.fix.starts_with("apply "), "{}", mic_p.fix);
        assert!(
            mic_p.fix.contains("every scene"),
            "must warn about follow_scene=false: {}",
            mic_p.fix
        );
        let key_p = ov
            .problems
            .iter()
            .find(|p| p.location == "stream.main")
            .unwrap();
        assert!(
            key_p.fix.starts_with("call {\"method\":\"stream_key_set\""),
            "{}",
            key_p.fix
        );
        assert!(key_p.fix.contains("a person must"), "{}", key_p.fix);
        let perm_p = ov
            .problems
            .iter()
            .find(|p| p.location == "permissions.camera")
            .unwrap();
        assert!(
            perm_p
                .fix
                .starts_with("call {\"method\":\"request_permissions\""),
            "{}",
            perm_p.fix
        );
        assert!(perm_p.fix.contains("a person must"), "{}", perm_p.fix);
    }

    #[test]
    fn text_fit_defaults_to_scale_down_on_apply_and_apply_returns_incremental_problems() {
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test("/tmp/isocast-text-fit-test");

        // Initial patch adds inline text with rect & no fit + explicit stretch/fill + muted tone.
        let r1 = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [
                        { "id": "bg", "kind": "color", "color": "#111111" },
                        { "id": "tone", "kind": "tone", "audio": { "muted": true } }
                    ],
                    "scenes": [{
                        "id": "main",
                        "items": [
                            { "source": "bg", "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } },
                            { "id": "auto-text", "content": { "kind": "text", "text": "Hello", "size": 48 }, "rect": { "x": 100, "y": 100, "width": 800, "height": 120 } },
                            { "id": "fill-text", "content": { "kind": "text", "text": "Stretched", "size": 48 }, "rect": { "x": 100, "y": 300, "width": 800, "height": 120 }, "fit": "fill" }
                        ]
                    }],
                    "recording": { "folder": "/tmp/isocast-text-fit-test", "program": { "audio": ["tone"] } }
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(2.0),
                pictures: false,
                dry_run: false,
            })
            .unwrap();
        assert!(
            r1.problems
                .iter()
                .any(|p| p.location == "sources.tone.audio.muted")
        );
        assert_eq!(r1.other_problems_count, 0);

        let setup = daemon.state.read().setup.clone().unwrap();
        let auto = setup.scenes[0]
            .items
            .iter()
            .find(|i| i.id.as_deref() == Some("auto-text"))
            .unwrap();
        let filled = setup.scenes[0]
            .items
            .iter()
            .find(|i| i.id.as_deref() == Some("fill-text"))
            .unwrap();
        assert_eq!(auto.fit, isocast_protocol::Fit::ScaleDown);
        assert_eq!(filled.fit, isocast_protocol::Fit::Stretch);

        // Unrelated text edit does NOT repeat unchanged muted-tone problem; counts it instead.
        let r2 = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "scenes": [{
                        "id": "main",
                        "items": [
                            { "id": "auto-text", "content": { "kind": "text", "text": "Updated", "size": 48 } }
                        ]
                    }]
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(2.0),
                pictures: false,
                dry_run: false,
            })
            .unwrap();
        assert!(
            r2.problems
                .iter()
                .all(|p| p.location != "sources.tone.audio.muted"),
            "unchanged unrelated problem should not repeat: {:?}",
            r2.problems
        );
        assert!(r2.other_problems_count >= 1);

        // Unmuting tone reports the problem in `resolved_problems`.
        let r3 = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [{ "id": "tone", "audio": { "muted": false } }]
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(2.0),
                pictures: false,
                dry_run: false,
            })
            .unwrap();
        assert!(
            r3.resolved_problems
                .iter()
                .any(|p| p.location == "sources.tone.audio.muted"),
            "expected resolved muted problem: {:?}",
            r3.resolved_problems
        );

        daemon.stop_engine();
    }

    #[test]
    fn scene_snapshot_and_contact_sheet_succeed_with_note_when_source_has_no_frames() {
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test("/tmp/isocast-snap-note-test");
        let applied = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [
                        { "id": "bg", "kind": "color", "color": "#112233" },
                        { "id": "broken", "kind": "media", "files": ["/tmp/definitely-missing-isocast-file.mp4"] }
                    ],
                    "scenes": [{
                        "id": "main",
                        "items": [
                            { "source": "bg", "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } },
                            { "source": "broken", "rect": { "x": 100, "y": 100, "width": 320, "height": 180 } }
                        ]
                    }],
                    "recording": { "folder": "/tmp/isocast-snap-note-test" }
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(2.0),
                pictures: true,
                dry_run: false,
            })
            .unwrap();
        let sheet = applied.contact_sheet.expect("contact sheet expected");
        assert!(
            sheet.notes.iter().any(|n| n.contains("broken")),
            "expected contact sheet note naming `broken`, got {:?}",
            sheet.notes
        );

        let snap = daemon
            .snapshot(isocast_protocol::api::SnapshotParams {
                source: None,
                scene: Some("main".into()),
                preview: false,
                width: Some(640),
            })
            .expect("scene snapshot should succeed even with broken source");
        assert!(!snap.png_base64.is_empty());
        assert!(
            snap.notes.iter().any(|n| n.contains("broken")),
            "expected snapshot note naming `broken`, got {:?}",
            snap.notes
        );

        daemon.stop_engine();
    }

    #[test]
    fn doctor_and_stream_readiness_flag_placeholders_and_missing_stream_keys() {
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test("/tmp/isocast-doctor-ready-test");
        let _ = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [{
                        "id": "screen",
                        "kind": "color",
                        "color": "#262626",
                        "placeholder_for": "screen"
                    }],
                    "scenes": [{
                        "id": "live",
                        "items": [{ "source": "screen", "rect": { "x": 0, "y": 0, "width": 1920, "height": 1080 } }]
                    }],
                    "recording": { "folder": "/tmp/isocast-doctor-ready-test" },
                    "stream": { "service": "twitch" }
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(1.0),
                pictures: false,
                dry_run: false,
            })
            .unwrap();

        // Check `doctor` via `daemon.call` with missing params (`{}` default!) + envelope `by`.
        let doc_req = isocast_protocol::api::Request::new(
            1,
            isocast_protocol::api::Method::Doctor(Box::default()),
        )
        .with_by(Some("mcp:test".into()));
        let doc_res = daemon.call(doc_req);
        assert!(doc_res.error.is_none(), "{:?}", doc_res.error);
        let doctor: isocast_protocol::api::Doctor =
            serde_json::from_value(doc_res.result.unwrap()).unwrap();
        assert!(
            doctor.checks.iter().any(|c| c.name == "placeholder: screen"
                && c.detail
                    .contains("sources.screen is a placeholder: viewers will see grey")),
            "checks: {:?}",
            doctor.checks
        );
        assert!(
            doctor
                .checks
                .iter()
                .any(|c| c.name == "stream key: main" && c.detail.contains("no stream key")),
            "checks: {:?}",
            doctor.checks
        );

        // Check `stream_readiness_notes` matches.
        let notes = {
            let state = daemon.state.read();
            let dests = crate::streams::stream_statuses(&state);
            stream_readiness_notes(state.setup.as_ref().unwrap(), &HashSet::new(), &dests)
        };
        assert!(
            notes
                .iter()
                .any(|n| n.contains("sources.screen is a placeholder: viewers will see grey")),
            "notes: {notes:?}"
        );

        daemon.stop_engine();
    }

    #[test]
    fn legacy_0011_setup_loads_through_store_warns_and_accepts_unrelated_edit() {
        let dir = std::env::temp_dir().join(format!(
            "isocast-legacy-0011-{}",
            crate::callers::session_token(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let legacy_path = dir.join("setup.toml");
        let long = "A".repeat(isocast_protocol::MAX_TEXT_CHARS + 20);
        let toml = format!(
            r##"
version = 1
name = "0.0.11 Show"
canvas = {{ width = 1280, height = 720, fps = 30 }}

[[sources]]
id = "title"
kind = "text"
text = "{long}"
wrap_width = 12000
padding = 3000
shadow = {{ x = 1500, y = -1200, color = "#000000" }}
filters = [
  {{ id = "pad", kind = "crop_pad", left = -10000, top = 0, right = 0, bottom = 0 }},
  {{ id = "scale", kind = "scaling", width = 16384, height = 9000 }},
  {{ id = "aspect", kind = "scaling", aspect = "200:1" }},
  {{ id = "scroll", kind = "scroll", width = 16384, height = 9000 }}
]

[[sources]]
id = "beep"
kind = "tone"

[[scenes]]
id = "main"
items = [
  {{ id = "t", source = "title", rect = {{ x = 0, y = 0, width = 640, height = 120 }}, style = {{ transform = {{ scale = 2000.0 }} }} }},
  {{ id = "c", content = {{ kind = "text", text = "{long}", padding = 2500, wrap_width = 9000, shadow = {{ x = 1200, y = 0, color = "#000" }} }}, rect = {{ x = 0, y = 140, width = 640, height = 120 }} }}
]

[recording]
folder = "{}"
[recording.program]
encoder = {{ codec = "hevc", quality = 70 }}
audio = ["beep"]
"##,
            dir.display()
        );
        std::fs::write(&legacy_path, toml).unwrap();

        // 1. Real load path through `Store::new` -> `load()` must succeed with zero load_error.
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test(&dir.display().to_string());
        {
            let mut state = daemon.state.lock();
            state.file = crate::store::Store::new(legacy_path);
            let loaded = state
                .file
                .load()
                .expect("valid 0.0.11 setup must load through Store::load");
            assert!(state.file.info().load_error.is_none());
            state.scene = loaded.scenes.first().map(|s| s.id.clone());
            state.setup = Some(loaded);
        }

        // 2. `overview` surfaces warnings on the source and in `problems`.
        let ov = daemon.overview();
        let title_src = ov.sources.iter().find(|s| s.id == "title").unwrap();
        assert!(
            title_src.warning.is_some(),
            "expected source warning on legacy title source: {title_src:?}"
        );
        assert!(
            ov.problems
                .iter()
                .any(|p| p.location.starts_with("sources.title.filters")),
            "expected filter legacy warning in overview problems: {:?}",
            ov.problems
        );

        // 3. An unrelated edit through `apply_checked` succeeds while legacy values are unchanged.
        let applied = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [{ "id": "beep", "audio": { "muted": true } }]
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(2.0),
                pictures: false,
                dry_run: false,
            })
            .expect("unrelated edit on loaded 0.0.11 setup must succeed");
        assert!(applied.applied);
        assert_eq!(applied.revision, 1);

        // 4. Changing one of the legacy values to another over-limit value is refused!
        let err = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [{
                        "id": "title",
                        "padding": 3500
                    }]
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(1.0),
                pictures: false,
                dry_run: false,
            })
            .unwrap_err();
        assert!(
            err.message.contains("padding"),
            "expected new over-limit padding to be refused, got: {}",
            err.message
        );

        daemon.stop_engine();
        let _ = std::fs::remove_dir_all(dir);
    }

    struct StubEngine {
        pinned: HashSet<String>,
        waited: parking_lot::Mutex<Vec<String>>,
        on_wait: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl LiveEngine for StubEngine {
        fn on_air_since(&self, _id: &str) -> Option<isocast_engine::Time> {
            None
        }
        fn wait_covered(&self, _limit: Duration) -> isocast_engine::cover::CoverShown {
            unreachable!()
        }
        fn update(&self, _setup: &Setup, _revision: u64) -> Result<(), String> {
            Ok(())
        }
        fn info(&self) -> EngineInfo {
            EngineInfo {
                vertical: None,
                canvases: Vec::new(),
                clocks: Vec::new(),
                worker_errors: Vec::new(),
                uptime_seconds: 1.0,
                canvas: isocast_protocol::Canvas {
                    width: 640,
                    height: 360,
                    fps: 30,
                },
                sources: Vec::new(),
                program_frames: 0,
                missed_frames: 0,
                fps: 30.0,
                outputs: Vec::new(),
                compositor: Default::default(),
                scenes: Default::default(),
                audio_filters: Vec::new(),
            }
        }
        fn levels(&self) -> Vec<AudioLevel> {
            Vec::new()
        }
        fn silent_sources(&self) -> HashSet<String> {
            HashSet::new()
        }
        fn reconcile_gen(&self) -> u64 {
            1
        }
        fn wait_sources(&self, ids: &[String], _min_gen: u64, _timeout: Duration) -> bool {
            self.waited.lock().extend(ids.iter().cloned());
            if let Some(cb) = self.on_wait.lock().take() {
                cb();
            }
            true
        }
        fn wait_levels(&self, _timeout: Duration) {}
        fn program_failure(&self) -> Option<String> {
            None
        }
        fn canvas_stopped(&self, _canvas: isocast_protocol::CanvasId) -> Option<String> {
            None
        }
        fn control(&self) -> Arc<SessionControl> {
            Arc::new(SessionControl::default())
        }
        fn set_preview(&self, _scene: Option<String>) {}
        fn reopen(&self, _id: &str) -> bool {
            false
        }
        fn recording_uses(&self, id: &str) -> bool {
            self.pinned.contains(id)
        }
        fn frame_jpeg(
            &self,
            _target: &str,
            _after: Option<u64>,
            _timeout: Duration,
            _max_width: Option<u32>,
            _quality: f32,
            _fps: Option<u32>,
        ) -> Result<Option<isocast_engine::record::JpegFrame>, String> {
            unreachable!()
        }
        fn monitor_h264_constrained_high(&self) -> bool {
            false
        }
        fn frames(
            &self,
            _target: &str,
            _max_width: Option<u32>,
            _fps: u32,
            _profile: isocast_protocol::api::H264Profile,
        ) -> Result<isocast_engine::record::FrameFeed, String> {
            unreachable!()
        }
        fn opus(&self) -> Result<isocast_engine::record::OpusFeed, String> {
            unreachable!()
        }
        fn shared_frames(
            &self,
            _target: &str,
            _max_size: (Option<u32>, Option<u32>),
            _fps: u32,
            _slots: u32,
            _filtered: bool,
        ) -> Result<isocast_engine::record::SharedFeed<crate::Surface>, String> {
            unreachable!()
        }
        fn record(
            &self,
            _options: &isocast_engine::record::RecordOptions,
        ) -> Result<isocast_protocol::api::Report, anyhow::Error> {
            unreachable!()
        }
        fn resolved(&self) -> Option<isocast_protocol::api::Resolved> {
            None
        }
        fn canvas_refusal(&self, _canvas: &isocast_protocol::Canvas) -> Option<String> {
            None
        }
        fn stream(
            &self,
            _id: &str,
            _settings: isocast_protocol::stream::StreamSettings,
            _key: String,
            _on_change: isocast_engine::stream::OnChange,
        ) -> Result<isocast_engine::stream::Stream, anyhow::Error> {
            unreachable!()
        }
        fn stream_canvas(
            &self,
            _canvas: isocast_protocol::CanvasId,
            _id: &str,
            _settings: isocast_protocol::stream::StreamSettings,
            _key: String,
            _on_change: isocast_engine::stream::OnChange,
        ) -> Result<isocast_engine::stream::Stream, anyhow::Error> {
            unreachable!()
        }
        fn switch_canvas_scene(
            &self,
            _canvas: isocast_protocol::CanvasId,
            _at: isocast_engine::Time,
            _scene: String,
            _transition: isocast_protocol::Transition,
        ) -> Result<Option<(u32, f64)>, String> {
            unreachable!()
        }
        fn canvas_scene(&self, _canvas: isocast_protocol::CanvasId) -> Option<String> {
            None
        }
        fn set_canvas_preview(
            &self,
            _canvas: isocast_protocol::CanvasId,
            _scene: Option<String>,
        ) -> Result<(), String> {
            unreachable!()
        }
        fn resolved_canvas(
            &self,
            _canvas: isocast_protocol::CanvasId,
        ) -> Option<isocast_protocol::api::Resolved> {
            None
        }
        fn setup_refusal(&self, _setup: &Setup) -> Option<isocast_protocol::Issue> {
            None
        }
        fn virtual_camera(
            &self,
            _on_change: isocast_engine::record::OnCameraChange,
        ) -> Result<isocast_engine::record::VirtualCamera, anyhow::Error> {
            unreachable!()
        }
        fn replay(
            &self,
            _canvas: isocast_protocol::CanvasId,
            _settings: &isocast_protocol::replay::ReplaySettings,
            _stream: Option<&isocast_protocol::stream::StreamSettings>,
            _on_change: isocast_engine::replay::OnChange,
        ) -> Result<isocast_engine::replay::ReplayBuffer, anyhow::Error> {
            unreachable!()
        }
        fn stop(&self) {}
    }

    #[test]
    fn apply_checked_reports_superseded_revision_without_presenting_newer_setup_as_ours() {
        let dir = std::env::temp_dir().join(format!(
            "isocast-superseded-{}",
            crate::callers::session_token(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test(&dir.display().to_string());
        {
            let mut state = daemon.state.lock();
            state.file = crate::store::Store::new(dir.join("setup.toml"));
        }
        daemon.start_history();

        let daemon_b = daemon.clone();
        let stub = Arc::new(StubEngine {
            pinned: HashSet::new(),
            waited: parking_lot::Mutex::new(Vec::new()),
            on_wait: parking_lot::Mutex::new(Some(Box::new(move || {
                // While A waits on revision 1, B applies revision 2 with a muted tone.
                let _ = daemon_b
                    .apply(ApplyParams {
                        revision: 1,
                        change: Change::Patch(serde_json::json!({
                            "sources": [{ "id": "beep", "kind": "tone", "audio": { "muted": true } }],
                            "recording": { "program": { "audio": ["beep"] } }
                        })),
                        live: false,
                        by: Some("mcp:other".into()),
                        message: Some("B's concurrent edit".into()),
                    })
                    .unwrap();
            }))),
        });
        daemon.state.lock().engine = Some(stub);

        let res = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [{ "id": "bg", "kind": "color", "color": "#112233" }],
                    "scenes": [{ "id": "main", "items": [{ "source": "bg", "rect": { "x": 0, "y": 0, "width": 640, "height": 360 } }] }],
                    "recording": { "folder": dir.display().to_string() }
                })),
                message: Some("A's edit".into()),
                by: Some("mcp:a".into()),
                wait_seconds: Some(2.0),
                pictures: true,
                dry_run: false,
            })
            .unwrap();

        assert_eq!(res.revision, 1);
        assert!(
            res.notes
                .iter()
                .any(|n| n.contains("revision 2") && n.contains("mcp:other")),
            "expected superseded note naming revision 2 and mcp:other, got {:?}",
            res.notes
        );
        // Must NOT present B's live sources, pictures, or B's muted-tone problem as A's!
        assert!(res.sources.is_empty(), "{:?}", res.sources);
        assert!(res.contact_sheet.is_none());
        assert!(
            res.problems
                .iter()
                .all(|p| p.location != "sources.beep.audio.muted"),
            "B's problem leaked into A's reply: {:?}",
            res.problems
        );

        daemon.history.stop();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn apply_checked_reports_iso_pinned_source_deferred_immediately_without_waiting() {
        let daemon = Arc::new(Daemon::default());
        daemon.roots.seed_for_test("/tmp/isocast-pinned-test");
        let base = Setup::from_value(serde_json::json!({
            "version": 1,
            "name": "Pinned",
            "canvas": { "width": 640, "height": 360, "fps": 30 },
            "sources": [{ "id": "bg", "kind": "color", "color": "#111111" }],
            "scenes": [{ "id": "main", "items": [{ "source": "bg", "rect": { "x": 0, "y": 0, "width": 640, "height": 360 } }] }],
            "recording": { "folder": "/tmp/isocast-pinned-test", "program": { "enabled": true, "encoder": { "codec": "hevc" } } }
        }))
        .unwrap();
        let stub = Arc::new(StubEngine {
            pinned: HashSet::from(["bg".to_string()]),
            waited: parking_lot::Mutex::new(Vec::new()),
            on_wait: parking_lot::Mutex::new(None),
        });
        {
            let mut state = daemon.state.lock();
            state.setup = Some(base);
            state.scene = Some("main".into());
            state.engine = Some(stub.clone());
        }

        let res = daemon
            .apply_checked(ApplyCheckedParams {
                revision: None,
                setup: None,
                patch: Some(serde_json::json!({
                    "sources": [{ "id": "bg", "color": "#ff0000" }]
                })),
                message: None,
                by: Some("mcp:test".into()),
                wait_seconds: Some(30.0),
                pictures: false,
                dry_run: false,
            })
            .unwrap();

        assert!(res.applied);
        assert!(!res.timed_out);
        assert!(
            stub.waited.lock().is_empty(),
            "pinned source must not be waited on: {:?}",
            stub.waited.lock()
        );
        assert!(
            res.notes
                .iter()
                .any(|n| n.contains("bg") && n.contains("takes effect when the recording stops")),
            "expected deferred note for pinned source, got {:?}",
            res.notes
        );
    }

    #[test]
    fn contact_sheet_caps_scene_count_lists_omitted_and_bounds_tall_canvas() {
        let daemon = Arc::new(Daemon::default());
        let scenes: Vec<serde_json::Value> = (0..20)
            .map(|i| {
                serde_json::json!({
                    "id": format!("scene-{i:02}"),
                    "items": [{ "source": "bg", "rect": { "x": 0, "y": 0, "width": 360, "height": 8192 } }]
                })
            })
            .collect();
        let setup = Setup::from_value(serde_json::json!({
            "version": 1,
            "name": "Tall Many Scenes",
            "canvas": { "width": 360, "height": 8192, "fps": 30 },
            "sources": [{ "id": "bg", "kind": "color", "color": "#224466" }],
            "scenes": scenes,
            "recording": { "folder": "/tmp/isocast-tall-test", "program": { "enabled": true, "encoder": { "codec": "hevc" } } }
        }))
        .unwrap();
        let ids: Vec<String> = setup.scenes.iter().map(|s| s.id.clone()).collect();
        let sheet = daemon
            .render_contact_sheet(&setup, &ids, Some("scene-19"), None)
            .expect("tall 20-scene contact sheet must render cleanly within bounds");

        assert_eq!(
            sheet.scenes.len(),
            isocast_engine::snapshot::MAX_CONTACT_SHEET_SCENES
        );
        assert_eq!(
            sheet.scenes[0], "scene-19",
            "on-air scene prioritized first"
        );
        assert!(
            u64::from(sheet.width) * u64::from(sheet.height)
                <= isocast_engine::snapshot::MAX_CONTACT_SHEET_PIXELS,
            "sheet {}×{} exceeded budget",
            sheet.width,
            sheet.height
        );
        let note = sheet
            .notes
            .iter()
            .find(|n| n.contains("omitted scenes:"))
            .expect("expected note listing omitted scenes");
        for omitted in ["scene-15", "scene-16", "scene-17", "scene-18"] {
            assert!(note.contains(omitted), "missing {omitted} in {note}");
        }
    }
}
