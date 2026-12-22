//! Default compact MCP server (`isocast mcp`): exposes 7 high-level tools
//! (`overview`, `apply`, `snapshot`, `history`, `search`, `call`, `run`) with
//! compact input schemas, zero output-schema bloat (< 25 KB total tools/list),
//! accurate read-only/destructive annotations, `by="mcp:<client>"` attribution,
//! and concise agent instructions.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use isocast_protocol::agent::MAX_BY_CHARS;
use isocast_protocol::api::{
    ApplyChecked, ApplyCheckedParams, Method, Overview, RpcError, Snapshot, SnapshotParams,
};
use rmcp::ErrorData as McpError;
use rmcp::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, InitializeRequestParams,
    InitializeResult, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
    Tool, ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::client::Client;
use crate::mcp::js::{self, DEFAULT_TIMEOUT_SECONDS, DaemonBridge, MAX_TIMEOUT_SECONDS};
use crate::mcp::search::{self, STREAMING_METHODS};

/// Short server instructions sent during MCP `initialize`.
pub const COMPACT_INSTRUCTIONS: &str = "\
Start with `overview` to see the live setup, scenes, sources, devices, audio levels, and problems in one call. \
For a new stream setup, call `template_apply` first (`call {method:\"template_apply\", params:{template:\"stream-starter\"}}`; `dry_run: true` shows it). \
Change the setup with `apply` (validates, waits for touched sources, and returns a labelled contact sheet of changed scenes). \
Use `run` for multi-step or conditional JavaScript workflows (`await isocast.<method>(params)`, `isocast.wait(...)`). \
Use `search` to find any engine method or Setup field and `call` to invoke a method directly; `snapshot` captures a single scene or source. \
Inspect or revert changes with `history`. \
Never start a recording or stream unless the user explicitly asked.";

#[derive(Clone, Default)]
pub struct CompactServer {
    client_name: Arc<Mutex<Option<String>>>,
}

impl CompactServer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_client_name(&self, name: &str) {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            *self.client_name.lock().unwrap_or_else(|e| e.into_inner()) = Some(trimmed.to_string());
        }
    }

    pub fn caller_by(&self) -> String {
        let name = self
            .client_name
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        format_caller_by(name.as_deref())
    }
}

pub fn format_caller_by(client_name: Option<&str>) -> String {
    let cleaned: String = client_name
        .map(|s| s.chars().filter(|c| !c.is_control()).collect())
        .unwrap_or_default();
    let raw = match cleaned.trim() {
        "" => "mcp".to_string(),
        name => format!("mcp:{name}"),
    };
    raw.chars().take(MAX_BY_CHARS).collect()
}

/// Build the 7 default compact MCP tool definitions (no `output_schema`).
pub fn compact_tools() -> Vec<Tool> {
    vec![
        make_tool(
            "overview",
            "Compact snapshot of everything set up and running: revision, state, scene on air, \
             scenes with item ids, sources with run state/errors/fps/levels, connected devices, \
             permissions, outputs, and actionable problems with fixes.",
            json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
            ToolAnnotations::new()
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool(
            "apply",
            "Apply a setup change (`patch` JSON merge patch or full `setup`), wait event-driven \
             for touched sources to open or fail, inspect levels and problems, and return a \
             labelled contact sheet image of changed scenes (all scenes on canvas change). \
             Refused changes fail loudly naming each problem's path and valid options.",
            json!({
                "type": "object",
                "properties": {
                    "patch": {
                        "type": "object",
                        "description": "JSON merge patch (sources/scenes/items merge by id; {id,remove:true} deletes). Empty engine uses starter defaults. Shapes: source {id,kind:\"color\"|\"text\"|\"image\"|\"media\"|\"display\"|\"camera\"|\"microphone\"|\"tone\",...} (media {files:[path],loop}); hear a source by adding its id to recording.program.audio; scene item {id,source|content,rect:{x,y,width,height},fit?,style?,visible?}; style {opacity,radius,background,border,shadow:{blur,color}}; text content {kind:\"text\",text,size,color,font}. Use `search` for other Setup fields."
                    },
                    "setup": {
                        "type": "object",
                        "description": "Whole setup document replacing the live setup."
                    },
                    "revision": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Expected live revision. Omit to apply on the current revision (retrying if it moved concurrently)."
                    },
                    "message": {
                        "type": "string",
                        "maxLength": 500,
                        "description": "Short reason for the change, recorded in history."
                    },
                    "wait_seconds": {
                        "type": "number",
                        "minimum": 0,
                        "maximum": 60,
                        "description": "Seconds to wait for touched sources to reach running or failed (default 8)."
                    },
                    "pictures": {
                        "type": "boolean",
                        "description": "Return a labelled contact sheet PNG of changed scenes (default true)."
                    },
                    "dry_run": {
                        "type": "boolean",
                        "description": "Validate and compute the diff without applying (default false)."
                    }
                },
                "additionalProperties": false
            }),
            ToolAnnotations::new()
                .read_only(false)
                .destructive(false)
                .idempotent(false)
                .open_world(false),
        ),
        make_tool(
            "snapshot",
            "Capture one PNG frame of a scene, source (or quick source like `test-pattern`), \
             program, or Studio Mode preview without disturbing what is on air.",
            json!({
                "type": "object",
                "properties": {
                    "source": {
                        "type": "string",
                        "description": "Source id in the live setup, or a quick source like `test-pattern`."
                    },
                    "scene": {
                        "type": "string",
                        "description": "Scene id to render (even if off air). Omit both source and scene for the program."
                    },
                    "preview": {
                        "type": "boolean",
                        "description": "Capture the Studio Mode preview scene (default false)."
                    },
                    "width": {
                        "type": "integer",
                        "minimum": 16,
                        "description": "Scale down to at most this many pixels wide (default 1280)."
                    }
                },
                "additionalProperties": false
            }),
            ToolAnnotations::new()
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool(
            "history",
            "Inspect or revert setup history in one tool: `list` versions, `diff` two versions \
             (or a version against live), `restore` a version (optionally dry_run or filtered to \
             specific sources/scenes), create a named `checkpoint`, or `undo` steps back.",
            json!({
                "type": "object",
                "required": ["action"],
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["list", "diff", "restore", "checkpoint", "undo"],
                        "description": "History operation to perform."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "For `list`: max versions to return (default 50)."
                    },
                    "before": {
                        "type": "string",
                        "description": "For `list`: pagination cursor (version id)."
                    },
                    "collection": {
                        "type": "string",
                        "description": "For `list`: scene collection id."
                    },
                    "from": {
                        "type": "string",
                        "description": "For `diff` (required): starting version id."
                    },
                    "to": {
                        "type": "string",
                        "description": "For `diff`: ending version id (omit to diff against the live setup)."
                    },
                    "version": {
                        "type": "string",
                        "description": "For `restore` (required): version id to restore."
                    },
                    "revision": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "For `restore`: expected live revision."
                    },
                    "dry_run": {
                        "type": "boolean",
                        "description": "For `restore`: preview changes without applying."
                    },
                    "only": {
                        "type": "object",
                        "description": "For `restore`: restore only selected `{sources?: string[], scenes?: string[]}`.",
                        "properties": {
                            "sources": { "type": "array", "items": { "type": "string" } },
                            "scenes": { "type": "array", "items": { "type": "string" } }
                        },
                        "additionalProperties": false
                    },
                    "name": {
                        "type": "string",
                        "description": "For `checkpoint` (required): checkpoint label."
                    },
                    "note": {
                        "type": "string",
                        "description": "For `checkpoint`: optional note."
                    },
                    "steps": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "For `undo`: number of versions to step back (default 1)."
                    },
                    "expected": {
                        "type": "string",
                        "description": "For `undo`/`restore`: newest version id from `list`. Refuses if another edit landed since; required to undo another caller's edit."
                    }
                },
                "additionalProperties": false
            }),
            ToolAnnotations::new()
                .read_only(false)
                .destructive(false)
                .idempotent(false)
                .open_world(false),
        ),
        make_tool(
            "search",
            "Search Isocast engine methods, Setup schema fields (with patch examples), and \
             TypeScript types from OpenRPC (for `apply`, `call`, or `run`).",
            json!({
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Keywords matching method names, Setup fields, or types (omit to list methods)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 100,
                        "description": "Max hits per section (default 15)."
                    },
                    "offset": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Pagination offset for methods, fields, and types (default 0)."
                    }
                },
                "additionalProperties": false
            }),
            ToolAnnotations::new()
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool(
            "call",
            "Call any engine JSON-RPC method by name (`search` finds methods; `status` is compact \
             by default, pass `params:{detail:true}` for full counters). Never call `start` or \
             `stream_start` unless the user explicitly asked.",
            json!({
                "type": "object",
                "required": ["method"],
                "properties": {
                    "method": {
                        "type": "string",
                        "description": "Engine method name in snake_case (e.g. `template_apply`, `switch_scene`, `doctor`)."
                    },
                    "params": {
                        "type": "object",
                        "description": "Parameters object for that method, if any."
                    }
                },
                "additionalProperties": false
            }),
            ToolAnnotations::new()
                .read_only(false)
                .destructive(true)
                .idempotent(false)
                .open_world(true),
        ),
        make_tool(
            "run",
            "Run sandboxed JS (`await isocast.<method>(params)`, `console.log`, `return`). Wait \
             with `isocast.wait({source|sources, state?})` or `isocast.wait({event, match?})`. \
             Events: started, stopped, take_finished, scene_changed, setup_changed, \
             source_changed, stream, replay, warning, levels. No fs/net/env access.",
            json!({
                "type": "object",
                "required": ["code"],
                "properties": {
                    "code": {
                        "type": "string",
                        "description": "JavaScript body (top-level `await` and `return` supported)."
                    },
                    "timeout_seconds": {
                        "type": "number",
                        "minimum": 0.1,
                        "maximum": 300,
                        "description": "Wall-clock timeout in seconds (default 60, max 300)."
                    }
                },
                "additionalProperties": false
            }),
            ToolAnnotations::new()
                .read_only(false)
                .destructive(true)
                .idempotent(false)
                .open_world(true),
        ),
    ]
}

fn make_tool(
    name: &'static str,
    description: &'static str,
    schema: Value,
    annotations: ToolAnnotations,
) -> Tool {
    let map = schema
        .as_object()
        .cloned()
        .expect("tool input schema must be a JSON object");
    Tool::new(name, description, Arc::new(map)).with_annotations(annotations)
}

impl ServerHandler for CompactServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(rmcp::model::Implementation::new(
                "isocast",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(COMPACT_INSTRUCTIONS)
    }

    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, McpError> {
        self.set_client_name(&request.client_info.name);
        isocast_client::set_default_by(self.caller_by());
        context.peer.set_peer_info(request.clone());
        self.negotiate_initialize(&request)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(compact_tools()))
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        compact_tools().into_iter().find(|t| t.name == name)
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let args = Value::Object(request.arguments.unwrap_or_default());
        let outcome = match request.name.as_ref() {
            "overview" => self.handle_overview(args).await,
            "apply" => self.handle_apply(args).await,
            "snapshot" => self.handle_snapshot(args).await,
            "history" => self.handle_history(args).await,
            "search" => self.handle_search(args),
            "call" => self.handle_call(args).await,
            "run" => self.handle_run(args, context).await,
            other => {
                return Err(McpError::invalid_params(
                    format!(
                        "unknown tool `{other}`; available tools: overview, apply, snapshot, \
                         history, search, call, run"
                    ),
                    None,
                ));
            }
        };
        let result = match outcome {
            Ok(ok) => ok,
            Err(msg) => CallToolResult::error(vec![ContentBlock::text(msg)]),
        };
        Ok(result.into())
    }
}

impl CompactServer {
    async fn handle_overview(&self, args: Value) -> Result<CallToolResult, String> {
        reject_unknown_keys(&args, &[])?;
        let ov: Overview = tokio::task::spawn_blocking(|| {
            let mut client = Client::connect_or_launch()?;
            client.call(Method::Overview)
        })
        .await
        .map_err(|e| format!("{e}"))?
        .map_err(|e| format!("{e:#}"))?;
        let text = serde_json::to_string(&ov).map_err(|e| e.to_string())?;
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }

    async fn handle_apply(&self, args: Value) -> Result<CallToolResult, String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            #[serde(default)]
            patch: Option<Value>,
            #[serde(default)]
            setup: Option<Value>,
            #[serde(default)]
            revision: Option<u64>,
            #[serde(default)]
            message: Option<String>,
            #[serde(default)]
            wait_seconds: Option<f64>,
            #[serde(default = "default_true")]
            pictures: bool,
            #[serde(default)]
            dry_run: bool,
        }
        let params: Params = parse_args(&args)?;
        if params.setup.is_some() == params.patch.is_some() {
            return Err(
                "give either `patch` (a JSON merge patch) or `setup` (a whole setup), not both \
                 or neither"
                    .into(),
            );
        }
        let by = self.caller_by();
        let req = ApplyCheckedParams {
            revision: params.revision,
            setup: params.setup,
            patch: params.patch,
            message: params.message,
            by: Some(by.clone()),
            wait_seconds: params.wait_seconds,
            pictures: params.pictures,
            dry_run: params.dry_run,
        };
        let res: ApplyChecked = tokio::task::spawn_blocking(move || {
            let mut client = Client::connect_or_launch()?;
            client.set_by(&by);
            client.call(Method::ApplyChecked(Box::new(req)))
        })
        .await
        .map_err(|e| format!("{e}"))?
        .map_err(|e| format!("{e:#}"))?;

        let mut blocks = Vec::new();
        let mut val = serde_json::to_value(&res).map_err(|e| e.to_string())?;
        let image_b64 = extract_contact_sheet_image(&mut val);
        blocks.push(ContentBlock::text(
            serde_json::to_string(&val).map_err(|e| e.to_string())?,
        ));
        if let Some(b64) = image_b64 {
            blocks.push(ContentBlock::image(b64, "image/png"));
        }
        Ok(CallToolResult::success(blocks))
    }

    async fn handle_snapshot(&self, args: Value) -> Result<CallToolResult, String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            #[serde(default)]
            source: Option<String>,
            #[serde(default)]
            scene: Option<String>,
            #[serde(default)]
            preview: bool,
            #[serde(default)]
            width: Option<u32>,
        }
        let params: Params = parse_args(&args)?;
        let req = SnapshotParams {
            source: params.source,
            scene: params.scene,
            preview: params.preview,
            width: Some(params.width.unwrap_or(1280)),
        };
        let snapshot: Snapshot = tokio::task::spawn_blocking(move || {
            let mut client = Client::connect_or_launch()?;
            client.call(Method::Snapshot(req))
        })
        .await
        .map_err(|e| format!("{e}"))?
        .map_err(|e| format!("{e:#}"))?;
        let of = match (&snapshot.source, &snapshot.scene) {
            (Some(source), _) => format!("source {source}"),
            (None, Some(scene)) => format!("scene {scene}"),
            (None, None) => "program".to_string(),
        };
        let mut caption = format!("{of} at {}×{}", snapshot.width, snapshot.height);
        if !snapshot.notes.is_empty() {
            caption.push_str("\nNotes:");
            for note in &snapshot.notes {
                caption.push_str("\n- ");
                caption.push_str(note);
            }
        }
        Ok(CallToolResult::success(vec![
            ContentBlock::text(caption),
            ContentBlock::image(snapshot.png_base64, "image/png"),
        ]))
    }

    async fn handle_history(&self, args: Value) -> Result<CallToolResult, String> {
        let by = self.caller_by();
        let (method, mut params) = build_history_rpc(&args)?;
        let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
            let mut client = Client::connect_or_launch().map_err(|e| format!("{e:#}"))?;
            client.set_by(&by);

            // Safe agent undo: when `expected` is omitted on `history_undo`, check
            // whether the newest version was made by this same MCP client. Never
            // accidentally undo a person's (or another agent's) newer edit!
            if method == "history_undo" {
                let has_expected = params
                    .as_ref()
                    .and_then(|p| p.get("expected"))
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                if !has_expected {
                    let list = client
                        .call_value("history_list", Some(json!({ "limit": 20 })))
                        .map_err(|e| format_history_error("history_list", e))?;
                    if let Some(latest_id) = check_undo_ownership(&list, &by)? {
                        let map = params
                            .get_or_insert_with(|| Value::Object(Map::new()))
                            .as_object_mut()
                            .expect("history_undo params is an object");
                        map.insert("expected".into(), Value::String(latest_id));
                    }
                }
            }

            let mut val = client
                .call_value(method, params)
                .map_err(|e| format_history_error(method, e))?;

            if method == "history_list" {
                mark_mine_versions(&mut val, &by);
            }
            Ok(val)
        })
        .await
        .map_err(|e| format!("{e}"))??;

        Ok(CallToolResult::success(vec![ContentBlock::text(
            serde_json::to_string(&res).map_err(|e| e.to_string())?,
        )]))
    }

    fn handle_search(&self, args: Value) -> Result<CallToolResult, String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            #[serde(default)]
            query: Option<String>,
            #[serde(default)]
            limit: Option<usize>,
            #[serde(default)]
            offset: Option<usize>,
        }
        let params: Params = parse_args(&args)?;
        let limit = params.limit.unwrap_or(15);
        let offset = params.offset.unwrap_or(0);
        let found = search::search(params.query.as_deref(), limit, offset);
        let text = serde_json::to_string(&found).map_err(|e| e.to_string())?;
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }

    async fn handle_call(&self, args: Value) -> Result<CallToolResult, String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            method: String,
            #[serde(default)]
            params: Option<Value>,
        }
        let params: Params = parse_args(&args)?;
        let method = params.method.trim().to_string();
        if method.is_empty() {
            return Err("method: give an engine method name (use `search` to find one)".into());
        }
        if STREAMING_METHODS.contains(&method.as_str()) {
            return Err(format!(
                "`{method}` opens a streaming connection and cannot be invoked through `call`; \
                 use `run` with `isocast.wait(...)` for events or `snapshot`/`frame` for pictures"
            ));
        }
        let by = self.caller_by();
        let rpc_params = params.params;
        let mut val = tokio::task::spawn_blocking(move || -> Result<Value, String> {
            let mut client = Client::connect_or_launch().map_err(|e| format!("{e:#}"))?;
            client.set_by(&by);
            call_engine_for_mcp(&mut client, &method, rpc_params, None)
        })
        .await
        .map_err(|e| format!("{e}"))??;

        value_to_tool_result(&mut val)
    }

    async fn handle_run(
        &self,
        args: Value,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            code: String,
            #[serde(default)]
            timeout_seconds: Option<f64>,
        }
        let params: Params = parse_args(&args)?;
        let timeout_secs = params.timeout_seconds.unwrap_or(DEFAULT_TIMEOUT_SECONDS);
        if !timeout_secs.is_finite() || timeout_secs <= 0.0 || timeout_secs > MAX_TIMEOUT_SECONDS {
            return Err(format!(
                "timeout_seconds: must be between 0.1 and {MAX_TIMEOUT_SECONDS} (got {timeout_secs})"
            ));
        }
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_watcher = cancel.clone();
        let ct = context.ct.clone();
        let cancel_task = tokio::spawn(async move {
            ct.cancelled().await;
            cancel_watcher.store(true, Ordering::SeqCst);
        });

        let bridge = Arc::new(DaemonBridge {
            by: self.caller_by(),
        });
        let code = params.code;
        let timeout = Duration::from_secs_f64(timeout_secs);
        let cancel_run = cancel.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            js::execute_script(&code, timeout, cancel_run, bridge)
        })
        .await
        .map_err(|e| format!("{e}"))?;

        cancel_task.abort();

        match outcome {
            Ok(output) => {
                let mut val = serde_json::to_value(&output).map_err(|e| e.to_string())?;
                value_to_tool_result(&mut val)
            }
            Err(err) => Err(err.to_string()),
        }
    }
}

/// Convert `history` tool arguments into the exact `(method_name, params)` RPC
/// specified by the 0.0.12 contract.
pub(crate) fn build_history_rpc(args: &Value) -> Result<(&'static str, Option<Value>), String> {
    let Some(obj) = args.as_object() else {
        return Err("history arguments must be a JSON object".into());
    };
    let action = obj.get("action").and_then(Value::as_str).ok_or_else(|| {
        "action: required; valid actions: list, diff, restore, checkpoint, undo".to_string()
    })?;
    match action {
        "list" => {
            reject_unknown_keys(args, &["action", "limit", "before", "collection"])?;
            let mut out = Map::new();
            for k in ["limit", "before", "collection"] {
                if let Some(v) = obj.get(k)
                    && !v.is_null()
                {
                    out.insert(k.into(), v.clone());
                }
            }
            Ok((
                "history_list",
                (!out.is_empty()).then_some(Value::Object(out)),
            ))
        }
        "diff" => {
            reject_unknown_keys(args, &["action", "from", "to"])?;
            let from = obj
                .get("from")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "from: required for history action `diff`".to_string())?;
            let mut out = Map::new();
            out.insert("from".into(), Value::String(from.to_string()));
            if let Some(to) = obj.get("to")
                && !to.is_null()
            {
                out.insert("to".into(), to.clone());
            }
            Ok(("history_diff", Some(Value::Object(out))))
        }
        "restore" => {
            reject_unknown_keys(
                args,
                &[
                    "action", "version", "expected", "revision", "dry_run", "only",
                ],
            )?;
            let version = obj
                .get("version")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "version: required for history action `restore`".to_string())?;
            let mut out = Map::new();
            out.insert("version".into(), Value::String(version.to_string()));
            for k in ["expected", "revision", "dry_run", "only"] {
                if let Some(v) = obj.get(k)
                    && !v.is_null()
                {
                    out.insert(k.into(), v.clone());
                }
            }
            Ok(("history_restore", Some(Value::Object(out))))
        }
        "checkpoint" => {
            reject_unknown_keys(args, &["action", "name", "note"])?;
            let name = obj
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "name: required for history action `checkpoint`".to_string())?;
            let mut out = Map::new();
            out.insert("name".into(), Value::String(name.to_string()));
            if let Some(note) = obj.get("note")
                && !note.is_null()
            {
                out.insert("note".into(), note.clone());
            }
            Ok(("history_checkpoint", Some(Value::Object(out))))
        }
        "undo" => {
            reject_unknown_keys(args, &["action", "steps", "expected"])?;
            let mut out = Map::new();
            for k in ["steps", "expected"] {
                if let Some(v) = obj.get(k)
                    && !v.is_null()
                {
                    out.insert(k.into(), v.clone());
                }
            }
            Ok((
                "history_undo",
                (!out.is_empty()).then_some(Value::Object(out)),
            ))
        }
        other => Err(format!(
            "action: unknown action {other:?}; valid: list, diff, restore, checkpoint, undo"
        )),
    }
}

fn format_history_error(method: &str, err: anyhow::Error) -> String {
    if err
        .downcast_ref::<isocast_client::DaemonError>()
        .is_some_and(|e| {
            e.code() == RpcError::METHOD_NOT_FOUND
                || (e.code() == RpcError::INVALID_REQUEST
                    && e.to_string().contains("unknown variant"))
        })
    {
        format!(
            "history is not available on this engine build yet (engine does not \
             implement `{method}`)"
        )
    } else {
        format!("{err:#}")
    }
}

/// Annotate every version in a `history_list` response with `mine: true|false`
/// depending on whether `by` matches the calling MCP client.
pub(crate) fn mark_mine_versions(list: &mut Value, caller_by: &str) {
    if let Some(versions) = list.get_mut("versions").and_then(Value::as_array_mut) {
        for v in versions {
            if let Some(obj) = v.as_object_mut() {
                let is_mine = obj.get("by").and_then(Value::as_str) == Some(caller_by);
                obj.insert("mine".into(), Value::Bool(is_mine));
            }
        }
    }
}

/// Guard `history { action: "undo" }` when `expected` is omitted:
/// - If the newest version was made by `caller_by`, return `Ok(Some(latest_id))`
///   so the caller passes `expected` atomically (closing any concurrent edit race).
/// - If the newest version was made by someone else, refuse with who made it,
///   when, its summary/message and id, how to undo it anyway (`expected`), and
///   how to restore only this client's own change instead.
pub(crate) fn check_undo_ownership(
    list: &Value,
    caller_by: &str,
) -> Result<Option<String>, String> {
    let Some(versions) = list.get("versions").and_then(Value::as_array) else {
        return Ok(None);
    };
    let Some(latest) = versions.first() else {
        return Ok(None);
    };
    let latest_id = latest
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let latest_by = latest
        .get("by")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    if latest_by == caller_by {
        return Ok((!latest_id.is_empty()).then_some(latest_id));
    }
    let at = latest
        .get("at")
        .and_then(Value::as_str)
        .unwrap_or("unknown time");
    let msg = latest
        .get("message")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let summary: Vec<&str> = latest
        .get("summary")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let desc = match (msg, summary.is_empty()) {
        (Some(m), false) => format!("{m} ({})", summary.join("; ")),
        (Some(m), true) => m.to_string(),
        (None, false) => summary.join("; "),
        (None, true) => "no summary".to_string(),
    };
    let own_hint = versions
        .iter()
        .position(|v| v.get("by").and_then(Value::as_str) == Some(caller_by))
        .map(|mine_idx| {
            let mine_id = versions[mine_idx]
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if let Some(before_mine) = versions.get(mine_idx + 1).and_then(|v| v.get("id")).and_then(Value::as_str) {
                format!(
                    "Or inspect your last edit ({mine_id}) with `history {{\"action\":\"diff\",\"from\":{before_mine:?},\"to\":{mine_id:?}}}` and restore only those items with `history {{\"action\":\"restore\",\"version\":{before_mine:?},\"expected\":{latest_id:?},\"only\":{{\"sources\":[...],\"scenes\":[...]}}}}`."
                )
            } else {
                format!(
                    "Or restore only the sources/scenes you touched with `history {{\"action\":\"restore\",\"version\":\"<prior-id>\",\"expected\":{latest_id:?},\"only\":{{\"sources\":[...],\"scenes\":[...]}}}}`."
                )
            }
        })
        .unwrap_or_else(|| {
            format!(
                "Or restore only specific sources/scenes with `history {{\"action\":\"restore\",\"version\":\"<id>\",\"expected\":{latest_id:?},\"only\":{{\"sources\":[...],\"scenes\":[...]}}}}`."
            )
        });

    Err(format!(
        "refused undo: newest version {latest_id:?} was made by {latest_by:?} at {at} ({desc}), \
         not by {caller_by:?}. To undo it anyway, pass `history {{\"action\":\"undo\",\"expected\":{latest_id:?}}}`. {own_hint}"
    ))
}

/// Methods that decide who or what may control the engine, or publish
/// something. With `--tools all` each is its own tool, with its own approval;
/// behind `call` and `run`, one approval would cover them all.
const PERSON_ONLY: &[&str] = &[
    "remote_enable",
    "remote_pair_begin",
    "remote_pair_finish",
    "websocket_enable",
    "folder_roots_set",
    "plugin_add",
    "plugin_set_enabled",
];

fn check_agent_may_call(method: &str, params: Option<&Value>) -> Result<(), String> {
    let submits =
        method == "bug_report" && params.and_then(|p| p.get("submit")) == Some(&Value::Bool(true));
    if PERSON_ONLY.contains(&method) || submits {
        return Err(format!(
            "`{method}`{} is a person's decision, so it isn't available here. Ask them to do it \
             in Isocast or with the `isocast` command, or to start this server with \
             `isocast mcp --tools all`, where it is a tool of its own",
            if submits { " with submit" } else { "" }
        ));
    }
    Ok(())
}

/// Shared MCP RPC call wrapper for `call` and `run`: makes `status` compact by
/// default unless `{ detail: true }` is passed.
pub(crate) fn call_engine_for_mcp(
    client: &mut Client,
    method: &str,
    mut params: Option<Value>,
    deadline: Option<std::time::Instant>,
) -> Result<Value, String> {
    check_agent_may_call(method, params.as_ref())?;
    // An agent signs as itself (the envelope's label), never as someone else.
    if matches!(method, "apply" | "apply_checked")
        && let Some(Value::Object(fields)) = &mut params
    {
        fields.remove("by");
    }
    if method == "status" {
        let mut detail = false;
        if let Some(p) = &params
            && !p.is_null()
        {
            reject_unknown_keys(p, &["detail"])?;
            if let Some(d) = p.get("detail") {
                detail = d
                    .as_bool()
                    .ok_or_else(|| "detail: expected boolean".to_string())?;
            }
        }
        let full = match deadline {
            Some(d) => client.call_value_until("status", None, d),
            None => client.call_value("status", None),
        }
        .map_err(|e| format!("{e:#}"))?;
        return Ok(if detail {
            full
        } else {
            compact_status_value(full)
        });
    }
    match deadline {
        Some(d) => client.call_value_until(method, params, d),
        None => client.call_value(method, params),
    }
    .map_err(|e| format!("{e:#}"))
}

/// Condense daemon `Status` (which includes ~7.5 KB of internal governor,
/// machine profile, and per-source counters) into a short MCP summary. Callers
/// pass `status({ detail: true })` for the full daemon `Status`.
pub(crate) fn compact_status_value(full: Value) -> Value {
    let Some(obj) = full.as_object() else {
        return full;
    };
    let mut out = Map::new();
    for key in [
        "state",
        "finalizing",
        "scene",
        "preview",
        "session",
        "collection",
        "profile",
        "revision",
        "last_error",
        "load_warning",
        "history_error",
    ] {
        if let Some(v) = obj.get(key)
            && !v.is_null()
        {
            out.insert(key.into(), v.clone());
        }
    }
    if let Some(cues) = obj.get("cues").and_then(Value::as_object) {
        let mut summary = cues.clone();
        if let Some(next) = summary.get_mut("next").and_then(Value::as_object_mut) {
            next.retain(|k, _| matches!(k.as_str(), "id" | "words" | "problem" | "by"));
        }
        out.insert("cues".into(), Value::Object(summary));
    }
    if let Some(cover) = obj.get("cover").and_then(Value::as_object)
        && cover.get("on") == Some(&Value::Bool(true))
    {
        let mut summary = cover.clone();
        summary.retain(|k, _| matches!(k.as_str(), "on" | "since" | "reason" | "by"));
        out.insert("cover".into(), Value::Object(summary));
    }
    if let Some(files) = obj.get("files").and_then(Value::as_array)
        && !files.is_empty()
    {
        out.insert("files".into(), Value::Array(files.clone()));
    }
    if let Some(live) = obj.get("live").and_then(Value::as_object) {
        let mut compact_live = Map::new();
        for k in ["elapsed_seconds", "paused", "paused_seconds"] {
            if let Some(v) = live.get(k) {
                compact_live.insert(k.into(), v.clone());
            }
        }
        if let Some(files) = live.get("files").and_then(Value::as_array) {
            let short_files: Vec<Value> = files
                .iter()
                .map(|f| {
                    json!({
                        "source": f.get("source"),
                        "frames": f.get("frames"),
                        "dropped_frames": f.get("dropped_frames"),
                    })
                })
                .collect();
            compact_live.insert("files".into(), Value::Array(short_files));
        }
        out.insert("live".into(), Value::Object(compact_live));
    }
    let compact_streams = |key: &str, out: &mut Map<String, Value>| {
        if let Some(list) = obj.get(key).and_then(Value::as_array)
            && !list.is_empty()
        {
            let short: Vec<Value> = list
                .iter()
                .map(|s| {
                    let mut m = Map::new();
                    for f in [
                        "id",
                        "canvas",
                        "service",
                        "enabled",
                        "state",
                        "key_set",
                        "last_error",
                        "vod_warning",
                    ] {
                        if let Some(v) = s.get(f)
                            && !v.is_null()
                        {
                            m.insert(f.into(), v.clone());
                        }
                    }
                    Value::Object(m)
                })
                .collect();
            out.insert(key.into(), Value::Array(short));
        }
    };
    compact_streams("streams", &mut out);
    compact_streams("vertical_streams", &mut out);
    if let Some(last) = obj.get("last").and_then(Value::as_object) {
        let mut short_last = Map::new();
        for k in ["folder", "duration_seconds", "warnings", "errors"] {
            if let Some(v) = last.get(k) {
                short_last.insert(k.into(), v.clone());
            }
        }
        if let Some(files) = last.get("files").and_then(Value::as_array) {
            let short_files: Vec<Value> = files
                .iter()
                .map(|f| {
                    json!({
                        "source": f.get("source"),
                        "path": f.get("path"),
                        "frames": f.get("frames"),
                        "dropped_frames": f.get("dropped_frames"),
                    })
                })
                .collect();
            short_last.insert("files".into(), Value::Array(short_files));
        }
        out.insert("last".into(), Value::Object(short_last));
    }
    if let Some(sf) = obj.get("setup_file").and_then(Value::as_object)
        && (sf.get("load_error").is_some() || sf.get("save_error").is_some())
    {
        out.insert("setup_file".into(), Value::Object(sf.clone()));
    }
    out.insert("detail_available".into(), Value::Bool(true));
    Value::Object(out)
}

fn value_to_tool_result(val: &mut Value) -> Result<CallToolResult, String> {
    let mut images: Vec<(String, &'static str)> = Vec::new();
    // Extract direct or nested (e.g. inside `run`'s `{ result: ... }`) image blobs
    // so vision models see real images instead of giant base64 text walls.
    extract_images_from_value(val, &mut images);
    if let Some(inner) = val.get_mut("result") {
        extract_images_from_value(inner, &mut images);
    }
    let mut blocks = vec![ContentBlock::text(
        serde_json::to_string(val).map_err(|e| e.to_string())?,
    )];
    for (b64, mime) in images {
        blocks.push(ContentBlock::image(b64, mime));
    }
    Ok(CallToolResult::success(blocks))
}

fn extract_contact_sheet_image(val: &mut Value) -> Option<String> {
    let sheet = val.get_mut("contact_sheet")?.as_object_mut()?;
    let b64 = sheet.remove("png_base64")?.as_str()?.to_string();
    Some(b64)
}

fn extract_images_from_value(val: &mut Value, out: &mut Vec<(String, &'static str)>) {
    if let Some(b64) = extract_contact_sheet_image(val) {
        out.push((b64, "image/png"));
    }
    let Some(obj) = val.as_object_mut() else {
        return;
    };
    if let Some(Value::String(b64)) = obj.get("png_base64").cloned()
        && !b64.is_empty()
    {
        obj.remove("png_base64");
        out.push((b64, "image/png"));
    }
    if let Some(Value::String(b64)) = obj.get("jpeg_base64").cloned()
        && !b64.is_empty()
    {
        obj.remove("jpeg_base64");
        out.push((b64, "image/jpeg"));
    }
}

fn parse_args<T: for<'de> Deserialize<'de>>(args: &Value) -> Result<T, String> {
    isocast_protocol::located::from_value(args).map_err(|err| err.to_string())
}

fn reject_unknown_keys(args: &Value, allowed: &[&str]) -> Result<(), String> {
    let Some(obj) = args.as_object() else {
        return Ok(());
    };
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            if allowed.is_empty() {
                return Err(format!(
                    "unknown parameter `{key}`; this tool takes no parameters"
                ));
            }
            return Err(format!(
                "unknown parameter `{key}`; valid parameters: {}",
                allowed.join(", ")
            ));
        }
    }
    Ok(())
}

fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_tools_list_is_compact_under_25kb_without_output_schemas() {
        let tools = compact_tools();
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
        assert_eq!(
            names,
            vec![
                "overview", "apply", "snapshot", "history", "search", "call", "run"
            ]
        );
        for tool in &tools {
            assert!(
                tool.output_schema.is_none(),
                "tool {} must not emit large output_schema",
                tool.name
            );
            assert!(
                tool.annotations.is_some(),
                "tool {} must set annotations",
                tool.name
            );
        }
        let by_name = |n: &str| tools.iter().find(|t| t.name == n).unwrap();
        assert_eq!(
            by_name("overview")
                .annotations
                .as_ref()
                .unwrap()
                .read_only_hint,
            Some(true)
        );
        assert_eq!(
            by_name("snapshot")
                .annotations
                .as_ref()
                .unwrap()
                .read_only_hint,
            Some(true)
        );
        assert_eq!(
            by_name("search")
                .annotations
                .as_ref()
                .unwrap()
                .read_only_hint,
            Some(true)
        );
        assert_eq!(
            by_name("call")
                .annotations
                .as_ref()
                .unwrap()
                .destructive_hint,
            Some(true)
        );
        assert_eq!(
            by_name("run")
                .annotations
                .as_ref()
                .unwrap()
                .destructive_hint,
            Some(true)
        );
        assert_eq!(
            by_name("apply")
                .annotations
                .as_ref()
                .unwrap()
                .destructive_hint,
            Some(false)
        );

        // Check `apply.patch` description <= 600 bytes with core shapes.
        let patch_desc = by_name("apply").input_schema["properties"]["patch"]["description"]
            .as_str()
            .unwrap();
        assert!(
            patch_desc.len() <= 600,
            "apply.patch description must be <= 600 bytes, got {}",
            patch_desc.len()
        );
        assert!(
            patch_desc.contains("rect")
                && patch_desc.contains("style")
                && patch_desc.contains("text")
        );

        // Check `run` lists useful `isocast.wait` event names.
        let run_desc = by_name("run").description.as_deref().unwrap();
        assert!(
            run_desc.contains("stopped")
                && run_desc.contains("scene_changed")
                && run_desc.contains("source_changed")
        );

        let list = ListToolsResult::with_all_items(tools);
        let serialized = serde_json::to_vec(&list).unwrap();
        assert!(
            serialized.len() < 9 * 1024,
            "default tools/list must be under 9 KB, got {} bytes",
            serialized.len()
        );
    }

    #[test]
    fn history_tool_routes_all_five_actions_and_validates_params() {
        let (m, p) = build_history_rpc(&json!({ "action": "list", "limit": 10 })).unwrap();
        assert_eq!(m, "history_list");
        assert_eq!(p.unwrap()["limit"], 10);

        let (m, p) = build_history_rpc(&json!({ "action": "diff", "from": "v1" })).unwrap();
        assert_eq!(m, "history_diff");
        assert_eq!(p.unwrap(), json!({ "from": "v1" }));

        let (m, p) = build_history_rpc(&json!({
            "action": "restore",
            "version": "v2",
            "expected": "v5",
            "dry_run": true,
            "only": { "scenes": ["main"] }
        }))
        .unwrap();
        assert_eq!(m, "history_restore");
        let p = p.unwrap();
        assert_eq!(p["version"], "v2");
        assert_eq!(p["expected"], "v5");

        let (m, p) =
            build_history_rpc(&json!({ "action": "checkpoint", "name": "before show" })).unwrap();
        assert_eq!(m, "history_checkpoint");
        assert_eq!(p.unwrap()["name"], "before show");

        let (m, p) =
            build_history_rpc(&json!({ "action": "undo", "steps": 2, "expected": "v9" })).unwrap();
        assert_eq!(m, "history_undo");
        let p = p.unwrap();
        assert_eq!(p["steps"], 2);
        assert_eq!(p["expected"], "v9");

        let (m, p) = build_history_rpc(&json!({ "action": "undo" })).unwrap();
        assert_eq!(m, "history_undo");
        assert!(p.is_none());

        // Missing required arg or unknown action errors cleanly.
        assert!(build_history_rpc(&json!({ "action": "diff" })).is_err());
        assert!(build_history_rpc(&json!({ "action": "bogus" })).is_err());
        assert!(build_history_rpc(&json!({ "action": "undo", "bogus": 1 })).is_err());
    }

    #[test]
    fn history_list_marks_mine_and_undo_guard_blocks_other_callers_edit() {
        let mut list = json!({
            "versions": [
                {
                    "id": "v3",
                    "at": "2026-12-22T04:00:00Z",
                    "by": "app",
                    "message": "Muted mic",
                    "summary": ["Mic (mic): mute off → on"]
                },
                {
                    "id": "v2",
                    "at": "2026-12-22T03:59:00Z",
                    "by": "mcp:opencode",
                    "message": "Added title",
                    "summary": ["Live (live): added item title"]
                },
                {
                    "id": "v1",
                    "at": "2026-12-22T03:58:00Z",
                    "by": "mcp:opencode",
                    "message": "Initial",
                    "summary": ["Initial setup"]
                }
            ]
        });
        mark_mine_versions(&mut list, "mcp:opencode");
        assert_eq!(list["versions"][0]["mine"], false);
        assert_eq!(list["versions"][1]["mine"], true);

        let err = check_undo_ownership(&list, "mcp:opencode").unwrap_err();
        assert!(err.contains("app"), "{err}");
        assert!(err.contains("2026-12-22T04:00:00Z"), "{err}");
        assert!(err.contains("Muted mic"), "{err}");
        assert!(err.contains("v3"), "{err}");
        assert!(err.contains("\"expected\":\"v3\""), "{err}");
        assert!(err.contains("\"restore\""), "{err}");

        // When newest IS ours, returns Some(latest_id) to stamp `expected`.
        let mine_list = json!({ "versions": [list["versions"][1].clone()] });
        assert_eq!(
            check_undo_ownership(&mine_list, "mcp:opencode")
                .unwrap()
                .as_deref(),
            Some("v2")
        );
    }

    #[test]
    fn compact_status_strips_internal_counters_and_marks_detail_available() {
        let full = json!({
            "state": "idle",
            "scene": "live",
            "revision": 4,
            "governor": { "huge": vec![0; 200] },
            "machine_profile": { "cells": vec![1; 200] },
            "diagnostics": { "counters": vec![2; 200] },
            "engine": { "sources": [] },
            "streams": [{
                "id": "main",
                "canvas": "main",
                "service": "twitch",
                "enabled": true,
                "state": "offline",
                "key_set": false,
                "extra_internal": 999
            }]
        });
        let short = compact_status_value(full);
        assert_eq!(short["state"], "idle");
        assert_eq!(short["scene"], "live");
        assert_eq!(short["detail_available"], true);
        assert!(short.get("governor").is_none());
        assert!(short.get("machine_profile").is_none());
        assert!(short.get("diagnostics").is_none());
        assert!(short.get("engine").is_none());
        assert_eq!(short["streams"][0]["key_set"], false);
        assert!(short["streams"][0].get("extra_internal").is_none());
        assert!(short.get("cues").is_none());
        assert!(
            compact_status_value(json!({"cover":{"on":false}}))
                .get("cover")
                .is_none()
        );
        let short = compact_status_value(json!({
            "cover": {"on":true,"by":"mcp:desk","reason":"break","since":"12:00","muted":["mic"]},
            "cues": {"waiting":2,"held":true,"next":{"id":"wrap","words":"end the stream","do":{}},
                     "following":["stop recording"]}
        }));
        assert_eq!(
            short["cover"],
            json!({"on":true,"by":"mcp:desk","reason":"break","since":"12:00"})
        );
        assert_eq!(
            short["cues"]["next"],
            json!({"id":"wrap","words":"end the stream"})
        );
        assert_eq!(short["cues"]["held"], true);
        assert_eq!(short["cues"]["following"][0], "stop recording");
    }

    #[test]
    fn caller_by_formats_and_bounds_client_name() {
        assert_eq!(format_caller_by(Some("opencode")), "mcp:opencode");
        assert_eq!(format_caller_by(Some("  claude-code  ")), "mcp:claude-code");
        assert_eq!(
            format_caller_by(Some("open\ncode\x1b[31m\t\0")),
            "mcp:opencode[31m"
        );
        assert_eq!(format_caller_by(Some("\r\n\t\x1b")), "mcp");
        assert_eq!(format_caller_by(None), "mcp");
        assert_eq!(format_caller_by(Some("")), "mcp");
        let long = "a".repeat(200);
        assert_eq!(format_caller_by(Some(&long)).chars().count(), MAX_BY_CHARS);
    }

    #[test]
    fn compact_instructions_cover_core_guidance() {
        let lower = COMPACT_INSTRUCTIONS.to_lowercase();
        assert!(lower.contains("overview"));
        assert!(lower.contains("template_apply"));
        assert!(lower.contains("stream-starter"));
        assert!(lower.contains("apply"));
        assert!(lower.contains("run"));
        assert!(lower.contains("history"));
        assert!(lower.contains("never start a recording or stream"));
    }

    #[test]
    fn methods_that_let_others_in_stay_with_the_person() {
        for method in PERSON_ONLY {
            let error = check_agent_may_call(method, None).unwrap_err();
            assert!(error.contains("--tools all"), "{error}");
        }
        let submit = json!({ "submit": true });
        assert!(check_agent_may_call("bug_report", Some(&submit)).is_err());
        assert!(check_agent_may_call("bug_report", Some(&json!({}))).is_ok());
        assert!(check_agent_may_call("stream_start", None).is_ok());
    }
}
