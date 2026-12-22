//! `search` tool for `isocast mcp`: searches the engine's OpenRPC method table
//! by words and generates short TypeScript signatures on the fly.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::OnceLock;

use serde::Serialize;
use serde_json::{Map, Value};

const SCHEMAS_PREFIX: &str = "#/components/schemas/";

/// Methods that convert the JSON-RPC socket into a raw stream and cannot be
/// called directly through `call` or `isocast.<method>` in `run`.
pub const STREAMING_METHODS: &[&str] = &["watch", "frames", "shared_frames", "whep_offer"];

/// Glue stopwords ignored when other content terms are present in the query.
const STOPWORDS: &[&str] = &[
    "of", "the", "a", "an", "to", "for", "in", "on", "at", "my", "is", "are", "do", "does", "how",
    "i", "can", "me", "it", "this", "that", "from", "with", "into", "as",
];

fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

/// Result returned by the MCP `search` tool.
#[derive(Debug, Clone, Serialize)]
pub struct SearchResult {
    pub total_methods: usize,
    pub matched: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub offset: usize,
    pub methods: Vec<MethodHit>,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub matched_fields: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<FieldHit>,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub matched_types: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub types: Vec<TypeHit>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MethodHit {
    pub name: String,
    pub summary: String,
    pub signature: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub streaming: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct FieldHit {
    pub path: String,
    #[serde(rename = "type")]
    pub type_ts: String,
    pub description: String,
    pub example: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct TypeHit {
    pub name: String,
    pub definition: String,
}

struct MethodEntry {
    name: String,
    name_lower: String,
    name_tokens: Vec<String>,
    name_bag: HashSet<String>,
    summary: String,
    signature: String,
    referenced_types: Vec<String>,
    param_bag: HashSet<String>,
    enum_bag: HashSet<String>,
    summary_bag: HashSet<String>,
    result_bag: HashSet<String>,
    desc_bag: HashSet<String>,
    setup_domain_bag: HashSet<String>,
    streaming: bool,
}

struct SetupFieldEntry {
    path: String,
    type_ts: String,
    description: String,
    example: Value,
    path_bag: HashSet<String>,
    desc_bag: HashSet<String>,
    alias_bag: HashSet<String>,
}

struct SchemaEntry {
    name: String,
    name_lower: String,
    camel_tokens: Vec<String>,
    definition: String,
}

struct Index {
    methods: Vec<MethodEntry>,
    fields: Vec<SetupFieldEntry>,
    schemas: Vec<SchemaEntry>,
    schema_by_name: BTreeMap<String, usize>,
}

static INDEX: OnceLock<Index> = OnceLock::new();

fn index() -> &'static Index {
    INDEX.get_or_init(|| build_index(&isocast_protocol::openrpc::document()))
}

/// Search engine methods, Setup schema fields, and schema types by words.
/// Supports `limit` and `offset` pagination.
pub fn search(query: Option<&str>, limit: usize, offset: usize) -> SearchResult {
    let idx = index();
    let limit = limit.clamp(1, 100);
    let raw_tokens = tokenize_raw(query.unwrap_or(""));

    if raw_tokens.is_empty() {
        let methods: Vec<MethodHit> = idx
            .methods
            .iter()
            .skip(offset)
            .take(limit)
            .map(MethodEntry::to_hit)
            .collect();
        return SearchResult {
            total_methods: idx.methods.len(),
            matched: idx.methods.len(),
            offset,
            methods,
            matched_fields: 0,
            fields: Vec::new(),
            matched_types: 0,
            types: Vec::new(),
        };
    }

    // Drop pure filler words when content tokens exist.
    let content: Vec<String> = raw_tokens
        .iter()
        .filter(|t| !STOPWORDS.contains(&t.as_str()))
        .cloned()
        .collect();
    let query_tokens = if content.is_empty() {
        raw_tokens
    } else {
        content
    };
    let joined = query_tokens.join("_");
    let compact_query: String = query_tokens.concat();
    let wants_stream_transport = query_tokens
        .iter()
        .any(|t| matches!(t.as_str(), "watch" | "whep" | "webrtc" | "h264" | "shared"));

    let mut scored: Vec<(u32, u32, bool, usize)> = Vec::new();
    for (pos, entry) in idx.methods.iter().enumerate() {
        let (matched_terms, mut score) = score_method(entry, &query_tokens, &joined);
        if matched_terms > 0 {
            let demote_stream = entry.streaming && !wants_stream_transport;
            if demote_stream {
                score = score.saturating_sub(60);
            }
            scored.push((score, matched_terms, !demote_stream, pos));
        }
    }

    scored.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then(b.1.cmp(&a.1))
            .then(b.2.cmp(&a.2))
            .then(a.3.cmp(&b.3))
    });

    let matched = scored.len();
    let method_positions: Vec<usize> = scored
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|(_, _, _, pos)| pos)
        .collect();
    let methods: Vec<MethodHit> = method_positions
        .iter()
        .map(|&pos| idx.methods[pos].to_hit())
        .collect();

    // Rank Setup schema fields (type, description, tiny patch example).
    let mut field_scored: Vec<(u32, u32, usize)> = Vec::new();
    for (pos, f) in idx.fields.iter().enumerate() {
        let (terms, score) = score_setup_field(f, &query_tokens);
        if terms > 0 {
            field_scored.push((score, terms, pos));
        }
    }
    field_scored.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then(b.1.cmp(&a.1))
            .then(idx.fields[a.2].path.len().cmp(&idx.fields[b.2].path.len()))
            .then(a.2.cmp(&b.2))
    });
    let matched_fields = field_scored.len();
    let field_limit = limit.min(8);
    let fields: Vec<FieldHit> = field_scored
        .into_iter()
        .skip(offset)
        .take(field_limit)
        .map(|(_, _, pos)| {
            let f = &idx.fields[pos];
            FieldHit {
                path: f.path.clone(),
                type_ts: f.type_ts.clone(),
                description: f.description.clone(),
                example: f.example.clone(),
            }
        })
        .collect();

    // Rank matching schema types: exact name first, then prefix / first-word
    // CamelCase matches, then shorter name, supporting `offset` pagination.
    let mut type_hits: Vec<(u32, usize, usize)> = Vec::new();
    for (pos, schema) in idx.schemas.iter().enumerate() {
        if let Some(score) = score_schema_type(schema, &query_tokens, &compact_query) {
            type_hits.push((score, schema.name.len(), pos));
        }
    }
    type_hits.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then(a.1.cmp(&b.1))
            .then(idx.schemas[a.2].name.cmp(&idx.schemas[b.2].name))
    });
    let matched_types = type_hits.len();
    let type_limit = limit.min(10);
    let mut types: Vec<TypeHit> = type_hits
        .into_iter()
        .skip(offset)
        .take(type_limit)
        .map(|(_, _, pos)| TypeHit {
            name: idx.schemas[pos].name.clone(),
            definition: idx.schemas[pos].definition.clone(),
        })
        .collect();

    // Define named types referenced in returned method signatures (e.g.
    // `TemplateOptions` for `template_apply`) so agents never see an undefined
    // type name.
    if offset == 0 {
        let mut included: HashSet<String> = types.iter().map(|t| t.name.clone()).collect();
        let mut added = 0usize;
        for &pos in &method_positions {
            for type_name in &idx.methods[pos].referenced_types {
                if added >= 6 {
                    break;
                }
                if included.contains(type_name) {
                    continue;
                }
                if let Some(&spos) = idx.schema_by_name.get(type_name) {
                    included.insert(type_name.clone());
                    types.push(TypeHit {
                        name: idx.schemas[spos].name.clone(),
                        definition: idx.schemas[spos].definition.clone(),
                    });
                    added += 1;
                }
            }
        }
    }

    SearchResult {
        total_methods: idx.methods.len(),
        matched,
        offset,
        methods,
        matched_fields,
        fields,
        matched_types,
        types,
    }
}

/// Generate a single TypeScript signature for `method_name` if it exists.
#[cfg(test)]
pub fn signature_for(method_name: &str) -> Option<String> {
    index()
        .methods
        .iter()
        .find(|m| m.name == method_name)
        .map(|m| m.signature.clone())
}

impl MethodEntry {
    fn to_hit(&self) -> MethodHit {
        MethodHit {
            name: self.name.clone(),
            summary: self.summary.clone(),
            signature: self.signature.clone(),
            streaming: self.streaming,
        }
    }
}

fn tokenize_raw(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase())
        .collect()
}

/// Lightweight English plural / inflection stemmer so `cameras` <-> `camera`,
/// `switches` <-> `switch`, `recordings` <-> `recording` <-> `record`,
/// `changed` <-> `change`, `versions` <-> `version`, etc. match seamlessly.
fn stem(word: &str) -> String {
    let w = word.to_ascii_lowercase();
    if w.len() <= 3 {
        return w;
    }
    // Strip plural first so `recordings` -> `recording` -> `record`.
    let base = if w.len() > 4 && w.ends_with("ies") {
        format!("{}y", &w[..w.len() - 3])
    } else if w.len() > 4
        && (w.ends_with("ches")
            || w.ends_with("shes")
            || w.ends_with("xes")
            || w.ends_with("zes")
            || w.ends_with("sses"))
    {
        w[..w.len() - 2].to_string()
    } else if w.ends_with('s') && !w.ends_with("ss") && !w.ends_with("us") && !w.ends_with("is") {
        w[..w.len() - 1].to_string()
    } else {
        w
    };
    if base.len() > 5 && base.ends_with("ing") {
        return base[..base.len() - 3].to_string();
    }
    if base.len() > 4 && base.ends_with("ed") {
        // `changed` -> `chang`, `restored` -> `restor`, `muted` -> `mut`
        // Also normalize trailing `e` on base forms below when inserting.
        return base[..base.len() - 2].to_string();
    }
    base
}

fn add_tokens(bag: &mut HashSet<String>, text: &str) {
    for raw in tokenize_raw(text) {
        let stemmed = stem(&raw);
        // Normalize trailing `e` on 5+ char words (`change` -> `chang`,
        // `restore` -> `restor`, `mute` -> `mut`) so `changed` matches `change`.
        if stemmed.len() >= 4 && stemmed.ends_with('e') {
            bag.insert(stemmed[..stemmed.len() - 1].to_string());
        }
        bag.insert(stemmed);
        bag.insert(raw);
    }
}

fn token_variants(tok: &str) -> Vec<String> {
    let mut out = vec![tok.to_string()];
    let st = stem(tok);
    if !out.contains(&st) {
        out.push(st.clone());
    }
    if st.len() >= 4 && st.ends_with('e') {
        let no_e = st[..st.len() - 1].to_string();
        if !out.contains(&no_e) {
            out.push(no_e);
        }
    }
    out
}

/// General domain vocabulary aliases bridging everyday user terms to Isocast's
/// OpenRPC method, parameter and schema terms. Each entry is `(alias, weight_pct)`.
fn domain_synonyms(tok: &str) -> &'static [(&'static str, u32)] {
    match tok {
        "screenshot" | "screenshots" => &[("snapshot", 100), ("png", 80)],
        "picture" | "pictures" | "photo" | "photos" => &[("snapshot", 90), ("png", 70)],
        "mic" | "mics" => &[("microphone", 100), ("audio", 75)],
        "microphone" | "microphones" => &[("audio", 70)],
        "volume" | "volumes" | "loudness" | "db" => &[("gain", 100), ("level", 85), ("muted", 70)],
        "mute" | "unmute" | "muted" => &[("muted", 100), ("gain", 70)],
        "cam" | "cams" | "webcam" | "webcams" => &[("camera", 100)],
        "who" | "author" | "authors" => &[("origin", 100), ("history", 30)],
        "what" => &[("summary", 85), ("changes", 90), ("diff", 85)],
        "changed" | "change" | "changes" => &[
            ("history", 75),
            ("diff", 80),
            ("version", 75),
            ("patch", 75),
        ],
        "add" | "create" | "new" => &[("patch", 85), ("setup", 75), ("add", 100), ("create", 90)],
        "delete" | "remove" | "unset" => &[
            ("clear", 90),
            ("remove", 100),
            ("delete", 100),
            ("patch", 70),
        ],
        "revert" | "rollback" => &[("undo", 100), ("restore", 95), ("history", 85)],
        "undo" => &[("history", 80), ("restore", 75)],
        "live" | "broadcast" | "rtmp" | "rtmps" => &[("stream", 90)],
        "screen" | "monitor" => &[("display", 90)],
        "sound" => &[("audio", 95)],
        _ => &[],
    }
}

fn bag_matches(bag: &HashSet<String>, variant: &str) -> bool {
    if bag.contains(variant) {
        return true;
    }
    if variant.len() >= 4 {
        bag.iter().any(|w| w.starts_with(variant))
    } else {
        false
    }
}

fn field_score_for_variant(entry: &MethodEntry, variant: &str) -> u32 {
    let mut best = 0u32;
    let mut hits = 0u32;
    if entry.name_bag.contains(variant) {
        best = best.max(130);
        hits += 1;
    } else if variant.len() >= 3 && entry.name_tokens.iter().any(|n| n.contains(variant)) {
        best = best.max(100);
        hits += 1;
    }
    if bag_matches(&entry.param_bag, variant) {
        best = best.max(60);
        hits += 1;
    }
    if bag_matches(&entry.enum_bag, variant) {
        best = best.max(55);
        hits += 1;
    }
    if bag_matches(&entry.setup_domain_bag, variant) {
        let w = if entry.name == "apply_checked" {
            52
        } else if entry.name == "apply" {
            48
        } else {
            40
        };
        best = best.max(w);
        hits += 1;
    }
    if bag_matches(&entry.summary_bag, variant) {
        best = best.max(45);
        hits += 1;
    }
    if bag_matches(&entry.result_bag, variant) {
        best = best.max(42);
        hits += 1;
    }
    if bag_matches(&entry.desc_bag, variant) {
        best = best.max(15);
        hits += 1;
    }
    if hits > 1 {
        best + (hits - 1).min(2) * 8
    } else {
        best
    }
}

fn score_method(entry: &MethodEntry, query_tokens: &[String], joined: &str) -> (u32, u32) {
    let mut matched = 0u32;
    let mut score = 0u32;

    if entry.name_lower == joined {
        score += 1000;
    }

    let mut name_tokens_hit = 0usize;
    for tok in query_tokens {
        let mut best = 0u32;
        for variant in token_variants(tok) {
            best = best.max(field_score_for_variant(entry, &variant));
        }
        // Check domain synonyms (scaled by synonym confidence %).
        for &(syn, pct) in domain_synonyms(tok) {
            for variant in token_variants(syn) {
                let s = field_score_for_variant(entry, &variant) * pct / 100;
                best = best.max(s);
            }
        }
        if best > 0 {
            matched += 1;
            score += best;
            if entry.name_bag.contains(tok) || entry.name_bag.contains(&stem(tok)) {
                name_tokens_hit += 1;
            }
        }
    }

    if matched == 0 {
        return (0, 0);
    }

    // Strongly reward matching more distinct query words, without dropping
    // strong partial matches behind an all-or-nothing cliff.
    score += matched * 120;
    if matched == query_tokens.len() as u32 {
        score += 80;
    }
    // Bonus when every token of the method's own name matched AND the name
    // covers at least half the query (e.g. `start` on "start recording",
    // `switch_scene` on "switch scene", without over-boosting `take` on
    // 3-word "take screenshot of scene").
    if !entry.name_tokens.is_empty()
        && name_tokens_hit >= entry.name_tokens.len()
        && entry.name_tokens.len() * 2 >= query_tokens.len()
    {
        score += 70;
    }

    (matched, score)
}

fn build_index(doc: &Value) -> Index {
    let empty_map = Map::new();
    let schemas = doc
        .pointer("/components/schemas")
        .and_then(Value::as_object)
        .unwrap_or(&empty_map);

    let setup_domain_tokens = collect_setup_domain_tokens(schemas);

    let mut methods = Vec::new();
    for m in doc["methods"].as_array().into_iter().flatten() {
        let Some(name) = m["name"].as_str() else {
            continue;
        };
        let summary = m["summary"]
            .as_str()
            .unwrap_or_default()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let description = m["description"].as_str().unwrap_or_default();
        let streaming = m.get("x-isocast-stream").is_some() || STREAMING_METHODS.contains(&name);
        let (param_sig, param_names) = if name == "status" {
            (
                "params?: { detail?: boolean }".to_string(),
                vec!["detail".to_string()],
            )
        } else {
            format_params(m, schemas)
        };
        let result_ts = format_result(m, schemas);
        let signature = format!("isocast.{name}({param_sig}): Promise<{result_ts}>");
        let referenced_types = extract_referenced_types(&param_sig);

        let name_tokens = tokenize_raw(name);
        let mut name_bag = HashSet::new();
        add_tokens(&mut name_bag, name);

        let mut param_bag = HashSet::new();
        for p in &param_names {
            add_tokens(&mut param_bag, p);
        }

        let mut enum_bag = HashSet::new();
        let mut desc_bag = HashSet::new();
        add_tokens(&mut desc_bag, description);
        if let Some(exact) = m.get("x-isocast-params") {
            collect_param_enums_and_descs(exact, schemas, 0, &mut enum_bag, &mut desc_bag);
        }
        if let Some(descriptors) = m.get("params").and_then(Value::as_array) {
            for d in descriptors {
                if let Some(pd) = d.get("description").and_then(Value::as_str) {
                    add_tokens(&mut desc_bag, pd);
                }
                if let Some(ps) = d.get("schema") {
                    collect_param_enums_and_descs(ps, schemas, 0, &mut enum_bag, &mut desc_bag);
                }
            }
        }

        let mut summary_bag = HashSet::new();
        add_tokens(&mut summary_bag, &summary);

        let mut result_bag = HashSet::new();
        add_tokens(&mut result_bag, &result_ts);
        if let Some(rschema) = m.pointer("/result/schema") {
            collect_result_tokens(rschema, schemas, 0, &mut result_bag);
        }

        // Methods that patch/apply the full `Setup` document can add/edit any
        // source, scene, camera, mic, audio gain/mute, canvas, or filter.
        let setup_domain_bag = if matches!(name, "apply_checked" | "apply") {
            setup_domain_tokens.clone()
        } else {
            HashSet::new()
        };

        methods.push(MethodEntry {
            name: name.to_string(),
            name_lower: name.to_ascii_lowercase(),
            name_tokens,
            name_bag,
            summary,
            signature,
            referenced_types,
            param_bag,
            enum_bag,
            summary_bag,
            result_bag,
            desc_bag,
            setup_domain_bag,
            streaming,
        });
    }

    let mut schema_entries = Vec::new();
    let mut schema_by_name = BTreeMap::new();
    for (name, schema) in schemas {
        if name.ends_with("Result") && schemas.contains_key(name.trim_end_matches("Result")) {
            continue;
        }
        if let Some(definition) = format_schema_definition(name, schema, schemas) {
            let pos = schema_entries.len();
            schema_by_name.insert(name.clone(), pos);
            schema_entries.push(SchemaEntry {
                name_lower: name.to_ascii_lowercase(),
                camel_tokens: split_camel_tokens(name),
                name: name.clone(),
                definition,
            });
        }
    }

    let fields = build_setup_field_index(schemas);

    Index {
        methods,
        fields,
        schemas: schema_entries,
        schema_by_name,
    }
}

fn split_camel_tokens(name: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in name.chars() {
        if ch == '_' {
            if !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
            }
            continue;
        }
        if ch.is_ascii_uppercase() && !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
        }
        cur.push(ch.to_ascii_lowercase());
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn extract_referenced_types(param_sig: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let flush = |cur: &mut String, out: &mut Vec<String>| {
        if cur.len() >= 2
            && cur.chars().next().is_some_and(|c| c.is_ascii_uppercase())
            && !matches!(cur.as_str(), "Record" | "Promise" | "Array")
            && !out.contains(cur)
        {
            out.push(cur.clone());
        }
        cur.clear();
    };
    for ch in param_sig.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            cur.push(ch);
        } else {
            flush(&mut cur, &mut out);
        }
    }
    flush(&mut cur, &mut out);
    out
}

fn score_schema_type(
    schema: &SchemaEntry,
    query_tokens: &[String],
    compact_query: &str,
) -> Option<u32> {
    if schema.name_lower == compact_query {
        return Some(1000);
    }
    let mut score = 0u32;
    let mut matched_all = true;
    for (idx, tok) in query_tokens.iter().enumerate() {
        if schema.name_lower == *tok {
            score += 900;
        } else if schema
            .camel_tokens
            .first()
            .is_some_and(|first| first == tok)
        {
            score += if idx == 0 { 520 } else { 320 };
        } else if schema.name_lower.starts_with(tok.as_str()) {
            score += if idx == 0 { 420 } else { 260 };
        } else if schema.camel_tokens.iter().any(|ct| ct == tok) {
            score += 220;
        } else if schema.name_lower.contains(tok.as_str()) {
            score += 80;
        } else {
            matched_all = false;
            break;
        }
    }
    if matched_all && score > 0 {
        Some(score)
    } else {
        None
    }
}

fn setup_field_aliases(tok: &str) -> &'static [(&'static str, u32)] {
    match tok {
        "vod" | "vods" | "dmca" | "archive" => &[("leave_out_of_vod", 100), ("vod", 100)],
        "rounded" | "round" | "corner" | "corners" | "pill" => &[("radius", 100), ("corner", 95)],
        "transparent" | "transparency" | "alpha" | "fade" => &[("opacity", 100)],
        "trim" | "cut" | "edges" => &[("crop", 100)],
        "timer" | "clock" => &[("countdown", 100), ("countdown_seconds", 100)],
        "blur" | "blurry" | "bokeh" | "backdrop" => {
            &[("blur", 100), ("shader", 85), ("filters", 80)]
        }
        "portrait" | "shorts" | "tiktok" | "reels" => &[("vertical", 100), ("canvases", 80)],
        "shortcut" | "shortcuts" | "keybind" | "keybinds" | "hotkey" | "hotkeys" => {
            &[("hotkeys", 100)]
        }
        "mic" | "mics" => &[("microphone", 90), ("audio", 75)],
        "volume" | "loudness" | "db" => &[("gain", 100), ("audio", 70)],
        "music" | "track" => &[("audio", 75), ("vod", 85), ("leave_out_of_vod", 90)],
        "twitch" => &[("vod", 85), ("stream", 90), ("leave_out_of_vod", 90)],
        _ => &[],
    }
}

fn score_setup_field(entry: &SetupFieldEntry, query_tokens: &[String]) -> (u32, u32) {
    let mut matched = 0u32;
    let mut score = 0u32;
    for tok in query_tokens {
        let mut best = 0u32;
        for variant in token_variants(tok) {
            if entry.path_bag.contains(&variant) {
                best = best.max(140);
            } else if bag_matches(&entry.path_bag, &variant) {
                best = best.max(110);
            }
            if entry.alias_bag.contains(&variant) {
                best = best.max(125);
            }
            if bag_matches(&entry.desc_bag, &variant) {
                best = best.max(55);
            }
        }
        for &(syn, pct) in setup_field_aliases(tok) {
            for variant in token_variants(syn) {
                let s = if entry.path_bag.contains(&variant) {
                    140
                } else if entry.alias_bag.contains(&variant) {
                    120
                } else if bag_matches(&entry.desc_bag, &variant) {
                    55
                } else {
                    0
                };
                best = best.max(s * pct / 100);
            }
        }
        if best > 0 {
            matched += 1;
            score += best;
        }
    }
    if matched == 0 {
        return (0, 0);
    }
    score += matched * 120;
    if matched == query_tokens.len() as u32 {
        score += 90;
    }
    (matched, score)
}

fn build_setup_field_index(schemas: &Map<String, Value>) -> Vec<SetupFieldEntry> {
    let mut entries: Vec<SetupFieldEntry> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    let mut push =
        |path: String, type_ts: String, description: String, example: Value, aliases: &[&str]| {
            if !seen.insert(path.clone()) {
                return;
            }
            let mut path_bag = HashSet::new();
            add_tokens(&mut path_bag, &path);
            let mut desc_bag = HashSet::new();
            add_tokens(&mut desc_bag, &description);
            let mut alias_bag = HashSet::new();
            for a in aliases {
                add_tokens(&mut alias_bag, a);
            }
            entries.push(SetupFieldEntry {
                path,
                type_ts,
                description,
                example,
                path_bag,
                desc_bag,
                alias_bag,
            });
        };

    let schema_desc = |schema_name: &str, prop: &str| -> String {
        schemas
            .get(schema_name)
            .and_then(|s| s.get("properties"))
            .and_then(|p| p.get(prop))
            .and_then(|v| v.get("description"))
            .and_then(Value::as_str)
            .map(|d| d.split_whitespace().collect::<Vec<_>>().join(" "))
            .unwrap_or_default()
    };
    let schema_prop_ts = |schema_name: &str, prop: &str| -> String {
        schemas
            .get(schema_name)
            .and_then(|s| s.get("properties"))
            .and_then(|p| p.get(prop))
            .map(|v| ts_type(v, schemas, 0))
            .unwrap_or_else(|| "unknown".into())
    };

    // High-value curated/schema-backed Setup fields with exact tiny patch examples
    // (descriptions and types pulled directly from the OpenRPC schema).
    push(
        "sources[].audio.leave_out_of_vod".into(),
        schema_prop_ts("AudioSettings", "leave_out_of_vod"),
        schema_desc("AudioSettings", "leave_out_of_vod"),
        serde_json::json!({"sources":[{"id":"music","audio":{"leave_out_of_vod":true}}]}),
        &[
            "vod", "audio", "track", "twitch", "music", "dmca", "archive",
        ],
    );
    push(
        "scenes[].items[].style.radius".into(),
        schema_prop_ts("Style", "radius"),
        schema_desc("Style", "radius"),
        serde_json::json!({"scenes":[{"id":"live","items":[{"id":"camera","style":{"radius":16}}]}]}),
        &["rounded", "corners", "corner", "border-radius", "pill"],
    );
    push(
        "scenes[].items[].style.opacity".into(),
        schema_prop_ts("Style", "opacity"),
        schema_desc("Style", "opacity"),
        serde_json::json!({"scenes":[{"id":"live","items":[{"id":"camera","style":{"opacity":0.5}}]}]}),
        &["opacity", "transparent", "transparency", "alpha"],
    );
    push(
        "scenes[].items[].crop".into(),
        schema_prop_ts("SceneItem", "crop"),
        schema_desc("SceneItem", "crop"),
        serde_json::json!({"scenes":[{"id":"live","items":[{"id":"camera","crop":{"left":100,"right":100,"top":0,"bottom":0}}]}]}),
        &["crop", "trim", "cut", "edges"],
    );
    push(
        "sources[].countdown_seconds".into(),
        schema_prop_ts("TextSource", "countdown_seconds"),
        schema_desc("TextSource", "countdown_seconds"),
        serde_json::json!({"sources":[{"id":"countdown","kind":"text","countdown_seconds":300,"size":72,"color":"#ffffff"}]}),
        &["countdown", "timer", "clock"],
    );

    push(
        "sources[].filters[]".into(),
        "Filter[]".into(),
        format!(
            "{} Built-in kinds: color_correction, chroma_key, color_key, luma_key, crop_pad, scaling, scroll, sharpen, image_mask, lut, render_delay, shape_mask, gradient_mask, source_mask, shader (WGSL). Note: Isocast has no built-in background blur filter; use a custom WGSL `shader` filter or `chroma_key`.",
            schema_desc("Source", "filters")
        ),
        serde_json::json!({"sources":[{"id":"camera","filters":[{"id":"bg-blur","kind":"shader","path":"/path/to/blur.wgsl"}]}]}),
        &[
            "blur",
            "background",
            "background_blur",
            "chroma_key",
            "green screen",
            "mask",
            "shader",
            "filter",
        ],
    );
    push(
        "scenes[].items[].style.shadow.blur".into(),
        schema_prop_ts("Shadow", "blur"),
        format!(
            "Drop shadow blur on a scene item: {}",
            schema_desc("Shadow", "blur")
        ),
        serde_json::json!({"scenes":[{"id":"live","items":[{"id":"camera","style":{"shadow":{"blur":24,"color":"#00000080"}}}]}]}),
        &["blur", "shadow"],
    );
    push(
        "scenes[].items[].style.background".into(),
        schema_prop_ts("Style", "background"),
        schema_desc("Style", "background"),
        serde_json::json!({"scenes":[{"id":"live","items":[{"id":"card","style":{"background":"#18181bcc","radius":12}}]}]}),
        &["background", "fill", "backdrop"],
    );
    push(
        "vertical".into(),
        schema_prop_ts("Setup", "vertical"),
        schema_desc("Setup", "vertical"),
        serde_json::json!({"vertical":{"width":1080,"height":1920}}),
        &[
            "vertical", "canvas", "portrait", "shorts", "tiktok", "reels",
        ],
    );
    push(
        "canvases[]".into(),
        schema_prop_ts("Setup", "canvases"),
        schema_desc("Setup", "canvases"),
        serde_json::json!({"canvases":[{"id":"square","width":1080,"height":1080}]}),
        &["canvas", "canvases", "extra canvas", "multi canvas"],
    );
    push(
        "hotkeys".into(),
        "Record<string, { keys: string; action: string; args?: object; scope?: string }>".into(),
        schema_desc("Setup", "hotkeys"),
        serde_json::json!({"hotkeys":{"mute-mic":{"keys":"Cmd+Shift+M","action":"audio.mute_toggle","args":{"source":"mic"}}}}),
        &["hotkey", "hotkeys", "shortcut", "keybind"],
    );

    // Automatically index remaining Setup, AudioSettings, Style, SceneItem,
    // StreamSettings, and Recording properties directly from OpenRPC schemas.
    let mut walk_schema = |schema_name: &str, prefix: &str| {
        let Some(props) = schemas
            .get(schema_name)
            .and_then(|s| s.get("properties"))
            .and_then(Value::as_object)
        else {
            return;
        };
        for (prop, val) in props {
            let path = if prefix.is_empty() {
                prop.clone()
            } else {
                format!("{prefix}.{prop}")
            };

            let desc = val
                .get("description")
                .and_then(Value::as_str)
                .map(|d| d.split_whitespace().collect::<Vec<_>>().join(" "))
                .unwrap_or_default();
            let ty = ts_type(val, schemas, 0);
            let example = patch_example_for(&path, &ty);
            push(path, ty, desc, example, &[]);
        }
    };

    walk_schema("AudioSettings", "sources[].audio");
    walk_schema("Style", "scenes[].items[].style");
    walk_schema("SceneItem", "scenes[].items[]");
    walk_schema("StreamSettings", "stream");
    walk_schema("Recording", "recording");
    walk_schema("Setup", "");

    entries
}

fn patch_example_for(path: &str, ty: &str) -> Value {
    let sample = if ty == "boolean" {
        serde_json::json!(true)
    } else if ty == "number" {
        serde_json::json!(0)
    } else if ty == "string" {
        serde_json::json!("...")
    } else if ty.ends_with("[]") {
        serde_json::json!([])
    } else {
        serde_json::json!({})
    };
    if let Some(rest) = path.strip_prefix("sources[].audio.") {
        return serde_json::json!({"sources":[{"id":"mic","audio":{rest: sample}}]});
    }
    if let Some(rest) = path.strip_prefix("scenes[].items[].style.") {
        return serde_json::json!({"scenes":[{"id":"live","items":[{"id":"item","style":{rest: sample}}]}]});
    }
    if let Some(rest) = path.strip_prefix("scenes[].items[].") {
        return serde_json::json!({"scenes":[{"id":"live","items":[{"id":"item", rest: sample}]}]});
    }
    if let Some(rest) = path.strip_prefix("stream.") {
        return serde_json::json!({"stream":{rest: sample}});
    }
    if let Some(rest) = path.strip_prefix("recording.") {
        return serde_json::json!({"recording":{rest: sample}});
    }
    serde_json::json!({path: sample})
}

/// Extract vocabulary from `Setup`, `SourceKind`, and `AudioSettings` in
/// `components.schemas` so `apply_checked` and `apply` match setup-editing
/// queries like "add camera source" or "mic volume".
fn collect_setup_domain_tokens(schemas: &Map<String, Value>) -> HashSet<String> {
    let mut bag = HashSet::new();
    for schema_name in ["Setup", "Source", "AudioSettings", "Scene"] {
        if let Some(schema) = schemas.get(schema_name) {
            collect_schema_keys_and_consts(schema, schemas, 0, &mut bag);
        }
    }
    bag
}

fn collect_schema_keys_and_consts(
    node: &Value,
    schemas: &Map<String, Value>,
    depth: u8,
    bag: &mut HashSet<String>,
) {
    if depth > 2 {
        return;
    }
    let resolved = resolve_ref(node, schemas);
    if let Some(c) = resolved.get("const").and_then(Value::as_str) {
        add_tokens(bag, c);
    }
    if let Some(vals) = resolved.get("enum").and_then(Value::as_array) {
        for v in vals {
            if let Some(s) = v.as_str() {
                add_tokens(bag, s);
            }
        }
    }
    if let Some(props) = resolved.get("properties").and_then(Value::as_object) {
        for (k, v) in props {
            add_tokens(bag, k);
            if let Some(d) = v.get("description").and_then(Value::as_str) {
                add_tokens(bag, d);
            }
            if k == "kind" || k == "audio" || k == "sources" || k == "scenes" {
                collect_schema_keys_and_consts(v, schemas, depth + 1, bag);
            }
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(branches) = resolved.get(key).and_then(Value::as_array) {
            for b in branches {
                collect_schema_keys_and_consts(b, schemas, depth + 1, bag);
            }
        }
    }
    if let Some(items) = resolved.get("items") {
        collect_schema_keys_and_consts(items, schemas, depth + 1, bag);
    }
}

/// Collect string enum/const values and descriptions from parameter schemas.
fn collect_param_enums_and_descs(
    node: &Value,
    schemas: &Map<String, Value>,
    depth: u8,
    enum_bag: &mut HashSet<String>,
    desc_bag: &mut HashSet<String>,
) {
    if depth > 3 {
        return;
    }
    if let Some(d) = node.get("description").and_then(Value::as_str) {
        add_tokens(desc_bag, d);
    }
    let resolved = resolve_ref(node, schemas);
    if let Some(c) = resolved.get("const").and_then(Value::as_str) {
        add_tokens(enum_bag, c);
    }
    if let Some(vals) = resolved.get("enum").and_then(Value::as_array) {
        for v in vals {
            if let Some(s) = v.as_str() {
                add_tokens(enum_bag, s);
            }
        }
    }
    if let Some(props) = resolved.get("properties").and_then(Value::as_object) {
        for (k, v) in props {
            // Avoid recursively walking the giant `Setup` schema into every
            // method that accepts an optional `setup` (like `start`, `doctor`, `tune`).
            if k == "setup" {
                continue;
            }
            collect_param_enums_and_descs(v, schemas, depth + 1, enum_bag, desc_bag);
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(branches) = resolved.get(key).and_then(Value::as_array) {
            for b in branches {
                collect_param_enums_and_descs(b, schemas, depth + 1, enum_bag, desc_bag);
            }
        }
    }
    if let Some(items) = resolved.get("items") {
        collect_param_enums_and_descs(items, schemas, depth + 1, enum_bag, desc_bag);
    }
}

/// Collect top-level and nested (depth 2) field names and brief descriptions
/// from a method's result schema (e.g. `HistoryVersion.{by, origin, summary}`
/// for `history_list`, `HistoryDiff.{changes, summary}` for `history_diff`).
fn collect_result_tokens(
    node: &Value,
    schemas: &Map<String, Value>,
    depth: u8,
    bag: &mut HashSet<String>,
) {
    if depth > 2 {
        return;
    }
    let resolved = resolve_ref(node, schemas);
    if let Some(props) = resolved.get("properties").and_then(Value::as_object) {
        for (k, v) in props {
            add_tokens(bag, k);
            if depth < 2 {
                if let Some(d) = v.get("description").and_then(Value::as_str) {
                    add_tokens(bag, d);
                }
                if k != "setup" {
                    collect_result_tokens(v, schemas, depth + 1, bag);
                }
            }
        }
    }
    if let Some(items) = resolved.get("items")
        && depth < 2
    {
        collect_result_tokens(items, schemas, depth + 1, bag);
    }
}

fn resolve_ref<'a>(node: &'a Value, schemas: &'a Map<String, Value>) -> &'a Value {
    let mut cur = node;
    for _ in 0..8 {
        if let Some(r) = cur.get("$ref").and_then(Value::as_str)
            && let Some(name) = r.strip_prefix(SCHEMAS_PREFIX)
            && let Some(target) = schemas.get(name)
        {
            cur = target;
            continue;
        }
        if let Some(all_of) = cur.get("allOf").and_then(Value::as_array)
            && all_of.len() == 1
        {
            cur = &all_of[0];
            continue;
        }
        break;
    }
    cur
}

fn format_params(method: &Value, schemas: &Map<String, Value>) -> (String, Vec<String>) {
    let mut fields: BTreeMap<String, (String, bool)> = BTreeMap::new();
    let mut all_optional = false;

    if let Some(exact) = method.get("x-isocast-params") {
        let mut body = resolve_ref(exact, schemas);
        if let Some(any_of) = body.get("anyOf").and_then(Value::as_array) {
            let non_null: Vec<&Value> = any_of
                .iter()
                .filter(|v| v.get("type").and_then(Value::as_str) != Some("null"))
                .collect();
            if non_null.len() == 1 && non_null.len() + 1 == any_of.len() {
                all_optional = true;
                body = resolve_ref(non_null[0], schemas);
            }
        }
        collect_object_fields(body, schemas, all_optional, &mut fields);
        for key in ["oneOf", "anyOf"] {
            if let Some(branches) = body.get(key).and_then(Value::as_array) {
                for branch in branches {
                    let resolved = resolve_ref(branch, schemas);
                    collect_object_fields(resolved, schemas, true, &mut fields);
                }
            }
        }
    }

    if fields.is_empty()
        && let Some(descriptors) = method.get("params").and_then(Value::as_array)
    {
        for d in descriptors {
            let Some(name) = d["name"].as_str() else {
                continue;
            };
            let required = d["required"].as_bool().unwrap_or(false);
            let ts = ts_type(&d["schema"], schemas, 0);
            fields.insert(name.to_string(), (ts, required));
        }
        if !fields.is_empty() && fields.values().all(|(_, req)| !*req) {
            all_optional = true;
        }
    }

    if fields.is_empty() {
        return (String::new(), Vec::new());
    }

    let mut ordered: Vec<(&String, &(String, bool))> = fields.iter().collect();
    ordered.sort_by(|a, b| b.1.1.cmp(&a.1.1).then(a.0.cmp(b.0)));

    let param_names: Vec<String> = ordered.iter().map(|(k, _)| (*k).clone()).collect();
    let has_required = ordered.iter().any(|(_, (_, req))| *req);
    let parts: Vec<String> = ordered
        .into_iter()
        .map(|(name, (ty, req))| {
            let opt = if *req { "" } else { "?" };
            format!("{name}{opt}: {ty}")
        })
        .collect();
    let param_opt = if all_optional || !has_required {
        "?"
    } else {
        ""
    };
    (
        format!("params{param_opt}: {{ {} }}", parts.join("; ")),
        param_names,
    )
}

fn collect_object_fields(
    node: &Value,
    schemas: &Map<String, Value>,
    force_optional: bool,
    out: &mut BTreeMap<String, (String, bool)>,
) {
    let Some(props) = node.get("properties").and_then(Value::as_object) else {
        return;
    };
    let required: BTreeSet<&str> = node
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    for (name, schema) in props {
        let is_req = !force_optional && required.contains(name.as_str());
        let ts = ts_type(schema, schemas, 0);
        out.entry(name.clone())
            .and_modify(|existing| {
                existing.1 |= is_req;
            })
            .or_insert((ts, is_req));
    }
}

fn format_result(method: &Value, schemas: &Map<String, Value>) -> String {
    let Some(result) = method.get("result") else {
        return "unknown".into();
    };
    let schema = &result["schema"];
    if schema.get("type").and_then(Value::as_str) == Some("null") {
        return "null".into();
    }
    if let Some(name) = result.get("name").and_then(Value::as_str) {
        if name == "Null" || name == "()" {
            return "null".into();
        }
        if name.starts_with("Nullable_") {
            return format!("{} | null", name.trim_start_matches("Nullable_"));
        }
        if name.starts_with("Array_of_") {
            return format!("{}[]", name.trim_start_matches("Array_of_"));
        }
        if name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return name.to_string();
        }
    }
    ts_type(schema, schemas, 0)
}

fn ts_type(node: &Value, schemas: &Map<String, Value>, depth: u8) -> String {
    if node.is_boolean() || node.is_null() {
        return "unknown".into();
    }
    if let Some(r) = node.get("$ref").and_then(Value::as_str)
        && let Some(name) = r.strip_prefix(SCHEMAS_PREFIX)
    {
        if depth < 2
            && let Some(target) = schemas.get(name)
            && let Some(inlined) = inline_small_enum(target)
        {
            return inlined;
        }
        return name.trim_end_matches("Result").to_string();
    }
    if let Some(all_of) = node.get("allOf").and_then(Value::as_array)
        && all_of.len() == 1
    {
        return ts_type(&all_of[0], schemas, depth);
    }
    if let Some(c) = node.get("const") {
        return serde_json::to_string(c).unwrap_or_else(|_| "unknown".into());
    }
    if let Some(inlined) = inline_small_enum(node) {
        return inlined;
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(list) = node.get(key).and_then(Value::as_array) {
            let mut parts: Vec<String> = Vec::new();
            for item in list {
                if item.get("type").and_then(Value::as_str) == Some("null") {
                    continue;
                }
                let t = ts_type(item, schemas, depth + 1);
                if !parts.contains(&t) {
                    parts.push(t);
                }
            }
            if parts.is_empty() {
                return "null".into();
            }
            return parts.join(" | ");
        }
    }
    match node.get("type") {
        Some(Value::String(kind)) => ts_primitive_kind(kind, node, schemas, depth),
        Some(Value::Array(kinds)) => {
            let mut parts: Vec<String> = Vec::new();
            for k in kinds {
                if let Some(s) = k.as_str()
                    && s != "null"
                {
                    let t = ts_primitive_kind(s, node, schemas, depth);
                    if !parts.contains(&t) {
                        parts.push(t);
                    }
                }
            }
            if parts.is_empty() {
                "null".into()
            } else {
                parts.join(" | ")
            }
        }
        _ => "unknown".into(),
    }
}

fn collect_literal_union(node: &Value) -> Option<Vec<String>> {
    if let Some(c) = node.get("const") {
        return serde_json::to_string(c).ok().map(|s| vec![s]);
    }
    if let Some(values) = node.get("enum").and_then(Value::as_array) {
        let rendered: Vec<String> = values
            .iter()
            .filter_map(|v| serde_json::to_string(v).ok())
            .collect();
        if !rendered.is_empty() && rendered.len() == values.len() {
            return Some(rendered);
        }
    }
    for key in ["oneOf", "anyOf"] {
        if let Some(branches) = node.get(key).and_then(Value::as_array) {
            let mut out = Vec::new();
            for b in branches {
                let part = collect_literal_union(b)?;
                for item in part {
                    if !out.contains(&item) {
                        out.push(item);
                    }
                }
            }
            if !out.is_empty() {
                return Some(out);
            }
        }
    }
    None
}

fn inline_small_enum(node: &Value) -> Option<String> {
    let items = collect_literal_union(node)?;
    if items.is_empty() || items.len() > 6 {
        return None;
    }
    Some(items.join(" | "))
}

fn ts_primitive_kind(kind: &str, node: &Value, schemas: &Map<String, Value>, depth: u8) -> String {
    match kind {
        "string" => "string".into(),
        "integer" | "number" => "number".into(),
        "boolean" => "boolean".into(),
        "null" => "null".into(),
        "array" => match node.get("items") {
            Some(Value::Array(tuple)) => {
                let elems: Vec<String> = tuple
                    .iter()
                    .map(|item| ts_type(item, schemas, depth + 1))
                    .collect();
                format!("[{}]", elems.join(", "))
            }
            Some(item) => {
                let inner = ts_type(item, schemas, depth + 1);
                if inner.contains(" | ") {
                    format!("({inner})[]")
                } else {
                    format!("{inner}[]")
                }
            }
            None => "unknown[]".into(),
        },
        "object" => {
            if let Some(props) = node.get("properties").and_then(Value::as_object)
                && !props.is_empty()
                && props.len() <= 4
                && depth < 2
            {
                let req: BTreeSet<&str> = node
                    .get("required")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect();
                let fields: Vec<String> = props
                    .iter()
                    .map(|(k, v)| {
                        let opt = if req.contains(k.as_str()) { "" } else { "?" };
                        format!("{k}{opt}: {}", ts_type(v, schemas, depth + 1))
                    })
                    .collect();
                return format!("{{ {} }}", fields.join("; "));
            }
            if let Some(add) = node.get("additionalProperties")
                && add.is_object()
            {
                return format!("Record<string, {}>", ts_type(add, schemas, depth + 1));
            }
            "Record<string, unknown>".into()
        }
        _ => "unknown".into(),
    }
}

fn format_schema_definition(
    name: &str,
    schema: &Value,
    schemas: &Map<String, Value>,
) -> Option<String> {
    if let Some(items) = collect_literal_union(schema) {
        return Some(format!("type {name} = {}", items.join(" | ")));
    }
    if let Some(props) = schema.get("properties").and_then(Value::as_object) {
        let req: BTreeSet<&str> = schema
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let fields: Vec<String> = props
            .iter()
            .take(16)
            .map(|(k, v)| {
                let opt = if req.contains(k.as_str()) { "" } else { "?" };
                format!("{k}{opt}: {}", ts_type(v, schemas, 1))
            })
            .collect();
        let more = if props.len() > 16 { "; ..." } else { "" };
        return Some(format!(
            "interface {name} {{ {}{more} }}",
            fields.join("; ")
        ));
    }
    for key in ["oneOf", "anyOf"] {
        if let Some(variants) = schema.get(key).and_then(Value::as_array) {
            // Externally tagged enums such as CueWhen have a single
            // required property per variant, with the value as its payload.
            let options: Option<Vec<_>> = variants
                .iter()
                .map(|v| {
                    let variant = resolve_ref(v, schemas);
                    let properties = variant.get("properties")?.as_object()?;
                    let (field, value) = properties.iter().next()?;
                    (properties.len() == 1 && variant["required"][0] == field.as_str())
                        .then(|| format!("{{ {field}: {} }}", ts_type(value, schemas, 1)))
                })
                .collect();
            if let Some(options) = options.filter(|options| !options.is_empty()) {
                return Some(format!("type {name} = {}", options.join(" | ")));
            }
            let tags: Vec<String> = variants
                .iter()
                .filter_map(|v| {
                    let resolved = resolve_ref(v, schemas);
                    let props = resolved.get("properties")?.as_object()?;
                    for (k, val) in props {
                        if let Some(c) = val.get("const").and_then(Value::as_str) {
                            return Some(format!("{{ {k}: {c:?}; ... }}"));
                        }
                    }
                    None
                })
                .collect();
            if !tags.is_empty() {
                return Some(format!("type {name} = {}", tags.join(" | ")));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_finds_methods_and_formats_typescript_signatures() {
        let res = search(Some("switch scene"), 10, 0);
        assert!(res.total_methods >= 100);
        assert!(!res.methods.is_empty());
        assert_eq!(res.methods[0].name, "switch_scene");
        assert!(
            res.methods[0].signature.contains("scene: string")
                && res.methods[0].signature.contains("Promise<Switched>"),
            "got: {}",
            res.methods[0].signature
        );
    }

    #[test]
    fn search_includes_flattened_fields_for_apply_and_apply_checked() {
        let apply_sig = signature_for("apply").expect("apply method");
        assert!(apply_sig.contains("revision: number"), "{apply_sig}");
        assert!(apply_sig.contains("patch?:"), "{apply_sig}");
        assert!(apply_sig.contains("setup?:"), "{apply_sig}");

        let checked_sig = signature_for("apply_checked").expect("apply_checked method");
        assert!(
            checked_sig.contains("wait_seconds?: number"),
            "{checked_sig}"
        );
        assert!(checked_sig.contains("pictures?: boolean"), "{checked_sig}");
        assert!(checked_sig.contains("dry_run?: boolean"), "{checked_sig}");
        assert!(
            checked_sig.contains("Promise<ApplyChecked>"),
            "{checked_sig}"
        );

        let ov_sig = signature_for("overview").expect("overview method");
        assert_eq!(ov_sig, "isocast.overview(): Promise<Overview>");
    }

    #[test]
    fn search_marks_streaming_methods_and_returns_types() {
        let res = search(Some("stream service"), 10, 0);
        assert!(
            res.methods.iter().any(|m| m.name.starts_with("stream_")),
            "{:?}",
            res.methods
        );
        let when = search(Some("CueWhen"), 5, 0);
        assert_eq!(when.types[0].name, "CueWhen");
        for field in [
            "after_seconds: number",
            "at: string",
            "countdown_ends: string",
        ] {
            assert!(when.types[0].definition.contains(field), "{:?}", when.types);
        }
        let types_res = search(Some("StreamService"), 5, 0);
        assert_eq!(types_res.types[0].name, "StreamService");
        assert!(
            types_res.types[0].definition.contains("twitch"),
            "{:?}",
            types_res.types
        );
    }

    #[test]
    fn search_ranks_natural_agent_queries_in_top_two() {
        let cases: &[(&str, &[&str])] = &[
            ("twitch stream key", &["stream_key_set", "stream_key_clear"]),
            ("start recording", &["start"]),
            (
                "add camera source",
                &["apply_checked", "apply", "init_setup"],
            ),
            ("switch scene", &["switch_scene"]),
            ("undo", &["history_undo"]),
            ("mic volume", &["apply_checked", "apply"]),
            ("who changed what", &["history_list", "history_diff"]),
            ("take screenshot of scene", &["snapshot"]),
        ];

        for &(query, expected_any_in_top2) in cases {
            let res = search(Some(query), 5, 0);
            let top: Vec<&str> = res.methods.iter().map(|m| m.name.as_str()).collect();
            let top2: Vec<&str> = top.iter().take(2).copied().collect();
            assert!(
                top2.iter().any(|m| expected_any_in_top2.contains(m)),
                "query {query:?}: expected one of {expected_any_in_top2:?} in top 2, got {top:?}"
            );
        }

        // Also check plural/underscore normalization and partial-word tolerance.
        let plurals = search(Some("switches scenes"), 5, 0);
        assert_eq!(plurals.methods[0].name, "switch_scene");
        let underscored = search(Some("stream_key"), 5, 0);
        assert!(
            underscored.methods[..2]
                .iter()
                .all(|m| m.name.starts_with("stream_key_")),
            "{:?}",
            underscored.methods
        );
        // Studio mode `take` still ranks #1 for explicit `take` queries.
        assert_eq!(search(Some("take"), 5, 0).methods[0].name, "take");
    }

    #[test]
    fn search_indexes_setup_fields_types_offset_and_referenced_template_options() {
        let field_cases: &[(&str, &str)] = &[
            (
                "vod audio track twitch music",
                "sources[].audio.leave_out_of_vod",
            ),
            ("rounded corners", "scenes[].items[].style.radius"),
            ("opacity", "scenes[].items[].style.opacity"),
            ("crop", "scenes[].items[].crop"),
            ("countdown", "sources[].countdown_seconds"),
            ("vertical canvas", "vertical"),
            ("hotkey", "hotkeys"),
        ];
        for &(query, expected_first) in field_cases {
            let res = search(Some(query), 5, 0);
            assert!(
                !res.fields.is_empty(),
                "query {query:?} returned no setup fields"
            );
            assert_eq!(
                res.fields[0].path,
                expected_first,
                "query {query:?}: got fields {:?}",
                res.fields.iter().map(|f| &f.path).collect::<Vec<_>>()
            );
            assert!(!res.fields[0].type_ts.is_empty());
            assert!(!res.fields[0].description.is_empty());
            assert!(res.fields[0].example.is_object());
        }
        let blur = search(Some("blur background"), 5, 0);
        assert!(
            blur.fields.iter().take(2).any(|f| {
                f.path == "sources[].filters[]" || f.path == "scenes[].items[].style.shadow.blur"
            }),
            "blur background fields: {:?}",
            blur.fields.iter().map(|f| &f.path).collect::<Vec<_>>()
        );

        let tmpl = search(Some("template_apply"), 5, 0);
        assert!(
            tmpl.types
                .iter()
                .any(|t| t.name == "TemplateOptions" && t.definition.contains("music")),
            "expected TemplateOptions in types, got {:?}",
            tmpl.types
        );

        let page1 = search(Some("Stream"), 5, 0);
        assert!(page1.matched_types > 5);
        assert!(
            page1
                .types
                .iter()
                .take(5)
                .all(|t| t.name.starts_with("Stream")),
            "expected Stream* prefix types first, got {:?}",
            page1.types.iter().map(|t| &t.name).collect::<Vec<_>>()
        );
        let page2 = search(Some("Stream"), 5, 5);
        assert!(!page2.types.is_empty());
        assert_ne!(page1.types[0].name, page2.types[0].name);
    }
}
