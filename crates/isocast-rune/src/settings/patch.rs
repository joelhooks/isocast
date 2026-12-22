//! Diff the typed settings, then validate their effect on the live, sparse
//! setup JSON. Replacing the setup would also replace edits from other clients.
use isocast_protocol::{Setup, SourceKind, change::merge_patch, stream::Reconnect};
use serde_json::{Map, Value, json};

use super::Draft;
use crate::session::Session;

// Only fields this sheet owns. In particular, don't round-trip sources (which
// can contain very large payloads), scenes, or file credentials through a form.
fn fields(setup: &Setup) -> Value {
    let mics: Vec<_> = setup
        .sources
        .iter()
        .filter_map(|source| match &source.kind {
            SourceKind::Microphone(mic) => Some(json!({"id":source.id,"device":mic.device})),
            _ => None,
        })
        .collect();
    let mut fields = json!({
        "name": setup.name.trim(),
        "recording": setup.recording,
        "canvas": setup.canvas,
        "vertical": setup.vertical,
        "canvases": setup.canvases,
        "audio": setup.audio,
        "sources": mics,
        "stream": setup.stream,
        "cover": setup.cover,
        "governor": setup.governor,
        "developer": setup.developer,
    });
    // Serde omits empty/default groups. Keep them addressable in all three
    // snapshots, so removing the last destination is still a removal by ID
    // and resetting one field doesn't reset a sibling changed elsewhere.
    fields["recording"]["replay"] = json!(setup.recording.replay);
    fields["recording"]["iso"]["source_audio"] = json!(setup.recording.iso.source_audio);
    fields["audio"]["alerts"] = json!(setup.audio.alerts);
    stream_defaults(&mut fields);
    stream_defaults(&mut fields["vertical"]);
    if let Some(canvases) = fields["canvases"].as_array_mut() {
        for canvas in canvases {
            stream_defaults(canvas);
        }
    }
    fields
}

fn stream_defaults(canvas: &mut Value) {
    if let Some(stream) = canvas.get_mut("stream").and_then(Value::as_object_mut) {
        stream.entry("destinations").or_insert_with(|| json!([]));
        stream
            .entry("reconnect")
            .or_insert_with(|| json!(Reconnect::default()));
    }
}

pub(super) fn checked(d: &Draft, session: &Session) -> Result<Option<Value>, String> {
    let (Some(live), Some(document)) = (session.setup.as_deref(), session.setup_json()) else {
        return Err("The setup is no longer open.".into());
    };
    if d.setup.name.trim().is_empty() {
        return Err("General: enter a setup name.".into());
    }
    if d.setup.recording.folder.trim().is_empty() || d.setup.recording.folder.contains('\0') {
        return Err("Recording: enter a folder for recordings.".into());
    }
    let base = fields(&d.base);
    let mut edited = fields(&d.setup);
    if d.setup.recording.folder != d.base.recording.folder {
        edited["recording"]["folder"] = json!(d.setup.recording.folder.trim());
    }
    let Some(patch) = delta(&base, &edited, &fields(live))? else {
        return Ok(None);
    };
    let merged = Setup::from_value(merge_patch(document, &patch)).map_err(|err| err.to_string())?;
    if let Some(issue) = merged.validate().into_iter().next() {
        if issue.path.ends_with(".server") {
            // Protocol parse errors may quote a pasted URL, including a key.
            return Err(format!(
                "{}: enter the service’s RTMP or RTMPS server without the stream key.",
                issue.path
            ));
        }
        return Err(format!("{}: {}", issue.path, issue.message));
    }
    Ok(Some(patch))
}

// Three-way comparison. Untouched fields follow the live setup; a conflicting
// edit to the very same field must not silently overwrite another client.
fn delta(before: &Value, after: &Value, live: &Value) -> Result<Option<Value>, String> {
    if before == after || after == live {
        return Ok(None);
    }
    if let (Some(old), Some(new), Some(_)) =
        (before.as_object(), after.as_object(), live.as_object())
    {
        let mut patch = Map::new();
        for key in old
            .keys()
            .chain(new.keys().filter(|k| !old.contains_key(*k)))
        {
            if let Some(value) = delta(&before[key], &after[key], &live[key])? {
                patch.insert(key.clone(), value);
            }
        }
        return Ok((!patch.is_empty()).then_some(Value::Object(patch)));
    }
    // The protocol merges all identified lists by id, including nested
    // stream.destinations. A shorter array by itself cannot remove an item.
    if let (Some(old), Some(new), Some(now)) =
        (before.as_array(), after.as_array(), live.as_array())
        && old.iter().chain(new).all(|v| v["id"].is_string())
    {
        let mut patch = vec![];
        for item in old {
            let id = &item["id"];
            let wanted = new.iter().find(|v| &v["id"] == id).unwrap_or(&Value::Null);
            let current = now.iter().find(|v| &v["id"] == id).unwrap_or(&Value::Null);
            if let Some(mut fields) = delta(item, wanted, current)? {
                if fields.is_null() {
                    fields = json!({"remove":true});
                }
                fields["id"] = id.clone();
                patch.push(fields);
            }
        }
        for item in new
            .iter()
            .filter(|v| !old.iter().any(|x| x["id"] == v["id"]))
        {
            let current = now
                .iter()
                .find(|v| v["id"] == item["id"])
                .unwrap_or(&Value::Null);
            if let Some(fields) = delta(&Value::Null, item, current)? {
                patch.push(fields);
            }
        }
        return Ok((!patch.is_empty()).then_some(Value::Array(patch)));
    }
    if before != live {
        return Err(
            "These settings also changed elsewhere. Reopen Settings to see the latest values."
                .into(),
        );
    }
    Ok(Some(after.clone()))
}
