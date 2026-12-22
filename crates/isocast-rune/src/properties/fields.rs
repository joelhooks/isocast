//! Rune controls over the same protocol schema as the other desktop client.
use isocast_protocol::{Codec, Color, hello::EngineOs};
use rune::{El, FileDialogOptions, Tx, col, el, row};
use serde_json::{Value, json};

use super::schema::{self, Field, FieldType};
use super::{Options, State, Tab, choice, devices, filters, form, input, line, section};
use crate::{App, engine, kit, model};

pub(super) fn text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn set(obj: &mut Value, path: &str, value: Value) {
    if let Some((parent, child)) = path.split_once('.') {
        set(&mut obj[parent], child, value);
    } else if value.is_null() {
        if let Some(fields) = obj.as_object_mut() {
            fields.remove(path);
        }
    } else {
        obj[path] = value;
    }
}

/// A choice in one row can replace another row's value. Clear that row's
/// unfinished input too, so a hidden setting cannot block Apply.
pub(super) fn write(p: &mut State, path: &str, value: Value) {
    let scope = p.scope();
    let obj = if p.tab == Tab::Filters {
        let Some(f) = filters::selected_mut(p) else {
            return;
        };
        f
    } else {
        &mut p.source
    };
    let kind = obj["kind"].as_str().unwrap_or_default();
    let shape_changed = kind == "shape_mask" && path == "shape";
    let clear: &[&str] = match (kind, path, value.is_null()) {
        ("text", "file" | "text" | "data" | "countdown_seconds", false) => {
            &["text", "file", "data", "countdown_seconds"]
        }
        ("browser", "url" | "file", false) => &["url", "file"],
        ("source_mask", "mask_source" | "mask_scene", false) => &["mask_source", "mask_scene"],
        ("crop_pad", "area", false) => &["left", "top", "right", "bottom"],
        ("scaling", "aspect", false) => &["width", "height"],
        ("scaling", "width" | "height", false) => &["aspect"],
        (
            "color" | "camera" | "image" | "slideshow" | "text" | "scaling",
            "width" | "height",
            true,
        ) => &["width", "height"],
        _ => &[],
    };
    for name in clear.iter().copied().filter(|k| *k != path) {
        set(obj, name, Value::Null);
    }
    set(obj, path, value);
    p.inputs.remove(&format!("{scope}{path}"));
    if shape_changed {
        for field in ["points", "inner_radius", "sides", "radius"] {
            p.inputs.remove(&format!("{scope}{field}"));
        }
    }
    for name in clear.iter().copied().filter(|k| *k != path) {
        p.inputs.remove(&format!("{scope}{name}"));
        if name == "text" {
            p.paragraph = rune::TextEdit::default();
        }
    }
    p.error.clear();
}

// A source has at most one paragraph editor. Its model owns the selection
// and composition across view updates, including incoming preview frames.
pub(super) fn seed_paragraph(p: &mut State) {
    let key = match p.kind() {
        "text" => "text",
        "browser" => "css",
        _ => return,
    };
    let initial = p
        .source
        .get(key)
        .or_else(|| p.fields.iter().find(|f| f.name == key)?.default.as_ref())
        .and_then(Value::as_str)
        .unwrap_or_default();
    p.paragraph = rune::TextEdit::new(initial);
}

fn paragraph(s: &App, key: String, label: &str, path: String) -> El {
    let field = rune::text_input(
        &s.properties.paragraph,
        rune::TextStyle::new(12., 300.).lh(16.),
    )
    .key(key)
    .label(label)
    .w_full()
    .min_w(0.)
    .min_h(76.)
    .padding(8.)
    .return_inserts_newline(true)
    .focusable(true)
    .focus_ring(2., 1., kit::accent())
    .cursor(rune::Cursor::Text)
    .color(kit::ink())
    .fill(kit::inset())
    .border(1., kit::control())
    .radius(6.)
    .focus_border(kit::accent())
    .on_edit(|s: &mut App| &mut s.properties.paragraph)
    .on_input_change(move |s: &mut App, _| {
        let value = json!(s.properties.paragraph.text);
        write(&mut s.properties, &path, value);
    });
    rune::auto_grow(field, 4, 8)
}

/// Width and height are one optional setting. When just one was entered,
/// take the other from the source's current format or the canvas.
pub(super) fn pair_size(s: &App, draft: &mut Value) {
    if !matches!(
        s.properties.kind(),
        "color" | "camera" | "image" | "slideshow" | "text"
    ) {
        return;
    }
    let Some(setup) = s.session.setup.as_deref() else {
        return;
    };
    let running = s.session.running.get(&s.arg);
    match (draft["width"].is_null(), draft["height"].is_null()) {
        (true, false) => {
            draft["width"] = json!(
                running
                    .and_then(|r| r.width)
                    .filter(|w| *w > 0)
                    .unwrap_or(setup.canvas.width)
            )
        }
        (false, true) => {
            draft["height"] = json!(
                running
                    .and_then(|r| r.height)
                    .filter(|h| *h > 0)
                    .unwrap_or(setup.canvas.height)
            )
        }
        _ => {}
    }
}

pub(super) fn properties(s: &App) -> El {
    let p = &s.properties;
    let mut body = form().child(line(
        "Name",
        row().child(
            kit::field(
                "properties/name",
                p.source["name"].as_str().unwrap_or_default(),
                &s.arg,
                |s, name| {
                    let value = if name.trim().is_empty() {
                        Value::Null
                    } else {
                        json!(name)
                    };
                    set(&mut s.properties.source, "name", value);
                },
            )
            .label("Source name"),
        ),
    ));
    body = devices::append(s, body);
    body = append(s, body, &p.source, &p.fields);
    if p.video
        && let Some(setup) = s.session.setup.as_deref()
    {
        let encoder = &setup.recording.iso.encoder;
        let depth = &p.source["encoder"]["bit_depth"];
        if matches!(encoder.codec, Codec::H264 | Codec::Hevc) || !depth.is_null() {
            let screen = matches!(p.kind(), "display" | "window" | "application");
            let ten = encoder.codec == Codec::Hevc && (!screen || engine::os() == EngineOs::Macos);
            let mut options = vec![
                (
                    Value::Null,
                    format!("Follow Recording Settings · {}-bit", encoder.depth()),
                ),
                (json!(8), "8-bit".into()),
            ];
            if ten || depth == &json!(10) {
                options.push((json!(10), "10-bit".into()));
            }
            body = body.child(section("Recording")).child(line(
                "ISO colour depth",
                choice(s, "depth", "ISO colour depth", depth, options, |s, v| {
                    let value = if v.is_null() {
                        Value::Null
                    } else {
                        json!({ "bit_depth": v })
                    };
                    write(&mut s.properties, "encoder", value);
                }),
            ));
        }
    }
    body
}

/// A cue rather than a setting: the engine does it once and forgets it.
fn after_countdown(s: &App) -> El {
    let label = "When it ends, switch to";
    let now = crate::cues::after_countdown(s, &s.arg);
    let current = s.properties.cue.clone().unwrap_or_else(|| now.clone());
    let mut options: Options = vec![(Value::Null, "Nothing".into())];
    if let Some(setup) = s.session.setup.as_deref() {
        options.extend(
            setup
                .scenes
                .iter()
                .map(|sc| (json!(sc.id), model::scene_name(sc).to_owned())),
        );
    }
    let mut control = col().gap(4.).child(choice(
        s,
        "cue",
        label,
        &current,
        options,
        move |s, scene| {
            s.properties.cue = (scene != now).then_some(scene);
        },
    ));
    if !current.is_null() {
        control.push_child(kit::muted("Happens once."));
    }
    line(label, control)
}

fn visible(s: &App, obj: &Value, key: &str) -> bool {
    if matches!(
        key,
        "id" | "enabled" | "name" | "filters" | "audio_filters" | "audio" | "encoder"
    ) {
        return false;
    }
    if s.properties.tab == Tab::Properties {
        return !devices::handled(s, key);
    }
    match (obj["kind"].as_str().unwrap_or_default(), key) {
        ("shape_mask", "sides") => obj["shape"] == "polygon",
        ("shape_mask", "points" | "inner_radius") => obj["shape"] == "star",
        ("shape_mask", "radius") => matches!(
            obj["shape"].as_str(),
            None | Some("rectangle" | "polygon" | "star")
        ),
        ("crop_pad", "left" | "top" | "right" | "bottom") => obj["area"].is_null(),
        (_, "animations") => false,
        _ => true,
    }
}

pub(super) fn append(s: &App, mut body: El, value: &Value, fields: &[Field]) -> El {
    for f in fields.iter().filter(|f| visible(s, value, &f.name)) {
        body = field(s, body, value, f, &f.name);
        if f.name == "countdown_seconds" && !value[&f.name].is_null() {
            body = body.child(after_countdown(s));
        }
    }
    body
}

fn field(s: &App, mut body: El, obj: &Value, f: &Field, path: &str) -> El {
    let raw = &obj[&f.name];
    let v = if raw.is_null() {
        f.default.as_ref().unwrap_or(raw)
    } else {
        raw
    };
    let key = format!("{}{path}", s.properties.scope());
    let dest = path.to_owned();
    let label = if f.unit.is_empty() {
        f.label.clone()
    } else {
        format!("{} ({})", f.label, f.unit)
    };
    let kind = obj["kind"].as_str().unwrap_or_default();
    let control = if f.name == "transition" && kind == "slideshow" {
        let kinds = vec![(json!("cut"), "Cut".into()), (json!("fade"), "Fade".into())];
        let kind = v["kind"].as_str().unwrap_or("fade");
        let picker = choice(
            s,
            "transition-kind",
            "Transition",
            &json!(kind),
            kinds,
            |s, kind| {
                let p = &mut s.properties;
                p.discard_inputs(&format!("{}transition.", p.scope()));
                write(p, "transition", json!({"kind": kind}));
            },
        );
        body = body.child(line("Transition", picker));
        if kind == "fade" {
            let duration = v["duration_ms"].as_u64().unwrap_or(300);
            body = body.child(line(
                "Duration (ms)",
                row().child(input(
                    s,
                    "transition.duration_ms",
                    "Fade duration",
                    &duration.to_string(),
                    "300",
                    |s, raw| {
                        let duration = raw
                            .trim()
                            .parse::<u32>()
                            .map_err(|_| "Enter a duration in milliseconds.")?;
                        write(
                            &mut s.properties,
                            "transition",
                            json!({"kind":"fade","duration_ms":duration}),
                        );
                        Ok(())
                    },
                )),
            ));
        }
        return body;
    } else if matches!(path, "sidechain_source" | "mask_source" | "mask_scene") {
        let mut options: Options = vec![(Value::Null, "None".into())];
        if let Some(setup) = s.session.setup.as_deref() {
            if path == "mask_scene" {
                options.extend(
                    setup
                        .scenes
                        .iter()
                        .map(|sc| (json!(sc.id), model::scene_name(sc).to_owned())),
                );
            } else {
                let audio = path == "sidechain_source";
                options.extend(
                    setup
                        .sources
                        .iter()
                        .filter(|src| {
                            src.id != s.arg
                                && if audio {
                                    src.kind.has_audio()
                                } else {
                                    src.kind.has_video()
                                }
                        })
                        .map(|src| (json!(src.id), model::source_name(src).to_owned())),
                );
            }
        }
        choice(s, path, &label, v, options, move |s, value| {
            write(&mut s.properties, &dest, value)
        })
    } else {
        match &f.ty {
            FieldType::Boolean => {
                let on = v.as_bool().unwrap_or(false);
                kit::toggle(key, &label, on, move |s| {
                    write(&mut s.properties, &dest, json!(!on))
                })
            }
            FieldType::Enum(options) => {
                let opts = options
                    .iter()
                    .map(|o| (o.clone(), schema::humanize(&text(o))))
                    .collect();
                choice(s, path, &label, v, opts, move |s, value| {
                    write(&mut s.properties, &dest, value)
                })
            }
            FieldType::Object(inner) => {
                let on = !raw.is_null();
                let start = schema::start_value(f);
                let toggle = kit::toggle(key, &label, on, move |s| {
                    let p = &mut s.properties;
                    p.discard_inputs(&format!("{}{dest}.", p.scope()));
                    write(p, &dest, if on { Value::Null } else { start.clone() });
                });
                body = body.child(line("", toggle).help(&f.description));
                if on {
                    for child in inner {
                        let name = format!("{path}.{}", child.name);
                        body = field(s, body, raw, child, &name);
                    }
                }
                return body;
            }
            FieldType::Strings if path == "files" => files(s, v, path),
            FieldType::String if matches!(path, "text" | "css") => paragraph(s, key, &label, dest),
            FieldType::String => {
                let optional = f.optional;
                let file = matches!(f.name.as_str(), "path" | "file" | "image" | "matte");
                let hint = if file {
                    "File path"
                } else if optional {
                    "None"
                } else {
                    &label
                };
                let mut field = row().center_y().gap(6.).child(input(
                    s,
                    path,
                    &label,
                    &text(v),
                    hint,
                    move |s, text| {
                        let value = if optional && text.is_empty() {
                            Value::Null
                        } else {
                            json!(text)
                        };
                        write(&mut s.properties, &dest, value);
                        Ok(())
                    },
                ));
                if file && engine::is_local() {
                    field = field.child(browse(s, path, false));
                }
                field
            }
            FieldType::Color => {
                let optional = f.optional;
                color(s, path, &label, &text(v), optional, move |s, value| {
                    write(&mut s.properties, &dest, value)
                })
            }
            FieldType::Number { .. } | FieldType::Json | FieldType::Strings => {
                let optional = f.optional;
                let number = match &f.ty {
                    FieldType::Number { integer, .. } => Some(*integer),
                    _ => None,
                };
                let hint = if number.is_none() {
                    "JSON"
                } else if optional {
                    "Auto"
                } else {
                    "0"
                };
                let name = label.clone();
                row().child(input(s, path, &label, &text(v), hint, move |s, raw| {
                    let raw = raw.trim();
                    let value = if raw.is_empty() && optional {
                        Value::Null
                    } else {
                        match number {
                            Some(true) => raw.parse::<i64>().ok().map(|v| json!(v)),
                            Some(false) => raw
                                .parse::<f64>()
                                .ok()
                                .filter(|v| v.is_finite())
                                .map(|v| json!(v)),
                            None => serde_json::from_str::<Value>(raw).ok(),
                        }
                        .ok_or_else(|| {
                            format!(
                                "{name}: enter {}.",
                                match number {
                                    Some(true) => "a whole number",
                                    Some(false) => "a number",
                                    None => "valid JSON",
                                }
                            )
                        })?
                    };
                    write(&mut s.properties, &dest, value);
                    Ok(())
                }))
            }
        }
    };
    let caption = if matches!(f.ty, FieldType::Boolean) {
        ""
    } else {
        &label
    };
    body.child(line(caption, control).help(&f.description))
}

pub(super) fn color(
    s: &App,
    key: &str,
    label: &str,
    value: &str,
    optional: bool,
    update: impl Fn(&mut App, Value) + 'static,
) -> El {
    let swatch = Color(value.to_owned())
        .rgba()
        .map(|rgba| {
            let [r, g, b, a] = rgba.map(|v| (v * 255.).round() as u8);
            rune::Color::srgba_u8(r, g, b, a)
        })
        .unwrap_or_else(kit::inset);
    let name = label.to_owned();
    row()
        .center_y()
        .gap(8.)
        .child(
            el().size(22., 22.)
                .radius(3.)
                .fill(swatch)
                .border(1., kit::line()),
        )
        .child(input(
            s,
            key,
            label,
            value,
            if optional { "None" } else { "#rrggbb" },
            move |s, text| {
                let text = text.trim();
                if optional && text.is_empty() {
                    update(s, Value::Null);
                } else if Color(text.to_owned()).rgba().is_some() {
                    update(s, json!(text));
                } else {
                    return Err(format!("{name}: use #rgb, #rrggbb or #rrggbbaa."));
                }
                Ok(())
            },
        ))
}

fn files(s: &App, v: &Value, path: &str) -> El {
    let files = v.as_array().map(Vec::as_slice).unwrap_or_default();
    let mut view = col().gap(5.);
    for (i, value) in files.iter().enumerate() {
        let key = format!("properties/file/{i}");
        let mut entry = row().gap(4.).center_y().child(
            kit::field(&key, &text(value), "File path", move |s, path| {
                if let Some(v) = s.properties.source["files"].get_mut(i) {
                    *v = json!(path);
                }
            })
            .label(format!("File {}", i + 1)),
        );
        if i > 0 {
            entry = entry.child(kit::icon(
                format!("{key}/up"),
                "chevron-up",
                "Move file up",
                move |s| {
                    if let Some(files) = s.properties.source["files"]
                        .as_array_mut()
                        .filter(|v| i < v.len())
                    {
                        files.swap(i, i - 1);
                    }
                },
            ));
        }
        view = view.child(entry.child(kit::icon(
            format!("{key}/remove"),
            "minus",
            "Remove file",
            move |s| {
                if let Some(files) = s.properties.source["files"]
                    .as_array_mut()
                    .filter(|v| i < v.len())
                {
                    files.remove(i);
                }
            },
        )));
    }
    let mut actions = row().gap(6.);
    if engine::is_local() {
        actions = actions.child(browse(s, path, true));
    }
    actions = actions.child(kit::button("properties/files/path", "Add path", |s| {
        add_paths(&mut s.properties, [String::new()])
    }));
    view.child(actions)
}

fn add_paths(p: &mut State, paths: impl IntoIterator<Item = String>) {
    if !p.source["files"].is_array() {
        p.source["files"] = json!([]);
    }
    if let Some(files) = p.source["files"].as_array_mut() {
        files.extend(paths.into_iter().map(Value::String));
    }
}

/// A local engine can use Rune's system picker. Remote paths are entered
/// as the engine sees them, never taken from this machine's filesystem.
fn browse(s: &App, path: &str, multiple: bool) -> El {
    let title = if multiple {
        "Add files…"
    } else {
        "Browse…"
    };
    let key = s.properties.scope();
    let generation = s.properties.generation;
    let path = path.to_owned();
    row()
        .key(format!("{key}{path}/browse"))
        .role("button")
        .label(title)
        .focusable(true)
        .tab_always(true)
        .focus_ring(2., 1., kit::accent())
        .press_on_return()
        .cursor(rune::Cursor::Pointer)
        .h(28.)
        .center_y()
        .px(10.)
        .fill(kit::control())
        .hover_fill(kit::hover())
        .radius(6.)
        .child(kit::label(title))
        .on_press(move |_: &mut App, tx: &mut Tx| {
            let options = FileDialogOptions {
                title: title.into(),
                ..Default::default()
            };
            let scope = key.clone();
            let path = path.clone();
            let answer = move |s: &mut App, result: rune::FileDialogFilesResult, _: &mut Tx| {
                if s.dialog != "properties"
                    || s.properties.saving
                    || s.properties.generation != generation
                    || s.properties.scope() != scope
                {
                    return;
                }
                match result {
                    Ok(Some(paths)) => {
                        let mut paths = paths.into_iter().map(|p| p.to_string_lossy().into_owned());
                        if multiple {
                            add_paths(&mut s.properties, paths);
                        } else if let Some(name) = paths.next() {
                            write(&mut s.properties, &path, json!(name));
                        }
                    }
                    Ok(None) => {}
                    Err(e) => s.error(e.to_string()),
                }
            };
            if multiple {
                tx.open_files(options, answer);
            } else {
                tx.open_file(options, move |s: &mut App, result, tx| {
                    answer(s, result.map(|p| p.map(|p| vec![p])), tx)
                });
            }
        })
}
