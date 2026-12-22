//! Cover (`cover`): one call or hotkey that hides every canvas at once and
//! mutes the microphones, and puts everything back.
//!
//! The setup only says what viewers see meanwhile (`[cover]`). Being
//! covered is the engine's own state, never part of the setup or its
//! history.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{MaskRef, Scene, SceneItem, Setup, SourceKind};

/// What viewers see and hear while the program is covered (`cover`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CoverSettings {
    /// The scene (an id) every canvas shows while covered, such as a "Be
    /// right back" scene. Absent: black. It can't show a screen, window or
    /// application source, directly or through scenes, groups or masks,
    /// because those may show what is being hidden.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    /// Mute every microphone in the program, the streams and the previews
    /// while covered. ISO files keep recording them.
    #[serde(default = "yes")]
    pub mute: bool,
}

fn yes() -> bool {
    true
}

impl Default for CoverSettings {
    fn default() -> Self {
        Self {
            scene: None,
            mute: true,
        }
    }
}

impl CoverSettings {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// `cover`'s params.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CoverParams {
    /// True hides every canvas and mutes the microphones now; false shows
    /// what each canvas has on air again and lifts the mute.
    pub on: bool,
    /// Why, for the people and agents who see `status.cover` (like ".env
    /// opened"). Never shown to viewers. Cut to 200 characters. Ignored
    /// with `on: false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// The kinds of source whose picture is whatever is on this computer's
/// screen: never part of a cover.
pub const SCREEN_KINDS: [&str; 3] = ["display", "window", "application"];
/// The kinds that capture sound in the room, which `cover` mutes. The
/// synthetic tone counts: it stands in for a microphone where there is
/// none.
pub const MICROPHONE_KINDS: [&str; 2] = ["microphone", "tone"];

/// The longest `reason` kept, in characters.
pub const MAX_REASON: usize = 200;

/// Whether the program is covered, since when and why.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CoverStatus {
    /// Increases on every Cover change, including Off, for this daemon.
    /// On separate connections, ignore a lower revision than one already seen.
    #[serde(default)]
    pub revision: u64,
    /// Every canvas is hidden from viewers. `status.scene`,
    /// `vertical_scene` and `canvases[].scene` then say which scene each
    /// canvas shows once it is uncovered, not what viewers see.
    pub on: bool,
    /// When it was covered (local time, RFC 3339), while it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    /// Why, if whoever covered it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Who covered it: the paired computer or the request's author label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    /// The scene viewers see while it is covered (or would, while it
    /// isn't); absent means black.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    /// The microphones (source ids) kept out of the program and the
    /// streams now. Their own `audio.muted` setting doesn't change.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub muted: Vec<String>,
    /// Something to know, like why it is black though `cover.scene` names a
    /// scene, or that it was covered before the engine last restarted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// What `cover` did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Covered {
    /// Latest state when replying. A newer change can supersede the request
    /// during the output wait (see `warnings`).
    pub cover: CoverStatus,
    /// True for On, Off or a repeated On that adds microphone muting.
    /// Repeating On keeps the first `since` and `reason`.
    pub changed: bool,
    /// With `on: true`, how long it took from the engine taking the call
    /// until the running outputs acknowledged Cover, in milliseconds.
    /// Excludes time waiting for the save. Absent if idle, superseded or
    /// still waiting for an output after a second (see `warnings`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown_after_ms: Option<f64>,
    /// A late output, unconfirmed restart protection, or a newer change
    /// that superseded the request. Check `cover.on`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

impl SourceKind {
    /// Whether `cover` mutes it (see [`MICROPHONE_KINDS`]).
    pub fn is_microphone(&self) -> bool {
        MICROPHONE_KINDS.contains(&self.label())
    }

    /// Whether a cover may not show it (see [`SCREEN_KINDS`]).
    pub fn is_screen(&self) -> bool {
        SCREEN_KINDS.contains(&self.label())
    }
}

impl Setup {
    /// The scene to show while covered: `cover.scene`, if it exists and
    /// shows no screen. None is black. Checked again wherever it is used,
    /// not only by `validate`: a setup file edited by hand must not turn a
    /// cover into a leak.
    pub fn cover_scene(&self) -> Option<&Scene> {
        let scene = self.scene_by_id(self.cover.scene.as_deref()?)?;
        self.cover_exposes(scene).is_none().then_some(scene)
    }

    /// The ids of the microphones `cover` mutes.
    pub fn microphones(&self) -> impl Iterator<Item = &str> {
        self.sources
            .iter()
            .filter(|source| source.kind.is_microphone())
            .map(|source| source.id.as_str())
    }

    fn scene_by_id(&self, id: &str) -> Option<&Scene> {
        self.scenes.iter().find(|scene| scene.id == id)
    }

    /// Every source `scene` could show or be masked by on any canvas, each
    /// once. Hidden items and disabled masks count: showing one while
    /// covered would reveal it.
    pub fn cover_sources<'a>(&'a self, scene: &'a Scene) -> Vec<&'a str> {
        let reached = self.cover_reaches(scene);
        reached.into_iter().map(|(id, _)| id).collect()
    }

    /// The first screen, window or application source among them, and the
    /// way to it.
    fn cover_exposes<'a>(&'a self, scene: &'a Scene) -> Option<(&'a str, String)> {
        self.cover_reaches(scene).into_iter().find(|(id, _)| {
            self.source(id)
                .is_some_and(|source| source.kind.is_screen())
        })
    }

    fn cover_reaches<'a>(&'a self, scene: &'a Scene) -> Vec<(&'a str, String)> {
        let mut scenes = vec![(scene, String::new())];
        let mut sources: Vec<(&str, String)> = Vec::new();
        let (mut next_scene, mut next_source) = (0, 0);
        loop {
            if let Some((scene, way)) = scenes.get(next_scene).cloned() {
                next_scene += 1;
                let arranged = scene.vertical.iter().chain(scene.canvases.values());
                for items in
                    std::iter::once(&scene.items).chain(arranged.map(|layout| &layout.items))
                {
                    each_item(items, &mut |item| {
                        if let Some(id) = item.source.as_deref()
                            && !sources.iter().any(|(seen, _)| *seen == id)
                        {
                            sources.push((id, way.clone()));
                        }
                        if let Some(nested) =
                            item.scene.as_deref().and_then(|id| self.scene_by_id(id))
                            && !scenes.iter().any(|(seen, _)| seen.id == nested.id)
                        {
                            scenes.push((nested, format!("{way} through scene {:?}", nested.id)));
                        }
                    });
                }
            } else if let Some((id, way)) = sources.get(next_source).cloned() {
                next_source += 1;
                let Some(source) = self.source(id) else {
                    continue;
                };
                for filter in &source.filters {
                    let crate::FilterKind::SourceMask(mask) = &filter.kind else {
                        continue;
                    };
                    let way = format!("{way} through {id:?}'s mask");
                    match mask.mask() {
                        Some(MaskRef::Source(mask))
                            if !sources.iter().any(|(seen, _)| *seen == mask) =>
                        {
                            sources.push((mask, way));
                        }
                        Some(MaskRef::Scene(mask)) => {
                            if let Some(mask) = self.scene_by_id(mask)
                                && !scenes.iter().any(|(seen, _)| seen.id == mask.id)
                            {
                                scenes.push((mask, way));
                            }
                        }
                        _ => {}
                    }
                }
            } else {
                return sources;
            }
        }
    }

    /// Why `cover.scene` can't be used, if it can't.
    pub fn cover_problem(&self) -> Option<String> {
        let id = self.cover.scene.as_deref()?;
        let usable = || {
            let ids: Vec<&str> = self
                .scenes
                .iter()
                .filter(|scene| self.cover_exposes(scene).is_none())
                .map(|scene| scene.id.as_str())
                .collect();
            if ids.is_empty() {
                "(none of this setup's scenes)".to_string()
            } else {
                ids.join(", ")
            }
        };
        let Some(scene) = self.scene_by_id(id) else {
            return Some(format!(
                "{id:?} is not a scene; valid: {}, or leave it out for black",
                usable()
            ));
        };
        let (source, way) = self.cover_exposes(scene)?;
        let kind = self.source(source).map_or("screen", |s| s.kind.label());
        Some(format!(
            "{id:?} contains {source:?} (a {kind} source){way}, which may show what is being \
             hidden; take it out of the scene, or use another: {}, or leave cover.scene out for \
             black",
            usable()
        ))
    }
}

/// Every item, and the items in its groups, shown or not.
fn each_item<'a>(items: &'a [SceneItem], f: &mut dyn FnMut(&'a SceneItem)) {
    for item in items {
        f(item);
        each_item(&item.children, f);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn setup(change: impl FnOnce(&mut Value)) -> Setup {
        let rect = json!({"x": 0, "y": 0, "width": 1280, "height": 720});
        let mut value = json!({
            "version": 1, "name": "cover", "canvas": {"width": 1280, "height": 720, "fps": 30},
            "sources": [
                {"id": "screen", "kind": "display"},
                {"id": "card", "kind": "color", "color": "#203040"},
                {"id": "mic", "kind": "microphone"},
            ],
            "scenes": [
                {"id": "live", "items": [{"source": "screen", "rect": rect}]},
                {"id": "brb", "items": [{"source": "card", "rect": rect}]},
                {"id": "inner", "items": [{"source": "card", "rect": rect}]},
            ],
            "cover": {"scene": "brb"},
            "recording": {"folder": "/tmp/x", "program": {"encoder": {"codec": "hevc"}, "audio": ["mic"]}}
        });
        change(&mut value);
        serde_json::from_value(value).unwrap()
    }

    fn problem(setup: &Setup) -> Option<String> {
        let issues = setup.validate();
        assert!(
            issues.iter().all(|issue| issue.path == "cover.scene"),
            "{issues:?}"
        );
        issues.first().map(|issue| issue.message.clone())
    }

    #[test]
    fn a_plain_cover_scene_is_used_and_defaults_stay_out_of_the_setup() {
        let setup = setup(|_| {});
        assert_eq!(problem(&setup), None);
        assert_eq!(setup.cover_scene().unwrap().id, "brb");
        assert!(setup.cover.mute);
        assert_eq!(setup.microphones().collect::<Vec<_>>(), ["mic"]);
        let mut plain = setup;
        plain.cover = CoverSettings::default();
        assert!(plain.cover_scene().is_none());
        assert!(serde_json::to_value(&plain).unwrap().get("cover").is_none());
    }

    #[test]
    fn a_missing_cover_scene_is_refused_and_would_be_black() {
        let setup = setup(|v| v["cover"]["scene"] = json!("gone"));
        let message = problem(&setup).unwrap();
        assert!(
            message.contains("\"gone\" is not a scene; valid: brb, inner"),
            "{message}"
        );
        assert!(setup.cover_scene().is_none());
    }

    #[test]
    fn a_screen_is_found_however_the_cover_scene_reaches_it() {
        let rect = json!({"x": 0, "y": 0, "width": 640, "height": 360});
        type Change = Box<dyn Fn(&mut Value)>;
        let reach: Vec<(&str, Change)> = vec![
            ("directly", {
                let rect = rect.clone();
                Box::new(move |v| {
                    v["scenes"][1]["items"][0] = json!({"source": "screen", "rect": rect});
                })
            }),
            ("in a hidden item", {
                let rect = rect.clone();
                Box::new(move |v| {
                    v["scenes"][1]["items"][0] =
                        json!({"source": "screen", "rect": rect, "visible": false});
                })
            }),
            ("in a group", {
                let rect = rect.clone();
                Box::new(move |v| {
                    v["scenes"][1]["items"][0] = json!({"id": "box", "rect": rect,
                        "children": [{"source": "screen", "rect": rect}]});
                })
            }),
            ("through a nested scene", {
                let rect = rect.clone();
                Box::new(move |v| {
                    v["scenes"][1]["items"][0] = json!({"scene": "inner", "rect": rect});
                    v["scenes"][2]["items"][0] = json!({"source": "screen", "rect": rect});
                })
            }),
            ("only on the vertical canvas", {
                let rect = rect.clone();
                Box::new(move |v| {
                    v["vertical"] = json!({"width": 720, "height": 1280, "fps": 30});
                    v["scenes"][1]["vertical"] =
                        json!({"items": [{"source": "screen", "rect": rect}]});
                })
            }),
            (
                "through a mask",
                Box::new(move |v| {
                    v["sources"][1]["filters"] =
                        json!([{"kind": "source_mask", "mask_source": "screen"}]);
                }),
            ),
        ];
        for (how, change) in reach {
            let setup = setup(change);
            let message = problem(&setup).unwrap_or_else(|| panic!("{how}: accepted"));
            assert!(
                message.contains("\"screen\" (a display source)"),
                "{how}: {message}"
            );
            // Even if it got past validation (a file edited by hand).
            assert!(setup.cover_scene().is_none(), "{how}");
        }
    }
}
