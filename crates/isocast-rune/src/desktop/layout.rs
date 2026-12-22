//! The four outside docks remember their widths. The mixer fills the space
//! left over. A resize only moves a divider until a neighbour hits its minimum.
use std::path::{Path, PathBuf};

use rune::{Cursor, El, Phase, el, row};
use serde_json::{Value, json};

use crate::{App, controls, kit, mixer, scenes, sources};

const DEFAULT: [f32; 5] = [210., 250., 0., 200., 200.];
const MIN: [f32; 5] = [140., 178., 228., 168., 172.];
const WIDTHS: [&str; 5] = [
    "scenes_width",
    "sources_width",
    "",
    "transitions_width",
    "controls_width",
];
const DOCKS: [&str; 5] = ["scenes", "sources", "mixer", "transitions", "controls"];

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PreviewPrefs {
    pub snapping: bool,
    pub distance: i32,
    pub limit_fps: bool,
}

impl Default for PreviewPrefs {
    fn default() -> Self {
        Self {
            snapping: true,
            distance: 8,
            limit_fps: false,
        }
    }
}

pub struct Layout {
    pub preview: PreviewPrefs,
    pub visible: [bool; 5],
    pub locked: bool,
    pub status: bool,
    pub transport: bool,
    widths: [f32; 5],
    start: [f32; 5],
    height: f32,
}

impl Default for Layout {
    fn default() -> Self {
        Self {
            preview: PreviewPrefs::default(),
            widths: DEFAULT,
            height: 0.,
            visible: [true; 5],
            locked: false,
            start: DEFAULT,
            status: true,
            transport: true,
        }
    }
}

pub(crate) fn path() -> PathBuf {
    std::env::var_os("ISOCAST_UI_PREFS")
        .map(PathBuf::from)
        .unwrap_or_else(|| isocast_protocol::api::support_folder().join("isocast-ui.json"))
}

pub(crate) fn read_prefs(path: &Path) -> std::io::Result<Value> {
    match std::fs::read(path) {
        Ok(data) => {
            let obj = serde_json::from_slice::<Value>(&data)?;
            if !obj.is_object() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "expected an object",
                ));
            }
            Ok(obj)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(json!({})),
        Err(e) => Err(e),
    }
}

pub(crate) fn write_prefs(path: &Path, obj: Value) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
    std::fs::write(&tmp, format!("{obj:#}\n"))?;
    std::fs::rename(tmp, path)
}

impl Layout {
    pub fn load() -> Self {
        let mut l = Self::default();
        if let Ok(obj) = read_prefs(&path()) {
            for (i, key) in WIDTHS.iter().enumerate() {
                if let Some(w) = obj[key].as_f64() {
                    l.widths[i] = w.clamp(0., 8192.) as f32;
                }
                l.visible[i] = obj[DOCKS[i]].as_bool().unwrap_or(true);
            }
            l.height = obj["docks_height"].as_f64().unwrap_or(0.).clamp(0., 8192.) as f32;
            l.status = obj["status_bar"].as_bool().unwrap_or(true);
            l.transport = obj["source_toolbar"].as_bool().unwrap_or(true);
            l.locked = obj["docks_locked"].as_bool().unwrap_or(false);
            l.preview.snapping = obj["snapping"]["enabled"].as_bool().unwrap_or(true);
            l.preview.distance = obj["snapping"]["distance"]
                .as_f64()
                .unwrap_or(8.)
                .round()
                .clamp(1., 40.) as i32;
            l.preview.limit_fps = obj["preview_rate"] == "30";
        }
        l
    }

    // Preserve unrelated preferences when switching between clients.
    pub fn save(&self) -> std::io::Result<()> {
        let mut obj = read_prefs(&path())?;
        for (i, key) in WIDTHS.iter().enumerate() {
            if !key.is_empty() {
                obj[key] = json!(self.widths[i]);
            }
            obj[DOCKS[i]] = json!(self.visible[i]);
        }
        obj["status_bar"] = json!(self.status);
        obj["source_toolbar"] = json!(self.transport);
        obj["docks_locked"] = json!(self.locked);
        obj["docks_height"] = json!(self.height);
        obj["snapping"] = json!({"enabled":self.preview.snapping,"distance":self.preview.distance});
        obj["preview_rate"] = json!(if self.preview.limit_fps {
            "30"
        } else {
            "canvas"
        });
        write_prefs(&path(), obj)
    }

    pub fn reset_docks(&mut self) {
        self.widths = DEFAULT;
        self.height = 0.;
        self.visible = [true; 5];
        self.locked = false;
    }

    fn fitted(&self, width: f32, shown: &[usize]) -> [f32; 5] {
        let mut result = [0.; 5];
        let free = width - (shown.len() - 1) as f32 - shown.iter().map(|&i| MIN[i]).sum::<f32>();
        let slack = |i: usize| (self.widths[i] - MIN[i]).max(0.);
        let fluid = if shown.contains(&2) {
            2
        } else {
            shown[shown.len() - 1]
        };
        let wanted = shown
            .iter()
            .filter(|&&i| i != fluid)
            .map(|&i| slack(i))
            .sum::<f32>();
        let ratio = (free / wanted.max(1.)).clamp(0., 1.);
        let mut remaining = width - (shown.len() - 1) as f32;
        for &i in shown {
            if i != fluid {
                result[i] = MIN[i] + (slack(i) * ratio).floor();
                remaining -= result[i];
            }
        }
        result[fluid] = remaining;
        result
    }

    fn rows(&self, h: f32) -> f32 {
        if self.height > 0. {
            self.height.clamp(170., (h - 220.).max(170.))
        } else {
            (h * (4. / 15.)).round().clamp(224., 320.)
        }
    }
}

fn dock(s: &App, index: usize) -> El {
    match index {
        0 => scenes::dock(s),
        1 => sources::dock(s),
        2 => mixer::dock(s),
        3 => controls::transitions(s),
        _ => controls::dock(s),
    }
}

fn divider(a: usize, b: usize, x: f32, widths: [f32; 5]) -> El {
    el().key(format!("split-{a}-{b}"))
        .cursor(Cursor::ResizeColumn)
        .absolute(x - 3., 0.)
        .w(7.)
        .h_full()
        .hover_fill(kit::accent().alpha(0.20))
        .label(format!("Resize {} and {}", DOCKS[a], DOCKS[b]))
        .on_drag(move |s: &mut App, d, tx| {
            if d.phase == Phase::Down {
                s.layout.start = widths;
                for (i, w) in widths.iter().enumerate() {
                    if *w == 0. {
                        s.layout.start[i] = s.layout.widths[i];
                    }
                }
            }
            let start = s.layout.start;
            let delta = if d.cancelled() {
                0.
            } else {
                d.dx.round()
                    .clamp((MIN[a] - start[a]).min(0.), (start[b] - MIN[b]).max(0.))
            };
            s.layout.widths = start;
            s.layout.widths[2] = 0.;
            if a != 2 {
                s.layout.widths[a] += delta;
            }
            if b != 2 {
                s.layout.widths[b] -= delta;
            }
            tx.instant();
        })
}

/// Everything under the stage: a toast stays above it, clear of every
/// control (and of Uncover above all).
pub fn below_stage(s: &App) -> f32 {
    let docks = if s.layout.visible.contains(&true) {
        s.layout.rows(s.height)
    } else {
        0.
    };
    let bar = |on: bool, height: f32| if on { height } else { 0. };
    docks
        + bar(s.layout.status, 24.)
        + bar(s.layout.transport, 52.)
        + crate::alerts::height(s)
        + crate::cues::height(s)
}

pub fn docks(s: &App, width: f32, height: f32) -> Option<El> {
    let shown: Vec<_> = (0..5).filter(|&i| s.layout.visible[i]).collect();
    if shown.is_empty() {
        return None;
    }
    let sizes = s.layout.fitted(width, &shown);
    let h = s.layout.rows(height);
    let mut strip = row().key("docks").gap(1.).h(h).w_full().fill(kit::line());
    for &i in &shown {
        strip = strip.child(
            el().key(DOCKS[i])
                .w(sizes[i])
                .h_full()
                .clip_soft(0.)
                .fill(kit::panel())
                .child(dock(s, i)),
        );
    }
    if !s.layout.locked {
        let mut x = 0.;
        for pair in shown.windows(2) {
            x += sizes[pair[0]];
            strip = strip.child(divider(pair[0], pair[1], x, sizes));
            x += 1.;
        }
        strip = strip.child(
            el().key("split-height")
                .label("Resize docks")
                .cursor(Cursor::ResizeRow)
                .absolute(0., -3.)
                .w_full()
                .h(7.)
                .hover_fill(kit::accent().alpha(0.20))
                .on_drag(move |s: &mut App, d, tx| {
                    if d.phase == Phase::Down {
                        d.data = h;
                    }
                    s.layout.height = (d.data - if d.cancelled() { 0. } else { d.dy })
                        .round()
                        .clamp(170., (height - 220.).max(170.));
                    tx.instant();
                }),
        );
    }
    Some(strip)
}
