//! One subscription per visible target. The receiver owns the connection, rate
//! changes and decoding; the window latches just its newest picture and revision.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use base64::Engine as _;
use image::{ImageFormat, RgbaImage};
use isocast_client::shared::SharedFrame;
use isocast_client::{Client, DaemonError};
use isocast_protocol::CanvasId;
use isocast_protocol::api::{
    Frame, FrameParams, Method, RpcError, SharedFramesParams, Snapshot, SnapshotParams,
};
use isocast_protocol::hello::EngineOs;
use rune::{El, Pixels, Waker, el};

pub use crate::compositor::VideoCompositor;

#[derive(Default)]
pub struct Feeds {
    feeds: HashMap<String, Feed>,
    wake: Option<Waker>,
    generation: u64,
    next_mark: u32,
    changed: bool,
    /// Linux copies a shared picture into Rune pixels. The window can
    /// stall after polling but before it actually redraws those pixels.
    #[cfg(target_os = "linux")]
    displayed: std::cell::RefCell<Vec<Arc<SharedFrame>>>,
}

#[derive(Clone, Copy, Default, PartialEq)]
struct Want {
    width: u32,
    height: u32,
    fps: u32,
}

impl Want {
    fn shared_size(self) -> (Option<u32>, Option<u32>) {
        if cfg!(target_os = "linux") {
            // Match the desktop client's width ladder: avoid a fresh shared
            // memory ring and a software scaling pass at every resize tick.
            let step = match self.width {
                ..=480 => 480,
                481..=640 => 640,
                _ => 960,
            };
            (Some(step), None)
        } else {
            (Some(self.width), Some(self.height))
        }
    }
}

struct Feed {
    mark: u32,
    want: Want,
    inbox: Arc<Inbox>,
    shared: Option<Arc<SharedFrame>>,
    pixels: Option<Pixels>,
    revision: Option<u64>,
    error: Option<String>,
    // The compositor draws with &App. Change transport on the next poll,
    // never during the pass that still refers to the old picture.
    rejected: Cell<Option<String>>,
}

impl Feeds {
    pub fn set_waker(&mut self, wake: Waker) {
        self.wake = Some(wake.clone());
        let mut pending = false;
        for feed in self.feeds.values() {
            let mut slot = feed.inbox.slot.lock().unwrap();
            slot.wake = Some(wake.clone());
            pending |= slot.latest.is_some();
        }
        if pending {
            wake();
        }
    }

    pub fn sync(&mut self, targets: &[(String, u32, u32, u32)]) {
        // A watcher can disconnect and reconnect between UI polls. Never
        // carry images, pending writes or sequence numbers across that gap.
        let (up, generation) = crate::daemon::link();
        if generation != self.generation || !up {
            self.changed |= !self.feeds.is_empty();
            self.feeds.clear();
            self.generation = generation;
            if !up {
                return;
            }
        }

        // A multiview can show the same target in more than one place.
        let mut wants = HashMap::<&str, Want>::with_capacity(targets.len());
        for (target, width, height, fps) in targets {
            if target.is_empty() || *width == 0 || *height == 0 || *fps == 0 {
                continue;
            }
            let want = wants.entry(target).or_default();
            want.width = want.width.max((*width).clamp(16, 8192));
            want.height = want.height.max((*height).clamp(16, 8192));
            want.fps = want.fps.max((*fps).min(60));
        }

        let before = self.feeds.len();
        self.feeds.retain(|target, feed| {
            let Some(want) = wants.remove(target.as_str()) else {
                return false;
            };
            if feed.want != want {
                feed.want = want;
                feed.inbox.slot.lock().unwrap().want = Some(want);
            }
            true
        });
        self.changed |= before != self.feeds.len() || !wants.is_empty();
        for (target, want) in wants {
            loop {
                self.next_mark = self.next_mark.wrapping_add(1).max(1);
                if !self.feeds.values().any(|f| f.mark == self.next_mark) {
                    break;
                }
            }
            self.feeds.insert(
                target.into(),
                Feed::start(target, self.next_mark, want, self.wake.clone(), true),
            );
        }
    }

    pub fn poll(&mut self) -> bool {
        let mut changed = std::mem::take(&mut self.changed);
        for (target, feed) in &mut self.feeds {
            if let Some(message) = feed.rejected.take() {
                // A fresh inbox also discards any shared frames that arrived
                // between the failed import and this poll.
                *feed = Feed::start(target, feed.mark, feed.want, self.wake.clone(), false);
                feed.error.get_or_insert(message);
                changed = true;
            }
            changed |= feed.poll();
        }
        changed
    }

    /// Called only after Rune has drawn a replacement or a blank frame.
    #[cfg(target_os = "linux")]
    pub fn drawn(&self) {
        let mut displayed = self.displayed.borrow_mut();
        displayed.clear();
        displayed.extend(self.feeds.values().filter_map(|feed| feed.shared.clone()));
    }

    pub fn picture(&self, target: &str) -> El {
        let blank = el().w_full().h_full();
        let Some(feed) = self.feeds.get(target) else {
            return blank;
        };
        match &feed.pixels {
            Some(pixels) => blank.pixels(pixels),
            None if feed.shared.is_some() => crate::compositor::picture(feed.mark),
            None => blank,
        }
    }

    /// Sources, scene tiles and PNG snapshots have no setup stamp.
    pub fn has_picture(&self, target: &str) -> bool {
        self.feeds
            .get(target)
            .is_some_and(|f| f.shared.is_some() || f.pixels.is_some())
    }

    /// Offscreen capture waits for all requested monitors, including scene
    /// tiles and formats without a setup revision. A reported error is a
    /// renderable outcome too (otherwise an unavailable camera holds every snap).
    pub fn ready_for_snapshot(&self) -> bool {
        self.feeds
            .keys()
            .all(|id| self.has_picture(id) || self.error(id).is_some())
    }

    pub fn revision(&self, target: &str) -> Option<u64> {
        self.feeds.get(target)?.revision
    }

    pub fn error(&self, target: &str) -> Option<&str> {
        self.feeds.get(target)?.error.as_deref()
    }

    /// The compositor retains this lease through completion of the GPU pass.
    #[cfg_attr(target_os = "linux", allow(dead_code))]
    pub fn gpu_frame(&self, mark: u32) -> Option<Arc<SharedFrame>> {
        self.feeds.values().find(|f| f.mark == mark)?.shared.clone()
    }

    #[cfg_attr(target_os = "linux", allow(dead_code))]
    pub fn gpu_error(&self, mark: u32, message: String) {
        if let Some(feed) = self
            .feeds
            .values()
            .find(|f| f.mark == mark && f.shared.is_some())
            && feed.rejected.replace(Some(message)).is_none()
            && let Some(wake) = &self.wake
        {
            wake();
        }
    }
}

enum Update {
    #[cfg(not(target_os = "linux"))]
    Gpu(Arc<SharedFrame>),
    Pixels(RgbaImage, Option<u64>, Option<Arc<SharedFrame>>),
    Lost(String),
}

#[derive(Default)]
struct Inbox {
    slot: Mutex<Slot>,
    stop: Condvar,
}

#[derive(Default)]
struct Slot {
    want: Option<Want>,
    wake: Option<Waker>,
    latest: Option<Update>,
    #[cfg(target_os = "linux")]
    spare: Vec<u8>,
}

impl Feed {
    fn start(target: &str, mark: u32, want: Want, wake: Option<Waker>, shared: bool) -> Self {
        let inbox = Arc::new(Inbox {
            slot: Mutex::new(Slot {
                want: Some(want),
                wake,
                ..Slot::default()
            }),
            stop: Condvar::new(),
        });
        let target = target.to_string();
        let receiver = inbox.clone();
        let failed = inbox.clone();
        let thread = isocast_diagnostics::spawn(
            "preview",
            move || receiver.receive(&target, shared),
            move |why| failed.push(Update::Lost(why)),
        );
        Self {
            mark,
            want,
            inbox,
            shared: None,
            pixels: None,
            revision: None,
            error: thread
                .err()
                .map(|e| format!("Could not start preview: {e}")),
            rejected: Cell::new(None),
        }
    }

    fn poll(&mut self) -> bool {
        let update = self.inbox.slot.lock().unwrap().latest.take();
        match update {
            None => return false,
            Some(Update::Lost(why)) => {
                if self.error.as_ref() == Some(&why) {
                    return false;
                }
                self.shared = None;
                self.pixels = None;
                self.revision = None;
                self.error = Some(why);
            }
            #[cfg(not(target_os = "linux"))]
            Some(Update::Gpu(frame)) => {
                self.revision = frame.revision;
                self.shared = Some(frame);
                self.pixels = None;
                self.error = None;
            }
            Some(Update::Pixels(image, revision, lease)) => {
                let pixels = self.pixels.get_or_insert_with(Pixels::new);
                let spare = pixels.replace(image.width(), image.height(), image.into_raw());
                #[cfg(target_os = "linux")]
                {
                    self.inbox.slot.lock().unwrap().spare = spare;
                }
                #[cfg(not(target_os = "linux"))]
                drop(spare);
                self.shared = lease;
                self.revision = revision;
                self.error = None;
            }
        }
        true
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.shared = None;
        let mut slot = self.inbox.slot.lock().unwrap();
        slot.want = None;
        slot.wake = None;
        self.inbox.stop.notify_one();
    }
}

impl Inbox {
    fn want(&self) -> Option<Want> {
        self.slot.lock().unwrap().want
    }

    fn wait(&self, duration: Duration) {
        drop(
            self.stop
                .wait_timeout_while(self.slot.lock().unwrap(), duration, |s| s.want.is_some()),
        );
    }

    fn push(&self, update: Update) {
        let (old, wake) = {
            let mut slot = self.slot.lock().unwrap();
            if slot.want.is_none() {
                return;
            }
            let wake = if slot.latest.is_none() {
                slot.wake.clone()
            } else {
                None
            };
            (slot.latest.replace(update), wake)
        };
        // Returning a shared slot can write to the daemon. Never do it
        // under the lock the window takes.
        drop(old);
        if let Some(wake) = wake {
            wake();
        }
    }

    fn receive(&self, target: &str, shared: bool) {
        const RETRY: Duration = Duration::from_millis(250);
        let mut delay = RETRY;
        let mut prefer_shared = shared && crate::engine::is_local();
        let mut misses = 0;
        while self.want().is_some() {
            let mut received = false;
            let mut attempted_shared = false;
            let result = crate::daemon::connect().and_then(|client| {
                if prefer_shared && ready() {
                    attempted_shared = true;
                    self.shared(client, target, &mut received)
                } else {
                    self.stills(client, target, prefer_shared, &mut received)
                }
            });
            let Err(error) = result else { continue };
            if self.want().is_none() {
                return;
            }
            if received {
                delay = RETRY;
                misses = 0;
            }
            self.push(Update::Lost(format!("{error:#}")));
            if attempted_shared {
                // A resize can withdraw an offered ring. Retry transient
                // handoff errors, but skip straight to stills on an old engine.
                misses += 1;
                if misses >= 3
                    || error.downcast_ref::<DaemonError>().is_some_and(|e| {
                        matches!(e.code(), RpcError::METHOD_NOT_FOUND | RpcError::UNSUPPORTED)
                    })
                {
                    prefer_shared = false;
                    continue;
                }
            }
            self.wait(delay);
            delay = (delay * 2).min(Duration::from_secs(5));
        }
    }

    fn shared(&self, client: Client, target: &str, received: &mut bool) -> Result<()> {
        let Some(mut want) = self.want() else {
            return Ok(());
        };
        let (max_width, max_height) = want.shared_size();
        let mut stream = client.shared_frames(SharedFramesParams {
            target: target.into(),
            max_width,
            max_height,
            fps: Some(want.fps),
            slots: None,
            filtered: true,
        })?;
        let control = stream.controller();
        // The daemon bounds this by the slots in its current and retiring
        // rings. Keep the last reference here so ordinary release IPC and GPU
        // resource destruction run on the receiver, not the window thread.
        let mut leases = Vec::<Arc<SharedFrame>>::new();
        while let Some(next) = self.want() {
            leases.retain(|f| Arc::strong_count(f) > 1);
            if next.shared_size() != want.shared_size() {
                let (width, height) = next.shared_size();
                control.set_size(width, height)?;
            }
            if next.fps != want.fps {
                control.set_fps(next.fps)?;
            }
            want = next;
            let Some(frame) = stream.newest(Some(Duration::from_millis(50)))? else {
                continue;
            };
            *received = true;
            let frame = Arc::new(frame);
            leases.push(frame.clone());
            #[cfg(target_os = "linux")]
            self.shared_pixels(frame)?;
            #[cfg(not(target_os = "linux"))]
            self.push(Update::Gpu(frame));
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn shared_pixels(&self, frame: Arc<SharedFrame>) -> Result<()> {
        let mut bytes = std::mem::take(&mut self.slot.lock().unwrap().spare);
        bytes.clear();
        bytes.extend_from_slice(frame.surface().pixels());
        let image = RgbaImage::from_raw(frame.width(), frame.height(), bytes)
            .context("Invalid shared preview dimensions")?;
        self.push(Update::Pixels(image, frame.revision, Some(frame)));
        Ok(())
    }

    fn stills(
        &self,
        mut client: Client,
        target: &str,
        waiting_for_gpu: bool,
        received: &mut bool,
    ) -> Result<()> {
        // The Windows engine has no JPEG encoder. Its snapshot RPC sends
        // real PNG pictures, including the live program, with no revision.
        let png = client
            .hello()
            .map_or_else(EngineOs::current, |hello| hello.os)
            == EngineOs::Windows;
        let mut previous_size = None;
        let mut after = None;
        while let Some(want) = self.want() {
            if waiting_for_gpu && ready() {
                break;
            }
            let start = Instant::now();
            let size = (want.width, want.height);
            if previous_size.replace(size) != Some(size) {
                after = None;
            }
            let width = want.width.min(1280);
            if png {
                let snapshot: Snapshot =
                    client.call(Method::Snapshot(snapshot_params(target, width)?))?;
                let image = decode(
                    &snapshot.png_base64,
                    ImageFormat::Png,
                    snapshot.width,
                    snapshot.height,
                )?;
                self.push(Update::Pixels(image, None, None));
                *received = true;
            } else {
                let reply = client.call::<Frame>(Method::Frame(FrameParams {
                    target: target.into(),
                    max_width: Some(width),
                    after,
                    timeout_ms: Some(1000),
                    quality: Some(0.7),
                    fps: Some(want.fps),
                }));
                match reply {
                    Ok(frame) => {
                        ensure!(
                            frame.target == target,
                            "The engine sent a different preview target"
                        );
                        let image = decode(
                            &frame.jpeg_base64,
                            ImageFormat::Jpeg,
                            frame.width,
                            frame.height,
                        )?;
                        after = Some(frame.seq);
                        self.push(Update::Pixels(image, frame.revision, None));
                        *received = true;
                    }
                    // A still source need not send another frame.
                    Err(error)
                        if error.downcast_ref::<DaemonError>().is_some_and(|e| {
                            e.code() == RpcError::FAILED && e.0.message.contains("ask again")
                        }) => {}
                    Err(error) => return Err(error),
                }
            }
            let period = Duration::from_secs(1) / want.fps.min(5);
            self.wait(period.saturating_sub(start.elapsed()));
        }
        Ok(())
    }
}

// Windows captures the retirement queue when a frame is received. If Rune
// is still opening its GPU, use stills until the compositor registers it.
fn ready() -> bool {
    #[cfg(windows)]
    return isocast_client::shared::rendering_gpu().is_some();
    #[cfg(not(windows))]
    true
}

fn snapshot_params(target: &str, width: u32) -> Result<SnapshotParams> {
    let mut params = SnapshotParams {
        source: None,
        scene: None,
        preview: false,
        width: Some(width),
    };
    if let Some((canvas, preview)) = CanvasId::from_target(target) {
        ensure!(
            canvas.is_main(),
            "Windows snapshots cannot show the {canvas} canvas"
        );
        params.preview = preview;
    } else if let Some((canvas, scene)) = CanvasId::from_scene_target(target) {
        ensure!(
            canvas.is_main(),
            "Windows snapshots cannot show the {canvas} canvas"
        );
        params.scene = Some(scene.into());
    } else {
        params.source = Some(target.into());
    }
    Ok(params)
}

fn decode(data: &str, format: ImageFormat, width: u32, height: u32) -> Result<RgbaImage> {
    ensure!(
        (1..=1280).contains(&width)
            && (1..=8192).contains(&height)
            && data.len() <= 64 * 1024 * 1024,
        "Invalid preview size"
    );
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .context("Invalid preview data")?;
    let mut reader = image::ImageReader::with_format(std::io::Cursor::new(bytes), format);
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(width);
    limits.max_image_height = Some(height);
    reader.limits(limits);
    let image = reader
        .decode()
        .context("Could not decode preview")?
        .into_rgba8();
    ensure!(
        image.dimensions() == (width, height),
        "Incorrect preview dimensions"
    );
    Ok(image)
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn cover_waits_for_the_linux_projector_to_replace_or_blank_the_copy() -> Result<()> {
    use isocast_client::shared::{LocalRing, Surface};

    let ring = LocalRing::new(vec![Surface::rgba(2, 2)?, Surface::rgba(2, 2)?])?;
    let inbox = Arc::new(Inbox::default());
    inbox.slot.lock().unwrap().want = Some(Want::default());
    let mut feeds = Feeds::default();
    feeds.feeds.insert(
        "program".into(),
        Feed {
            mark: 1,
            want: Want::default(),
            inbox: inbox.clone(),
            shared: None,
            pixels: None,
            revision: None,
            error: None,
            rejected: Cell::new(None),
        },
    );
    let receive = |color: [u8; 4], revision| -> Result<u32> {
        let slot = ring.take()?.expect("one free slot");
        ring.surfaces()[slot as usize].write(&color.repeat(4), 8, false)?;
        inbox.shared_pixels(Arc::new(ring.frame(slot, revision, Some(revision))))?;
        Ok(slot)
    };
    let private = receive([255, 0, 0, 255], 1)?;
    assert!(feeds.poll());
    assert!(feeds.has_picture("program"));
    feeds.drawn();
    assert_eq!(feeds.revision("program"), Some(1));
    // The receiver is running; the window has stopped drawing.
    let covered = receive([0, 0, 255, 255], 2)?;
    assert_ne!(private, covered, "reused the displayed private slot");
    assert_eq!(ring.take()?, None);
    assert_eq!(feeds.revision("program"), Some(1));
    assert!(feeds.poll());
    assert_eq!(feeds.revision("program"), Some(2));
    assert_eq!(ring.take()?, None, "poll is not presentation");
    feeds.drawn();
    assert_eq!(ring.take()?, Some(private));
    inbox.push(Update::Lost("stream ended".into()));
    assert!(feeds.poll());
    assert!(!feeds.has_picture("program"));
    assert_eq!(ring.take()?, None, "the blank has not drawn yet");
    feeds.drawn();
    assert_eq!(ring.take()?, Some(covered));
    Ok(())
}
