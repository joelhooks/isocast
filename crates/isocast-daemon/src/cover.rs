//! `cover`: hide everything viewers see at once, and put it back.
//!
//! The gate itself ([`isocast_engine::cover::Cover`]) is one for the
//! process, handed to every engine it starts, so nothing here has to be
//! applied again when an engine starts, a setup changes or a scene
//! switches. Turning it on takes no lock that anything slow holds.
//!
//! It stays on until someone turns it off. A small file beside the setup
//! (`<setup>.cover.json`, never the setup) keeps it across a crash: what
//! was being hidden may still be there when the engine comes back.

use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::*;
use isocast_engine::cover::CoverShown;
use isocast_protocol::cover::{CoverParams, CoverStatus, Covered, MAX_REASON};

/// How long `cover` waits for every running output's first covered frame.
/// It takes a few frames; longer means a canvas isn't drawing at all.
const SHOWN_WAIT: Duration = Duration::from_secs(1);

/// Since when, why and by whom the program is covered; also what is kept
/// on disk while it is.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Saved {
    since: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    by: Option<String>,
    mute: bool,
    /// It was on when the engine started.
    #[serde(skip)]
    restored: bool,
}

#[derive(Default)]
struct Current {
    revision: u64,
    saved: Option<Saved>,
    // Only what a Cover event needs. A setup save can hold daemon state
    // for longer than the entire output deadline.
    scene: Option<String>,
    microphones: Vec<String>,
    problem: Option<String>,
}

impl Current {
    /// `status.cover` and change events use the same committed snapshot.
    /// A later explicit On can already have closed the live gate while
    /// Off is publishing.
    fn status(&self) -> CoverStatus {
        let saved = self.saved.as_ref();
        let mut notes = Vec::new();
        if let Some(problem) = &self.problem {
            notes.push(format!("cover.scene: {problem}; it is black until then"));
        }
        if saved.is_some_and(|s| s.restored) {
            notes.push("it was covered when the engine last stopped, and stays so".into());
        }
        CoverStatus {
            revision: self.revision,
            on: saved.is_some(),
            since: saved.map(|s| s.since.clone()),
            reason: saved.and_then(|s| s.reason.clone()),
            by: saved.and_then(|s| s.by.clone()),
            scene: self.scene.clone(),
            muted: if saved.is_some_and(|s| s.mute) {
                self.microphones.clone()
            } else {
                Vec::new()
            },
            note: (!notes.is_empty()).then(|| notes.join(". ")),
        }
    }
}

/// One writer and at most one pending snapshot. While storage is stalled,
/// the latest request replaces an unstarted save. Only the writer touches
/// the file, so a delayed On cannot overwrite a later Off or stronger mute.
#[derive(Default)]
struct Saves {
    writing: bool,
    next: Option<Save>,
}

struct Save {
    path: PathBuf,
    saved: Option<Saved>,
    done: mpsc::SyncSender<Result<()>>,
}

impl Saves {
    fn write(queue: Arc<Mutex<Self>>) {
        loop {
            let job = {
                let mut queue = queue.lock();
                let Some(job) = queue.next.take() else {
                    queue.writing = false;
                    return;
                };
                job
            };
            let result = Runtime::save(&job.path, job.saved.as_ref());
            let _ = job.done.send(result);
        }
    }
}

#[derive(Default)]
pub(crate) struct Runtime {
    pub(crate) gate: Arc<isocast_engine::cover::Cover>,
    /// One change at a time. Turning it on shuts the gate before waiting
    /// for this. Release it before waiting for media or persistence.
    /// Never wait for daemon state while holding this lock.
    changing: Mutex<()>,
    state: Mutex<Current>,
    /// Where it is kept while on, once the daemon has looked there.
    file: Mutex<Option<PathBuf>>,
    saves: Arc<Mutex<Saves>>,
    /// The live setup turned `cover.mute` off. Kept here so covering needs
    /// no lock to know it.
    keeps_mics: AtomicBool,
}

/// What a caller asked: `toggle` is the hotkey's.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ask {
    On,
    Off,
    Toggle,
}

pub(crate) fn path() -> PathBuf {
    isocast_protocol::api::setup_path().with_extension("cover.json")
}

/// `reason` as kept: one trimmed line, never refused for its length.
fn tidy(reason: Option<String>) -> Option<String> {
    let reason: String = crate::show_log::clean_label(&reason?)
        .chars()
        .take(MAX_REASON)
        .collect();
    (!reason.is_empty()).then_some(reason)
}

impl Runtime {
    pub(crate) fn on(&self) -> bool {
        self.gate.is_on()
    }

    /// `setup` is live from now on.
    pub(crate) fn follow(&self, setup: &Setup) {
        let scene = setup.cover_scene().map(|s| s.id.clone());
        let problem = setup.cover_problem();
        let microphones = setup.microphones().map(str::to_owned).collect();
        let mut current = self.state.lock();
        self.keeps_mics.store(!setup.cover.mute, Ordering::SeqCst);
        current.scene = scene;
        current.problem = problem;
        current.microphones = microphones;
    }

    pub(crate) fn status(&self) -> CoverStatus {
        self.state.lock().status()
    }

    fn shut(&self) {
        self.gate.on(now(), !self.keeps_mics.load(Ordering::SeqCst));
    }

    fn queue_save(&self, saved: Option<Saved>) -> Option<mpsc::Receiver<Result<()>>> {
        let path = self.file.lock().clone()?;
        let (done, rx) = mpsc::sync_channel(1);
        let mut queue = self.saves.lock();
        queue.next = Some(Save { path, saved, done });
        if !queue.writing {
            queue.writing = true;
            let writer = self.saves.clone();
            let failed = writer.clone();
            if let Err(error) = isocast_diagnostics::spawn(
                "cover-save",
                move || Saves::write(writer),
                move |_| *failed.lock() = Saves::default(),
            ) {
                queue.writing = false;
                if let Some(job) = queue.next.take() {
                    let _ = job.done.send(Err(error.into()));
                }
            }
        }
        Some(rx)
    }

    fn save(path: &Path, saved: Option<&Saved>) -> Result<()> {
        match saved {
            Some(saved) => store::write_atomically(path, &serde_json::to_vec_pretty(saved)?),
            None => [path.with_added_extension("partial"), path.to_owned()]
                .iter()
                .try_for_each(|file| match std::fs::remove_file(file) {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
                    _ => Ok(()),
                }),
        }
        .with_context(|| path.display().to_string())
    }
}

impl Daemon {
    /// Cover the program from the start if it was covered when the last
    /// engine on this setup ended, however it ended: `path` is there. One
    /// that can't be read means it was covered too: only covering writes it.
    pub(crate) fn load_cover(&self, path: PathBuf) {
        *self.cover.file.lock() = Some(path.clone());
        // A crash during write_atomically can leave the new engagement
        // (or a stronger mute) beside a missing or older record.
        let partial = path.with_added_extension("partial");
        let saved = match std::fs::read(&partial).or_else(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                std::fs::read(&path)
            } else {
                Err(error)
            }
        }) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Ok(bytes) => serde_json::from_slice::<Saved>(&bytes).map_err(anyhow::Error::from),
            Err(error) => Err(error.into()),
        };
        let mut saved = saved.unwrap_or_else(|error| {
            isocast_diagnostics::diagnostic!("warn"; "isocastd: {}: {error:#}", path.display());
            Saved {
                since: timestamp(),
                mute: true,
                ..Saved::default()
            }
        });
        saved.reason = tidy(saved.reason);
        saved.by = saved.by.map(|by| crate::show_log::clean_label(&by));
        saved.restored = true;
        self.cover.gate.on(now(), saved.mute);
        isocast_diagnostics::diagnostic!("warn";
            "isocastd: the program is still covered, since {}; `isocast cover off` shows it again",
            saved.since
        );
        let mut current = self.cover.state.lock();
        current.revision = 1;
        current.saved = Some(saved);
    }

    pub(crate) fn cover(&self, params: CoverParams) -> Result<Covered, RpcError> {
        // Only a scheduled Cover waits for its scene guard. Close the gate
        // under that guard, then release state before taking changing.
        if params.on && cues::dispatching() {
            let state = self.state.read();
            self.claim_cue(&state)?;
            self.cover.shut();
        }
        let ask = if params.on { Ask::On } else { Ask::Off };
        Ok(self.set_cover(ask, params.reason))
    }

    pub(crate) fn set_cover(&self, ask: Ask, reason: Option<String>) -> Covered {
        let asked = Instant::now();
        let deadline = asked + SHOWN_WAIT;
        // At once, before anything that could wait.
        if ask == Ask::On {
            self.cover.shut();
        }
        let changing = self.cover.changing.lock();
        let on = match ask {
            Ask::On => true,
            Ask::Off => false,
            Ask::Toggle => !self.cover.on(),
        };
        let mut warnings = Vec::new();
        let mut current = self.cover.state.lock();
        let switched = on != current.saved.is_some();
        let mut changed = switched;
        if on {
            // Again: an Off that was under way may have opened it.
            self.cover.shut();
            let saved = current.saved.get_or_insert_with(|| Saved {
                since: timestamp(),
                reason: tidy(reason),
                by: callers::by()
                    .or_else(callers::request_by)
                    .map(|by| crate::show_log::clean_label(&by)),
                ..Saved::default()
            });
            // A second On can add a mute without starting a new span.
            let mute = self.cover.gate.is_muting();
            changed |= saved.mute != mute;
            saved.mute = mute;
        } else {
            self.cover.gate.off(now());
            current.saved = None;
        }
        if changed {
            current.revision += 1;
        }
        let mut cover = current.status();
        let saved = current.saved.clone();
        drop(current);
        // Stamp what viewers see before waiting for the disk or for frames.
        if switched {
            self.show_log
                .record_cover(now(), on, saved.as_ref().and_then(|s| s.reason.as_deref()));
        }
        // Arm cancellation first. Neither the recovery write nor publishing
        // the change (including diagnostics) may hold up a stalled stream.
        let generation = self.cover.gate.times();
        let (saving, media) = thread::scope(|scope| {
            let wait = move || self.wait_for_cover(generation, asked);
            let armed = if on && changed {
                thread::Builder::new()
                    .name("cover-outputs".into())
                    .spawn_scoped(scope, wait)
                    .ok()
            } else {
                None
            };
            // Start recovery during the media wait: a crash while a viewer
            // is stalled must still leave a restart record.
            let saving = self.cover.queue_save(saved);
            if changed {
                isocast_diagnostics::diagnostic!("info";
                    "isocastd: {} ({:.0} ms)",
                    if on { "covered" } else { "uncovered" },
                    asked.elapsed().as_secs_f64() * 1e3
                );
                self.publish(Event::CoverChanged {
                    cover: cover.clone(),
                });
            }
            drop(changing);
            // Repeated On has nothing to publish. Wait here in that case
            // and if a worker couldn't start.
            let media = on.then(|| {
                armed
                    .and_then(|worker| worker.join().ok())
                    .unwrap_or_else(wait)
            });
            (saving, media)
        });

        let mut shown_after_ms = None;
        if let Some((mut shown, elapsed)) = media {
            if shown.running && shown.late.is_empty() && elapsed > SHOWN_WAIT {
                shown.late.push("output confirmation".into());
            }
            if !shown.late.is_empty() {
                warnings.push(format!(
                    "{} still catching up after {} s; Cover is on, but check what viewers see",
                    shown.late.join(" and "),
                    SHOWN_WAIT.as_secs()
                ));
            } else if shown.running {
                shown_after_ms = Some((elapsed.as_secs_f64() * 1e4).round() / 10.0);
            }
        }
        // Confirmation gets only the time left on the same deadline.
        if let Some(saving) = saving {
            match saving.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => warnings.push(format!(
                    "couldn't save cover state; the picture or microphone mute may differ after a restart: {error:#}"
                )),
                Err(_) => warnings.push(
                    "restart protection pending; this change may be lost if the engine stops".into()
                ),
            }
        }
        // A later change may have ended this wait. Never confirm an old
        // picture, or publish "Cover is on" after an Uncover event.
        let _changing = self.cover.changing.lock();
        if self.cover.state.lock().revision != cover.revision {
            cover = self.cover.status();
            shown_after_ms = None;
            warnings.clear();
            warnings.push("A newer Cover change superseded this request.".into());
        }
        for message in &warnings {
            self.publish(Event::Warning {
                message: format!("cover: {message}"),
            });
        }
        Covered {
            cover,
            changed,
            shown_after_ms,
            warnings,
        }
    }

    /// Measure confirmation on the media path, independently of the save
    /// and change notification. Include writers left by an earlier engine.
    fn wait_for_cover(&self, generation: u64, asked: Instant) -> (CoverShown, Duration) {
        let deadline = asked + SHOWN_WAIT;
        let mut shown = CoverShown::default();
        self.cover
            .gate
            .wait_outputs_for(generation, deadline, &mut shown);
        // A concurrent setup change may hold daemon state. Keep the
        // original deadline and never hold state while waiting on frames.
        while self.cover.on() && self.cover.gate.times() == generation {
            if let Some(state) = self.state.try_read() {
                let engine = state.engine.clone();
                drop(state);
                if let Some(engine) = engine {
                    let canvas =
                        engine.wait_covered(deadline.saturating_duration_since(Instant::now()));
                    shown.running |= canvas.running;
                    shown.late.extend(canvas.late);
                }
                break;
            }
            if Instant::now() >= deadline {
                shown.late.push("the live engine".into());
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        (shown, asked.elapsed())
    }
}

fn timestamp() -> String {
    chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, false)
}
#[cfg(test)]
mod tests {
    use super::*;

    fn daemon(file: &Path) -> Daemon {
        let daemon = Daemon::default();
        daemon.load_cover(file.to_owned());
        let setup = Setup::from_json(
            r##"{"version": 1, "name": "t", "canvas": {"width": 64, "height": 64, "fps": 30},
                "sources": [{"id": "mic", "kind": "microphone"},
                            {"id": "card", "kind": "color", "color": "#204060"}],
                "scenes": [{"id": "a"}, {"id": "b"},
                           {"id": "brb", "items": [{"source": "card",
                            "rect": {"x": 0, "y": 0, "width": 64, "height": 64}}]}],
                "cover": {"scene": "brb"}, "recording": {"folder": "/tmp", "program": {"encoder": {"codec": "hevc"}}}}"##,
        )
        .unwrap();
        daemon.cover.follow(&setup);
        let mut state = daemon.state.lock();
        state.scene = Some("a".into());
        state.setup = Some(setup);
        drop(state);
        daemon
    }

    fn file(name: &str) -> PathBuf {
        let folder =
            std::env::temp_dir().join(format!("isocast-cover-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).unwrap();
        folder.join("setup.cover.json")
    }

    fn watch_cover(daemon: &Daemon) -> mpsc::Receiver<Arc<[u8]>> {
        let (tx, rx) = mpsc::sync_channel(8);
        daemon.watchers.lock().push(Watcher {
            key: 1,
            wanted: EventKinds::NONE.with(EventKind::CoverChanged),
            tx,
        });
        rx
    }

    fn next_cover(rx: &mpsc::Receiver<Arc<[u8]>>) -> CoverStatus {
        let line = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let Event::CoverChanged { cover } = serde_json::from_slice::<Notification>(&line)
            .unwrap()
            .params
        else {
            panic!("expected cover_changed");
        };
        cover
    }

    #[test]
    fn late_cover_reply_reports_the_newer_uncover() {
        let daemon = daemon(&file("superseded"));
        let changes = watch_cover(&daemon);
        let viewer = daemon.cover.gate.output("stalled viewer", None);
        viewer.begin(0).unwrap().shown();
        thread::scope(|scope| {
            let pending = scope.spawn(|| daemon.set_cover(Ask::On, None));
            let on = next_cover(&changes);
            assert!(on.on && on.since.is_some());
            let off = daemon.set_cover(Ask::Off, None);
            assert!(!off.cover.on);
            assert_eq!(next_cover(&changes), off.cover);
            let late = pending.join().unwrap();
            assert_eq!(late.cover, off.cover);
            assert!(late.shown_after_ms.is_none());
            assert!(late.warnings.iter().any(|w| w.contains("superseded")));
            assert!(!late.warnings.iter().any(|w| w.contains("Cover is on")));
        });
    }

    #[test]
    fn cover_events_describe_their_own_change_even_if_on_has_already_shut_the_gate() {
        let path = file("snapshots");
        let daemon = daemon(&path);
        let first = daemon.set_cover(Ask::On, Some("first".into()));
        let changes = watch_cover(&daemon);
        thread::scope(|scope| {
            // Hold daemon state across both changes. Off used to stall
            // here and sample the next explicit On's already closed gate.
            let state = daemon.state.lock();
            let off = scope.spawn(|| daemon.set_cover(Ask::Off, None));
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while (daemon.cover.on() || path.exists()) && std::time::Instant::now() < deadline {
                thread::yield_now();
            }
            assert!(!daemon.cover.on() && !path.exists());
            let on = scope.spawn(|| daemon.set_cover(Ask::On, Some("next".into())));
            while !daemon.cover.on() && std::time::Instant::now() < deadline {
                thread::yield_now();
            }
            assert!(daemon.cover.on());
            drop(state);
            let off_event = next_cover(&changes);
            let on_event = next_cover(&changes);
            assert!(!off_event.on && off_event.since.is_none(), "{off_event:?}");
            assert!(on_event.on && on_event.since.is_some());
            assert_eq!(on_event.reason.as_deref(), Some("next"));
            assert!(off.join().unwrap().changed && on.join().unwrap().changed);
            assert!(first.cover.revision < off_event.revision);
            assert!(off_event.revision < on_event.revision);
        });
    }

    #[cfg(unix)]
    #[test]
    fn cover_cancels_a_stuck_output_even_while_the_save_is_blocked() {
        let path = file("blocked-save");
        let daemon = daemon(&path);
        // The partial file's open waits until we open the other end.
        let fifo = path.with_added_extension("partial");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let (cancel, cancelled) = mpsc::sync_channel(1);
        let output = daemon.cover.gate.output(
            "test stream",
            Some(Box::new(move || {
                let _ = cancel.try_send(std::time::Instant::now());
            })),
        );
        let _stuck = output.begin(0).unwrap();
        let (reply, replies) = mpsc::sync_channel(1);
        thread::scope(|scope| {
            // Stall publication too: cancellation must already be armed
            // before diagnostics or subscriptions can delay the caller.
            let publishing = daemon.watchers.lock();
            let began = Instant::now();
            scope.spawn(|| reply.send(daemon.set_cover(Ask::On, None)).unwrap());
            let cut = cancelled.recv_timeout(SHOWN_WAIT + Duration::from_millis(400));
            drop(publishing);
            let result = replies.recv_timeout(Duration::from_millis(400));
            // Release even on failure so a broken implementation can exit.
            let _reader = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&fifo)
                .unwrap();
            let result = result.expect("Cover was still waiting for the disk");
            let elapsed = cut.expect("media cancellation waited for saving or publication") - began;
            assert!(elapsed >= SHOWN_WAIT && elapsed < SHOWN_WAIT + Duration::from_millis(500));
            assert!(result.cover.on && result.shown_after_ms.is_none());
            assert!(result.warnings.iter().any(|s| s.contains("test stream")));
            assert!(
                result
                    .warnings
                    .iter()
                    .any(|s| s.contains("restart protection pending"))
            );
            let off = daemon.set_cover(Ask::Off, None);
            assert!(!off.cover.on && off.warnings.is_empty());
            assert!(!path.exists() && !fifo.exists());
        });
    }

    #[cfg(unix)]
    #[test]
    fn cover_acknowledgement_excludes_a_pending_save_and_off_stays_ordered() {
        let path = file("save-late");
        let daemon = daemon(&path);
        let fifo = path.with_added_extension("partial");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let viewer = daemon.cover.gate.output("viewer", None);
        viewer.begin(0).unwrap().shown();
        let changes = watch_cover(&daemon);
        let (tx, rx) = mpsc::sync_channel(1);
        thread::scope(|scope| {
            scope.spawn(|| tx.send(daemon.set_cover(Ask::On, None)).unwrap());
            let on = changes.recv_timeout(Duration::from_millis(500));
            if on.is_ok() {
                viewer.begin(daemon.cover.gate.times()).unwrap().shown();
            }
            let reply = rx.recv_timeout(SHOWN_WAIT + Duration::from_millis(500));
            // Queue Off behind the blocked write and leave the disk stalled
            // until the new gate and its notification have both arrived.
            let off = scope.spawn(|| daemon.set_cover(Ask::Off, None));
            let event = changes.recv_timeout(Duration::from_millis(500));
            let reader = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&fifo)
                .unwrap();
            let off = off.join().unwrap();
            drop(reader);
            on.expect("save delayed the On event");
            let reply = reply.expect("no reply while saving");
            assert!(
                reply.shown_after_ms.is_some_and(|ms| ms < 500.0),
                "{reply:?}"
            );
            assert!(
                reply
                    .warnings
                    .iter()
                    .any(|s| s.contains("restart protection pending"))
            );
            let Event::CoverChanged { cover } =
                serde_json::from_slice::<Notification>(&event.expect("Off waited for the On save"))
                    .unwrap()
                    .params
            else {
                panic!("expected cover_changed")
            };
            assert!(!off.cover.on && off.warnings.is_empty());
            assert_eq!(off.cover, cover);
            assert!(!fifo.exists() && !path.exists());
        });
    }

    #[test]
    fn covered_a_switch_and_a_take_choose_what_comes_back() {
        let daemon = daemon(&file("switch"));
        daemon.preview("b".into(), CanvasId::Main).unwrap();
        let first = daemon.set_cover(Ask::On, Some("  .env\x07\u{202e}\n opened ".into()));
        assert!(first.changed && first.warnings.is_empty());
        assert_eq!(first.shown_after_ms, None, "nothing was running");
        assert_eq!(first.cover.reason.as_deref(), Some(".env opened"));
        assert_eq!(first.cover.scene.as_deref(), Some("brb"));
        assert_eq!(first.cover.muted, ["mic"]);
        // Again, with another reason: nothing changes.
        let again = daemon.set_cover(Ask::On, Some("other".into()));
        assert!(!again.changed);
        assert_eq!(again.cover, first.cover);

        let took = daemon
            .take(Some(Transition::fade(500)), CanvasId::Main)
            .unwrap();
        assert!(took.covered && took.transition.is_none(), "{took:?}");
        assert_eq!(took.scene, "b");
        let switched = daemon
            .switch_scene("a".into(), None, CanvasId::Main)
            .unwrap();
        assert!(switched.covered);
        assert!(daemon.cover.on(), "switching never uncovers");
        assert!(
            !serde_json::to_string(&daemon.state.read().setup)
                .unwrap()
                .contains("\"muted\":true"),
            "the mute isn't in the setup"
        );

        assert!(daemon.set_cover(Ask::Toggle, None).changed);
        assert!(!daemon.cover.on());
        assert_eq!(daemon.state.read().scene.as_deref(), Some("a"));
        assert!(!daemon.set_cover(Ask::Off, None).changed);
        let shown = daemon
            .switch_scene("b".into(), None, CanvasId::Main)
            .unwrap();
        assert!(!shown.covered);
        assert!(daemon.set_cover(Ask::Toggle, None).changed && daemon.cover.on());
    }

    #[test]
    fn it_outlives_the_engine_until_someone_uncovers() {
        let file = file("restart");
        let before = daemon(&file)
            .set_cover(Ask::On, Some("a call".into()))
            .cover;
        // The first engine is gone, however it went.
        let next = daemon(&file);
        assert!(next.cover.gate.is_muting());
        let after = next.cover.status();
        assert!(after.on);
        assert_eq!(
            (&after.since, &after.reason),
            (&before.since, &before.reason)
        );
        assert!(after.note.unwrap().contains("last stopped"));
        next.set_cover(Ask::Off, None);
        assert!(!file.exists());
        assert!(!daemon(&file).cover.on());
        // Cut short while it was written: it was being covered.
        std::fs::write(&file, "{\"since\": \"20").unwrap();
        let torn = daemon(&file);
        assert!(torn.cover.on() && torn.cover.gate.is_muting());
    }

    #[test]
    fn it_can_leave_the_microphones_on() {
        let daemon = daemon(&file("mics"));
        let mut setup = daemon.state.read().setup.clone().unwrap();
        setup.cover.mute = false;
        daemon.cover.follow(&setup);
        let covered = daemon.set_cover(Ask::On, None).cover;
        assert!(covered.on && covered.muted.is_empty());
    }

    #[test]
    fn restart_is_safe_even_while_cover_is_waiting_for_the_engine() {
        let path = file("waiting");
        let before = daemon(&path);
        std::thread::scope(|scope| {
            // Stall the engine lookup. A crash right now must recover the
            // engagement, even though the caller has not had a reply.
            let state = before.state.lock();
            let request = scope.spawn(|| before.set_cover(Ask::On, None));
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while !path.exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            let next = daemon(&path);
            drop(state);
            assert!(request.join().unwrap().changed);
            assert!(next.cover.on() && next.cover.gate.is_muting());
        });
    }

    #[test]
    fn a_mute_added_by_repeating_cover_survives_a_restart() {
        let path = file("stronger");
        let before = daemon(&path);
        let mut setup = before.state.read().setup.clone().unwrap();
        setup.cover.mute = false;
        before.cover.follow(&setup);
        let first = before.set_cover(Ask::On, Some("call".into())).cover;
        assert!(!daemon(&path).cover.gate.is_muting());
        setup.cover.mute = true;
        before.cover.follow(&setup);
        let changes = watch_cover(&before);
        let again = before.set_cover(Ask::On, None);
        assert!(again.changed, "added a mute without reporting a change");
        assert_eq!(next_cover(&changes), again.cover);
        assert!(again.cover.revision > first.revision);
        assert_eq!(again.cover.since, first.since);
        assert_eq!(again.cover.reason, first.reason);
        let same = before.set_cover(Ask::On, None);
        assert!(!same.changed && changes.try_recv().is_err());
        assert_eq!(same.cover, again.cover);
        assert_eq!(again.cover.muted, ["mic"]);
        let next = daemon(&path);
        let restored = next.cover.status();
        assert_eq!(restored.muted, ["mic"]);
        assert_eq!(
            (restored.since, restored.reason),
            (first.since, first.reason)
        );
    }

    #[test]
    fn a_crash_during_the_first_write_or_mute_upgrade_restores_covered() {
        let path = file("partial");
        let partial = path.with_added_extension("partial");
        std::fs::write(&partial, b"{").unwrap();
        let first = daemon(&path);
        assert!(first.cover.on() && first.cover.gate.is_muting());
        first.set_cover(Ask::Off, None);
        assert!(!daemon(&path).cover.on());
        let mut setup = first.state.read().setup.clone().unwrap();
        setup.cover.mute = false;
        first.cover.follow(&setup);
        first.set_cover(Ask::On, None);
        std::fs::write(&partial, b"{").unwrap();
        let next = daemon(&path);
        assert!(next.cover.on() && next.cover.gate.is_muting());
    }
}
