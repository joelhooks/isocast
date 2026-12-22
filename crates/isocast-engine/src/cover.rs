//! The cover: one switch every canvas's compositor, mixer, stream and
//! virtual camera reads for itself, at each frame or block (`cover`).
//!
//! It isn't a scene switch. Whatever changes underneath (a switch, an
//! undo, another collection, an engine starting) can't uncover anything,
//! because nothing but [`Cover::off`] opens the gate; and what comes back is
//! simply what is on air by then. Reading it is one atomic load.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

use crate::Time;

/// `until` while covered: every time is before it.
const ON: i64 = i64::MAX;
/// `until` before the first cover: no time is before it.
const NEVER: i64 = i64::MIN;
/// How many covered spans are kept for manifests.
const MAX_SPANS: usize = 4096;

/// Whether the program is covered, for every canvas of every engine that
/// shares it.
#[derive(Debug)]
pub struct Cover {
    /// Frames and blocks timed before this are covered: all of them while
    /// it is on, then those up to when it was turned off. The mix runs a
    /// moment behind the picture, so what the microphones heard while
    /// covered is still to be mixed when it is turned off.
    until: AtomicI64,
    /// The same for the microphones.
    muted_until: AtomicI64,
    /// When the microphones were last muted.
    muted_at: AtomicI64,
    /// How many times it was turned on: what an output holding media from
    /// before compares.
    times: AtomicU64,
    outputs: Mutex<Vec<Weak<OutputState>>>,
    spans: Mutex<Vec<(Time, Option<Time>)>>,
}

impl Default for Cover {
    fn default() -> Self {
        Self {
            until: AtomicI64::new(NEVER),
            muted_until: AtomicI64::new(NEVER),
            muted_at: AtomicI64::new(NEVER),
            times: AtomicU64::new(0),
            outputs: Mutex::default(),
            spans: Mutex::default(),
        }
    }
}

impl Cover {
    /// Cover everything from now on, whatever its time, and with `mute` the
    /// microphones. Never waits for a frame or a caller's lock. False if it
    /// already was on (`mute` still applies).
    pub fn on(&self, now: Time, mute: bool) -> bool {
        // Sound first: a word is over before the next frame is.
        let muted = mute && self.muted_until.swap(ON, Ordering::SeqCst) != ON;
        if muted {
            self.muted_at.store(now.as_nanos(), Ordering::SeqCst);
        }
        let changed = self.until.swap(ON, Ordering::SeqCst) != ON;
        if changed || muted {
            // After the gates: whoever sees the new count finds them shut.
            self.times.fetch_add(1, Ordering::SeqCst);
        }
        if changed {
            let mut spans = self.spans.lock();
            if spans.len() == MAX_SPANS {
                spans.remove(0);
            }
            spans.push((now, None));
        }
        changed
    }

    /// Show what is on air again from `now` on. False if it wasn't on.
    pub fn off(&self, now: Time) -> bool {
        let at = now.as_nanos();
        let changed = self
            .until
            .compare_exchange(ON, at, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        let _ = self
            .muted_until
            .compare_exchange(ON, at, Ordering::SeqCst, Ordering::SeqCst);
        if changed && let Some((_, end)) = self.spans.lock().last_mut() {
            *end = Some(now);
        }
        changed
    }

    pub fn is_on(&self) -> bool {
        self.until.load(Ordering::SeqCst) == ON
    }

    /// Whether the microphones are muted now.
    pub fn is_muting(&self) -> bool {
        self.muted_until.load(Ordering::SeqCst) == ON
    }

    /// Whether what is timed `at` is covered.
    pub fn covers(&self, at: Time) -> bool {
        at < self.until()
    }

    /// One snapshot for both the picture choice and the source cutoff.
    /// MAX while covered, the first allowed capture time after Off.
    pub(crate) fn until(&self) -> Time {
        Time::from_nanos(self.until.load(Ordering::SeqCst))
    }

    /// Whether microphone sound timed `at` is kept out.
    pub fn mutes(&self, at: Time) -> bool {
        at.as_nanos() < self.muted_until.load(Ordering::SeqCst)
    }

    /// Whether a transition that began at `began` may still show: one from
    /// before it was last uncovered ended with it.
    pub(crate) fn lets_finish(&self, began: Time) -> bool {
        !self.covers(began)
    }

    /// Generation of program media that may still be delivered.
    pub fn times(&self) -> u64 {
        self.times.load(Ordering::SeqCst)
    }

    /// Register a serial writer before it can see any media. Registration
    /// and the control thread's snapshot are the only users of this lock;
    /// release it before waiting, cancellation, or any socket I/O.
    pub fn output(
        self: &Arc<Self>,
        name: &'static str,
        cancel: Option<Box<dyn Fn() + Send + Sync>>,
    ) -> CoverOutput {
        let state = Arc::new(OutputState {
            name,
            writing: AtomicU64::new(IDLE),
            shown: AtomicU64::new(IDLE),
            cancel,
        });
        let mut outputs = self.outputs.lock();
        outputs.retain(|output| output.strong_count() > 0);
        outputs.push(Arc::downgrade(&state));
        CoverOutput {
            cover: self.clone(),
            state,
        }
    }

    /// Only writers registered before the gate closed can be mid-write.
    /// A writer registered later will reject any stale item it inherits.
    pub fn wait_outputs(&self, deadline: Instant, shown: &mut CoverShown) {
        self.wait_outputs_for(self.times(), deadline, shown);
    }

    /// A superseded request must not cancel a later cut's writers early.
    pub fn wait_outputs_for(&self, generation: u64, deadline: Instant, shown: &mut CoverShown) {
        let mut outputs = self.outputs.lock().clone();
        while self.is_on() && self.times() == generation {
            let expired = Instant::now() >= deadline;
            outputs.retain(|weak| {
                let Some(output) = weak.upgrade() else {
                    return false;
                };
                let writing = output.writing.load(Ordering::SeqCst);
                let picture = output.shown.load(Ordering::SeqCst);
                shown.running |= picture != IDLE || writing != IDLE;
                if writing != CANCELLING && writing >= generation && picture >= generation {
                    return false;
                }
                if expired {
                    if writing < generation
                        && let Some(cancel) = &output.cancel
                        && output
                            .writing
                            .compare_exchange(
                                writing,
                                CANCELLING,
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            )
                            .is_ok()
                    {
                        cancel();
                    }
                    if !shown.late.iter().any(|name| name == output.name) {
                        shown.late.push(output.name.into());
                    }
                }
                true
            });
            if expired || outputs.is_empty() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Remains changed after a quick on/off between playback callbacks.
    pub(crate) fn last_mute(&self) -> i64 {
        self.muted_at.load(Ordering::SeqCst)
    }

    /// When the microphones were muted, while they are.
    pub(crate) fn muted_at(&self) -> Option<Time> {
        self.is_muting()
            .then(|| Time::from_nanos(self.muted_at.load(Ordering::SeqCst)))
    }

    /// The covered spans that touch `from` until `until`, clipped to them;
    /// no end where it was covered to `until`.
    pub(crate) fn spans(&self, from: Time, until: Time) -> Vec<(Time, Option<Time>)> {
        self.spans
            .lock()
            .iter()
            .filter(|(start, end)| *start < until && end.is_none_or(|end| end > from))
            .map(|(start, end)| ((*start).max(from), end.filter(|end| *end < until)))
            .collect()
    }
}

const IDLE: u64 = u64::MAX;
const CUT: u64 = IDLE - 1;
const CANCELLING: u64 = IDLE - 2;

struct OutputState {
    name: &'static str,
    writing: AtomicU64,
    // IDLE until the viewer has a picture it could be holding.
    shown: AtomicU64,
    cancel: Option<Box<dyn Fn() + Send + Sync>>,
}

/// The last boundary before handing program bytes to a device or socket.
/// One per writer; a queued item must keep its original generation.
pub struct CoverOutput {
    cover: Arc<Cover>,
    state: Arc<OutputState>,
}

impl CoverOutput {
    /// Publish the write *before* checking the gate. With SeqCst, either
    /// Cover sees the old write and waits, or we see the new generation
    /// and discard the item. No queue lock is held during I/O.
    pub fn begin(&self, generation: u64) -> Option<CoverWrite<'_>> {
        self.state
            .writing
            .compare_exchange(IDLE, generation, Ordering::SeqCst, Ordering::SeqCst)
            .ok()?;
        let write = CoverWrite {
            state: &self.state,
            generation,
        };
        (self.cover.times() == generation).then_some(write)
    }

    /// Shared surfaces outlive the socket write. Include the oldest
    /// viewer lease in Cover's wait, even across a ring resize.
    pub(crate) fn holding(&self, oldest: Option<u64>) {
        self.state
            .shown
            .store(oldest.unwrap_or(IDLE), Ordering::SeqCst);
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.state.writing.load(Ordering::SeqCst) == CUT
    }
}

pub struct CoverWrite<'a> {
    state: &'a OutputState,
    generation: u64,
}

impl CoverWrite<'_> {
    /// This picture replaces anything the viewer was holding. Call only
    /// after handing off a complete, decodable frame.
    pub fn shown(&self) {
        self.state.shown.store(self.generation, Ordering::SeqCst);
    }
}

impl Drop for CoverWrite<'_> {
    fn drop(&mut self) {
        // A cancelled connection stays closed. Until the interrupted call
        // actually returns, a second Cover press must still report it late.
        if self.state.writing.compare_exchange(
            self.generation,
            IDLE,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) == Err(CANCELLING)
        {
            self.state.writing.store(CUT, Ordering::SeqCst);
        }
    }
}

/// How far the virtual camera, which draws on its own thread, has followed
/// the cover.
#[derive(Debug, Default)]
pub(crate) struct CameraCover {
    pub(crate) running: AtomicBool,
    /// [`Cover::times`] when it last sent a covered frame.
    pub(crate) shown: AtomicU64,
}

/// What [`crate::record::Engine::wait_covered`] saw.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoverShown {
    /// Something was being put out.
    pub running: bool,
    /// What hadn't put out a covered frame in time.
    pub late: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ms: i64) -> Time {
        Time::from_nanos(ms * 1_000_000)
    }

    #[test]
    fn cover_waits_for_writes_and_rejects_the_rest_of_a_dequeued_frame() {
        let cover = Arc::new(Cover::default());
        let cancelled = Arc::new(AtomicBool::new(false));
        let cut = cancelled.clone();
        let stuck = cover.output(
            "stalled stream",
            Some(Box::new(move || cut.store(true, Ordering::SeqCst))),
        );
        let viewer = cover.output("projector", None);
        viewer.begin(0).unwrap().shown();
        let header = stuck.begin(0).unwrap();
        cover.on(at(1), true);
        let mut shown = CoverShown::default();
        cover.wait_outputs(Instant::now(), &mut shown);
        assert_eq!(shown.late, ["stalled stream", "projector"]);
        assert!(cancelled.load(Ordering::SeqCst));
        let mut repeated = CoverShown::default();
        cover.wait_outputs(Instant::now(), &mut repeated);
        assert!(repeated.late.iter().any(|name| name == "stalled stream"));
        drop(header);
        assert!(stuck.cancelled());
        assert!(stuck.begin(0).is_none());
        assert!(viewer.begin(0).is_none());
        viewer.begin(1).unwrap().shown();
        let mut shown = CoverShown::default();
        cover.wait_outputs(Instant::now(), &mut shown);
        assert!(shown.late.is_empty());

        // An old waiter that runs late must not cut a write which
        // started after Off. Only the new engagement can do that.
        let generation = cover.times();
        cover.off(at(2));
        let next = cover.output("new stream", Some(Box::new(|| panic!("cut too early"))));
        let _write = next.begin(generation).unwrap();
        cover.on(at(3), true);
        cover.wait_outputs_for(generation, Instant::now(), &mut shown);
        assert!(shown.late.is_empty());
    }

    #[test]
    fn it_covers_what_is_still_in_flight_on_both_edges() {
        let cover = Cover::default();
        assert!(!cover.covers(at(0)) && !cover.mutes(at(0)));
        assert!(cover.on(at(1000), true));
        // A frame or block from before the call, drawn after it.
        assert!(cover.covers(at(900)) && cover.mutes(at(800)));
        assert!(cover.off(at(2000)));
        // The mix is behind: what was said while covered stays out.
        assert!(cover.mutes(at(1999)) && cover.covers(at(1999)));
        assert!(!cover.mutes(at(2000)) && !cover.covers(at(2000)));
        // A transition that began before or while covered doesn't resume.
        assert!(!cover.lets_finish(at(990)) && !cover.lets_finish(at(1500)));
        assert!(cover.lets_finish(at(2100)));
    }

    #[test]
    fn repeats_do_nothing_and_the_mute_can_join_but_not_leave() {
        let cover = Cover::default();
        assert!(!cover.off(at(1)));
        assert!(cover.on(at(10), false));
        assert!(!cover.is_muting());
        assert!(!cover.on(at(20), true));
        assert!(cover.is_muting());
        assert!(!cover.on(at(30), false));
        assert!(cover.is_muting(), "a second call must not open the mics");
        assert_eq!(cover.muted_at(), Some(at(20)));
        assert!(cover.off(at(40)));
        assert!(!cover.off(at(50)));
        assert!(!cover.covers(at(45)));
    }

    #[test]
    fn spans_are_clipped_to_a_take() {
        let cover = Cover::default();
        cover.on(at(10), true);
        cover.off(at(20));
        cover.on(at(30), true);
        assert_eq!(
            cover.spans(at(15), at(40)),
            [(at(15), Some(at(20))), (at(30), None)]
        );
        assert_eq!(cover.spans(at(20), at(30)), []);
        cover.off(at(50));
        // Covered past the take's end: open.
        assert_eq!(cover.spans(at(25), at(40)), [(at(30), None)]);
        assert_eq!(cover.spans(at(25), at(60)), [(at(30), Some(at(50)))]);
    }
}
