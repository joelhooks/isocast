//! Whether a cue's moment has come: decided from readings of the clocks and
//! of its countdown alone, so every case can be tested without waiting.

use std::time::Duration;

use chrono::{DateTime, Utc};
use isocast_engine::Time;
use isocast_protocol::cues::{MAX_AHEAD_SECONDS, MAX_LATE_SECONDS};

const MAX_LATE: Duration = Duration::from_secs(MAX_LATE_SECONDS);
const MAX_AHEAD: Duration = Duration::from_secs(MAX_AHEAD_SECONDS as u64);

/// The clocks, read together.
#[derive(Debug, Clone, Copy)]
pub(super) struct Clocks {
    /// Counts on through sleep and never jumps ([`steady`]).
    pub steady: Duration,
    /// The computer's clock, which can be set.
    pub wall: DateTime<Utc>,
    /// The engine's, which pictures and countdowns run on.
    pub engine: Time,
}

/// Time since some fixed moment, counting time asleep; setting the
/// computer's clock doesn't change it. (`Instant` stops while a Mac sleeps.)
pub(super) fn steady() -> Duration {
    #[cfg(unix)]
    {
        #[cfg(target_os = "macos")]
        const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC_RAW;
        #[cfg(target_os = "linux")]
        const CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC;
        let mut at = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `at` is a valid timespec for the call to fill in.
        unsafe { libc::clock_gettime(CLOCK, &mut at) };
        Duration::new(at.tv_sec.max(0) as u64, at.tv_nsec.max(0) as u32)
    }
    #[cfg(not(unix))]
    {
        // Windows's performance counter counts time asleep too.
        static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        START.get_or_init(std::time::Instant::now).elapsed()
    }
}

/// What a cue waits for.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Moment {
    /// This reading of [`steady`].
    Steady(Duration),
    /// This time on the computer's clock.
    Wall(DateTime<Utc>),
    /// The end of a countdown.
    Countdown(Follow),
}

/// A countdown as a cue follows it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Follow {
    /// The run being followed, once it has started.
    pub run: Option<Run>,
    /// The run (when it came on air) that was already over when the cue
    /// first saw it: only a later one counts.
    spent: Option<Time>,
    /// When it last looked. A run that began before then and is over was
    /// over already: switching away and back within a transition keeps a
    /// finished countdown on air.
    looked: Time,
}

/// One run of a countdown, from when it came on air to 0:00.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Run {
    since: Time,
    pub end: Time,
    /// It has left the air; whether anything was going out then.
    pub left: Option<bool>,
}

/// A countdown on air: since when, and how long it counts.
pub(super) type Counting = Option<(Time, Duration)>;

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Verdict {
    /// Not yet; how long until it could be, if that's known.
    Wait(Option<Duration>),
    /// Now, or this long ago.
    Due(Duration),
    /// Never: why, and whether someone should be warned.
    Skip { why: String, warn: bool },
}

fn skip(why: impl Into<String>, warn: bool) -> Verdict {
    Verdict::Skip {
        why: why.into(),
        warn,
    }
}

/// Due `late` after its moment, unless that is too long ago.
fn due(late: Duration, cause: &str) -> Verdict {
    if late <= MAX_LATE {
        return Verdict::Due(late);
    }
    skip(
        format!(
            "its moment was {} ago, too late to fire ({cause})",
            super::words::length(late)
        ),
        true,
    )
}

impl Follow {
    /// A cue set now.
    pub fn new(now: Time) -> Self {
        Self {
            run: None,
            spent: None,
            looked: now,
        }
    }

    fn judge(&mut self, now: Time, counting: Counting, going_out: bool) -> Verdict {
        let looked = std::mem::replace(&mut self.looked, now);
        let Some((since, whole)) = counting else {
            // Off the air, or not in the setup any more.
            self.spent = None;
            let Some(run) = &mut self.run else {
                return Verdict::Wait(None);
            };
            // With nothing going out, looking at other scenes is preparing
            // the show, not moving on: wait for the next run.
            if !*run.left.get_or_insert(going_out) {
                self.run = None;
                return Verdict::Wait(None);
            }
            if now < run.end {
                return Verdict::Wait(Some(run.end.saturating_since(now)));
            }
            return skip(
                "the show had moved on from the countdown before it ended",
                false,
            );
        };
        let end = since + whole;
        let known = self.run.as_ref().is_some_and(|run| run.since == since);
        if end <= now && (self.spent == Some(since) || !known && since <= looked) {
            self.spent = Some(since);
            self.run = None;
            return Verdict::Wait(None);
        }
        self.spent = None;
        match &mut self.run {
            Some(run) if run.since == since => {
                run.left = None;
                if run.end != end {
                    // Its length was edited. Never spring the action on
                    // someone who shortened it past its end.
                    if end <= now {
                        return skip(
                            "the countdown was shortened past its end, so it never reached 0:00 \
                             on air",
                            true,
                        );
                    }
                    run.end = end;
                }
            }
            // Its first run, or it left the air and came back.
            _ => {
                self.run = Some(Run {
                    since,
                    end,
                    left: None,
                })
            }
        }
        if now < end {
            return Verdict::Wait(Some(end.saturating_since(now)));
        }
        due(
            now.saturating_since(end),
            "the engine was busy or the computer asleep",
        )
    }
}

impl Moment {
    /// Whether what people see of it changed since `before`: its countdown
    /// started, got another end or left the air.
    pub fn moved_from(&self, before: &Self) -> bool {
        match (self, before) {
            (Self::Countdown(now), Self::Countdown(before)) => now.run != before.run,
            _ => false,
        }
    }

    /// Whether it has come. `counting` is its countdown, if it follows one,
    /// `going_out` whether anything streams, records or feeds the virtual
    /// camera, and `set` when the cue was set ([`steady`]).
    pub fn judge(
        &mut self,
        clocks: &Clocks,
        set: Duration,
        counting: Counting,
        going_out: bool,
    ) -> Verdict {
        match self {
            Self::Steady(at) if clocks.steady < *at => Verdict::Wait(Some(*at - clocks.steady)),
            Self::Steady(at) => due(
                clocks.steady - *at,
                "the computer was asleep, or the engine busy",
            ),
            Self::Wall(at) => match (*at - clocks.wall).to_std() {
                Ok(left) if !left.is_zero() => Verdict::Wait(Some(left)),
                _ => due(
                    (clocks.wall - *at).to_std().unwrap_or_default(),
                    "the computer was asleep, or its clock was changed",
                ),
            },
            Self::Countdown(_) if clocks.steady.saturating_sub(set) > MAX_AHEAD => skip(
                "its countdown didn't end within 24 hours of being set",
                true,
            ),
            Self::Countdown(follow) => follow.judge(clocks.engine, counting, going_out),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    fn at(seconds: f64) -> Time {
        Time::from_nanos((seconds * 1e9) as i64)
    }

    fn clocks(seconds: f64) -> Clocks {
        Clocks {
            steady: Duration::from_secs_f64(seconds),
            wall: DateTime::from_timestamp(1_800_000_000, 0).unwrap()
                + chrono::Duration::milliseconds((seconds * 1e3) as i64),
            engine: at(seconds),
        }
    }

    /// A 300 s countdown on air since `since`.
    fn five(since: f64) -> Counting {
        Some((at(since), 300 * SECOND))
    }

    fn why(verdict: Verdict) -> (String, bool) {
        match verdict {
            Verdict::Skip { why, warn } => (why, warn),
            other => panic!("not skipped: {other:?}"),
        }
    }

    #[test]
    fn setting_the_clock_moves_at_but_not_after_seconds() {
        let set = clocks(100.0);
        let mut after = Moment::Steady(set.steady + 60 * SECOND);
        let mut wall = Moment::Wall(set.wall + chrono::Duration::seconds(60));
        let judge =
            |moment: &mut Moment, clocks: Clocks| moment.judge(&clocks, set.steady, None, true);
        // Set back an hour, 30 s later: 30 s left, and an hour and 30 s.
        let mut back = clocks(130.0);
        back.wall -= chrono::Duration::hours(1);
        assert_eq!(judge(&mut after, back), Verdict::Wait(Some(30 * SECOND)));
        assert_eq!(judge(&mut wall, back), Verdict::Wait(Some(3630 * SECOND)));
        // Set forward an hour: one isn't touched, the other was missed.
        let mut forward = clocks(130.0);
        forward.wall += chrono::Duration::hours(1);
        assert_eq!(judge(&mut after, forward), Verdict::Wait(Some(30 * SECOND)));
        let (text, warn) = why(judge(&mut wall, forward));
        assert!(warn && text.contains("clock was changed"), "{text}");
        // A small correction past the moment still fires it.
        let mut nudged = clocks(158.0);
        nudged.wall += chrono::Duration::seconds(3);
        assert_eq!(judge(&mut wall, nudged), Verdict::Due(SECOND));
        assert_eq!(
            judge(&mut after, clocks(160.0)),
            Verdict::Due(Duration::ZERO)
        );
    }

    #[test]
    fn a_cue_slept_through_is_skipped() {
        let mut after = Moment::Steady(60 * SECOND);
        let judge = |moment: &mut Moment, now| moment.judge(&clocks(now), SECOND, None, true);
        assert_eq!(judge(&mut after, 65.0), Verdict::Due(5 * SECOND));
        let (text, warn) = why(judge(&mut after, 1020.0));
        assert!(warn && text.contains("16:00 ago"), "{text}");
    }

    #[test]
    fn a_countdown_that_restarts_is_followed_to_its_new_end() {
        let mut follow = Follow::new(at(0.0));
        assert_eq!(follow.judge(at(5.0), None, true), Verdict::Wait(None));
        assert_eq!(
            follow.judge(at(10.0), five(10.0), true),
            Verdict::Wait(Some(300 * SECOND))
        );
        // Off air at 200 s and back at 250: not at 310, but at 550.
        assert_eq!(
            follow.judge(at(200.0), None, true),
            Verdict::Wait(Some(110 * SECOND))
        );
        assert_eq!(
            follow.judge(at(310.0), five(250.0), true),
            Verdict::Wait(Some(240 * SECOND))
        );
        assert_eq!(
            follow.judge(at(550.0), five(250.0), true),
            Verdict::Due(Duration::ZERO)
        );
    }

    #[test]
    fn moving_on_during_the_show_drops_the_cue_but_preparing_does_not() {
        let mut live = Follow::new(at(0.0));
        live.judge(at(1.0), five(1.0), true);
        assert_eq!(
            live.judge(at(100.0), None, true),
            Verdict::Wait(Some(201 * SECOND))
        );
        // Ending the stream meanwhile doesn't revive it.
        let (text, warn) = why(live.judge(at(301.0), None, false));
        assert!(!warn && text.contains("moved on"), "{text}");

        let mut preparing = Follow::new(at(0.0));
        preparing.judge(at(1.0), five(1.0), false);
        assert_eq!(preparing.judge(at(100.0), None, false), Verdict::Wait(None));
        // Then live, with the scenes back where they belong.
        assert_eq!(preparing.judge(at(400.0), None, true), Verdict::Wait(None));
        preparing.judge(at(500.0), five(500.0), true);
        assert_eq!(
            preparing.judge(at(800.0), five(500.0), true),
            Verdict::Due(Duration::ZERO)
        );
    }

    #[test]
    fn a_countdown_already_over_counts_only_when_it_runs_again() {
        let mut follow = Follow::new(at(400.0));
        assert_eq!(
            follow.judge(at(401.0), five(0.0), true),
            Verdict::Wait(None)
        );
        assert_eq!(follow.judge(at(500.0), None, true), Verdict::Wait(None));
        assert_eq!(
            follow.judge(at(510.0), five(510.0), true),
            Verdict::Wait(Some(300 * SECOND))
        );
        // Made longer while it stands at 0:00, it counts again.
        let mut longer = Follow::new(at(400.0));
        assert_eq!(
            longer.judge(at(401.0), Some((at(0.0), 600 * SECOND)), true),
            Verdict::Wait(Some(199 * SECOND))
        );
    }

    #[test]
    fn a_finished_run_seen_again_through_a_quick_switch_does_not_count() {
        // Set with another scene on air, 1 s after the countdown ended. A
        // switch back within the transition finds the old run still there.
        let mut follow = Follow::new(at(301.0));
        assert_eq!(follow.judge(at(301.1), None, true), Verdict::Wait(None));
        assert_eq!(
            follow.judge(at(301.2), five(0.0), true),
            Verdict::Wait(None)
        );
        // One that ran its course between two looks (a stalled engine) does.
        let mut stalled = Follow::new(at(0.0));
        stalled.judge(at(1.0), None, true);
        assert_eq!(
            stalled.judge(at(303.0), five(2.0), true),
            Verdict::Due(SECOND)
        );
    }

    #[test]
    fn editing_the_length_moves_the_end_but_never_springs_the_action() {
        let mut follow = Follow::new(at(0.0));
        follow.judge(at(120.0), five(0.0), true);
        assert_eq!(
            follow.judge(at(121.0), Some((at(0.0), 180 * SECOND)), true),
            Verdict::Wait(Some(59 * SECOND))
        );
        let (text, warn) = why(follow.judge(at(122.0), Some((at(0.0), 60 * SECOND)), true));
        assert!(warn && text.contains("shortened"), "{text}");
    }

    #[test]
    fn a_countdown_cue_gives_up_after_a_day() {
        let mut moment = Moment::Countdown(Follow::new(at(0.0)));
        let day = f64::from(MAX_AHEAD_SECONDS);
        assert_eq!(
            moment.judge(&clocks(day), Duration::ZERO, None, true),
            Verdict::Wait(None)
        );
        why(moment.judge(&clocks(day + 1.0), Duration::ZERO, None, true));
    }

    #[test]
    fn the_steady_clock_runs() {
        let before = steady();
        std::thread::sleep(Duration::from_millis(20));
        let passed = steady() - before;
        assert!(
            passed >= Duration::from_millis(19) && passed < 10 * SECOND,
            "{passed:?}"
        );
    }
}
