use serde_json::{Value, json};

use crate::desk::Desk;

fn item(id: &str, status: &str) -> Value {
    json!({
        "id": id, "status": status, "started_at": "2026-12-20T20:00:00+00:00",
        "duration_seconds": 3725.0, "destinations": ["main"], "takes": ["take-1"],
        "marker_count": 1, "scene_change_count": 2, "dropped_frames": 12, "outage_count": 1,
        "warning_count": 1
    })
}

fn summary(id: &str) -> Value {
    json!({
        "id": id, "status": "finished", "started_at": "2026-12-20T20:00:00+00:00",
        "duration_seconds": 3725.0, "setup": "Weekly Stream",
        "clocks": [
            {"id": "main", "kind": "stream", "label": "main (twitch)", "service": "twitch",
             "start_offset_seconds": 5.0, "duration_seconds": 3720.0, "dropped_frames": 12},
            {"id": "take-1", "kind": "take", "label": "Take 1", "start_offset_seconds": 60.0,
             "duration_seconds": 3000.0}
        ],
        "scenes": [{"scene": "main", "name": "Main", "seconds": 3000.0, "switches": 2}],
        "markers": [{"label": "Demo", "time_seconds": 605.0, "clocks": {"main": 600.0}}],
        "dropped_frames": {"total": 12, "stream": 12, "recording": 0, "audio_dropouts": 0},
        "outages": [{"destination": "main", "started_at_seconds": 1205.0,
                     "duration_seconds": 8.0, "recovered": true}],
        "warnings": [{"time_seconds": 65.0, "message": "The disk is slow"}]
    })
}

fn chapters(clock: &str, text: &str, labels: &[&str]) -> Value {
    let list: Vec<_> = labels
        .iter()
        .enumerate()
        .map(|(i, label)| json!({"time_seconds": i * 100, "label": label}))
        .collect();
    json!({"show": "a", "clock": clock, "text": text, "chapters": list,
        "notes": ["Merged 1 short scene(s) under 10 s into the preceding chapter."]})
}

#[test]
fn a_past_show_says_how_it_went_and_gives_chapters_per_output() {
    let mut desk = Desk::new();
    desk.rt.update(|s, _| super::open(s));
    desk.settle();
    let (id, _) = desk.asks("show_list");
    desk.answer(
        id,
        json!({"shows": [item("a", "finished"), item("b", "interrupted")], "total": 2,
            "retention_limit": 100}),
    );
    desk.shows("Stream and recording");
    desk.shows("1:02:05");
    desk.shows("Cut off");
    let (id, params) = desk.asks("show_get");
    assert_eq!(params, json!({"show": "a"}));
    desk.answer(id, summary("a"));
    let (id, params) = desk.asks("show_chapters");
    assert_eq!(params, json!({"show": "a", "clock": "main"}));
    desk.answer(
        id,
        chapters(
            "main",
            "00:00 Intro\n01:40 Main\n03:20 End",
            &["Intro", "Main", "End"],
        ),
    );
    for text in [
        "Weekly Stream",
        "3:20",
        "End",
        "50:00",
        "Demo",
        "10:00",
        "12 frames dropped",
        "Twitch was off for 8 s",
        "The disk is slow",
        "1:00",
    ] {
        desk.shows(text);
    }
    desk.shows(
        "Chapter times after the outage may be about 8 s late if the service removed the gap.",
    );
    desk.hides("Merged");
    assert!(desk.enabled("shows:copy"));
    let clipboard = rune::clipboard::memory();
    desk.rt.use_clipboard(&clipboard);
    desk.click("shows:copy");
    // Exactly the engine's text, zeros and all: YouTube reads it.
    let copied = clipboard.text().unwrap();
    assert_eq!(copied.as_str(), "00:00 Intro\n01:40 Main\n03:20 End");
    let said = desk.rt.state.notice.as_ref().map(|n| n.message.as_str());
    assert_eq!(said, Some("Chapters copied."));

    // On the recording's times there are too few, and it says why.
    desk.click("shows:clock:take-1");
    assert!(!desk.enabled("shows:copy"));
    let (id, params) = desk.asks("show_chapters");
    assert_eq!(params["clock"], "take-1");
    desk.answer(id, chapters("take-1", "", &["Main", "End"]));
    desk.shows("YouTube needs at least 3 chapters");
    desk.shows("This has 2.");
    desk.shows("Not in this one");
    assert!(!desk.enabled("shows:copy"));
}

#[test]
fn no_shows_and_a_failure_to_read_them_say_so() {
    let mut desk = Desk::new();
    desk.rt.update(|s, _| super::open(s));
    desk.settle();
    let (id, _) = desk.asks("show_list");
    desk.refuse(id, -32000, "The log can’t be read.");
    desk.shows("Couldn’t read the past shows. The log can’t be read.");
    desk.click("shows:retry");
    let (id, _) = desk.asks("show_list");
    desk.answer(id, json!({"shows": [], "total": 0, "retention_limit": 100}));
    desk.shows("No shows yet");
}
