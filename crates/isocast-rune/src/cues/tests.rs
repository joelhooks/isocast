use serde_json::{Value, json};

use crate::desk::Desk;

fn waiting(id: &str, scene: &str, seconds: f64) -> Value {
    json!({
        "id": id, "when": {"at": "20:00"},
        "do": {"action": "scene.switch", "args": {"scene": scene}},
        "words": "At 20:00:00, switch to it.", "state": "scheduled",
        "fires_at": "2026-12-22T20:00:00+00:00", "seconds_left": seconds,
        "set_at": "2026-12-22T19:00:00+00:00", "by": "Claude"
    })
}

fn plan(cues: Value, held: bool) -> Value {
    json!({"text": "", "cues": cues, "held": held})
}

fn changed(desk: &mut Desk, list: Value) {
    let waiting = list["cues"].as_array().unwrap().len();
    let held = list["held"].clone();
    desk.cues = list;
    desk.event(json!({"type": "cues_changed", "waiting": waiting, "held": held}));
}

#[test]
fn waiting_cues_count_down_and_can_be_held_and_cancelled() {
    let mut desk = Desk::new();
    desk.hides("Hold the cues");
    let cues = json!([waiting("go", "main", 90.), waiting("end", "brb", 3700.)]);
    changed(&mut desk, plan(cues.clone(), false));
    desk.shows("Switch to “Main”");
    desk.shows("Claude");
    desk.shows("1:30");
    desk.shows("1:01:40");
    desk.wait(30.5);
    desk.shows("1:00");

    desk.click("cues:hold");
    let (id, params) = desk.asks("cue_hold");
    assert_eq!(params, json!({"on": true, "by": "app"}));
    desk.cues = plan(cues, true);
    desk.answer(id, desk.cues.clone());
    desk.shows("Release the cues");

    desk.click("cue:go:cancel");
    let (id, params) = desk.asks("cue_cancel");
    assert_eq!(params, json!({"id": "go", "by": "app"}));
    desk.cues = plan(json!([]), true);
    desk.answer(id, desk.cues.clone());
    desk.hides("Switch to “Main”");
    // Still held, with nothing waiting: the next cue would be skipped.
    desk.shows("Cues are held");
    desk.click("cues:hold");
    assert_eq!(desk.asks("cue_hold").1["on"], false);
}

#[test]
fn what_became_of_a_cue_is_said_once_in_the_docks_words() {
    let mut desk = Desk::new();
    changed(&mut desk, plan(json!([waiting("go", "main", 1.)]), false));
    let words = "At 20:00:00, switch to \"Main\".";
    desk.cues = plan(json!([]), false);
    desk.event(json!({"type": "cue_fired", "id": "go", "words": words, "late_ms": 3}));
    desk.shows("Cue: switched to “Main”");

    changed(&mut desk, plan(json!([waiting("go", "main", 1.)]), false));
    desk.cues = plan(json!([]), false);
    desk.event(json!({"type": "warning", "message": "cue \"go\" was skipped: late"}));
    desk.event(json!({"type": "cue_skipped", "id": "go", "words": words,
        "why": "scene \"main\" was already on air"}));
    desk.hides("was skipped");
    desk.shows("Cue skipped: switch to “Main”. Scene “Main” was already on air");
}

#[test]
fn a_cue_is_added_in_minutes_or_at_a_time_and_a_refusal_stays_in_the_sheet() {
    let mut desk = Desk::new();
    desk.rt.update(|s, _| super::open_for(s, Some("brb")));
    desk.settle();
    // No countdown in this setup, so none is offered.
    desk.hides("countdown");
    desk.rt.update(|s, _| s.cues.draft.minutes = "soon".into());
    desk.click("cues:add");
    desk.shows("Enter minutes, up to 1440.");
    desk.rt.update(|s, _| s.cues.draft.minutes = "1,5".into());
    desk.click("cues:add");
    let (id, params) = desk.asks("cue_set");
    assert_eq!(params["cues"][0]["when"], json!({"after_seconds": 90}));
    assert_eq!(
        params["cues"][0]["do"],
        json!({"action": "scene.switch", "args": {"scene": "brb"}})
    );
    desk.refuse(
        id,
        -32602,
        "cues[0].when.after_seconds: too many cues wait already",
    );
    desk.shows("Too many cues wait already");
    desk.hides("cues[0]");
    desk.rt.update(|s, _| {
        s.cues.draft.when = "at";
        s.cues.draft.time = "20:00".into();
    });
    desk.click("cues:add");
    let (id, params) = desk.asks("cue_set");
    let at = params["cues"][0]["when"]["at"].as_str().unwrap();
    assert!(at.contains("T20:00:00"), "{at}");
    desk.answer(id, plan(json!([waiting("brb", "brb", 60.)]), false));
    assert_eq!(desk.rt.state.dialog, "");
    desk.shows("Switch to “Be Right Back”");
}

#[test]
fn a_countdown_says_in_its_properties_what_comes_next() {
    let mut desk = Desk::new();
    let list = desk.setup["sources"].as_array_mut().unwrap();
    list.push(json!({"id": "timer", "kind": "text", "countdown_seconds": 300}));
    desk.changed("v1");
    desk.calls.clear();
    desk.rt.update(|s, _| crate::properties::open(s, "timer"));
    desk.settle();
    desk.shows("When it ends, switch to: Nothing");
    // Its form is longer than the sheet.
    let reach = |desk: &mut Desk| {
        for _ in 0..40 {
            let [_, y, _, h] = desk.rt.presented("properties/source/cue").unwrap().0;
            if y > 340. && y + h < 600. {
                return;
            }
            desk.rt.wheel(330., 620., if y > 340. { -60. } else { 60. });
            for _ in 0..12 {
                desk.settle();
            }
        }
        panic!("can’t scroll to it");
    };
    reach(&mut desk);
    desk.click("properties/source/cue");
    desk.click("properties/source/cue/1");
    desk.shows("When it ends, switch to: Main");
    desk.shows("Happens once.");
    assert!(desk.calls.is_empty(), "not before Apply");
    desk.click("properties/ok");
    let (id, params) = desk.asks("cue_set");
    assert_eq!(
        params["cues"][0]["when"],
        json!({"countdown_ends": "timer"})
    );
    assert_eq!(params["cues"][0]["do"]["args"], json!({"scene": "main"}));

    let mut cue = waiting("app-timer-ends", "main", 300.);
    cue["when"] = json!({"countdown_ends": "timer"});
    cue["state"] = json!("waiting_for_countdown");
    cue.as_object_mut().unwrap().remove("seconds_left");
    desk.cues = plan(json!([cue]), false);
    desk.answer(id, desk.cues.clone());
    desk.shows("when the countdown ends");
    desk.shows("Not started");
    desk.rt.update(|s, _| crate::properties::open(s, "timer"));
    desk.settle();
    reach(&mut desk);
    desk.click("properties/source/cue");
    desk.click("properties/source/cue/0");
    desk.click("properties/ok");
    assert_eq!(desk.asks("cue_cancel").1["id"], "app-timer-ends");
}
