use serde_json::{Value, json};

use crate::desk::Desk;

fn covered() -> Value {
    json!({"on": true, "since": "2026-12-21T21:04:09.000-05:00", "scene": "brb", "muted": ["mic"]})
}

fn live() -> Value {
    json!({
        "id": "main", "service": "twitch", "server": "rtmp://127.0.0.1/live",
        "state": "live", "enabled": true, "key_set": true
    })
}

/// The engine covers or uncovers: it answers `id`, and says so from then on.
fn done(desk: &mut Desk, id: u64, cover: Value) {
    desk.status["cover"] = cover.clone();
    desk.answer(id, json!({"cover": cover, "changed": true}));
}

/// Someone else did.
fn elsewhere(desk: &mut Desk, cover: Value) {
    desk.status["cover"] = cover.clone();
    desk.event(json!({"type": "cover_changed", "cover": cover}));
}

fn overlaps(a: [f32; 4], b: [f32; 4]) -> bool {
    a[0] < b[0] + b[2] && b[0] < a[0] + a[2] && a[1] < b[1] + b[3] && b[1] < a[1] + a[3]
}

#[test]
fn one_press_covers_and_says_what_viewers_see_and_one_press_uncovers() {
    let mut desk = Desk::new();
    desk.status["scene"] = json!("main");
    desk.wait(4.);
    desk.hides("Viewers see");
    desk.click("cover");
    desk.shows("Covering…");
    // Not before the engine says so.
    desk.hides("Viewers see");
    let (id, params) = desk.asks("cover");
    assert_eq!(params, json!({"on": true}));
    done(&mut desk, id, covered());
    desk.shows("Uncover");
    desk.shows("Viewers see “Be Right Back”, not “Main”");
    desk.shows("Mic muted");
    desk.shows("Muted by cover");
    desk.shows("COVERED");

    // The end of a double-click doesn't show it all again.
    desk.wait(0.3);
    desk.click("cover");
    assert!(desk.calls.is_empty());

    desk.wait(1.);
    desk.click("cover");
    let (id, params) = desk.asks("cover");
    assert_eq!(params, json!({"on": false}));
    done(&mut desk, id, json!({"on": false}));
    desk.hides("Viewers see");
    desk.hides("Muted by cover");
    desk.hides("COVERED");
}

#[test]
fn a_cover_that_failed_says_so_and_can_be_tried_again() {
    let mut desk = Desk::new();
    desk.click("cover");
    let (id, _) = desk.asks("cover");
    desk.refuse(id, -32000, "Lost isocastd");
    desk.shows("Couldn’t cover. Viewers may still see it. Lost isocastd");
    desk.hides("COVERED");
    desk.click("cover");
    desk.asks("cover");
}

#[test]
fn a_late_cover_reply_cannot_undo_a_newer_uncover_event() {
    let mut desk = Desk::new();
    desk.click("cover");
    let (on, _) = desk.asks("cover");
    let mut first = covered();
    first["revision"] = json!(1);
    elsewhere(&mut desk, first.clone());
    desk.shows("COVERED");
    elsewhere(&mut desk, json!({"on": false, "revision": 2}));
    desk.hides("COVERED");
    // Fail the automatic status refresh so it can't correct a stale
    // command reply before we inspect what the window shows.
    let status = desk.status.take();
    desk.answer(on, json!({"cover": first, "changed": true}));
    desk.status = status;
    desk.hides("COVERED");
    desk.hides("Muted by cover");
    desk.hides("Uncover");
    // The watch connection can also lag the command connection.
    elsewhere(&mut desk, first);
    desk.hides("COVERED");
    let mut next = covered();
    next["revision"] = json!(3);
    elsewhere(&mut desk, next);
    desk.shows("COVERED");
}

#[test]
fn pressing_while_it_uncovers_covers_again() {
    let mut desk = Desk::new();
    elsewhere(&mut desk, covered());
    desk.wait(2.);
    desk.click("cover");
    let (off, params) = desk.asks("cover");
    assert_eq!(params["on"], false);
    desk.click("cover");
    let (on, params) = desk.asks("cover");
    assert_eq!(params["on"], true);
    // The first answer comes late and is no news.
    desk.answer(off, json!({"cover": {"on": false}, "changed": true}));
    desk.shows("Covering…");
    done(&mut desk, on, covered());
    desk.shows("COVERED");
}

#[test]
fn a_cover_from_elsewhere_shows_its_reason_and_a_press_meant_to_cover_keeps_it() {
    let mut desk = Desk::new();
    let mut cover = covered();
    cover["reason"] = json!(".env opened");
    cover["scene"] = Value::Null;
    cover["muted"] = json!([]);
    elsewhere(&mut desk, cover);
    desk.shows("Viewers see black");
    desk.shows(".env opened");
    desk.shows("Mic still on");
    // Somebody else covered under the pointer: a press then isn't Uncover.
    desk.click("cover");
    assert!(desk.calls.is_empty());
    desk.shows("COVERED");
}

#[test]
fn cover_is_in_reach_with_a_sheet_open_while_something_goes_out() {
    let mut desk = Desk::new();
    desk.rt.update(|s, _| crate::settings::open(s));
    desk.settle();
    assert!(!desk.enabled("cover:sheet"));
    desk.status["stream"] = live();
    desk.wait(4.);
    desk.click("cover:sheet");
    let (id, params) = desk.asks("cover");
    assert_eq!(params["on"], true);
    done(&mut desk, id, covered());
    // The sheet, and what was typed into it, is still there.
    assert_eq!(desk.rt.state.dialog, "settings");
    desk.wait(2.);
    desk.click("cover:sheet");
    assert_eq!(desk.asks("cover").1["on"], false);
}

#[test]
fn no_toast_covers_a_control() {
    for size in [(1280., 800.), (960., 620.)] {
        let mut desk = Desk::sized(size);
        elsewhere(&mut desk, covered());
        desk.rt.update(|s, _| {
            s.offer(
                "Claude Code made 5 changes",
                "Undo",
                None,
                std::rc::Rc::new(|_| {}),
            )
        });
        desk.settle();
        let toast = desk.rt.presented("notice").unwrap().0;
        for key in ["cover", "controls-studio", "controls-settings", "transport"] {
            let control = desk.rt.presented(key).unwrap().0;
            assert!(
                !overlaps(toast, control),
                "{size:?} {key}: {toast:?} {control:?}"
            );
        }
        assert!(toast[1] > 0.);
    }
}

#[test]
fn settings_offer_only_scenes_without_a_screen_and_save_the_choice() {
    let mut desk = Desk::new();
    let screen = desk.setup["sources"]
        .as_array()
        .unwrap()
        .iter()
        .position(|src| src["id"] == "slides")
        .unwrap();
    desk.setup["sources"][screen] = json!({"id": "slides", "kind": "display"});
    desk.changed("v1");
    desk.rt.update(|s, _| crate::settings::open(s));
    desk.settle();
    desk.click("settings/tab/Cover");
    desk.shows("Viewers see: Black");
    desk.click("settings/cover/scene");
    assert!(!desk.enabled("settings/cover/scene/main"));
    desk.click("settings/cover/scene/brb");
    desk.shows("Viewers see: Be Right Back");
    desk.click("settings/cover/mute");
    desk.click("settings/ok");
    let (_, params) = desk.asks("apply");
    assert_eq!(
        params["patch"],
        json!({"cover": {"scene": "brb", "mute": false}})
    );
}
