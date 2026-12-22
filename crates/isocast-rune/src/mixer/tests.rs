use serde_json::{Value, json};

use crate::desk::Desk;

#[test]
fn the_vod_switch_marks_a_source_and_says_when_it_takes_effect() {
    let mut desk = Desk::new();
    let stream = |vod: Value| {
        let mut stream = json!({
            "id": "main", "service": "twitch", "server": "rtmp://127.0.0.1/live",
            "state": "live", "enabled": true, "key_set": true
        });
        stream
            .as_object_mut()
            .unwrap()
            .extend(vod.as_object().unwrap().clone());
        serde_json::from_value::<isocast_protocol::stream::StreamStatus>(stream).unwrap()
    };
    desk.rt.update(|s, _| s.open_dialog("mixer:strip", "mic"));
    desk.settle();
    desk.shows("Leave out of Twitch VOD");
    desk.hides("next stream");
    let live = stream(json!({}));
    desk.rt.update(|s, _| s.session.set_stream(live));
    desk.settle();
    desk.shows("You’re live, so this starts with your next stream.");

    desk.click("mixer:vod:mic");
    let (id, params) = desk.asks("apply");
    assert_eq!(
        params["patch"],
        json!({"sources": [{"id": "mic", "audio": {"leave_out_of_vod": true}}]})
    );
    desk.setup["sources"][3]["audio"] = json!({"leave_out_of_vod": true});
    desk.revision = 11;
    desk.answer(id, json!({"revision": 11, "changes": [], "notes": []}));
    let why = "Music IS going into the VOD. The server refused it.";
    let live = stream(json!({"vod_warning": why}));
    desk.rt.update(|s, _| s.session.set_stream(live));
    desk.click("mixer:close");
    desk.shows(&format!("main · {why}"));
    desk.hides("Not in VOD");

    // Confirmed, the stream says so and the warning goes.
    let live = stream(json!({"vod_track": true}));
    desk.rt.update(|s, _| s.session.set_stream(live));
    desk.rt.update(|s, _| s.open_dialog("controls:stream", ""));
    desk.settle();
    desk.shows("Separate mix");
    desk.hides("Music IS");
    desk.rt.update(|s, _| s.close_dialog());
    desk.settle();
    desk.shows("Not in VOD");
}

#[test]
fn the_vod_switch_is_only_there_for_twitch() {
    let mut desk = Desk::new();
    desk.setup["stream"] = json!({"service": "youtube"});
    desk.changed("v4");
    desk.rt.update(|s, _| s.open_dialog("mixer:strip", "mic"));
    desk.settle();
    desk.hides("Leave out of Twitch VOD");
}

#[test]
fn a_mic_alert_stays_until_the_engine_clears_it_and_marks_its_strip() {
    let mut desk = Desk::new();
    desk.setup["sources"][3]["audio"] = json!({"muted": true});
    desk.changed("v1");
    let alert = |kind: &str, source: &str, state: &str, since: &str| json!({"type": "audio_alert", "kind": kind, "source": source, "state": state, "since": since});
    desk.event(alert(
        "talking_while_muted",
        "mic",
        "raised",
        "2026-12-21T21:00:00Z",
    ));
    desk.shows("You’re talking, but Mic is muted");
    // It isn't a toast.
    desk.status["audio_alerts"] = json!([
        {"kind": "talking_while_muted", "source": "mic", "since": "2026-12-21T21:00:00Z"}
    ]);
    desk.wait(60.);
    desk.shows("You’re talking, but Mic is muted");
    // History asks about the change this began with.
    desk.calls.clear();

    desk.click("alert:talking_while_muted:mic:unmute");
    let (_, params) = desk.asks("apply");
    assert_eq!(
        params["patch"],
        json!({"sources": [{"id": "mic", "audio": {"muted": false}}]})
    );
    desk.status["audio_alerts"] = json!([]);
    desk.event(alert(
        "talking_while_muted",
        "mic",
        "cleared",
        "2026-12-21T21:00:00Z",
    ));
    desk.hides("You’re talking");
}

#[test]
fn a_dismissed_alert_comes_back_only_when_it_is_raised_again() {
    let mut desk = Desk::new();
    let alert = |state: &str, since: &str| json!({"type": "audio_alert", "kind": "dead_mic", "source": "mic", "state": state, "since": since});
    desk.event(alert("raised", "2026-12-21T21:00:00Z"));
    desk.shows("No sound from Mic");
    desk.click("alert:dead_mic:mic:dismiss");
    desk.hides("No sound from Mic");
    // The strip in the mixer still says so.
    desk.shows("No sound");
    desk.event(alert("cleared", "2026-12-21T21:00:00Z"));
    desk.hides("No sound");
    desk.event(alert("raised", "2026-12-21T21:05:00Z"));
    desk.shows("No sound from Mic");
}

#[test]
fn silence_is_about_viewers_only_when_there_are_some() {
    let mut desk = Desk::new();
    let silent = json!({"type": "audio_alert", "kind": "silent_program", "source": "program",
        "state": "raised", "since": "2026-12-21T21:00:00Z"});
    desk.event(silent);
    desk.shows("The recording has no sound");
    let stream = json!({"id": "main", "service": "twitch", "server": "rtmp://127.0.0.1/live",
        "state": "live", "enabled": true, "key_set": true});
    let stream = serde_json::from_value::<isocast_protocol::stream::StreamStatus>(stream).unwrap();
    desk.rt.update(|s, _| s.session.set_stream(stream));
    desk.settle();
    desk.shows("Viewers hear nothing");
}

#[test]
fn alert_settings_are_in_seconds_and_off_is_a_switch() {
    let mut desk = Desk::new();
    desk.rt.update(|s, _| crate::settings::open(s));
    desk.settle();
    desk.click("settings/tab/Audio");
    let (id, _) = desk.asks("devices");
    desk.refuse(id, -32000, "none here");
    desk.shows("I talk into a muted mic");
    desk.click("settings/alerts/talking");
    desk.click("settings/alerts/silent");
    desk.click("settings/ok");
    let (_, params) = desk.asks("apply");
    assert_eq!(
        params["patch"],
        json!({"audio": {"alerts": {"talking_while_muted": false, "silent_program_seconds": 0}}})
    );
}

#[test]
fn a_source_that_stops_on_the_program_says_so_until_it_is_back() {
    let mut desk = Desk::new();
    let run = |desk: &mut Desk, source: &str, state: &str, error: &str, warning: Value| {
        let status = json!({"source": source, "state": state, "error": error, "warning": warning});
        desk.event(json!({"type": "source_changed", "status": status}));
    };
    let fail = |desk: &mut Desk| run(desk, "camera", "failed", "it broke", Value::Null);
    let back = |desk: &mut Desk| run(desk, "camera", "running", "", Value::Null);
    let line = "Camera stopped sending pictures. Trying again.";

    // Nobody is watching yet.
    desk.status["scene"] = json!("main");
    desk.wait(4.);
    fail(&mut desk);
    desk.hides("stopped sending");
    desk.status["stream"] = json!({"id": "main", "service": "twitch",
        "server": "rtmp://127.0.0.1/live", "state": "live", "enabled": true, "key_set": true});
    desk.wait(4.);
    fail(&mut desk);
    desk.shows(line);
    back(&mut desk);
    desk.hides("stopped sending");

    // What the engine says is wrong, and whether it does anything about it.
    let unplugged = "the capture stopped: the device was disconnected";
    run(&mut desk, "camera", "failed", unplugged, Value::Null);
    desk.shows("Camera is disconnected. Trying again.");
    run(
        &mut desk,
        "camera",
        "waiting_for_permission",
        "",
        Value::Null,
    );
    desk.shows("Camera is waiting for permission");
    let stalled = json!(isocast_protocol::api::NO_VIDEO_FRAMES);
    run(&mut desk, "camera", "running", "", stalled);
    desk.shows("Camera stopped sending pictures");
    desk.hides("Trying again");

    // Paused by someone, a still picture, or not in the scene on air.
    run(&mut desk, "camera", "paused", "", Value::Null);
    run(&mut desk, "slides", "failed", "no such file", Value::Null);
    desk.hides("stopped sending");
    fail(&mut desk);
    let on_air = |desk: &mut Desk, scene: &str| {
        let scene = scene.to_owned();
        desk.rt.update(|s, _| s.session.scene = Some(scene.clone()));
        desk.settle();
    };
    on_air(&mut desk, "intro");
    desk.hides(line);
    on_air(&mut desk, "main");
    desk.shows(line);
    desk.setup["scenes"][0]["items"][1]["visible"] = json!(false);
    desk.changed("v1");
    desk.hides(line);
    desk.setup["scenes"][0]["items"][1]["visible"] = json!(true);
    desk.changed("v2");

    // Dismissed, it is only back when it stops again.
    desk.click("alert:stopped:camera:dismiss");
    desk.hides(line);
    fail(&mut desk);
    desk.hides(line);
    back(&mut desk);
    fail(&mut desk);
    desk.shows(line);
}

/// Two cameras have failed: one on the main canvas, the other only in its
/// scene's vertical arrangement. Which of them the outputs are missing.
#[test]
fn a_stopped_source_is_named_only_when_an_output_shows_it() {
    use isocast_protocol::virtual_camera::{Target, VirtualCameraState, VirtualCameraStatus};

    let mut desk = Desk::new();
    let shows = |id: &str, source: &str| json!({"id": id, "source": source, "rect": {"x": 0, "y": 0, "width": 640, "height": 360}});
    let sources = desk.setup["sources"].as_array_mut().unwrap();
    sources.push(json!({"id": "side", "name": "Side", "kind": "test_pattern"}));
    desk.setup["vertical"] = json!({"width": 1080, "height": 1920});
    desk.setup["scenes"][0]["vertical"] = json!({"items": [shows("v", "side")]});
    let scenes = desk.setup["scenes"].as_array_mut().unwrap();
    scenes.push(json!({"id": "solo", "items": [shows("a", "camera")]}));
    scenes.push(json!({"id": "guest", "items": [shows("b", "side")]}));
    desk.changed("v1");

    let missing = |desk: &mut Desk, status: Value| {
        desk.status = json!({"state": "idle", "scene": "main", "cover": {"on": false}});
        let all = desk.status.as_object_mut().unwrap();
        all.extend(status.as_object().unwrap().clone());
        desk.wait(4.);
        for source in ["camera", "side"] {
            let status = json!({"source": source, "state": "failed", "error": "it broke"});
            desk.event(json!({"type": "source_changed", "status": status}));
        }
        ["Camera", "Side"].map(|name| {
            let line = format!("{name} stopped sending pictures. Trying again.");
            desk.says(&line)
        })
    };
    let live = |canvas: &str| json!({"id": "main", "canvas": canvas, "service": "twitch", "server": "rtmp://127.0.0.1/live", "state": "live", "enabled": true, "key_set": true});
    let main = json!({"stream": live("main")});
    let vertical = json!({"vertical_streams": [live("vertical")]});
    assert_eq!(missing(&mut desk, json!({})), [false, false]);
    assert_eq!(missing(&mut desk, main), [true, false]);
    assert_eq!(missing(&mut desk, vertical.clone()), [false, true]);
    let both = json!({"stream": live("main"), "vertical_streams": [live("vertical")]});
    assert_eq!(missing(&mut desk, both), [true, true]);

    // A recording writes some programs, or only the sources' own files.
    let recording = |files: &[&str]| {
        let files: Vec<_> = files
            .iter()
            .map(|source| json!({"source": source, "frames": 0, "dropped_frames": 0, "audio_dropouts": 0}))
            .collect();
        json!({"state": "recording", "live": {"elapsed_seconds": 1., "files": files}})
    };
    let mut kept = |files: &[&str]| missing(&mut desk, recording(files));
    assert_eq!(kept(&["program", "side"]), [true, false]);
    assert_eq!(kept(&["vertical-program", "camera"]), [false, true]);
    assert_eq!(kept(&["side"]), [false, true]);

    // A virtual camera shows what it is aimed at. Covered, it shows its
    // canvas's cover like everything else.
    let camera = |target: Target, scene: Option<&str>, source: Option<&str>, cover: Value| {
        let mut camera = VirtualCameraStatus {
            state: VirtualCameraState::Running,
            ..Default::default()
        };
        camera.settings.target = target;
        camera.settings.scene = scene.map(str::to_owned);
        camera.settings.source = source.map(str::to_owned);
        json!({"virtual_camera": camera, "preview": "guest", "cover": cover})
    };
    let open = || json!({"on": false});
    let black = json!({"on": true});
    let solo = json!({"on": true, "scene": "solo"});
    for (status, expected) in [
        (camera(Target::Program, None, None, open()), [true, false]),
        (camera(Target::Vertical, None, None, open()), [false, true]),
        (camera(Target::Preview, None, None, open()), [false, true]),
        (
            camera(Target::Scene, Some("guest"), None, open()),
            [false, true],
        ),
        (
            camera(Target::Source, None, Some("side"), open()),
            [false, true],
        ),
        (
            camera(Target::Source, None, Some("side"), black),
            [false, false],
        ),
        (
            camera(Target::Source, None, Some("side"), solo),
            [true, false],
        ),
    ] {
        assert_eq!(missing(&mut desk, status.clone()), expected, "{status}");
    }

    // A vertical canvas with scenes of its own.
    desk.setup["vertical"]["follow_main"] = json!(false);
    desk.changed("v2");
    missing(&mut desk, vertical);
    desk.event(json!({"type": "canvas_scene_changed", "canvas": "vertical", "scene": "solo"}));
    desk.shows("Camera stopped sending pictures");
    desk.hides("Side stopped sending pictures");
}

#[test]
fn a_microphone_that_fails_says_so_only_when_a_program_should_have_it() {
    use isocast_protocol::virtual_camera::{VirtualCameraState, VirtualCameraStatus};

    let mut desk = Desk::new();
    let line = "Mic stopped sending sound. Trying again.";
    let intro = desk.setup["scenes"][1]["items"].as_array_mut().unwrap();
    intro.push(json!({"id": "mic-item", "source": "mic"}));
    let mut lost = |audio: Value, status: Value| {
        desk.setup["sources"][3] =
            json!({"id": "mic", "name": "Mic", "kind": "microphone", "audio": audio});
        desk.changed("v");
        desk.status = json!({"state": "idle", "scene": "main", "cover": {"on": false}});
        let all = desk.status.as_object_mut().unwrap();
        all.extend(status.as_object().unwrap().clone());
        desk.wait(4.);
        let status = json!({"source": "mic", "state": "failed", "error": "it broke"});
        desk.event(json!({"type": "source_changed", "status": status}));
        desk.says(line)
    };
    let recording = |file: &str| {
        let file = json!({"source": file, "frames": 0, "dropped_frames": 0, "audio_dropouts": 0});
        json!({"state": "recording", "live": {"elapsed_seconds": 1., "files": [file]}})
    };
    let program = || recording("program");
    assert!(lost(json!({}), program()));
    assert!(lost(json!({"monitor": "monitor_and_output"}), program()));
    // Kept out of the program by its settings, or by the scene on air.
    assert!(!lost(json!({"muted": true}), program()));
    assert!(!lost(json!({"monitor": "monitor_only"}), program()));
    assert!(!lost(json!({"follow_scene": true}), program()));
    let mut intro = program();
    intro["scene"] = json!("intro");
    assert!(lost(json!({"follow_scene": true}), intro));
    // Nothing with a program's sound in it is running.
    assert!(!lost(json!({}), json!({})));
    assert!(!lost(json!({}), recording("camera")));
    let camera = VirtualCameraStatus {
        state: VirtualCameraState::Running,
        ..Default::default()
    };
    assert!(!lost(json!({}), json!({"virtual_camera": camera})));
}
