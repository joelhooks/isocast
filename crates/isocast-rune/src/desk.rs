//! The window against a stand-in engine, for tests: what it asks for, what
//! it shows for each answer, and what a press does next.
use std::sync::mpsc::{Receiver, Sender};

use isocast_protocol::Setup;
use isocast_protocol::api::Event;
use rune::{Env, Key, KeyEvent, Mods, Runtime};
use serde_json::{Value, json};

use crate::client::ClientState;
use crate::daemon::{CallError, Link, Request, Update};
use crate::{App, client, cover, cues, desktop, history, shows};

pub struct Desk {
    pub rt: Runtime<App>,
    asked: Receiver<Request>,
    tell: Sender<Update>,
    now: f64,
    pub setup: Value,
    pub revision: u64,
    /// What the engine says when asked how it is.
    pub status: Value,
    /// The cues waiting in it.
    pub cues: Value,
    /// Calls the test answers itself, oldest first.
    pub calls: Vec<(u64, String, Value)>,
}

impl Desk {
    pub fn new() -> Self {
        Self::sized((1280., 800.))
    }

    pub fn sized(size: (f32, f32)) -> Self {
        let mut setup =
            Setup::from_toml(include_str!("../../../scripts/screenshots/offscreen.toml")).unwrap();
        setup.stream = serde_json::from_value(json!({"service": "twitch"})).unwrap();
        let mut app = App::new(None, true, None, 0);
        let (client, asked, tell) = ClientState::stand_in();
        app.client = client;
        let mut desk = Self {
            rt: Runtime::new(app, desktop::view, size, Env::new(true, 1.)),
            asked,
            tell,
            now: 0.,
            setup: serde_json::to_value(setup).unwrap(),
            revision: 10,
            status: json!({"state": "idle", "cover": {"on": false}}),
            cues: json!({"text": "", "cues": [], "held": false}),
            calls: Vec::new(),
        };
        desk.send(Update::Link(Link::Connected, String::new()));
        let live = serde_json::from_value(desk.live()).unwrap();
        desk.send(Update::Watching(Box::new(live)));
        desk
    }

    fn live(&self) -> Value {
        json!({
            "revision": self.revision,
            "setup": self.setup,
            "collection": {"id": "show", "name": "Weekly Stream"},
            "profile": {"id": "main", "name": "Main"}
        })
    }

    fn send(&mut self, update: Update) {
        self.tell.send(update).unwrap();
        self.settle();
    }

    /// Deliver what's queued, answering what the window asks routinely.
    pub fn settle(&mut self) {
        for _ in 0..8 {
            let now = self.now;
            self.rt.update(|s, tx| {
                s.now = now;
                client::poll(s, now, tx);
                cover::poll(s);
                cues::poll(s, now, tx);
                history::poll(s, now, tx);
                shows::poll(s, now, tx);
            });
            self.rt.frame(1. / 60.);
            for request in self.asked.try_iter() {
                let call = serde_json::to_value(&request.method).unwrap();
                let name = call["method"].as_str().unwrap().to_owned();
                let result = match name.as_str() {
                    "get" => self.live(),
                    "status" => self.status.clone(),
                    "hello" => Value::Null,
                    "cue_list" => self.cues.clone(),
                    "library" => json!({
                        "collection": "show", "profile": "main", "profiles": [], "folder": "/tmp",
                        "collections": [
                            {"kind": "collection", "id": "show", "name": "Weekly Stream",
                             "current": true, "path": "/tmp/show.toml"},
                            {"kind": "collection", "id": "pod", "name": "Podcast",
                             "current": false, "path": "/tmp/pod.toml"}
                        ]
                    }),
                    _ => {
                        self.calls.push((request.id, name, call["params"].clone()));
                        continue;
                    }
                };
                self.tell
                    .send(Update::Reply {
                        id: request.id,
                        result: Ok(result),
                    })
                    .unwrap();
            }
        }
    }

    pub fn wait(&mut self, seconds: f64) {
        self.now += seconds;
        self.settle();
    }

    #[track_caller]
    pub fn asks(&mut self, method: &str) -> (u64, Value) {
        assert!(!self.calls.is_empty(), "expected {method}, nothing asked");
        let (id, name, params) = self.calls.remove(0);
        assert_eq!(name, method, "{params}");
        (id, params)
    }

    pub fn answer(&mut self, id: u64, result: Value) {
        self.send(Update::Reply {
            id,
            result: Ok(result),
        });
    }

    pub fn refuse(&mut self, id: u64, code: i64, message: &str) {
        self.send(Update::Reply {
            id,
            result: Err(CallError {
                code: Some(code),
                message: message.into(),
            }),
        });
    }

    pub fn event(&mut self, event: Value) {
        let event = serde_json::from_value(event).unwrap();
        self.send(Update::Event(Box::new(event)));
    }

    pub fn changed(&mut self, version: &str) {
        self.revision += 1;
        let event = Event::SetupChanged {
            revision: self.revision,
            version: Some(version.into()),
            by: None,
        };
        self.send(Update::Event(Box::new(event)));
    }

    pub fn click(&mut self, key: &str) {
        self.rt.click(key);
        self.settle();
    }

    pub fn key(&mut self, key: Key) {
        self.rt.key(KeyEvent {
            key,
            mods: Mods::default(),
        });
        self.settle();
    }

    /// Everything a screen reader would find.
    fn text(&self) -> String {
        self.rt.accessibility_json().to_string()
    }

    pub fn says(&self, text: &str) -> bool {
        self.text().contains(text)
    }

    #[track_caller]
    pub fn shows(&self, text: &str) {
        assert!(self.says(text), "not shown: {text}");
    }

    #[track_caller]
    pub fn hides(&self, text: &str) {
        assert!(!self.says(text), "shown: {text}");
    }

    pub fn enabled(&self, key: &str) -> bool {
        self.rt
            .elements()
            .iter()
            .any(|e| e.key.as_deref() == Some(key) && !e.disabled)
    }
}
