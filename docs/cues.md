# Cues

A cue is one action the engine runs by itself, once: when an on-screen
countdown ends, after a while, or at a time. Plan the show, set the cues,
and disconnect; the engine keeps the time.

Take the show from Starting soon to Live when its countdown hits 0:00,
unless you already went live by hand:

```sh
isocast cue set --when-countdown-ends countdown --switch live --dry-run   # read the plan
isocast cue set --when-countdown-ends countdown --switch live
```

```text
1 cue waiting, in this order:
1. When the countdown in "Starting soon" ends, at 20:05:00 (in 4:12), switch to "Live", unless the show has moved on by then.
```

In the app, a countdown's properties have **When it ends, switch to**, and
Tools › Add Cue… sets the other common ones. Waiting cues are listed under
the program, with Hold and a cancel each.

`countdown` is the id of a text source with `countdown_seconds`; the
[stream starter](streaming.md) makes one with `--countdown 5`.

```sh
isocast cue set break --at 21:00 --switch be-right-back
isocast cue set mic --after 5m --do audio.unmute --args '{"source":"mic"}'
isocast cue list                 # what waits, and what became of the last ones
isocast cue hold                 # nothing fires until `isocast cue release`
isocast cue cancel break         # or --all
```

## For agents

The methods, and the MCP tools, are `cue_set`, `cue_list`, `cue_cancel` and
`cue_hold`. All four return the same thing: the waiting cues in order,
`text` (the whole plan in words, to read to the person), `notes`, and
`recent` (the last 64 that fired, failed, were skipped or cancelled).

```json
{"method": "cue_set", "params": {"dry_run": true, "by": "my-agent", "cues": [
  {"id": "go-live", "when": {"countdown_ends": "countdown"},
   "do": {"action": "scene.switch", "args": {"scene": "live"}}},
  {"id": "wrap", "when": {"at": "22:00"}, "only_if_scene": "live",
   "do": {"action": "scene.switch", "args": {"scene": "ending"}}}
]}}
```

- `dry_run` sets nothing and returns the plan with the cues already
  waiting. Leave it out to set them: all, or none if one has a problem.
- `when` is one of `countdown_ends` (a source id), `after_seconds` (1 to
  86400) and `at` (RFC 3339, or `20:00` on the engine computer's clock).
- `do` is a [hotkey action](hotkeys.md) with its arguments.
- An id that is already waiting is refused unless you give
  `replace: true`, so agents don't overwrite each other.
- `status.cues` and `overview.cues` show how many are waiting, whether
  they’re held and the next three in words. Read `cue_list` again after
  `cues_changed`, `cue_fired`, `cue_skipped` and `setup_changed`.

## When a cue doesn't fire

It is skipped, never fired late, and `cue_skipped` says why.

| What happened | What the cue does |
|---|---|
| You moved on from the countdown's scene while streaming, recording or feeding the virtual camera | Skipped at the time it would have ended, unless it is back on air by then |
| You looked at other scenes with nothing going out | Waits for the countdown's next run |
| The countdown went off and on air | Follows the new run |
| The countdown is in two scenes and you switch between them | It runs on, and so does the cue |
| The countdown's length was edited | Follows the new end; skipped if that has already passed |
| The countdown, scene or source was deleted or its id changed | `apply` and `overview` name the affected cue in `problems`. Undo before its moment to keep it from being skipped |
| Another scene collection is in use | The same, even if it has the same ids. Switching back puts it right |
| The scene is already on air | Skipped |
| Cues were held at its moment | Skipped then. Releasing fires nothing that was missed |
| More than 5 seconds late, after sleep for example | Skipped, with a warning |
| The computer's clock was set | `at` follows the clock; `after_seconds` and countdowns don't |

## Limits

- `only_if_scene` and countdowns follow what viewers see on the action's
  canvas. Under Cover that's the cover scene. Black matches no scene.
- `scene.switch` chooses the program even in Studio Mode. Under Cover it
  chooses what comes back when you uncover, leaving the preview alone.
- A cue can't start a stream, toggle anything (someone may have done it by
  hand first), or switch the profile or scene collection. It can end a
  stream.
- Up to 64 cues can wait at once, up to 24 hours ahead. A countdown that
  hasn't ended a day after its cue was set never fires it.
- Up to four background actions, such as saving screenshots, can run at
  once. Scene changes, setup edits and markers run in order. Cover has its
  own worker so it can fire even during a slow save. When workers are busy,
  a warning and `cue_list` name the cues still waiting. You can cancel them.
  The same five-second limit applies.
- Cues are separate from the setup. Undo leaves them alone. Stopping the
  engine clears them. After a crash, `isocast cue list` shows the waiting
  cues as skipped. Set them again if the show still needs them.
  `isocast restart` and app updates wait while any cue does.
- The countdown runs while the program does: while you stream, record or have
  the preview open.