# Astrophotography System Guide

Control a Sony camera from Telegram. Every command starts with `/astro`, sent
to the site's bot (`@dangarisland_bot` at Dangar). Sending `/astro` on its own
replies with the command list.

The camera is cabled to a Raspberry Pi 4. Commands travel Telegram → Node-RED
on the site's server → MQTT → the Pi. There are two rigs running this same
repo: `pi4-astro-oz` (Dangar, Node-RED on the LXD) and `pi4-chile` (the cabin,
Node-RED on the n150).

The one-page version of this guide is `docs/astro-quick-reference.pdf`.

Replies go to the first admin's chat, whoever sent the command.

Checked against the code on 2026-11-29. Some commands do not work; they are
listed under [Known problems](#known-problems).

---

## Contents

- [User Manual](#user-manual)
  - [Camera setup](#1-camera-setup)
  - [Taking a test shot](#2-taking-a-test-shot)
  - [Capturing](#3-capturing)
  - [Timelapse](#4-timelapse)
  - [Profiles](#5-profiles)
  - [Exposure ramping (day to night)](#6-exposure-ramping-day-to-night)
  - [Your own profiles](#7-your-own-profiles)
  - [Reviewing and archiving shots](#8-reviewing-and-archiving-shots)
  - [Rendering a timelapse video](#9-rendering-a-timelapse-video)
  - [When things go wrong](#12-when-things-go-wrong)
  - [Tips](#10-tips)
  - [The web console](#11-the-web-console)
- [Reference](#reference)
  - [All commands](#all-commands)
  - [Built-in profiles](#built-in-profiles)
  - [Parameters](#parameters)
  - [Common workflows](#common-workflows)
- [Known problems](#known-problems)

---

# User Manual

## 1. Camera setup

On the camera, before anything else:

1. Switch it **on**. Switched off, it only charges from the Pi and shows up
   on USB as "charging mode", which cannot be controlled.
2. Menu → Setup → USB Connection → **PC Remote**.
3. Mode dial to **M**. The Pi always sends both exposure and ISO and does not
   check the dial; in any other mode the camera overrides them.

Then check the rig:

```
/astro status          — state, camera, active settings
/astro camera          — active camera, its limits and defaults
/astro camera a6400    — switch body (a6400 or a6700)
```

`/astro limits`, `/astro exposures` and `/astro isos` list what the camera
accepts. A value outside the limits is refused with an error; it is never
quietly changed to the nearest allowed value.

---

## 2. Taking a test shot

```
/astro preview                         — one ordinary daylight frame
/astro preview exposure=2 iso=3200     — a night check
```

A preview is always a single frame, sent to Telegram as a JPEG. Without
settings it uses the `daylight` profile (1/500 s, ISO 100).

`/astro last` resends the most recent frame.

**Checking focus.** The frame the bot sends is a quarter of the sensor's
width, too small to show whether a star is sharp. For that:

```
/astro focus                           — at the focus-check settings (1/60 s, ISO 6400)
/astro focus exposure=2 iso=6400       — for stars
```

It takes one frame and sends back a full-size crop around the brightest thing
in it (a star, the moon, a distant light), with a sharpness number. The
number means nothing by itself: turn the focus ring a little, run it again,
and keep going while it rises.

---

## 3. Capturing

```
/astro capture                                    — the active settings
/astro capture frames=10                          — a burst of 10
/astro capture frames=20 exposure=90 iso=3200     — 20 × 90 s for stacking
/astro capture profile=milky-way                  — a named profile
```

Each frame is saved on the Pi as a Sony raw file (ARW) with a JPEG preview
and a small JSON file recording the ISO and exposure actually used.

When the run finishes, the bot sends the last frame with a one-line summary.
Frames are not sent one by one; ask for the latest with `/astro last`.

- Up to 30 s, the exposure must be a shutter speed the camera has
  (`/astro exposures` lists them); anything else is refused with the nearest
  one named. Over 30 s it uses bulb automatically, for any number of seconds.
- A frame takes its exposure plus about 4 seconds: the shutter, the download
  and a pause for the camera to settle. A frame that changes ISO or shutter
  speed takes about 4 seconds more.
- `delay=S` adds a pause between the frames of a burst.

**When a frame fails** it is tried once more. If that fails too:

- a single shot stops and tells you why;
- a run of several frames skips that frame, says so, and carries on. It
  stops only after three failed frames in a row.

See [When things go wrong](#12-when-things-go-wrong) for what the rig does to
get the camera back.

**Stopping:** `/astro abort`. It stops between frames. A bulb exposure (over
30 s) is closed straight away and the shortened frame is kept; a shorter
exposure already running finishes first.

**The active settings** are what a bare `/astro capture` uses:

```
/astro profile                                — show them
/astro profile frames=20 exposure=90 iso=3200 — change them
/astro defaults load                          — back to the camera's baseline
```

Only `frames`, `exposure` and `iso` can be set this way. They are held in
memory and return to the baseline when the Pi's bridge restarts. The baseline
itself is kept per camera and survives restarts:

```
/astro defaults frames=1 exposure=0.01 iso=400 — change the baseline
/astro camera                                  — shows it, as "Defaults"
```

---

## 4. Timelapse

There is no separate timelapse command. A capture becomes a timelapse when it
has an `interval` **and** an end, either `frames` or `duration`:

```
/astro capture interval=10 frames=120 exposure=1 iso=400
```

120 frames, one every 10 seconds, 20 minutes in all.

```
/astro capture interval=6 duration=5400 exposure=0.5 iso=100
```

`duration=5400` is 90 minutes; the frame count is worked out for you (900).

`interval` is the time from the start of one frame to the start of the next,
not the gap between them. **Make it at least the exposure plus 4 seconds.**
If it is shorter the run still works, but the frames come as fast as the
camera allows instead, the run takes longer than you asked, and the bot tells
you so when it starts.

A profile's length can be changed for one run: `profile=indoor interval=30
duration=7200` is a two-hour timelapse at the indoor settings, and
`profile=timelapse-night-sky frames=20` stops after 20 frames. Whichever of
`frames` and `duration` you give replaces the profile's own.

Half a timelapse is refused, not guessed at: `duration` without `interval`, or
`interval` without `frames` or `duration`, replies with an error. `frames` on
its own is a burst (section 3), not a timelapse.

`delay_start=300` waits five minutes before the first frame.

When a timelapse starts, the bot sends its **run ID** (`YYYYMMDD_HHMMSS`).
Keep it: the render command needs it.

While it runs the bot sends a progress line after the first frame and then
every 15 minutes ("Frame 113/675 done · about 75 min to go"), plus a line for
any frame that fails. `/astro status` gives the current frame at any time.

**Interval guide**

- 5–6 s: fast clouds, golden hour (exposures under a second)
- 8–15 s: day-to-night changes
- 25–30 s: stars and long night runs

---

## 5. Profiles

A profile is a named set of parameters. Use one with `profile=`:

```
/astro profiles                              — list them all (see Known problems)
/astro capture profile=timelapse-night-sky
/astro capture profile=timelapse-night-sky duration=10800   — same, but 3 hours
```

Anything typed on the command wins over the profile.

What a profile does depends on what is in it, not on its name. One that
carries an interval and a duration runs a timelapse; one without takes single
frames. The built-in timelapse profiles are named `timelapse-…` only so the
list reads clearly.

The built-in profiles are listed in the [Reference](#built-in-profiles).

Profile names are lower case: the bot lower-cases the whole message before
reading it.

---

## 6. Exposure ramping (day to night)

This is what carries a timelapse from evening light into full night: the ISO
and the shutter time change a little with every frame. Photographers call it
exposure ramping, or a "holy grail" timelapse.

**Ramping is not bracketing.** Ramping is one frame per moment, with the
settings drifting across hundreds of frames so each one is correctly exposed
as the light goes. Bracketing is several frames of the *same* moment at
different exposures (say 2 stops under, normal, 2 stops over), to merge into
one high-dynamic-range picture or to pick the best afterwards. This system
ramps. It has no bracketing command; a bracket can be taken by hand as
separate captures.

The ready-made ones are profiles:

```
/astro capture profile=timelapse-sunset      — 90 min, day into night
/astro capture profile=timelapse-sunrise     — 90 min, night into day
/astro capture profile=timelapse-blue-hour   — 40 min of twilight
```

### How it works

- `iso_start` / `iso_end`: ISO at the first frame and at the end of the ramp
- `exposure_start` / `exposure_end`: shutter time at the first frame and at
  the end of the ramp
- `ramp_duration`: how many seconds the ramp takes. After that the camera
  holds the end values for the rest of the run. Leave it out and the ramp
  takes the whole run.

Both ramps follow a log curve, the way light itself changes: going from ISO
100 to 200 takes as many frames as going from 1600 to 3200. Each frame's ISO
and shutter time are rounded to the nearest values the camera really has
(ISO 100, 125, 160, 200 … 32000; shutter 0.5, 0.6, 0.8, 1 s …), so the ramp
moves in steps of a third of a stop. The JSON file beside each frame records
the values that frame was really shot at.

So `timelapse-sunset` spends 50 minutes going from ISO 100 at 0.5 s to ISO
3200 at 4 s, then holds there for the last 40 minutes of darkness. It takes a
frame every 8 seconds: 675 frames, 28 seconds of video.

A ramp only applies to a timelapse (a capture with an interval).

### By hand

```
/astro capture interval=6 duration=5400 iso_start=100 iso_end=3200 exposure_start=0.5 exposure_end=4 ramp_duration=3000
```

ISO only, fixed shutter:

```
/astro capture interval=10 duration=3600 exposure=2 iso_start=200 iso_end=3200
```

---

## 7. Your own profiles

Define one with whatever parameters you like:

```
/astro profile add my-sunset interval=8 duration=7200 iso_start=200 iso_end=1600 exposure_start=1 exposure_end=6 ramp_duration=3600
/astro profile add storm-clouds interval=4 duration=3600 iso=400 exposure=0.01
```

Or name the active settings as they stand:

```
/astro profile save m42          — save the active frames / exposure / ISO
/astro profile load m42          — make a profile the active settings
```

After `load`, a plain `/astro capture` runs that profile, timelapse and ramp
included. `/astro capture profile=<name>` does the same in one step and
leaves the active settings alone. `/astro defaults load` goes back to the
camera's baseline.

Remove one with `/astro profile rm <name>`. Built-in profiles cannot be
removed.

**Where they live.** Profiles come from three places, later ones winning:

1. built into the code
2. `config/shared-profiles.json`, in the repo, so the same on both rigs
3. `config/profiles.json`, this rig only, not in git

Everything `/astro profile add` and `save` do goes into the third. To send a
good one to the other rig, move its entry into `shared-profiles.json`, commit
and push; the other Pi picks it up on `git pull` with no restart.

---

## 8. Reviewing and archiving shots

Frames stay on the Pi until you archive them to the site's server (the LXD's
`/media/astrophoto` at Dangar, the n150's HDD at the cabin).

### Two kinds of ID

- A **run** is one capture command. Its ID is `YYYYMMDD_HHMMSS`, the moment it
  started. `render` takes a run ID.
- A **night** is everything shot from noon to noon. Its ID is the `YYYYMMDD`
  of the day it ends, so an evening run on the 29th and a 2 am run on the 30th
  are both night `20261130`. `shots`, `archive session`, `archived` and
  `delete session` take a night.

### On the Pi

```
/astro sessions                     — runs on the Pi, newest first, with what is archived
/astro shots 20261130               — frame IDs and the first five thumbnails for a night
```

### Archive

```
/astro archive session 20261130     — move a whole night to the server
/astro archive last                 — archive the most recent frame
/astro archive 213000_4             — archive one frame by its ID
```

Archiving a night **moves** it: each frame is copied to the server, checked,
and then deleted from the Pi. Frames already on the server are skipped.

```
/astro archived                     — nights in the archive, with sizes
/astro archived 20261130            — the frames of one night
```

### Clearing the Pi

```
/astro delete session 20261130           — asks you to confirm
/astro delete session 20261130 confirm   — deletes that night from the Pi
/astro delete all confirm                — deletes everything on the Pi
```

**The Pi deletes nothing by itself.** Frames leave it only when you archive
them or delete them. What stops a run instead is a full card:

- `/astro status` shows the free space and how many frames that is.
- A run that will not fit says so when it starts, and how many frames will.
- With less than 1 GB free, a run is refused, or stops where it is, with
  "the Pi's card is full".

A 64 GB card holds about 1,700 frames. (The old rule, deleting older nights
past a frame count, can be switched back on with `SHOTS_KEEP` in `.env`. It
deleted unarchived work, and one sunset run was over its limit.)

---

## 9. Rendering a timelapse video

Once a run's frames are in the archive:

```
/astro render 20261129_213000
```

The render stitches the run's JPEG previews, in order, into a 24 fps H.264
MP4 named `timelapse_<run id>.mp4` in the archive, and replies with a
download link. 900 frames take a few minutes.

The run ID is in the bot's reply when the timelapse starts, and in
`/astro sessions` for as long as the frames are still on the Pi.

---

## 10. Tips

**Star trails and the 500 rule.** On this APS-C body, stars start to trail at
about `500 ÷ (focal length × 1.5)` seconds: 16 mm → ~21 s, 20 mm → ~17 s. The
crop factor is easy to forget. For pin-sharp stars at full size the limit is
roughly half that again.

**Twilight runs**

- Start `timelapse-sunset` at golden hour; it runs 90 minutes (675 frames).
- `timelapse-blue-hour` is the 40-minute twilight window on its own.
- If the light goes faster than the ramp, shorten `ramp_duration`.

**Night runs**

- `timelapse-night-sky`: 240 frames in 2 hours, 10 seconds of video at 24 fps.
- `timelapse-stars`: 360 frames in 3 hours, 15 seconds of video.
- The camera battery is small. For anything over an hour or two, power the
  camera externally. `/astro battery` reads it, and a run warns once when it
  drops to 20%.

**While it runs**

- The bot sends a progress line every 15 minutes, and one for any failed frame.
- `/astro status` shows the current frame and the total.
- `/astro last` sends the latest frame.

**Afterwards.** The rendered MP4 is a straight stitch of the previews. For
de-flickering or grading, work from the ARW files in the archive.

---

## 11. The web console

The Pi serves its own control page: `http://<the Pi's address>:8080/console/`.
It talks straight to the Pi and needs no internet, so it is what you use when
there is no mobile signal and Telegram cannot reach you.

What it does:

- **Capture** with any profile, edited or not. A ramped profile keeps its
  ramp; the page shows it. Edited settings can be saved as a new profile.
- **Focus check**, the same full-size crop as `/astro focus`.
- **Status**: the frame a run is on, the card's free space, a battery check.
- **Abort**, always available.
- **Shut down** and **Restart** the Pi.
- **Sets the Pi's clock** from your phone when it connects, if the Pi has not
  got the time from the internet. The Pi has no clock of its own and wakes
  believing it is the moment it was last switched off.
- Lists the runs on the Pi with the night each belongs to.

What it does not do: archive and render. Those run on the site's server and
are Telegram commands.

**With no network at all.** If the Pi finds none of the networks it knows, it
starts its own (set up once with `pi-astro-ap.sh`). Join it from the phone and
open `http://10.42.0.1:8080/console/`. The phone will say the network has no
internet; stay on it. Once the Pi has started its own network it stays on it
until restarted.

`http://<the Pi's address>:8080/` lists the frames on the Pi.
`http://<the Pi's address>:8080/console/test.html` runs the page's own checks.

---

## 12. When things go wrong

The rig is meant to be left alone for hours. What it does by itself, and what
it tells you:

| What happened | What the rig does | What you see |
|---|---|---|
| One frame fails | Tries it again after 3 s, then skips it and carries on | "Frame 12/900 failed, carrying on: …" |
| Three frames in a row fail | Stops the run | "Stopped at frame 14/900 after 3 failed frames in a row. Last reason: …" |
| The camera restarts itself or is switched off and on | Opens a new connection (a few seconds) and carries on | Usually nothing; at most one skipped frame |
| The camera is on USB but answers nothing | Cuts power to the Pi's USB ports for 6 s, which the camera takes as its cable being pulled, then reconnects | "The camera had stopped answering; its USB power was cycled and it is back." |
| The camera is not on USB at all | Waits 30 s for it, per attempt | "No camera on USB. Is it switched on, with USB Connection set to PC Remote?" |
| The mode dial is not on M | Refuses the frame | "The camera's mode dial is on 'A'. Turn it to M." |
| The battery reaches 20% | Carries on | One "Camera battery is at 20%" line |
| Something inside the bridge breaks | Ends the run, goes back to idle | "Capture stopped by an internal error: …" |
| The card fills | Stops the run; nothing is deleted | "Stopped at frame 512/675: the Pi's card is full" |
| `/astro abort`, then a new capture straight away | Refuses the new one until the old frame finishes | "The last run is still finishing its frame. Try again in a few seconds." |

The USB power cut affects everything plugged into the Pi's USB ports, not
only the camera. It happens at most once every two minutes.

If the camera still does not answer after all that, pull its USB cable out
and put it back, or take its battery out for a few seconds. The power switch
alone does not always do it.

**After the run** the summary says how many frames failed, if any.

**Before removing power:** `/astro shutdown confirm`, or Shut down in the web
console, then wait for the Pi's green light to stop flashing. Pulling the
power on a running Pi risks the card and loses the clock.

---

# Reference

## All commands

### Capture

| Command | What it does |
|---|---|
| `/astro status` | State, camera, active settings |
| `/astro capture` | Run the active settings |
| `/astro capture profile=<name>` | Run a named profile |
| `/astro capture [frames=N] [exposure=S] [iso=N]` | Override anything |
| `/astro capture interval=S (frames=N \| duration=S) …` | A timelapse |
| `/astro preview [exposure=S] [iso=N]` | One quick frame |
| `/astro focus [exposure=S] [iso=N]` | A full-size crop around the brightest point, with a sharpness number |
| `/astro last` | Resend the last frame |
| `/astro abort` | Stop the run |

### Profiles

| Command | What it does |
|---|---|
| `/astro profiles` | List all profiles |
| `/astro profile` | Show the active settings |
| `/astro profile [frames=N] [exposure=S] [iso=N]` | Change the active settings |
| `/astro profile load <name>` | Make a profile the active settings |
| `/astro profile save <name>` | Save the active settings as a profile |
| `/astro profile add <name> key=val …` | Define a profile |
| `/astro profile rm <name>` | Delete a profile of your own |

### Camera

| Command | What it does |
|---|---|
| `/astro camera` | Camera, limits, defaults |
| `/astro camera a6400\|a6700` | Switch body |
| `/astro defaults frames=N exposure=S iso=N` | Change the camera's baseline settings |
| `/astro defaults load` | Reset the active settings to the baseline |
| `/astro battery` | Battery level |
| `/astro limits` | Exposure and ISO limits |
| `/astro exposures` | Valid shutter speeds |
| `/astro isos` | Valid ISO values |

### Shots, archive, render

| Command | What it does |
|---|---|
| `/astro sessions` | Runs on the Pi, by run ID |
| `/astro shots <night>` | Frames and thumbnails for a night |
| `/astro archive session <night>` | Move a night to the server |
| `/astro archive last` | Archive the most recent frame |
| `/astro archive <frame id>` | Archive one frame |
| `/astro archived [night]` | Browse the archive |
| `/astro render <run id>` | Stitch a run into an MP4 |
| `/astro delete session <night> [confirm]` | Delete a night from the Pi |
| `/astro delete all [confirm]` | Delete everything on the Pi |

`<night>` is `YYYYMMDD`, `<run id>` is `YYYYMMDD_HHMMSS`, `<frame id>` is
`HHMMSS_N`. See [Two kinds of ID](#two-kinds-of-id).

### The Pi

| Command | What it does |
|---|---|
| `/astro shutdown confirm` | Shut the Pi down safely. Refused during a run |
| `/astro restart confirm` | Restart the Pi; back in about a minute |

### Mount

`/astro track` replies "Mount not connected yet". Star Adventurer 2i control
is not built.

---

## Built-in profiles

### Single shot

| Profile | Exposure | ISO | Frames |
|---|---|---|---|
| `daylight` | 1/500 | 100 | 1 |
| `overcast` | 1/250 | 200 | 1 |
| `indoor` | 1/60 | 1600 | 1 |
| `focus-check` | 1/60 | 6400 | 1 |
| `moon` | 1/125 | 100 | 1 |
| `milky-way` | 20 s | 3200 | 1 |
| `deep-sky` | 30 s | 1600 | 20 |

### Timelapse

| Profile | Runs | Every | ISO | Exposure | Ramp |
|---|---|---|---|---|---|
| `timelapse-sunset` | 90 min | 8 s | 100 → 3200 | 0.5 s → 4 s | 50 min, then hold |
| `timelapse-sunrise` | 90 min | 8 s | 3200 → 100 | 4 s → 0.5 s | 50 min, then hold |
| `timelapse-blue-hour` | 40 min | 8 s | 400 → 1600 | 1 s → 3 s | 20 min, then hold |
| `timelapse-night-sky` | 2 hr | 30 s | 3200 | 15 s | none |
| `timelapse-stars` | 3 hr | 30 s | 6400 | 20 s | none |
| `timelapse-golden-hour` | 60 min | 5 s | 100 | 1/100 | none |

---

## Parameters

| Parameter | Meaning |
|---|---|
| `profile` | Named profile to start from; anything else on the command wins |
| `frames` | Number of frames |
| `exposure` | Shutter time in seconds; fractions work (`0.5`, `1/30`) |
| `iso` | ISO for every frame |
| `interval` | Seconds from the start of one frame to the start of the next |
| `duration` | Total seconds; the frame count is worked out from the interval |
| `delay_start` | Seconds to wait before the first frame |
| `delay` | Seconds to pause between the frames of a burst (not a timelapse) |
| `iso_start`, `iso_end` | ISO at the first frame and at the end of the ramp |
| `exposure_start`, `exposure_end` | Shutter time at the first frame and at the end of the ramp |
| `ramp_duration` | Seconds the ramp takes before holding; left out, the whole run |

Any of these can be stored in a profile with `/astro profile add`.

---

## Common workflows

### Sunset into night

1. Camera set up, pointing west, focused at infinity.
2. At golden hour: `/astro capture profile=timelapse-sunset`
3. Note the run ID in the reply.
4. Afterwards: `/astro archive session <night>`
5. Then: `/astro render <run id>`

### Star field

1. Manual focus at infinity, widest aperture.
2. Check the exposure against the 500 rule for your lens (section 10).
3. `/astro capture profile=timelapse-stars`, or with your own numbers:
   `/astro capture interval=30 duration=10800 iso=6400 exposure=20`

### A stack of long exposures

```
/astro capture frames=30 exposure=120 iso=3200
```

### A quick check before committing

```
/astro preview exposure=15 iso=3200
```

### A twilight profile for another place or season

The built-in sunset ramps for 50 minutes. Where twilight is quicker or slower,
make your own and use it:

```
/astro profile add tropical-sunset interval=6 duration=4200 iso_start=100 iso_end=3200 exposure_start=0.5 exposure_end=4 ramp_duration=2400
/astro capture profile=tropical-sunset
```

---

# Known problems

As of 2026-11-30 (evening). Each was reproduced, not guessed.

- **`/astro defaults` on its own shows the active settings, not the
  baseline.** `/astro camera` shows the baseline.
- **`/astro shots`, `archive session` and `delete session` take the night;
  `render` takes the run ID.** `/astro sessions` now shows both for every
  run, but they are still two different IDs.
- **Archiving trusts a file that is already there.** If a transfer to the
  server was cut off part-way, the partial file can count as archived. Check
  the count `/astro archive session` reports against the run's frames before
  deleting from the Pi.
- **The Chile rig has none of this yet.** Its Node-RED has the Telegram
  changes; its Pi still runs the old bridge and capture service. It needs
  `git pull`, `docker compose up -d --build` and `bash test_camera.sh` with
  the camera attached.
- **Not yet tried:** a real dusk run outdoors, a run on a powerbank, the
  a6700, the Pi's own Wi-Fi network in the field.

## Fixed

2026-11-30, third round: every container is now built from a pinned recipe
(base images by digest, the camera library and Python packages by version
and checksum), so a rebuild gives the image that was tested. The camera
library moved to 2.5.34 with it: the connection opens in about 1.5 s where it
took 20, and a service killed with the connection open no longer leaves the
camera stuck (killed in the middle of an exposure still does, and the USB
power cut still clears it).

2026-11-30, second round (each tested; the Telegram ones in a dry run and
then on the Sydney server):

- `/astro render` failed twice over: a wrong name, then a module that does
  not exist where it was used. It renders.
- `/astro profiles` never answered. It lists single shots and timelapses.
- `/astro shots` and `/astro archived` showed the same frame ID for every
  frame of a run, and `/astro archive <id>` then moved frame 1.
- The Pi deleted older nights past 200 frames, archived or not. It deletes
  nothing by itself now; a full card stops a run with that reason.
- The web console sent "Duration (min)" as seconds, dropped the ramp of a
  ramped profile, and saved the wrong settings over an existing profile.
- `profile=indoor interval=30 duration=7200` took one frame, because the
  profile's `frames=1` won. What you type wins.
- A timelapse sent one Telegram line per frame. First frame, then every 15
  minutes.
- New: `/astro focus`, `/astro shutdown`, `/astro restart`, the clock set
  from the phone, the Pi's own Wi-Fi network as a fallback.

2026-11-30, from an independent read of the code (tested with the camera
stubbed, then on the rig):

- A stray raw file in `shots/` made the clean-up delete the run that had
  just finished instead of an old night.
- `/astro abort` followed quickly by a new capture left two runs sharing the
  camera. A new run now waits for the old one to finish its frame.
- A saved profile with a value that was not a number broke `/astro profiles`
  and the console's list for good. Values are checked when saved, and
  `1/500` is accepted as a shutter speed.
- A mistyped profile name took a frame at the active settings. It is an
  error.
- `/astro archive <frame>` archived the settings file instead of the raw
  frame about half the time.
- `/astro status` during a run showed no frame number. It does, with the
  free space on the card. A full card stops a run with that reason.
- Timing no longer depends on the Pi's clock, which has no battery and can
  jump when the internet appears.

2026-11-30, all tested with the a6400 attached:

- Every frame took 22 to 29 s because the Pi opened a new connection to the
  camera each time, and this camera stalls that for 20 s. One connection is
  now kept open: a frame takes its exposure plus about 4 s.
- A 30 s exposure failed and left the camera answering nothing until its
  cable was pulled. Exposures of 30 s and bulb exposures over 30 s work.
- Exposure ramps asked for shutter speeds the camera does not have and would
  have stopped at the second frame. They are rounded to real speeds.
- One failed frame ended the whole run, with "Exposure timed out" whatever
  the cause. See [When things go wrong](#12-when-things-go-wrong).
- `/astro battery` always failed. It works.
- `/astro profile load` with a timelapse profile jammed the rig on the next
  capture. It now runs that timelapse.
- The ramped profiles had a 6 s interval they could not keep at 3 to 4 s
  exposures. They are 8 s.

2026-11-29: ISO ramps (the sunset, sunrise and blue-hour profiles) stopped
before their first frame. They had never run.
