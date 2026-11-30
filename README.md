# astrophoto

Remote control of a Sony a6400 for astrophotography and timelapses, from
Telegram or a web page, by way of a Raspberry Pi 4 cabled to the camera.

Two rigs run this repo unchanged: `pi4-astro-oz` (Dangar) and `pi4-chile` (the
cabin). Nothing in it is site-specific.

- **Using it:** [ASTRO_GUIDE.md](ASTRO_GUIDE.md), and the one-page card in
  `docs/astro-quick-reference.pdf`.
- **Star Adventurer 2i:** not controlled yet. See [Mount](#mount).

## How it fits together

```
                         Raspberry Pi 4 (this repo, Docker)
Sony a6400 ──USB──►  indiserver      capture service (libgphoto2) :7625
                     mqtt-bridge     MQTT commands → captures
                     mosquitto       the Pi's own broker           :1883, :9001 (websockets)
                     fileserver      frames + web console          :8080
                          ▲
                          │ MQTT, topics astrophoto/#
                          │ (the site broker bridges to the Pi's)
                     Site server: Node-RED + Telegram bot
                     archive of frames, timelapse rendering
```

- The **Pi** does everything that touches the camera. It needs nothing else
  to take pictures: the web console on `:8080/console/` talks to the Pi's own
  broker.
- The **site server** (the LXD at Dangar, the n150 at the cabin) adds the
  Telegram commands, the archive and the MP4 rendering. Those flows live in
  the `smarthome` repo, not here. Its Mosquitto bridges `astrophoto/#` to the
  Pi's broker.

## Services

| Container | What it does | Port |
|---|---|---|
| `indiserver` | Capture service: the only thing that talks to the camera. Holds one libgphoto2 session open, takes frames, extracts a JPEG preview from each raw file | 7625 |
| `astrophoto-mqtt` | The bridge: turns MQTT commands into capture runs (bursts, timelapses, ramps, profiles) | — |
| `astrophoto-mosquitto` | MQTT broker on the Pi | 1883, 9001 |
| `astrophoto-files` | nginx: the frames in `shots/`, a JSON listing at `/list/`, the console at `/console/` | 8080 |

The `indiserver` name is historical: it is the capture service, and INDI is
no longer in it.

### How the camera is driven

Measured on the a6400; the reasons are in the docstring of
`indiserver/capture_service.py`.

- **One session, kept open.** A frame in an open session takes its exposure
  plus about 4 s. A session nobody has used for 5 minutes is closed; opening
  one takes about 1.5 s.
- **A pause after every frame** until the camera has reported nothing for a
  second. Pressing the shutter sooner makes the a6400 restart itself.
- **Nothing is ever killed.** A service killed in the middle of an exposure
  leaves the camera on USB but answering nothing.
- **Recovery.** A dead session is reopened. A camera that is on USB but
  answers nothing gets its USB power cut for 6 s with `uhubctl`, which is the
  only thing short of pulling the cable that brings it back. On a Pi 4 that
  switches all four ports together.
- Up to 30 s the camera times the exposure; above that the service holds the
  shutter open itself (bulb).

### What the capture container is allowed to do

`indiserver` runs `privileged` with `pid: host`, which is a lot. It needs
the USB devices and their power switching (camera, `uhubctl`), the system
clock (`command/time`), and the Pi's own `systemctl` for a clean shutdown
(`command/power`). Its `stop_grace_period` is 60 s so that stopping it during
an exposure lets the frame finish and the session close. The broker has no
password and listens on every interface: fine on a home network or a phone
hotspot, not on a network you do not control.

### Everything is pinned

A rig that builds this repo next year gets the images that were tested.

| Container | Base image | What else is pinned |
|---|---|---|
| `indiserver` | `python:3.11-slim-bookworm`, by digest | `gphoto2==2.6.4` by checksum; it carries libgphoto2 2.5.34 and the camera drivers inside it |
| `astrophoto-mqtt` | the same | `paho-mqtt==2.1.0`, `Pillow==12.3.0`, by checksum |
| `astrophoto-files` | `nginx:1.29.5-alpine`, by digest | |
| `astrophoto-mosquitto` | `eclipse-mosquitto:2.1.2`, by digest | |

The Debian packages in the first two (`uhubctl`, `exiftool`) come from
bookworm, a frozen release. The checksums in the two `requirements.txt` files
are for a Raspberry Pi (linux/arm64, Python 3.11); another kind of machine
needs its own lines.

**Changing what is pinned.** The camera library is the one that matters: two
other versions were tried on the a6400 and each failed in its own way (2.5.27
cannot take exposures of 30 s or more; an unpinned rebuild installed it
without any error). So never change a pin in place:

```bash
# edit indiserver/requirements.txt or indiserver/Dockerfile, then
bash try_capture_build.sh
```

That builds the new image beside the running one, starts it on another port,
runs `test_camera.sh` against it with the camera attached and removes it
again. If it prints `0 failed`, commit and `docker compose up -d --build`.

Until 2026-11-30 `indiserver` was built from Ubuntu 22.04 and the INDI PPA.
That image is kept as `~/astro-images/astrophoto-indiserver-base-2026-08.tar.gz`
on `pi4-astro-oz` and on `minipc-wsl`; nothing uses it, and it can go once
the new one has done a season. The INDI drivers it carried are not in the new
image: mount control, when it is built, gets a container of its own.

## Requirements

- Raspberry Pi 4, Raspberry Pi OS 64-bit
- Sony a6400 switched on, mode dial on **M**, Menu → Setup → USB Connection →
  **PC Remote**. Switched off it shows on USB as "charging mode" and cannot be
  controlled.
- USB-A to Micro-USB data cable

## Install

```bash
git clone https://github.com/nolfonzo/astrophoto.git
cd astrophoto
bash setup.sh
```

`setup.sh` installs Docker if it is missing, asks for the hostname, timezone
and how many frames to keep, creates `.env`, `config/` and `shots/`, builds
and starts the containers, and runs `test_mqtt.sh`.

To update a rig: `git pull`, then `docker compose up -d --build`, then
`docker restart astrophoto-mqtt`. The bridge script is bind-mounted as a
single file, so without that restart the container keeps running the old
copy. With the camera attached, finish with `bash test_camera.sh`.

## Settings

`.env` (from `.env.example`):

| Variable | Default | Meaning |
|---|---|---|
| `TZ` | `Australia/Sydney` | Timezone for frame names and logs |
| `SHOTS_KEEP` | `0` | `0`: nothing is deleted automatically. `N`: past N raw frames, whole older nights are deleted, archived or not |
| `MAX_FAILED_FRAMES` | `3` | Failed frames in a row that end a run |
| `LOW_BATTERY_PERCENT` | `20` | Camera battery level that draws one warning per run |
| `SESSION_IDLE_S` | `300` | Seconds before an unused camera session is closed |
| `USB_POWER_CYCLE_HUBS` | `2 1-1` | Hubs `uhubctl` switches to revive a stuck camera (Pi 4). Empty to disable |
| `MIN_FREE_GB` | `1` | Free space below which a run is refused or stopped |
| `PROGRESS_EVERY_S` | `900` | Seconds between progress lines during a run |

Only the first three are passed through by `docker-compose.yml` today; the
rest take their defaults unless added there.
| `MQTT_PREFIX` | `astrophoto` | Topic prefix |

`config/`:

| File | In git | What it holds |
|---|---|---|
| `profile.json` | yes | Active camera and each camera's baseline settings |
| `shared-profiles.json` | yes | Named profiles shared by every rig |
| `profiles.json` | no | Named profiles saved on this rig |

Profiles are read in the order built-in (in the code) → shared → local, later
ones winning, and re-read on every capture. Promoting a profile to the other
rig is a git edit of `shared-profiles.json`; no restart.

## Files

Each frame is three files in `shots/`:

```
frame_YYYYMMDD_HHMMSS_NNNN_1.ARW            raw
frame_YYYYMMDD_HHMMSS_NNNN_1_preview.jpg    preview taken from the raw
frame_YYYYMMDD_HHMMSS_NNNN_1.json           ISO, exposure, frame number, run
```

`YYYYMMDD_HHMMSS` is the moment the run started and is the run's ID. `NNNN` is
the frame number within the run.

Nothing is deleted automatically (`SHOTS_KEEP=0`). Frames leave the Pi when
the site server archives them or on `command/delete`. A run is refused, or
stops, when less than `MIN_FREE_GB` is free. A night runs noon to noon.

A focus check adds a full-size `..._1.JPG` beside the raw and a
`..._1_focus.jpg` crop.

## MQTT interface

All topics are under `astrophoto/`. Payloads are JSON.

### Commands

| Topic | Payload |
|---|---|
| `command/capture` | `{"frames": 5, "exposure": 90, "iso": 3200}`: a burst. Add `"interval"` and `"frames"` or `"duration"` for a timelapse. `"profile": "<name>"` starts from a named profile. Ramps: `iso_start`, `iso_end`, `exposure_start`, `exposure_end`, `ramp_duration`. Also `delay_start`, `delay`. |
| `command/preview` | Same keys; always one frame, from the `daylight` profile unless overridden |
| `command/abort` | none |
| `command/camera` | `{"camera": "a6400"}` |
| `command/profile/set` | `{"frames": 1, "exposure": 0.01, "iso": 400}`: the active settings |
| `command/profile/save`, `/load`, `/delete` | `{"name": "<name>"}` |
| `command/profile/add` | `{"name": "<name>", …any capture keys}` |
| `command/defaults` | `{"frames": 1, "exposure": 0.01, "iso": 400}`: the camera's baseline |
| `command/defaults/load` | none: active settings back to the baseline |
| `command/delete` | `{"files": [...]}`, `{"session": "YYYYMMDD"}` or `{"all": true}`. Names only, inside `shots/`; a night or everything is refused during a run |
| `command/capture` with `"focus": true` | One frame with a full-size JPEG; answered with a 100% crop around the brightest point and a sharpness number |
| `command/time` | `{"epoch": seconds}`: the sender's clock. Taken only if the Pi has not synchronised from the internet |
| `command/power` | `{"action": "shutdown"}` or `"reboot"`. Refused during a run |

### Queries

`query/status`, `query/camera`, `query/profile`, `query/profiles`,
`query/exposures`, `query/isos`, `query/last`, `query/archive` (`{"id": "last"}`
or a frame ID), `query/battery` (asks the capture service).

### What the Pi publishes

| Topic | When |
|---|---|
| `status` | State changes: `idle`, `capturing` (with frame and total), `waiting` |
| `event/frame` | A frame is saved |
| `event/preview` | Its preview is ready (path on the Pi) |
| `event/complete` | The run finished (a timelapse carries its `run_id`; `frames_failed` if any were skipped) |
| `event/aborted` | The run was aborted |
| `event/info` | Progress lines, the run ID, confirmations, a skipped frame, a low battery, a camera that had to be revived |
| `event/error` | Anything refused or failed, with the reason |
| `event/camera`, `event/profile`, `event/profiles`, `event/defaults`, `event/exposures`, `event/isos`, `event/archive`, `event/battery` | Replies to the commands and queries above |

A request that is out of the camera's range, or half of a timelapse, is
answered with `event/error`; it is never changed to something else.

## Testing

Three scripts.

```bash
python3 test_bridge.py
```

checks the bridge's own logic with the camera and the broker replaced by
stubs: the run loop, ramps, what happens when frames fail, abort, the
clean-up of old nights, deleting, and malformed input. It runs anywhere with
python3 and `paho-mqtt` (not on the Pi itself, which has neither outside the
containers) and takes a few seconds. Run it before pushing a change to
`mqtt_bridge.py`.

The other two run on the Pi.

```bash
bash test_mqtt.sh
```

checks queries, settings, named profiles and refusals against the Pi's broker.
It needs no camera and takes no pictures. It saves and removes three profiles
whose names start with `_test_`. It publishes on the live topics, so the
Telegram bot relays what it does.

```bash
bash test_camera.sh          # about 4 minutes
bash test_camera.sh --quick  # no long exposures, about 1 minute
```

checks that the camera is driven correctly: several frames in one session,
an ISO change that shows up in the file, snapping, a 30 s exposure, a bulb
exposure, an aborted bulb, and that the camera never dropped off USB. It
needs the camera attached and takes about 20 pictures, which it deletes. It
talks to the capture service directly, so nothing reaches Telegram. **Run it
after any change to the image, the library, the camera body or the Pi.**

## Mount

The Star Adventurer 2i is not controlled. Nothing for it exists yet:

- the bridge has no mount commands, and `/astro track` in Telegram replies
  "Mount not connected yet"
- when it is built it gets a container of its own, with INDI pinned the way
  everything else here is
- the USB power cut that revives a stuck camera switches every USB port on
  the Pi, so a mount on a USB cable will lose its link for those seconds
