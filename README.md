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
Sony a6400 ──USB──►  indiserver      gphoto2 capture service      :7625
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
| `indiserver` | Capture service: drives the camera with gphoto2, extracts a JPEG preview from each raw frame | 7625 |
| `astrophoto-mqtt` | The bridge: turns MQTT commands into capture runs (bursts, timelapses, ramps, profiles) | — |
| `astrophoto-mosquitto` | MQTT broker on the Pi | 1883, 9001 |
| `astrophoto-files` | nginx: the frames in `shots/`, a JSON listing at `/list/`, the console at `/console/` | 8080 |

The `indiserver` name is historical. Capture is gphoto2 only: a discrete
shutter speed up to 30 s, `gphoto2` bulb above that. The image also carries
the INDI drivers for the camera and for Sky-Watcher mounts, but no INDI server
is started.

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

To update a rig: `git pull`, then `docker compose up -d --build`. The bridge
script is bind-mounted as a single file, so after a pull that changes
`mqtt-bridge/mqtt_bridge.py` the container must be restarted
(`docker restart astrophoto-mqtt`) or it keeps running the old copy.

## Settings

`.env` (from `.env.example`):

| Variable | Default | Meaning |
|---|---|---|
| `TZ` | `Australia/Sydney` | Timezone for frame names and logs |
| `SHOTS_KEEP` | `200` | Raw frames kept on the Pi before older nights are deleted |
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

After each run, if more than `SHOTS_KEEP` raw frames are on the Pi, whole
older nights are deleted, oldest first. The most recent night is never
deleted. A night runs noon to noon.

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
| `command/delete` | `{"files": [...]}`, `{"session": "YYYYMMDD"}` or `{"all": true}` |

### Queries

`query/status`, `query/camera`, `query/profile`, `query/profiles`,
`query/exposures`, `query/isos`, `query/last`, `query/archive` (`{"id": "last"}`
or a frame ID), `query/battery`.

### What the Pi publishes

| Topic | When |
|---|---|
| `status` | State changes: `idle`, `capturing` (with frame and total), `waiting` |
| `event/frame` | A frame is saved |
| `event/preview` | Its preview is ready (path on the Pi) |
| `event/complete` | The run finished (a timelapse carries its `run_id`) |
| `event/aborted` | The run was aborted |
| `event/info` | Progress lines, the run ID, confirmations |
| `event/error` | Anything refused or failed, with the reason |
| `event/camera`, `event/profile`, `event/profiles`, `event/defaults`, `event/exposures`, `event/isos`, `event/archive`, `event/battery` | Replies to the commands and queries above |

A request that is out of the camera's range, or half of a timelapse, is
answered with `event/error`; it is never changed to something else.

## Testing

```bash
bash test_mqtt.sh
```

checks queries, settings, named profiles and refusals against the Pi's broker.
It needs no camera and takes no pictures. It saves and removes three profiles
whose names start with `_test_`.

## Mount

The Star Adventurer 2i is not controlled. What exists:

- the image includes the Sky-Watcher INDI drivers
  (`indi_staradventurer2i_telescope` among them)
- nothing starts them, and the bridge has no mount commands
- `/astro track` in Telegram replies "Mount not connected yet"

`query/battery` depends on the same INDI server that is never started, so it
always fails. See Known problems in the guide.

## Leftovers

`scripts/capture.sh` is an early standalone gphoto2 script. It predates the
capture service and uses `--bulb`, which the capture service's own notes say
does nothing on this camera. Nothing calls it.
