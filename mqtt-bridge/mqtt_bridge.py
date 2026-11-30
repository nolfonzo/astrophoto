#!/usr/bin/env python3
"""
MQTT bridge for astrophoto INDI server.

Subscribes to MQTT commands and controls the camera via the INDI protocol.

Command topics  (n150 → Pi 4):
  astrophoto/command/capture   {"frames": 5, "exposure": 90, "iso": 3200}
  astrophoto/command/timelapse {"frames": 120, "exposure": 15, "iso": 1600, "interval": 30}
                               {"duration": 7200, "exposure": 15, "iso": 1600, "interval": 30}
                               interval = seconds between frame starts (exposure + gap = interval)
                               duration = total duration in seconds (auto-computes frames)
  astrophoto/command/abort
  astrophoto/command/profile   {"camera": "a6400"}
  astrophoto/command/defaults  {"frames": 1, "exposure": 0.01, "iso": 400}
  astrophoto/command/delete    {"files": ["frame_...ARW"]} | {"session": "YYYYMMDD"} | {"all": true}
  astrophoto/command/camera    {"camera": "a6400"}
  astrophoto/command/defaults/load
  astrophoto/command/profile/set  {"frames": 5, "exposure": 60, "iso": 3200}
  astrophoto/query/camera
  astrophoto/query/profile
  astrophoto/query/status

Status topics  (Pi 4 → n150):
  astrophoto/status            {"state": "idle|capturing", "camera": "a6400", "mode": "Manual", ...}
  astrophoto/event/frame       {"frame": N, "total": N}
  astrophoto/event/complete    {"frames": N}
  astrophoto/event/aborted     {"frame": N, "total": N}
  astrophoto/event/error       {"message": "..."}
  astrophoto/event/info        {"message": "..."}   (e.g. ignored params notice)
  astrophoto/event/profile     {"camera": "a6400", ...}
  astrophoto/event/defaults    {"frames": 1, "exposure": 0.01, "iso": 400}
  astrophoto/event/preview     {"path": "/shots/xxx.jpg"}
"""

import json
import logging
import os
import queue
import re
import socket
import threading
import time
import xml.etree.ElementTree as ET

import paho.mqtt.client as mqtt

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger(__name__)

MQTT_HOST   = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT   = int(os.environ.get('MQTT_PORT', '1883'))
MQTT_PREFIX = os.environ.get('MQTT_PREFIX', 'astrophoto')
INDI_HOST   = os.environ.get('INDI_HOST', 'localhost')
INDI_PORT   = int(os.environ.get('INDI_PORT', '7624'))
CAMERA_DEV  = os.environ.get('CAMERA_DEVICE', 'GPhoto CCD')
PROFILE_FILE  = os.environ.get('PROFILE_FILE',  '/config/profile.json')
CAPTURE_SERVICE_PORT = int(os.environ.get('CAPTURE_SERVICE_PORT', '7625'))
# Where frames live inside the container. Only the tests point it elsewhere.
SHOTS_DIR = os.environ.get('SHOTS_DIR', '/shots')
PROFILES_FILE = os.environ.get('PROFILES_FILE',
                                         '/config/profiles.json')
# Presets promoted to travel between rigs. Tracked in the repo, so a good
# timelapse dialled in at one site is pulled by the other. Sits between the
# built-ins and the local PROFILES_FILE: shared overrides built-ins, and a
# local save still overrides shared, so a rig can experiment without disturbing
# what everyone gets.
SHARED_PROFILES_FILE = os.environ.get('SHARED_PROFILES_FILE',
                                         '/config/shared-profiles.json')

# ---- Capture profiles ----
# Named parameter sets, usable by BOTH /astro capture and /astro timelapse.
#
# WHAT DECIDES A TIMELAPSE: the parameters, never the name. A run is a sequence
# if it has an interval AND a bound (frames or duration). Anything else is a
# single shot. Partial timelapse parameters are an error rather than a silent
# single shot - see check_timelapse_params().
#
# The timelapse- prefix on the built-ins is a human label so the list reads
# clearly. It carries no meaning to the code; rename freely.
#
# Distinct from CAMERA_PROFILES, which is per-body hardware limits.
#
# Twilight profiles ramp ISO and exposure logarithmically for ramp_duration
# seconds, then hold at the end values for the remainder - so sunset ramps from
# daylight to dark over 50 min, then sits at ISO 3200 / 4s for the final 40.
# Fixed profiles omit the *_start/*_end keys entirely.
#
# Intervals: a frame takes its exposure plus about 4 s on the a6400 (shutter,
# download, and the wait for the camera to go quiet; measured 2026-11-30), and
# about 8 s on the frames where a ramp changes a setting. The ramped profiles
# reach 3-4 s exposures, so they run at 8 s: at 6 s the dark end of the run
# could not keep its interval and the run stretched.
FRAME_OVERHEAD_S = float(os.environ.get('FRAME_OVERHEAD_S', '4'))

_BUILTIN_PROFILES = {
    # ---- single shot: no interval, so these take one frame ----
    'daylight':    {'frames': 1, 'exposure': 0.002,  'iso': 100},   # 1/500, bright sun
    'overcast':    {'frames': 1, 'exposure': 0.004,  'iso': 200},   # 1/250
    'indoor':      {'frames': 1, 'exposure': 0.0167, 'iso': 1600},  # 1/60
    'focus-check': {'frames': 1, 'exposure': 0.0167, 'iso': 6400},  # bright, quick, for focus
    'moon':        {'frames': 1, 'exposure': 0.008,  'iso': 100},   # 1/125 - the moon is sunlit
    'milky-way':   {'frames': 1, 'exposure': 20,     'iso': 3200},  # 500-rule safe to ~25s at 20mm
    'deep-sky':    {'frames': 20, 'exposure': 30,    'iso': 1600},  # a burst of subs to stack

    # ---- timelapse: interval + a bound, so these run a sequence ----
    'timelapse-sunset': {
        'duration': 5400, 'interval': 8,
        'iso_start': 100, 'iso_end': 3200,
        'exposure_start': 0.5, 'exposure_end': 4,
        'ramp_duration': 3000,
    },
    'timelapse-sunrise': {
        'duration': 5400, 'interval': 8,
        'iso_start': 3200, 'iso_end': 100,
        'exposure_start': 4, 'exposure_end': 0.5,
        'ramp_duration': 3000,
    },
    'timelapse-blue-hour': {
        'duration': 2400, 'interval': 8,
        'iso_start': 400, 'iso_end': 1600,
        'exposure_start': 1, 'exposure_end': 3,
        'ramp_duration': 1200,
    },
    'timelapse-night-sky':   {'duration': 7200,  'interval': 30, 'iso': 3200, 'exposure': 15},
    'timelapse-stars':       {'duration': 10800, 'interval': 30, 'iso': 6400, 'exposure': 20},
    'timelapse-golden-hour': {'duration': 3600,  'interval': 5,  'iso': 100,  'exposure': 0.01},
}


def load_profiles():
    """Built-ins merged with shared and then local user-defined profiles.

    Precedence, lowest to highest: built-ins (in code) < shared (repo-tracked,
    same on every rig) < local (this rig's PROFILES_FILE). A local save shadows
    a shared or built-in of the same name rather than replacing it, so deleting
    the local copy restores the shared/built-in behaviour.

    Re-read on every call, so a promoted preset pulled from git is picked up on
    the next capture with no restart.
    """
    profiles = dict(_BUILTIN_PROFILES)
    for path in (SHARED_PROFILES_FILE, PROFILES_FILE):
        try:
            with open(path) as fh:
                profiles.update(json.load(fh))
        except FileNotFoundError:
            pass
        except Exception as e:
            log.warning(f'Could not read {path}: {e}')
    return profiles


def describe_profile(p, is_builtin=False):
    """One-line human summary of a profile. Never raises: it runs for every
    profile on every listing, and one bad entry must not hide the rest."""
    try:
        return _describe_profile(clean_numbers(p), is_builtin)
    except Exception as e:
        return f'unreadable ({e})'


def _describe_profile(p, is_builtin=False):
    bits = []
    if p.get('duration'):
        mins = float(p['duration']) / 60
        bits.append(f'{mins:.0f} min' if mins < 120 else f'{mins/60:.0f} hr')
    elif p.get('frames'):
        bits.append(f"{p['frames']} frames")
    if p.get('interval'):
        bits.append(f"every {_fmt_num(p['interval'])}s")
    if p.get('iso_start') and p.get('iso_end'):
        bits.append(f"ISO {_fmt_num(p['iso_start'])}\u2192{_fmt_num(p['iso_end'])}")
    elif p.get('iso'):
        bits.append(f"ISO {_fmt_num(p['iso'])}")
    if p.get('exposure_start') and p.get('exposure_end'):
        bits.append(f"{_fmt_num(p['exposure_start'])}s\u2192{_fmt_num(p['exposure_end'])}s")
    elif p.get('exposure'):
        bits.append(f"{_fmt_num(p['exposure'])}s")
    if p.get('ramp_duration'):
        bits.append(f"ramp {float(p['ramp_duration'])/60:.0f} min then hold")
    if not is_builtin:
        bits.append('custom')
    if not bits:
        bits.append('camera settings only')
    return ' \u00b7 '.join(bits)


def _fmt_num(v):
    """Trim trailing zeros so 0.50 shows as 0.5 and 3200.0 as 3200."""
    f = float(v)
    return str(int(f)) if f == int(f) else str(f)


def _fmt_exposure(v):
    """Shutter-speak: sub-second exposures read as 1/N, the rest as seconds."""
    f = float(v)
    if 0 < f < 1:
        return '1/%s' % _fmt_num(round(1 / f))
    return _fmt_num(f)


def check_timelapse_params(params):
    """Decide single shot vs sequence from the parameters, never the name.

    A sequence needs an interval AND a bound - frames or duration - otherwise
    it either has no spacing or no end. Partial parameters are rejected rather
    than quietly downgraded to a single shot: someone who passed duration=7200
    meant to run for two hours, and silently taking one frame instead is the
    kind of thing you only discover the next morning.

    frames on its own is NOT a timelapse - it is a burst, which is how you
    shoot subs for stacking.

    Returns (ok, error_message).
    """
    has_interval = float(params.get('interval', 0) or 0) > 0
    has_duration = float(params.get('duration', 0) or 0) > 0
    has_frames = int(float(params.get('frames', 0) or 0)) > 0

    if not has_interval and not has_duration:
        return True, None                      # single shot (or a burst)
    if has_interval and (has_duration or has_frames):
        return True, None                      # spacing and an end
    if has_duration and not has_interval:
        return False, ('Not enough timelapse parameters: duration given without '
                       'interval. Add interval=S for the gap between frames.')
    return False, ('Not enough timelapse parameters: interval given without '
                   'frames or duration, so the run would never end. Add '
                   'duration=S or frames=N.')


NUMERIC_KEYS = ('frames', 'exposure', 'iso', 'interval', 'duration', 'delay',
                'delay_start', 'iso_start', 'iso_end', 'exposure_start',
                'exposure_end', 'ramp_duration')


def _num(value):
    """A number from what a person or a form sent: 5, "5", 0.01, "1/100"."""
    if isinstance(value, bool):
        raise ValueError(f'{value!r} is not a number')
    if isinstance(value, (int, float)):
        return value
    text = str(value).strip()
    if '/' in text:
        a, b = text.split('/', 1)
        return float(a) / float(b)
    f = float(text)
    return int(f) if f.is_integer() and '.' not in text and 'e' not in text.lower() else f


def clean_numbers(params):
    """Return params with every numeric setting as a number.

    Raises ValueError naming the first one that is not. Settings are stored
    and shot as given, so one "abc" in a saved profile used to break every
    later listing of the profiles.
    """
    out = dict(params)
    for key in NUMERIC_KEYS:
        if key in out and out[key] is not None:
            try:
                out[key] = _num(out[key])
            except (ValueError, ZeroDivisionError):
                raise ValueError(f'{key}={out[key]} is not a number')
    return out


def write_json(path, obj):
    """Write JSON so that a power cut leaves the old file or the new one,
    never half of one."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f'{path}.tmp'
    with open(tmp, 'w') as fh:
        json.dump(obj, fh, indent=2)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def apply_profile(params):
    """Expand params['profile'] into the run's parameters.

    Used by both /astro capture and /astro timelapse - the profile name decides
    which you get, per the timelapse- convention above.

    Explicit parameters always win, so `profile=night-sky duration=10800`
    extends the run without having to restate the rest. Returns the merged dict.
    An unknown name raises ValueError: a mistyped profile must not turn into a
    frame at whatever the active settings happen to be.
    """
    name = str(params.get('profile', '')).strip()
    if not name:
        return params
    profiles = load_profiles()
    if name not in profiles:
        raise ValueError('Unknown profile: ' + name
                         + '. Available: ' + ', '.join(sorted(profiles)))
    merged = dict(profiles[name])
    # A run ends by `frames` or by `duration`. Whichever one the request gives
    # replaces the profile's, even if the profile used the other: with
    # `profile=indoor interval=30 duration=7200`, indoor's frames=1 used to
    # win and the two-hour timelapse was a single frame.
    if 'duration' in params and 'frames' not in params:
        merged.pop('frames', None)
    if 'frames' in params and 'duration' not in params:
        merged.pop('duration', None)
    merged.update({k: v for k, v in params.items() if k != 'profile'})
    merged['profile_name'] = name
    log.info(f'Profile {name} -> {merged}')
    return merged

# ---- Camera profiles ----

CAMERA_PROFILES = {
    # max_exposure 3600s is our own cap on bulb (star engine, gphoto2 --bulb);
    # the daytime engine is limited to the 30s discrete ladder.
    # min/max_iso: standard range; extended (50, 51200+) requires camera menu
    #
    # min_exposure is NOT what the camera advertises. Verified on hardware
    # 2026-08-20: the a6400 lists shutter choices down to 1/32000 over PTP but
    # silently clamps to 1/4000 when you set one - setting 1/32000 reads back as
    # 1/4000. Trusting the advertised list would let a request for 1/8000 pass
    # our range check and then be shot at 1/4000 without anyone being told.
    'a6400': {'max_x': 6000, 'max_y': 4000, 'pixel_um': 3.91, 'bits': 14,
              'min_exposure': 1/4000, 'max_exposure': 3600,
              'min_iso': 100, 'max_iso': 32000},
    # a6700 limits are from the spec sheet, NOT verified against hardware -
    # check the clamp behaviour above before trusting min_exposure here.
    'a6700': {'max_x': 6192, 'max_y': 4128, 'pixel_um': 3.76, 'bits': 14,
              'min_exposure': 1/32000, 'max_exposure': 3600,
              'min_iso': 100, 'max_iso': 32000},
}

_PROFILE_DEFAULTS = {
    'camera': 'a6400',
    'camera_defaults': {
        'a6400': {'frames': 1, 'exposure': 0.004, 'iso': 200},  # daytime single shot
    },
}

_profile = {}
_current_profile = {'frames': 1, 'exposure': 0.004, 'iso': 200}  # in-memory, not persisted


def load_profile():
    global _profile, _current_profile
    try:
        with open(PROFILE_FILE) as f:
            data = json.load(f)
        # Migrate old 'defaults' key to 'camera_defaults' structure
        if 'defaults' in data and 'camera_defaults' not in data:
            camera = data.get('camera', _PROFILE_DEFAULTS['camera'])
            data['camera_defaults'] = {camera: data.pop('defaults')}
            log.info('Migrated profile: defaults -> camera_defaults')
        _profile = data
        log.info(f'Profile loaded: camera={_profile.get("camera")}')
    except FileNotFoundError:
        _profile = {
            'camera': _PROFILE_DEFAULTS['camera'],
            'camera_defaults': dict(_PROFILE_DEFAULTS['camera_defaults']),
        }
        log.info('No profile file found, using defaults')
    except Exception as e:
        log.error(f'Profile load error: {e}, using defaults')
        _profile = {
            'camera': _PROFILE_DEFAULTS['camera'],
            'camera_defaults': dict(_PROFILE_DEFAULTS['camera_defaults']),
        }
    # Initialise current profile from camera defaults
    _current_profile.clear()
    _current_profile.update(current_camera_defaults())
    log.info(f'Active profile: {_current_profile}')


def save_profile():
    try:
        write_json(PROFILE_FILE, _profile)
    except Exception as e:
        log.error(f'Profile save error: {e}')


def current_camera_cfg():
    return CAMERA_PROFILES.get(_profile.get('camera', 'a6400'), CAMERA_PROFILES['a6400'])


def current_camera_defaults():
    camera = _profile.get('camera', _PROFILE_DEFAULTS['camera'])
    fallback = _PROFILE_DEFAULTS['camera_defaults'].get(camera, {'frames': 1, 'exposure': 0.01, 'iso': 400})
    return dict(_profile.get('camera_defaults', {}).get(camera, fallback))


def current_defaults():
    return dict(_current_profile)


# ---- Mode helpers ----

def normalise_mode(mode):
    """Return a short display label for the camera exposure program."""
    m = (mode or '').lower().strip()
    if 'manual' in m or m == 'm':    return 'Manual'
    if 'aperture' in m or m == 'a':  return 'Aperture'
    if 'shutter' in m or m == 's':   return 'Shutter'
    if 'program' in m or m == 'p':   return 'Program'
    if 'auto' in m:                  return 'Auto'
    if 'intelligent' in m:           return 'Auto'
    return mode.strip() if mode else 'Unknown'


def is_manual(mode):
    m = (mode or '').lower().strip()
    return 'manual' in m or m == 'm'


def resolve_capture_params(params, mode):
    """
    Apply mode-aware param filtering.
    Returns (frames, exposure, iso, ignored_keys).
    iso=None means skip ISO setting (Auto ISO mode).
    """
    # The active settings, over the camera's baseline: a loaded timelapse
    # profile has no 'frames' or 'exposure' of its own (it has a duration and
    # a ramp), and used to raise KeyError here.
    defaults = {**current_camera_defaults(), **current_defaults()}
    frames = int(params.get('frames', defaults['frames']))
    ignored = []

    cfg = current_camera_cfg()
    norm = normalise_mode(mode)
    if is_manual(mode) or norm == 'Unknown':
        # Manual mode, OR probe failed — honour all requested params either way
        # Out of range is an error, not a clamp. Silently shooting something
        # other than what was asked for is how you find out the next morning
        # that a whole night was taken at the wrong exposure. ISO was worse
        # still - it clamped with no note at all.
        exposure = float(params.get('exposure', defaults['exposure']))
        min_exp, max_exp = cfg['min_exposure'], cfg['max_exposure']
        if exposure < min_exp or exposure > max_exp:
            raise ValueError(
                'Exposure %s s is outside the %s range (%s to %s s). '
                'See /astro limits.' % (_fmt_exposure(exposure), _profile.get('camera', 'camera'),
                                        _fmt_exposure(min_exp), _fmt_exposure(max_exp)))
        iso = int(params.get('iso', defaults['iso']))
        if iso < cfg['min_iso'] or iso > cfg['max_iso']:
            raise ValueError(
                'ISO %d is outside the %s range (%d to %d). See /astro isos.'
                % (iso, _profile.get('camera', 'camera'), cfg['min_iso'], cfg['max_iso']))
    elif normalise_mode(mode) in ('Aperture', 'Shutter', 'Program'):
        # Camera controls shutter or both; just trigger with minimum value
        exposure = 0.001
        iso = int(params.get('iso', defaults['iso']))
        if iso < cfg['min_iso'] or iso > cfg['max_iso']:
            raise ValueError(
                'ISO %d is outside the %s range (%d to %d). See /astro isos.'
                % (iso, _profile.get('camera', 'camera'), cfg['min_iso'], cfg['max_iso']))
        if 'exposure' in params:
            ignored.append('exposure')
    else:
        # True Auto mode — camera controls everything, don't override ISO either
        exposure = 0.001
        iso = None
        if 'exposure' in params:
            ignored.append('exposure')
        if 'iso' in params:
            ignored.append('iso')

    return frames, exposure, iso, ignored


# ---- File discovery ----

def find_latest_frame(output_dir, after_time):
    """Find the most recently modified FITS/JPG file created after after_time."""
    import glob as _glob
    candidates = []
    for pattern in ('*.fits', '*.fit', '*.jpg', '*.jpeg'):
        candidates.extend(_glob.glob(os.path.join(output_dir, pattern)))
    recent = [f for f in candidates if os.path.getmtime(f) >= after_time]
    if not recent:
        return None
    return max(recent, key=os.path.getmtime)


# ---- JPEG preview extraction ----

def _parse_fits_header(data):
    """Return (header_bytes, {keyword: value}) from raw FITS bytes."""
    kv = {}
    block_num = 0
    while True:
        block = data[block_num * 2880:(block_num + 1) * 2880]
        if not block:
            break
        found_end = False
        for i in range(0, 2880, 80):
            rec = block[i:i + 80].decode('ascii', errors='replace')
            key = rec[:8].strip()
            if key == 'END':
                found_end = True
                break
            if '=' in rec[:30]:
                k = rec[:8].strip()
                val_str = rec[10:].split('/')[0].strip().strip("'").strip()
                try:
                    kv[k] = int(val_str)
                except ValueError:
                    try:
                        kv[k] = float(val_str)
                    except ValueError:
                        kv[k] = val_str
        block_num += 1
        if found_end:
            break
    return block_num * 2880, kv


def extract_jpeg_previews(fits_path, preview_max_dim=1920):
    """
    Convert a FITS file into two JPEGs in one pass:
      - _preview.jpg : downscaled (≤1920px), quality 85  — for Telegram
      - _hq.jpg      : full resolution,      quality 92  — for archive
    Returns (preview_path, hq_path); either may be None on failure.
    """
    try:
        from PIL import Image
    except ImportError:
        log.warning('Pillow not available — cannot generate preview')
        return None, None
    try:
        with open(fits_path, 'rb') as f:
            raw = f.read()

        header_bytes, hdr = _parse_fits_header(raw)
        bitpix = hdr.get('BITPIX', 8)
        naxis1 = hdr.get('NAXIS1', 0)
        naxis2 = hdr.get('NAXIS2', 0)
        naxis3 = hdr.get('NAXIS3', 1)

        if naxis1 <= 0 or naxis2 <= 0:
            log.warning(f'FITS header parse failed: {hdr}')
            return None, None

        pixel_data = raw[header_bytes:]
        bytes_per_pixel = abs(bitpix) // 8
        plane_size = naxis1 * naxis2 * bytes_per_pixel
        w, h = naxis1, naxis2

        if naxis3 == 3 and len(pixel_data) >= 3 * plane_size:
            if bitpix == 8:
                r = Image.frombytes('L', (w, h), pixel_data[:plane_size])
                g = Image.frombytes('L', (w, h), pixel_data[plane_size:2 * plane_size])
                b = Image.frombytes('L', (w, h), pixel_data[2 * plane_size:3 * plane_size])
                img = Image.merge('RGB', (r, g, b))
            elif bitpix == 16:
                import struct as _struct
                arr = _struct.unpack(f'>{naxis1 * naxis2 * 3}H', pixel_data[:3 * plane_size])
                scale = 255.0 / 65535.0
                pixels_8 = bytes(int(v * scale) for v in arr)
                r = Image.frombytes('L', (w, h), pixels_8[:naxis1 * naxis2])
                g = Image.frombytes('L', (w, h), pixels_8[naxis1 * naxis2:2 * naxis1 * naxis2])
                b = Image.frombytes('L', (w, h), pixels_8[2 * naxis1 * naxis2:])
                img = Image.merge('RGB', (r, g, b))
            else:
                log.warning(f'Unsupported BITPIX={bitpix}')
                return None, None
        elif naxis3 == 1 or naxis3 == 0:
            if bitpix == 8:
                img = Image.frombytes('L', (w, h), pixel_data[:plane_size])
            else:
                log.warning(f'Unsupported grayscale BITPIX={bitpix}')
                return None, None
        else:
            log.warning(f'Unexpected NAXIS3={naxis3}')
            return None, None

        base = os.path.splitext(fits_path)[0]

        # HQ JPEG — full resolution for archive
        hq_path = base + '_hq.jpg'
        img.save(hq_path, 'JPEG', quality=92)
        log.info(f'HQ JPEG: {hq_path} ({w}×{h})')

        # Preview JPEG — downscaled for Telegram
        if max(w, h) > preview_max_dim:
            scale = preview_max_dim / max(w, h)
            img = img.resize((int(w * scale), int(h * scale)), Image.LANCZOS)
        preview_path = base + '_preview.jpg'
        img.save(preview_path, 'JPEG', quality=85)
        log.info(f'Preview JPEG: {preview_path} ({img.size[0]}×{img.size[1]})')

        return preview_path, hq_path
    except Exception as e:
        log.warning(f'JPEG generation from {fits_path}: {e}')
        return None, None


# Keep old name as alias for non-FITS callers
def extract_jpeg_preview(fits_path):
    preview, _ = extract_jpeg_previews(fits_path)
    return preview


# ---- INDI client ----

class INDIClient:
    """Lightweight INDI protocol client over TCP."""

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self._sock = None
        self._buf = ''
        self._events = queue.Queue()
        self._running = False
        self._iso_map = {}       # label (e.g. "800") -> switch name (e.g. "ISO14")
        self._expprogram = None  # current exposure program label
        self._battery = None     # battery level string (e.g. "68%")
        self._upload_dir = '/shots'

    def connect(self, timeout=30):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                self._sock = socket.create_connection((self.host, self.port), timeout=5)
                self._sock.settimeout(120)
                self._running = True
                threading.Thread(target=self._reader, daemon=True).start()
                self._send('<getProperties version="1.7"/>')
                log.info(f'INDI connected at {self.host}:{self.port}')
                return
            except OSError as e:
                log.warning(f'INDI connect failed ({e}), retrying...')
                time.sleep(2)
        raise ConnectionError(f'Could not connect to INDI at {self.host}:{self.port}')

    def close(self):
        self._running = False
        if self._sock:
            try:
                self._sock.close()
            except Exception:
                pass

    def _send(self, xml: str):
        self._sock.sendall(xml.encode())

    def _reader(self):
        while self._running:
            try:
                data = self._sock.recv(65536)
                if not data:
                    break
                self._buf += data.decode('utf-8', errors='replace')
                self._parse()
            except Exception as e:
                if self._running:
                    log.error(f'INDI reader: {e}')
                break

    def _parse(self):
        """Extract complete XML elements from the buffer."""
        while True:
            self._buf = self._buf.lstrip()
            if not self._buf:
                return
            if not self._buf.startswith('<'):
                idx = self._buf.find('<')
                if idx < 0:
                    self._buf = ''
                    return
                self._buf = self._buf[idx:]

            m = re.match(r'<([A-Za-z]\w*)', self._buf)
            if not m:
                self._buf = self._buf[1:]
                continue

            tag = m.group(1)
            gt = self._buf.find('>')
            if gt < 0:
                return

            if self._buf[gt - 1] == '/':
                frag = self._buf[:gt + 1]
                self._buf = self._buf[gt + 1:]
                self._dispatch(tag, frag)
                continue

            close = f'</{tag}>'
            end = self._buf.find(close)
            if end < 0:
                return

            frag = self._buf[:end + len(close)]
            self._buf = self._buf[end + len(close):]

            if tag == 'setBLOBVector':
                self._events.put({'tag': 'blob'})
            else:
                self._dispatch(tag, frag)

    def _dispatch(self, tag, xml_str):
        try:
            elem = ET.fromstring(xml_str)
            self._events.put({'tag': tag, 'elem': elem})
        except ET.ParseError:
            pass

    def wait_for(self, predicate, timeout=300, abort_check=None):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if abort_check and abort_check():
                log.info('wait_for: abort signalled')
                return None
            try:
                event = self._events.get(timeout=1)
                if predicate(event):
                    return event
            except queue.Empty:
                pass
        return None

    def connect_device(self):
        self._send(
            f'<newSwitchVector device="{CAMERA_DEV}" name="CONNECTION">'
            f'<oneSwitch name="CONNECT">On</oneSwitch>'
            f'<oneSwitch name="DISCONNECT">Off</oneSwitch>'
            f'</newSwitchVector>'
        )

    def wait_ready(self, timeout=60):
        """Connect the driver, build ISO map, capture expprogram, wait for CCD_EXPOSURE."""
        time.sleep(1)
        self.connect_device()

        deadline = time.time() + timeout
        found_exposure = False
        drain_until = None

        while True:
            now = time.time()
            if drain_until:
                if now > drain_until:
                    break
            elif now > deadline:
                break

            try:
                ev = self._events.get(timeout=1)
                e = ev.get('elem')
                if e is None or e.get('device') != CAMERA_DEV:
                    continue
                tag, name = ev['tag'], e.get('name', '')

                if tag == 'defSwitchVector' and name == 'CCD_ISO':
                    for child in e:
                        label = child.get('label', '').strip()
                        sname = child.get('name', '')
                        if label and sname:
                            self._iso_map[label] = sname
                    log.info(f'ISO map: {len(self._iso_map)} values')

                elif tag == 'defSwitchVector' and name == 'expprogram':
                    # Find the currently selected mode (On switch)
                    for child in e:
                        if child.text and child.text.strip() == 'On':
                            self._expprogram = child.get('label') or child.get('name', '')
                            break
                    log.info(f'Exposure program: {self._expprogram}')

                elif tag in ('defTextVector', 'setTextVector') and name == 'expprogram':
                    for child in e:
                        if child.text:
                            self._expprogram = child.text.strip()
                    log.info(f'Exposure program: {self._expprogram}')

                elif 'battery' in name.lower():
                    for child in e:
                        if child.text and child.text.strip():
                            self._battery = child.text.strip()
                            break
                    if self._battery:
                        log.info(f'Battery: {self._battery}')

                elif tag in ('defNumberVector', 'setNumberVector') and name == 'CCD_EXPOSURE':
                    if not found_exposure:
                        found_exposure = True
                        drain_until = time.time() + 3

            except queue.Empty:
                if drain_until:
                    break

        return found_exposure

    def get_expprogram(self):
        return self._expprogram

    def get_battery(self):
        return self._battery

    # ---- INDI commands ----

    def set_ccd_info(self):
        """Send sensor dimensions from the active camera profile."""
        cfg = current_camera_cfg()
        self._send(
            f'<newNumberVector device="{CAMERA_DEV}" name="CCD_INFO">'
            f'<oneNumber name="CCD_MAX_X">{cfg["max_x"]}</oneNumber>'
            f'<oneNumber name="CCD_MAX_Y">{cfg["max_y"]}</oneNumber>'
            f'<oneNumber name="CCD_PIXEL_SIZE">{cfg["pixel_um"]}</oneNumber>'
            f'<oneNumber name="CCD_PIXEL_SIZE_X">{cfg["pixel_um"]}</oneNumber>'
            f'<oneNumber name="CCD_PIXEL_SIZE_Y">{cfg["pixel_um"]}</oneNumber>'
            f'<oneNumber name="CCD_BITSPERPIXEL">{cfg["bits"]}</oneNumber>'
            f'</newNumberVector>'
        )

    def set_capture_target_ram(self):
        self._send(
            f'<newSwitchVector device="{CAMERA_DEV}" name="CCD_CAPTURE_TARGET">'
            f'<oneSwitch name="RAM">On</oneSwitch>'
            f'<oneSwitch name="SD Card">Off</oneSwitch>'
            f'</newSwitchVector>'
        )

    def disconnect_device(self):
        try:
            self._send(
                f'<newSwitchVector device="{CAMERA_DEV}" name="CONNECTION">'
                f'<oneSwitch name="CONNECT">Off</oneSwitch>'
                f'<oneSwitch name="DISCONNECT">On</oneSwitch>'
                f'</newSwitchVector>'
            )
            time.sleep(1)
        except Exception:
            pass

    def set_upload_local(self, directory):
        self._upload_dir = directory
        self._send(
            f'<newSwitchVector device="{CAMERA_DEV}" name="UPLOAD_MODE">'
            f'<oneSwitch name="UPLOAD_LOCAL">On</oneSwitch>'
            f'<oneSwitch name="UPLOAD_CLIENT">Off</oneSwitch>'
            f'<oneSwitch name="UPLOAD_BOTH">Off</oneSwitch>'
            f'</newSwitchVector>'
        )
        self._send(
            f'<newTextVector device="{CAMERA_DEV}" name="UPLOAD_SETTINGS">'
            f'<oneText name="UPLOAD_DIR">{directory}</oneText>'
            f'<oneText name="UPLOAD_PREFIX">frame_</oneText>'
            f'</newTextVector>'
        )

    def set_upload_prefix(self, prefix):
        self._send(
            f'<newTextVector device="{CAMERA_DEV}" name="UPLOAD_SETTINGS">'
            f'<oneText name="UPLOAD_DIR">{self._upload_dir}</oneText>'
            f'<oneText name="UPLOAD_PREFIX">{prefix}</oneText>'
            f'</newTextVector>'
        )

    def set_iso(self, iso):
        switch = self._iso_map.get(str(iso))
        if not switch:
            log.warning(f'ISO {iso} not in map, skipping. Available: {list(self._iso_map.keys())}')
            return
        log.info(f'Setting ISO {iso} -> {switch}')
        self._send(
            f'<newSwitchVector device="{CAMERA_DEV}" name="CCD_ISO">'
            f'<oneSwitch name="{switch}">On</oneSwitch>'
            f'</newSwitchVector>'
        )

    def expose(self, seconds, abort_check=None):
        self._send(
            f'<newNumberVector device="{CAMERA_DEV}" name="CCD_EXPOSURE">'
            f'<oneNumber name="CCD_EXPOSURE_VALUE">{seconds}</oneNumber>'
            f'</newNumberVector>'
        )

        seen = [False]
        alerted = [False]

        def exposure_done(ev):
            e = ev.get('elem')
            if e is None or ev['tag'] != 'setNumberVector':
                return False
            if e.get('device') != CAMERA_DEV or e.get('name') != 'CCD_EXPOSURE':
                return False
            state = e.get('state', '')
            if state == 'Busy':
                seen[0] = True
                return False
            if state == 'Alert':
                alerted[0] = True
                return True   # stop waiting immediately on error
            return seen[0] and state == 'Ok'

        ev = self.wait_for(exposure_done, timeout=seconds + 120, abort_check=abort_check)
        if alerted[0]:
            log.warning('CCD_EXPOSURE returned Alert — invalid exposure value or camera error')
            return False
        return ev is not None


# ---- Capture logic ----

# Preview is "show me what the camera sees right now" - it uses the daylight
# profile rather than its own hardcoded numbers, so there is a single place
# that defines a sensible ordinary frame. Override per-command as usual.
PREVIEW_PROFILE = os.environ.get('PREVIEW_PROFILE', 'daylight')

# The ISO values the camera accepts (1/3 stops) - the same ladder the capture
# service offers on /isos.
_ISO_STOPS = [100, 125, 160, 200, 250, 320, 400, 500, 640, 800, 1000, 1250,
              1600, 2000, 2500, 3200, 4000, 5000, 6400, 8000, 10000, 12800,
              16000, 20000, 25600, 32000]


def _snap_iso(value):
    """Nearest real ISO stop to a ramp's computed value, inside the camera's range.

    An ISO ramp interpolates on a log curve, so most frames land between stops
    (ISO 141, 283...). The nearest stop is chosen on the same log scale.

    The ramp called this from the day it was written (b1659d7) but the function
    was never added, so every ISO ramp - the sunset, sunrise and blue-hour
    profiles - died with a NameError before its first frame, without a word to
    Telegram. Found 2026-11-29 by running run_capture with the camera stubbed.
    """
    import math as _math
    cfg = current_camera_cfg()
    stops = [s for s in _ISO_STOPS if cfg['min_iso'] <= s <= cfg['max_iso']] or _ISO_STOPS
    target = _math.log(max(float(value), 1.0))
    return min(stops, key=lambda s: abs(_math.log(s) - target))

_capturing = False
_capture_lock = threading.Lock()
_mqtt_client = None
_last_preview_path = None
_last_fits_path = None
_last_raw_path = None     # ARW or other non-FITS raw formats
_last_hq_jpeg_path = None
_last_known_mode = None


# Automatic deletion of old nights. 0 (the default) means never: frames leave
# the Pi only when they are archived or deleted by command. Anything still on
# the Pi has by definition not been archived, so a count that deletes "old"
# nights deletes work that exists nowhere else - 200 was less than one sunset
# run. A positive number restores the old rule for a rig that wants it.
SHOTS_KEEP = int(os.environ.get('SHOTS_KEEP', '0') or 0)


def _session_date_of(filename):
    """Return session date string (YYYYMMDD) for a filename.
    Sessions run noon-to-noon: captures at/after 12:00 belong to the next calendar day.
    e.g. 11pm on Mar 23 and 1am on Mar 24 both belong to session '20260324'.
    """
    import re as _re
    from datetime import datetime as _dt, timedelta as _td
    m = _re.search(r'_(\d{4})(\d{2})(\d{2})_(\d{6})_', filename)
    if not m:
        return None
    yyyy, mm, dd, hhmmss = m.group(1), m.group(2), m.group(3), m.group(4)
    d = _dt(int(yyyy), int(mm), int(dd))
    if hhmmss >= '120000':
        d += _td(days=1)
    return d.strftime('%Y%m%d')


def _prune_shots(shots_dir=SHOTS_DIR, keep_session=None):
    """Delete whole old nights once there are more than SHOTS_KEEP raw frames.

    Never the most recent night, never the night `keep_session` (the run that
    just finished), and never a file whose name carries no date: such a file
    used to be filed under 'unknown', which sorts after every date, so it was
    taken for the most recent night and tonight's frames were deleted in its
    place. Whatever is deleted is announced, not just logged.
    """
    import glob as _glob
    from collections import defaultdict
    if SHOTS_KEEP <= 0:
        return
    raws = []
    for pat in ('*.ARW', '*.arw', '*.fits', '*.fit', '*.FITS'):
        raws.extend(_glob.glob(os.path.join(shots_dir, pat)))
    raws = [f for f in raws if '_preview' not in os.path.basename(f)]
    sessions = defaultdict(list)
    for f in raws:
        s = _session_date_of(os.path.basename(f))
        if s:
            sessions[s].append(f)
    remaining = sum(len(v) for v in sessions.values())
    if remaining <= SHOTS_KEEP:
        return
    sorted_sessions = sorted(sessions.keys())
    protected = {sorted_sessions[-1]}
    if keep_session:
        protected.add(keep_session)
    deleted = 0
    pruned = []
    for session in sorted_sessions:
        if remaining <= SHOTS_KEEP:
            break
        if session in protected:
            continue
        for raw in sessions[session]:
            base = os.path.splitext(raw)[0]
            for path in [raw] + _glob.glob(base + '_*.jpg') + _glob.glob(base + '_*.jpeg') + _glob.glob(base + '.json'):
                try:
                    os.remove(path)
                    deleted += 1
                except Exception as e:
                    log.warning(f'Prune: could not delete {path}: {e}')
            remaining -= 1
        pruned.append(f'{session} ({len(sessions[session])} frames)')
        log.info(f'Pruned session {session} ({len(sessions[session])} raws)')
    if pruned:
        log.info(f'Prune complete: {deleted} files removed, {remaining} raws remaining')
        pub('event/info', {'message': (
            f'\U0001f5d1 More than {SHOTS_KEEP} frames on the Pi: deleted the night'
            f'{"s" if len(pruned) > 1 else ""} {", ".join(pruned)}. {remaining} frames remain.')})


PROGRESS_EVERY_S = float(os.environ.get('PROGRESS_EVERY_S', '900'))


def _fmt_span(seconds):
    m = int(round(seconds / 60))
    if m < 1:
        return 'under a minute'
    return f'about {m} min' if m < 90 else f'about {m // 60} h {m % 60:02d} min'


def _service(path, payload=None, timeout=10):
    """One call to the capture service. Returns its reply, or an error dict."""
    import urllib.request as _urllib
    url = f'http://{INDI_HOST}:{CAPTURE_SERVICE_PORT}{path}'
    try:
        data = None if payload is None else json.dumps(payload).encode()
        req = _urllib.Request(url, data=data, headers={'Content-Type': 'application/json'})
        with _urllib.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except Exception as e:
        return {'ok': False, 'error': f'The capture service did not answer ({e}).'}


def free_gb(path=SHOTS_DIR):
    import shutil as _shutil
    try:
        return _shutil.disk_usage(path).free / 1e9
    except OSError:
        return None


FRAME_GB = float(os.environ.get('FRAME_MB', '26')) / 1000    # an a6400 raw + preview
MIN_FREE_GB = float(os.environ.get('MIN_FREE_GB', '1'))      # stop a run below this


def find_frame_by_id(frame_id, shots_dir=SHOTS_DIR):
    """Find a frame file by ID (HHMMSS_N) — scans shots dir for matching filename.
    Frame number in filenames is zero-padded to 4 digits; the ID uses unpadded N.
    """
    import glob as _glob
    parts = frame_id.split('_')
    if len(parts) == 2:
        time_part, frame_num = parts
        search = f'{time_part}_{frame_num.zfill(4)}'
    else:
        search = frame_id
    candidates = sorted(
        f for f in _glob.glob(os.path.join(shots_dir, f'*{search}*'))
        if not f.endswith('_preview.jpg')
    )
    # The frame is its raw file. The JSON sidecar matches the same pattern and
    # used to be returned about half the time, so "archive" moved the sidecar
    # and left the raw behind.
    for kinds in (('.fits', '.fit'), ('.arw',), ('.jpg', '.jpeg')):
        hits = [f for f in candidates if f.lower().endswith(kinds)]
        if hits:
            return hits[0]
    return None


def abortable_sleep(seconds):
    """Sleep for seconds, checking abort flag every second. Returns True if completed, False if aborted."""
    # monotonic: the Pi has no clock of its own, and the first time sync after
    # a hotspot appears can move the wall clock by months in either direction.
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        with _capture_lock:
            if not _capturing:
                return False
        time.sleep(max(0.0, min(1.0, deadline - time.monotonic())))
    return True


_last_status = {'state': 'idle'}     # what a status query answers during a run
_run_thread = None                   # the one run; a new one waits for it to exit


def run_alive():
    return _run_thread is not None and _run_thread.is_alive()


def pub(subtopic, payload):
    global _last_status
    if subtopic == 'status':
        _last_status = dict(payload)
    if _mqtt_client:
        _mqtt_client.publish(f'{MQTT_PREFIX}/{subtopic}', json.dumps(payload))


def start_run(params):
    """Start a run unless one is still going. Says why if it cannot.

    'Busy' is the run's thread being alive, not a flag: abort clears the flag
    at once, but the run only notices after its current frame, and a second
    run started in that gap used to share the camera with the first.
    """
    global _capturing, _run_thread
    with _capture_lock:
        if run_alive():
            pub('event/error', {'message': 'Already capturing' if _capturing else
                                'The last run is still finishing its frame. Try again in a few seconds.'})
            return False
        _capturing = True
        _run_thread = threading.Thread(target=run_capture, args=(params,), daemon=True)
        _run_thread.start()
    return True


def capture_one_frame(output, prefix, iso, exposure, snap=False, quality=None):
    """Ask the capture service for one frame.

    Returns its reply: {'ok', 'file', 'preview', 'exposure', 'iso', 'battery'}
    or {'ok': False, 'error': <why, in words>, 'fatal': <bool>}. 'fatal' means
    the request itself was wrong and asking again cannot help.
    """
    import urllib.request as _urllib
    payload = json.dumps({
        'exposure': exposure,
        'iso': iso,
        'prefix': prefix,
        'output': output,
        'snap': snap,
        'quality': quality,
    }).encode()
    url = f'http://{INDI_HOST}:{CAPTURE_SERVICE_PORT}/capture'
    req = _urllib.Request(url, data=payload, headers={'Content-Type': 'application/json'})
    try:
        # Twice the exposure covers a camera running its own dark frame; the
        # rest covers a session open, a wait for a restarting camera, a USB power cycle and
        # the download.
        with _urllib.urlopen(req, timeout=exposure * 2 + 180) as resp:
            return json.loads(resp.read())
    except Exception as e:
        log.error(f'Capture service error: {e}')
        return {'ok': False, 'error': f'The capture service did not answer ({e}).'}


FOCUS_QUALITY = os.environ.get('FOCUS_QUALITY', 'RAW+JPEG (Fine)')
FOCUS_CROP = (1280, 960)


def focus_crop(jpeg_path):
    """A 100% crop around the brightest point of a full-size JPEG, and a number
    for how sharp it is.

    The preview that comes with every raw frame is 1616 pixels wide, a quarter
    of the sensor: a star that is out of focus looks the same in it as one that
    is not. The crop is at full size, taken where the brightest thing is (a
    star, the moon, a distant light), so focus can be judged on a phone.

    The number is the spread of edge strength in the crop. It only means
    something compared with another frame of the same scene: turn the focus
    ring, shoot again, keep going while it rises.
    """
    from PIL import Image, ImageFilter, ImageStat
    im = Image.open(jpeg_path)
    w, h = im.size
    cw, ch = min(FOCUS_CROP[0], w), min(FOCUS_CROP[1], h)
    # Find the brightest area on a small blurred copy, so one hot pixel or a
    # speck of noise does not decide where to look.
    small = im.convert('L')
    small.thumbnail((400, 400))
    small = small.filter(ImageFilter.GaussianBlur(2))
    sw, sh = small.size
    data = small.tobytes()
    idx = max(range(len(data)), key=data.__getitem__)
    cx, cy = (idx % sw + 0.5) * w / sw, (idx // sw + 0.5) * h / sh
    left = int(min(max(cx - cw / 2, 0), w - cw))
    top = int(min(max(cy - ch / 2, 0), h - ch))
    crop = im.crop((left, top, left + cw, top + ch))
    out = os.path.splitext(jpeg_path)[0] + '_focus.jpg'
    crop.save(out, quality=92)
    edges = crop.convert('L').filter(ImageFilter.FIND_EDGES)
    # the filter leaves a bright one-pixel frame at the border; leave it out
    edges = edges.crop((2, 2, cw - 2, ch - 2))
    sharpness = round(ImageStat.Stat(edges).stddev[0], 1)
    where = f'{100 * cx / w:.0f}% across, {100 * cy / h:.0f}% down'
    return out, sharpness, where


def _abort_exposure():
    """Tell the capture service to close the shutter of a bulb exposure."""
    import urllib.request as _urllib
    try:
        req = _urllib.Request(f'http://{INDI_HOST}:{CAPTURE_SERVICE_PORT}/abort',
                              data=b'{}', headers={'Content-Type': 'application/json'})
        _urllib.urlopen(req, timeout=5).read()
    except Exception as e:
        log.warning(f'Could not signal abort to the capture service: {e}')


# A run of more than one frame carries on past a frame that fails, and stops
# only after this many in a row. One bad frame must not end a three-hour
# timelapse; a camera that has gone for good must not be asked forever.
MAX_FAILED_FRAMES_IN_A_ROW = int(os.environ.get('MAX_FAILED_FRAMES', '3'))
LOW_BATTERY_PERCENT = int(os.environ.get('LOW_BATTERY_PERCENT', '20'))


def _battery_percent(level):
    try:
        return int(str(level).strip().rstrip('%'))
    except (TypeError, ValueError):
        return None


def run_capture(params):
    """Run one capture request. Whatever happens inside, the rig ends up idle
    and able to take the next command, and the reason is published."""
    global _capturing
    try:
        _run_capture(params)
    except Exception as e:
        log.exception('Capture run failed')
        pub('event/error', {'message': f'Capture stopped by an internal error: {type(e).__name__}: {e}'})
        pub('status', {'state': 'idle', 'camera': _profile.get('camera', 'unknown')})
    finally:
        with _capture_lock:
            _capturing = False


def _run_capture(params):
    global _capturing, _last_preview_path, _last_fits_path, _last_raw_path, _last_hq_jpeg_path, _last_known_mode

    # A named profile only supplies defaults; anything given explicitly wins.
    try:
        params = clean_numbers(apply_profile(params))
    except ValueError as e:
        log.warning(str(e))
        pub('event/error', {'message': str(e)})
        pub('status', {'state': 'idle'})
        return

    ok, err = check_timelapse_params(params)
    if not ok:
        log.warning(err)
        pub('event/error', {'message': err})
        with _capture_lock:
            _capturing = False
        pub('status', {'state': 'idle'})
        return

    # Always /shots: listing, pruning, deleting and archiving look nowhere
    # else, and the capture service writes as root wherever it is told.
    output = SHOTS_DIR
    delay_start = float(params.get('delay_start', 0))
    delay = float(params.get('delay', 0))
    interval = float(params.get('interval', 0))  # seconds between frame starts (timelapse)
    # gphoto2 handles the method automatically: discrete ≤ 30s, bulb > 30s.
    defaults = dict(_current_profile)  # active profile drives capture
    raw_mode = 'Manual'
    mode = 'Manual'

    # Timelapse: if duration given instead of frames, compute frame count
    if interval > 0 and 'duration' in params and 'frames' not in params:
        import math
        duration_s = float(params['duration'])
        params = dict(params)
        params['frames'] = math.ceil(duration_s / interval)
        log.info(f'Timelapse: duration={duration_s}s interval={interval}s -> {params["frames"]} frames')

    try:
        frames, exposure, iso, ignored = resolve_capture_params(params, raw_mode)
    except ValueError as e:
        log.warning(str(e))
        pub('event/error', {'message': str(e)})
        with _capture_lock:
            _capturing = False
        pub('status', {'state': 'idle'})
        return
    camera = _profile.get('camera', 'unknown')

    # --- Exposure ramp (timelapse only) ---
    iso_start    = float(params.get('iso_start', 0))
    iso_end      = float(params.get('iso_end', 0))
    exp_start    = float(params.get('exposure_start', 0))
    exp_end      = float(params.get('exposure_end', 0))
    ramp_duration = float(params.get('ramp_duration', 0))  # seconds; 0 = ramp full duration
    # A focus check: one frame with a full-size JPEG beside the raw, answered
    # with a 100% crop and a sharpness number instead of the small preview.
    focus = bool(params.get('focus'))
    doing_iso_ramp = interval > 0 and iso_start > 0 and iso_end > 0
    doing_exp_ramp = interval > 0 and exp_start > 0 and exp_end > 0

    if frames <= 0:
        pub('event/error', {'message': f'frames must be > 0 (got {frames})'})
        with _capture_lock:
            _capturing = False
        return

    log.info(f'Capture: {frames}x exp={exposure}s iso={iso} ignored={ignored} -> {output}')

    pub('status', {
        'state': 'capturing', 'frame': 0, 'total': frames,
        'camera': camera, 'mode': mode,
        'exposure': exposure, 'iso': iso,
    })

    if ignored:
        mode_msg = f'{mode} mode \u2014 {", ".join(ignored)} ignored (camera controls these)'
        pub('event/info', {'message': mode_msg})
        log.info(mode_msg)

    os.makedirs(output, exist_ok=True)
    session_ts = time.strftime('%Y%m%d_%H%M%S')

    free = free_gb(output)
    if free is not None:
        need = frames * FRAME_GB
        if free < MIN_FREE_GB:
            pub('event/error', {'message': f"The Pi's card has {free:.1f} GB free. Archive or delete frames first."})
            pub('status', {'state': 'idle', 'camera': camera})
            return
        if need > free - MIN_FREE_GB:
            fit = int(max(0, free - MIN_FREE_GB) / FRAME_GB)
            pub('event/info', {'message': (
                f"\u26a0\ufe0f {frames} frames need about {need:.0f} GB and the Pi's card has "
                f'{free:.0f} GB free: room for about {fit}. The run will stop when the card is full.')})

    # Publish run ID for timelapse so user can reference it for rendering
    if interval > 0:
        ramp_info = ''
        if doing_iso_ramp:
            ramp_info += f' · ISO {int(iso_start)}→{int(iso_end)}'
        if doing_exp_ramp:
            ramp_info += f' · exp {exp_start}s→{exp_end}s'
        if ramp_duration > 0 and (doing_iso_ramp or doing_exp_ramp):
            ramp_info += f' (ramp {int(ramp_duration//60)}m then hold)'
        pub('event/info', {'message': f'Timelapse run ID: {session_ts} · {frames} frames · {interval:.0f}s interval{ramp_info}'})
        longest = max(exp_start, exp_end) if doing_exp_ramp else exposure
        if longest + FRAME_OVERHEAD_S > interval:
            actual = longest + FRAME_OVERHEAD_S
            msg = (f'\u26a0\ufe0f A {_fmt_exposure(longest)} s exposure takes about {actual:.0f} s a frame, '
                   f'longer than the {interval:.0f} s interval. Frames will be about {actual:.0f} s apart')
            if frames * (actual - interval) >= 60:
                msg += (f', and the run about {frames * actual / 60:.0f} min '
                        f'instead of {frames * interval / 60:.0f}')
            pub('event/info', {'message': msg + '.'})

    # --- Delayed start ---
    if delay_start > 0:
        pub('event/info', {'message': f'Starting in {delay_start:.0f}s\u2026'})
        pub('status', {'state': 'waiting', 'camera': camera, 'mode': mode,
                       'delay_remaining': delay_start, 'total': frames})
        if not abortable_sleep(delay_start):
            pub('event/aborted', {'frame': 0, 'total': frames})
            pub('status', {'state': 'idle', 'camera': camera})
            return

    failed_in_a_row = frames_failed = frames_ok = 0
    battery_warned = False
    last_progress = None     # monotonic time of the last progress line
    frame_id = None
    frame_exposure, frame_iso = exposure, iso
    try:
        for i in range(1, frames + 1):
            with _capture_lock:
                if not _capturing:
                    pub('event/aborted', {'frame': i - 1, 'total': frames})
                    pub('status', {'state': 'idle', 'camera': camera})
                    return

            # Per-frame ISO/exposure for ramp (logarithmic interpolation)
            # ramp_duration: clamp t at 1.0 once elapsed time exceeds ramp window
            if ramp_duration > 0 and interval > 0:
                import math as _math
                ramp_frames = _math.ceil(ramp_duration / interval)
                t = min(1.0, (i - 1) / max(min(ramp_frames, frames) - 1, 1))
            else:
                t = (i - 1) / max(frames - 1, 1)
            if doing_iso_ramp:
                frame_iso = _snap_iso(iso_start * (iso_end / iso_start) ** t)
            else:
                frame_iso = iso
            if doing_exp_ramp:
                _cfg = current_camera_cfg()
                _raw_exp = exp_start * (exp_end / exp_start) ** t
                frame_exposure = round(max(_cfg['min_exposure'], min(_cfg['max_exposure'], _raw_exp)), 4)
            else:
                frame_exposure = exposure

            log.info(f'Frame {i}/{frames} iso={frame_iso} exp={frame_exposure}s')
            pub('status', {'state': 'capturing', 'frame': i, 'total': frames,
                           'camera': camera, 'mode': mode,
                                       'exposure': frame_exposure, 'iso': frame_iso})

            free = free_gb(output)
            if free is not None and free < MIN_FREE_GB:
                msg = (f"Stopped at frame {i}/{frames}: the Pi's card is full "
                       f'({free:.1f} GB free). {frames_ok} frames were taken.')
                log.error(msg)
                pub('event/error', {'message': msg})
                pub('status', {'state': 'idle', 'camera': camera})
                return

            prefix = f'frame_{session_ts}_{i:04d}'
            frame_start = time.time()          # wall clock: compared with file times
            frame_t0 = time.monotonic()        # durations
            # Ramp values fall between the camera's shutter speeds; those are
            # snapped to the nearest one. A speed the user typed is not.
            result = capture_one_frame(output, prefix, frame_iso, frame_exposure,
                                       snap=doing_exp_ramp,
                                       quality=FOCUS_QUALITY if focus else None)
            if not result.get('ok') and not result.get('fatal'):
                with _capture_lock:
                    still_wanted = _capturing
                if still_wanted:
                    # One retry: the capture service opens a new session if
                    # the camera restarted or was switched off and on.
                    log.warning(f'Frame {i}: {result.get("error")} - retrying in 3s')
                    time.sleep(3)
                    result = capture_one_frame(output, prefix, frame_iso, frame_exposure,
                                               snap=doing_exp_ramp,
                                               quality=FOCUS_QUALITY if focus else None)

            with _capture_lock:
                aborted = not _capturing
            if aborted and not result.get('ok'):
                pub('event/aborted', {'frame': i - 1, 'total': frames})
                pub('status', {'state': 'idle', 'camera': camera})
                return
            # A frame that did come back is kept even if abort arrived during
            # it (a bulb exposure cut short); the next pass of the loop stops.

            if not result.get('ok'):
                why = result.get('error') or 'no reason given'
                failed_in_a_row += 1
                frames_failed += 1
                last_of_run = i == frames
                if (frames == 1 or result.get('fatal')
                        or failed_in_a_row >= MAX_FAILED_FRAMES_IN_A_ROW):
                    if frames == 1:
                        msg = f'No frame taken: {why}'
                    elif result.get('fatal'):
                        msg = f'Stopped at frame {i}/{frames}: {why}'
                    else:
                        msg = (f'Stopped at frame {i}/{frames} after {failed_in_a_row} '
                               f'failed frames in a row. Last reason: {why}')
                    log.error(msg)
                    pub('event/error', {'message': msg})
                    pub('status', {'state': 'idle', 'camera': camera})
                    return
                log.error(f'Frame {i}/{frames} failed: {why}')
                pub('event/info', {'message': f'\u26a0\ufe0f Frame {i}/{frames} failed, carrying on: {why}'})
                if not last_of_run and interval > 0:
                    gap = max(0.0, interval - (time.monotonic() - frame_t0))
                    if gap > 0 and not abortable_sleep(gap):
                        pub('event/aborted', {'frame': i - 1, 'total': frames})
                        pub('status', {'state': 'idle', 'camera': camera})
                        return
                continue

            failed_in_a_row = 0
            frames_ok += 1
            if result.get('note'):
                pub('event/info', {'message': f"\u26a0\ufe0f {result['note']}"})
            frame_path, preview_path = result.get('file'), result.get('preview')
            # What the camera was actually set to (a ramp value is snapped; an
            # aborted bulb exposure is shorter than asked).
            frame_exposure = round(float(result.get('exposure', frame_exposure)), 5)
            frame_iso = result.get('iso', frame_iso)
            pct = _battery_percent(result.get('battery'))
            if pct is not None and pct <= LOW_BATTERY_PERCENT and not battery_warned:
                battery_warned = True
                pub('event/info', {'message': f'\U0001faab Camera battery is at {pct}%.'})

            # Use path returned by capture service; fall back to disk scan if missing.
            frame_file = frame_path or find_latest_frame(output, frame_start)
            log.info(f'Frame {i} saved as: {frame_file}')
            # ID derived from filename: HHMMSS_N — persistent, no registry needed
            time_part = session_ts.split('_')[1]   # HHMMSS from YYYYMMDD_HHMMSS
            frame_id = f'{time_part}_{i}'
            jpeg_path = None
            hq_path = None
            if frame_file:
                if frame_file.lower().endswith(('.fits', '.fit')):
                    _last_fits_path = frame_file
                    jpeg_path, hq_path = extract_jpeg_previews(frame_file)
                    _last_hq_jpeg_path = hq_path
                elif preview_path and os.path.exists(preview_path):
                    # RAW file (ARW etc.) — track raw for archive, use preview for Telegram
                    _last_raw_path = frame_file
                    jpeg_path = preview_path
                elif frame_file.lower().endswith(('.jpg', '.jpeg')):
                    jpeg_path = frame_file
                if focus and jpeg_path and jpeg_path == frame_file:
                    try:
                        jpeg_path, sharpness, where = focus_crop(frame_file)
                        pub('event/info', {'message': (
                            f'\U0001f50d Focus check: sharpness {sharpness} (higher is sharper; compare '
                            f'frames of the same scene). The picture is a full-size crop around the '
                            f'brightest point, {where}.')})
                    except Exception as e:
                        log.error(f'Focus crop failed: {e}')
                        pub('event/info', {'message': f'\u26a0\ufe0f Could not make the focus crop: {e}'})
                elif focus:
                    pub('event/info', {'message': (
                        '\u26a0\ufe0f The camera did not send a full-size JPEG for the focus check, '
                        'so this is the small preview.')})
                if jpeg_path:
                    _last_preview_path = jpeg_path
                    pub('event/preview', {'path': jpeg_path, 'id': frame_id})

                # Write JSON metadata sidecar alongside the raw frame
                sidecar_path = os.path.splitext(frame_file)[0] + '.json'
                try:
                    sidecar = {
                        'camera': camera,
                        'exposure': frame_exposure,
                        'iso': frame_iso,
                        'frame': i,
                        'frames_total': frames,
                        'session': session_ts,
                        'captured_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                    }
                    if interval > 0:
                        sidecar['interval'] = interval
                        sidecar['mode'] = 'timelapse'
                    with open(sidecar_path, 'w') as _sf:
                        json.dump(sidecar, _sf, indent=2)
                except Exception as _se:
                    log.warning(f'Sidecar write failed for {frame_file}: {_se}')

            pub('event/frame', {'frame': i, 'total': frames, 'id': frame_id})

            # --- Inter-frame delay ---
            if i < frames:
                if interval > 0:
                    # Timelapse mode: fixed frame-start-to-frame-start interval
                    elapsed = time.monotonic() - frame_t0
                    gap = max(0.0, interval - elapsed)
                    if gap > 0:
                        # Progress goes out on `status` for every frame (the
                        # console and /astro status read it). As a message it
                        # is sent for the first frame and then every
                        # PROGRESS_EVERY_S, not 675 times for one sunset.
                        now = time.monotonic()
                        if last_progress is None or now - last_progress >= PROGRESS_EVERY_S:
                            last_progress = now
                            left = (frames - i) * max(interval, now - frame_t0)
                            pub('event/info', {'message': (
                                f'Frame {i}/{frames} done \u00b7 {_fmt_span(left)} to go')})
                        pub('status', {'state': 'waiting', 'camera': camera, 'mode': mode,
                                       'frame': i, 'total': frames, 'interval': interval})
                        if not abortable_sleep(gap):
                            pub('event/aborted', {'frame': i, 'total': frames})
                            pub('status', {'state': 'idle', 'camera': camera})
                            return
                elif delay > 0:
                    pub('event/info', {'message': f'Frame {i}/{frames} done \u00b7 next in {delay:.0f}s'})
                    pub('status', {'state': 'waiting', 'camera': camera, 'mode': mode,
                                   'frame': i, 'total': frames})
                    if not abortable_sleep(delay):
                        pub('event/aborted', {'frame': i, 'total': frames})
                        pub('status', {'state': 'idle', 'camera': camera})
                        return

        if frames_ok == 0:
            pub('event/error', {'message': f'No frames were taken ({frames_failed} failed).'})
            pub('status', {'state': 'idle', 'camera': camera})
            return
        if frames_failed:
            pub('event/info', {'message': f'\u26a0\ufe0f {frames_failed} of {frames} frames failed and were skipped.'})
        complete_payload = {'frames': frames, 'camera': camera, 'mode': mode,
                            'exposure': frame_exposure, 'iso': frame_iso, 'id': frame_id,
                            'profile': dict(_current_profile)}
        if frames_failed:
            complete_payload['frames_failed'] = frames_failed
        if interval > 0:
            complete_payload['run_id'] = session_ts
            complete_payload['interval'] = interval
        pub('event/complete', complete_payload)
        pub('status', {'state': 'idle', 'camera': camera})
        log.info('Session complete')
        _prune_shots(output, keep_session=_session_date_of(f'_{session_ts}_'))
    finally:
        with _capture_lock:
            _capturing = False


# ---- MQTT callbacks ----

def on_message(client, userdata, msg):
    """Never raises. An exception here leaves paho's loop, the bridge sleeps
    5 s and reconnects, and every command sent meanwhile is lost."""
    topic = msg.topic[len(MQTT_PREFIX) + 1:]
    try:
        payload = json.loads(msg.payload) if msg.payload else {}
    except Exception:
        payload = None
    if not isinstance(payload, dict):
        log.warning(f'<- {topic}: not a JSON object: {msg.payload[:80]!r}')
        pub('event/error', {'message': f'{topic}: the message must be a JSON object.'})
        return

    log.info(f'<- {topic}: {payload}')
    try:
        handle_message(topic, payload)
    except Exception as e:
        log.exception(f'{topic} failed')
        pub('event/error', {'message': f'{topic} failed: {type(e).__name__}: {e}'})


def handle_message(topic, payload):
    global _capturing

    if topic in ('command/capture', 'command/timelapse'):
        sequence_keys = ('interval', 'duration', 'frames')
        if (not payload.get('profile') and _current_profile.get('interval')
                and not any(k in payload for k in sequence_keys)):
            # After `profile load timelapse-sunset`, a capture that does not
            # say how many frames it wants runs that timelapse, ramp and all.
            # Anything given explicitly still wins. A payload that sets its
            # own timing is left alone, so half a timelapse is still refused.
            payload = {**_current_profile, **payload}
        start_run(payload)

    elif topic == 'command/abort':
        with _capture_lock:
            _capturing = False
        log.info('Abort signalled')
        threading.Thread(target=_abort_exposure, daemon=True).start()

    elif topic in ('command/camera', 'command/profile'):
        camera = payload.get('camera', '').lower()
        if camera not in CAMERA_PROFILES:
            pub('event/error', {
                'message': f'Unknown camera: {camera}. Available: {", ".join(CAMERA_PROFILES)}'
            })
            return
        _profile['camera'] = camera
        cam_defs = current_camera_defaults()
        _current_profile.clear()
        _current_profile.update(cam_defs)
        save_profile()
        log.info(f'Camera set: {camera}, profile reset: {_current_profile}')
        cfg = CAMERA_PROFILES[camera]
        pub('event/camera', {
            'camera': camera,
            'min_exposure': cfg['min_exposure'], 'max_exposure': cfg['max_exposure'],
            'min_iso': cfg['min_iso'], 'max_iso': cfg['max_iso'],
            'resolution': f"{cfg['max_x']}\u00d7{cfg['max_y']}",
            'pixel_um': cfg['pixel_um'], 'bits': cfg['bits'],
            'camera_defaults': cam_defs,
            'profile': dict(_current_profile),
        })
        pub('status', {'state': 'capturing' if _capturing else 'idle', 'camera': camera})

    elif topic in ('command/defaults', 'command/defaults/set'):
        payload = clean_numbers(payload)
        camera = _profile.get('camera', _PROFILE_DEFAULTS['camera'])
        cam_defs = current_camera_defaults()
        for key in ('frames', 'exposure', 'iso'):
            if key in payload:
                cam_defs[key] = payload[key]
        if 'camera_defaults' not in _profile:
            _profile['camera_defaults'] = {}
        _profile['camera_defaults'][camera] = cam_defs
        save_profile()
        log.info(f'Camera defaults updated for {camera}: {cam_defs}')
        pub('event/defaults', {'camera': camera, **cam_defs})

    elif topic == 'command/defaults/load':
        cam_defs = current_camera_defaults()
        _current_profile.clear()
        _current_profile.update(cam_defs)
        camera = _profile.get('camera', 'unknown')
        log.info(f'Profile reset to {camera} defaults: {_current_profile}')
        pub('event/profile', {'source': 'defaults', 'camera': camera, **_current_profile})

    elif topic == 'command/profile/set':
        payload = clean_numbers(payload)
        for key in ('frames', 'exposure', 'iso'):
            if key in payload:
                _current_profile[key] = payload[key]
        log.info(f'Current profile updated: {_current_profile}')
        pub('event/profile', dict(_current_profile))

    elif topic == 'query/status':
        camera = _profile.get('camera', 'unknown')
        reply = dict(_last_status) if run_alive() else {'state': 'idle'}
        reply.update({
            'camera': camera,
            'mode': reply.get('mode', _last_known_mode),
            'profile': dict(_current_profile),
            'last_preview': _last_preview_path,
            'free_gb': None if free_gb() is None else round(free_gb(), 1),
        })
        pub('status', reply)

    elif topic == 'query/last':
        preview = _last_preview_path
        if not preview:
            # Bridge restarted — find most recent preview JPEG on disk
            import glob as _glob
            previews = _glob.glob('/shots/*_preview.jpg')
            if previews:
                preview = max(previews, key=os.path.getmtime)
        if preview and os.path.exists(preview):
            pub('event/preview', {'path': preview})
        else:
            pub('event/error', {'message': 'No preview available'})

    elif topic == 'query/archive':
        frame_id = (payload.get('id') or 'last').lstrip('#')
        if frame_id == 'last':
            path = _last_raw_path or _last_fits_path or _last_preview_path
            if not path:
                # Bridge restarted — find most recent raw file on disk
                import glob as _glob
                candidates = (
                    _glob.glob('/shots/*.ARW') + _glob.glob('/shots/*.arw') +
                    _glob.glob('/shots/*.fits') + _glob.glob('/shots/*.fit')
                )
                candidates = [f for f in candidates if '_preview' not in f]
                if candidates:
                    path = max(candidates, key=os.path.getmtime)
        else:
            path = find_frame_by_id(frame_id)
            if not path:
                pub('event/error', {'message': f'No frame found for #{frame_id}'})
                return
        if path and os.path.exists(path):
            payload = {
                'path': path,
                'filename': os.path.basename(path),
                'size_mb': round(os.path.getsize(path) / 1048576, 1),
                'id': frame_id,
            }
            # Include a preview JPEG if one exists alongside the raw file
            base = os.path.splitext(path)[0]
            for suffix in ('_preview.jpg', '_hq.jpg'):
                if os.path.exists(base + suffix):
                    payload['preview'] = base + suffix
                    break
            pub('event/archive', payload)
        else:
            pub('event/error', {'message': 'No image to archive'})

    elif topic in ('query/camera', 'query/limits'):
        cfg = current_camera_cfg()
        camera = _profile.get('camera', 'unknown')
        pub('event/camera', {
            'camera': camera,
            'min_exposure': cfg['min_exposure'],
            'max_exposure': cfg['max_exposure'],
            'min_iso': cfg['min_iso'],
            'max_iso': cfg['max_iso'],
            'resolution': f"{cfg['max_x']}×{cfg['max_y']}",
            'pixel_um': cfg['pixel_um'],
            'bits': cfg['bits'],
            'camera_defaults': current_camera_defaults(),
            'profile': dict(_current_profile),
        })

    elif topic == 'query/profile':
        pub('event/profile', dict(_current_profile))

    elif topic == 'command/preview':
        preview_params = dict(load_profiles().get(PREVIEW_PROFILE, {}))
        preview_params.update(payload)
        preview_params['frames'] = 1        # always a single frame
        preview_params.pop('interval', None)   # and never a sequence
        preview_params.pop('duration', None)
        start_run(preview_params)

    elif topic in ('query/exposures', 'query/isos'):
        path = '/speeds' if topic == 'query/exposures' else '/isos'
        event = 'event/exposures' if topic == 'query/exposures' else 'event/isos'
        def _fetch(path=path, event=event):
            import urllib.request as _urllib
            try:
                url = f'http://{INDI_HOST}:{CAPTURE_SERVICE_PORT}{path}'
                with _urllib.urlopen(url, timeout=5) as r:
                    pub(event, json.loads(r.read()))
            except Exception as e:
                pub('event/error', {'message': f'Could not fetch {path}: {e}'})
        threading.Thread(target=_fetch, daemon=True).start()

    elif topic == 'query/battery':
        def _battery_query():
            import urllib.request as _urllib
            try:
                url = f'http://{INDI_HOST}:{CAPTURE_SERVICE_PORT}/battery'
                # Opens a session if none is open; allow for a stuck camera being revived.
                with _urllib.urlopen(url, timeout=75) as r:
                    reply = json.loads(r.read())
            except Exception as e:
                pub('event/error', {'message': f'Battery query failed: {e}'})
                return
            if reply.get('ok'):
                pub('event/battery', {'level': reply.get('level') or 'unknown'})
            else:
                pub('event/error', {'message': f"Battery query failed: {reply.get('error')}"})
        threading.Thread(target=_battery_query, daemon=True).start()

    elif topic == 'command/time':
        # The web console sends the phone's clock when it connects. The Pi has
        # no clock of its own; with no internet it wakes at the moment it was
        # last shut down. The capture service (the privileged container) sets
        # it, and only if the Pi is not already synchronised.
        def _set_time(epoch=payload.get('epoch'), force=bool(payload.get('force'))):
            reply = _service('/time', {'epoch': epoch, 'force': force})
            if reply.get('changed'):
                pub('event/info', {'message': (
                    f"\U0001f552 The Pi's clock was {reply.get('was')}; "
                    f"set to {reply.get('now')} from your phone.")})
            elif not reply.get('ok'):
                pub('event/error', {'message': f"Could not set the clock: {reply.get('error')}"})
        threading.Thread(target=_set_time, daemon=True).start()

    elif topic == 'command/power':
        action = str(payload.get('action', '')).lower()
        if action not in ('shutdown', 'reboot'):
            pub('event/error', {'message': 'power: action must be shutdown or reboot'})
            return
        if run_alive():
            pub('event/error', {'message': f'A run is in progress. Abort it before a {action}.'})
            return
        def _power(action=action):
            pub('event/info', {'message': (
                '\U0001f50c Shutting the Pi down. Wait for its green light to stop flashing '
                'before removing power.' if action == 'shutdown' else '\U0001f504 Restarting the Pi. Back in about a minute.')})
            time.sleep(1)       # let that message leave before the broker goes
            reply = _service('/power', {'action': action}, timeout=60)
            if not reply.get('ok'):
                pub('event/error', {'message': f"Could not {action}: {reply.get('error')}"})
        threading.Thread(target=_power, daemon=True).start()

    elif topic == 'query/profiles':
        profiles = load_profiles()
        builtin = set(_BUILTIN_PROFILES)
        # The Telegram formatter concatenates each value as a string, so send a
        # human summary per profile and keep the raw parameters alongside it.
        pub('event/profiles', {
            'profiles': {n: describe_profile(p, n in builtin)
                         for n, p in sorted(profiles.items())},
            'params': profiles,
            'builtin': sorted(builtin),
            'custom': sorted(set(profiles) - builtin),
        })

    elif topic == 'command/profile/save':
        # Snapshot the active settings as a named profile.
        name = payload.get('name', '').strip()
        if not name:
            pub('event/error', {'message': 'profile/save: name required'})
            return
        entry = dict(_current_profile)
        try:
            try:
                with open(PROFILES_FILE) as _f:
                    user = json.load(_f)
            except FileNotFoundError:
                user = {}
            user[name] = entry
            write_json(PROFILES_FILE, user)
            log.info(f'Profile saved from active settings: {name} = {entry}')
            pub('event/info', {'message': '\u2705 Profile *' + name + '* saved: '
                               + describe_profile(entry, False)})
        except Exception as e:
            pub('event/error', {'message': f'Profile save failed: {e}'})

    elif topic == 'command/profile/load':
        # Make a profile the active settings, so a bare /astro capture uses it.
        name = payload.get('name', '').strip()
        profiles = load_profiles()
        if name not in profiles:
            pub('event/error', {'message': f'Profile "{name}" not found. Use /astro profiles.'})
            return
        _current_profile.clear()
        _current_profile.update(profiles[name])
        log.info(f'Profile loaded into active settings: {name} -> {_current_profile}')
        pub('event/profile', {'action': 'loaded', 'name': name, **_current_profile})

    elif topic == 'command/profile/add':
        name = payload.get('name', '').strip()
        if not name:
            pub('event/error', {'message': 'timelapse_profile/save: name required'})
            return
        entry = clean_numbers({k: v for k, v in payload.items() if k != 'name'})
        # Save to user profiles file (built-ins not overwritten in file, just shadowed)
        try:
            try:
                with open(PROFILES_FILE) as _f:
                    user_profiles = json.load(_f)
            except FileNotFoundError:
                user_profiles = {}
            user_profiles[name] = entry
            write_json(PROFILES_FILE, user_profiles)
            log.info(f'Profile saved: {name} = {entry}')
            pub('event/info', {'message': f'✅ Profile *{name}* saved: ' + ', '.join(f'{k}={v}' for k, v in entry.items())})
        except Exception as e:
            pub('event/error', {'message': f'Profile save failed: {e}'})

    elif topic == 'command/profile/delete':
        name = payload.get('name', '').strip()
        if not name:
            pub('event/error', {'message': 'timelapse_profile/delete: name required'})
            return
        builtin_msg = f"Cannot delete built-in profile '{name}' — only custom profiles can be deleted."
        try:
            with open(PROFILES_FILE) as _f:
                user_profiles = json.load(_f)
            if name not in user_profiles:
                pub('event/error', {'message': builtin_msg if name in _BUILTIN_PROFILES
                                    else 'Profile not found: ' + name})
                return
            # A saved profile with a built-in's name hides the built-in.
            # Deleting the saved one brings the built-in back.
            del user_profiles[name]
            write_json(PROFILES_FILE, user_profiles)
            log.info(f'Profile deleted: {name}')
            pub('event/info', {'message': f'✅ Profile *{name}* deleted.'
                               + (' The built-in one is back.' if name in _BUILTIN_PROFILES else '')})
        except FileNotFoundError:
            pub('event/error', {'message': builtin_msg if name in _BUILTIN_PROFILES
                                else 'No custom profiles file found.'})
        except Exception as e:
            pub('event/error', {'message': f'Profile delete failed: {e}'})

    elif topic == 'command/delete':
        import glob as _glob
        shots_dir = SHOTS_DIR
        files_to_delete = payload.get('files')
        session = payload.get('session')
        delete_all = payload.get('all', False)

        if run_alive() and (delete_all or session):
            pub('event/error', {'message': 'A run is in progress. Abort it or wait before deleting.'})
            return

        if delete_all:
            candidates = [
                f for f in _glob.glob(os.path.join(shots_dir, '*'))
                if os.path.isfile(f)
            ]
        elif session:
            candidates = [
                f for f in _glob.glob(os.path.join(shots_dir, '*'))
                if os.path.isfile(f) and _session_date_of(os.path.basename(f)) == session
            ]
        elif files_to_delete:
            # Names only: "../config/profiles.json" must not reach outside /shots.
            candidates = [os.path.join(shots_dir, os.path.basename(str(f))) for f in files_to_delete]
        else:
            pub('event/error', {'message': 'delete: specify files, session, or all'})
            return

        deleted = 0
        for path in candidates:
            if not os.path.exists(path):
                continue
            try:
                os.remove(path)
                deleted += 1
            except Exception as e:
                log.warning(f'Delete {path}: {e}')
            # Delete sidecars (_preview.jpg, _hq.jpg)
            base = os.path.splitext(path)[0]
            for sidecar in (base + '_preview.jpg', base + '_hq.jpg'):
                if os.path.exists(sidecar):
                    try:
                        os.remove(sidecar)
                        deleted += 1
                    except Exception as e:
                        log.warning(f'Delete sidecar {sidecar}: {e}')

        log.info(f'Deleted {deleted} files from Pi.')
        pub('event/info', {'message': f'🗑 Deleted {deleted} files from Pi.'})


def on_connect(client, userdata, connect_flags, reason_code, properties):
    if not reason_code.is_failure:
        log.info(f'MQTT connected to {MQTT_HOST}:{MQTT_PORT}')
        client.subscribe(f'{MQTT_PREFIX}/command/#')
        client.subscribe(f'{MQTT_PREFIX}/query/#')
        camera = _profile.get('camera', 'unknown')
        # A reconnect in the middle of a run must not announce "idle".
        pub('status', dict(_last_status) if run_alive() else {'state': 'idle', 'camera': camera})
    else:
        log.error(f'MQTT connect failed: {reason_code}')


def main():
    global _mqtt_client
    load_profile()
    _mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    _mqtt_client.on_connect = on_connect
    _mqtt_client.on_message = on_message

    while True:
        try:
            _mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            _mqtt_client.loop_forever()
        except Exception as e:
            log.error(f'MQTT error: {e}, retry in 5s')
            time.sleep(5)


if __name__ == '__main__':
    main()
