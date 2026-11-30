#!/usr/bin/env python3
"""
Camera capture service - runs inside the indiserver container.

The only thing that talks to the camera. It holds ONE libgphoto2 session open
and reuses it for every frame, through the python-gphoto2 bindings.

Why one session (measured on the a6400, 2026-11-30):

- With libgphoto2 2.5.31, opening a session cost 20 s on this camera (`Get
  object handles` stalls and the library waits out its timeout). A new
  `gphoto2` process per frame paid that every frame, so no timelapse interval
  under ~30 s was ever kept. The pinned 2.5.34 opens in about 1.5 s, but one
  session is still what makes a frame cost 4 s rather than 6, and it is what
  lets the service notice a camera that has gone.
- A 30 s exposure needed more than the 60 s the subprocess was given. The
  process was killed mid-exposure and the camera stopped answering ("PTP
  Timeout") until its cable was pulled. Nothing here is ever killed: a frame
  is a function call that returns or raises.
- Pressing the shutter while the camera is still reporting the previous frame
  makes the a6400 restart itself (it drops off USB for ~6 s). After every
  frame the session is drained until the camera has been silent for a second.
  Do not remove `_drain`.

API
---
POST /capture  {"exposure": float, "iso": int, "prefix": str, "output": str,
                "snap": bool, "quality": str}
             -> {"ok": true, "file": ..., "preview": ..., "exposure": float,
                 "iso": int, "battery": "100%"}
             -> {"ok": false, "error": "..."}
               snap=true takes the nearest shutter speed the camera has
               instead of refusing an in-between value (exposure ramps).
               quality sets the camera's image quality for this one frame
               ("RAW+JPEG (Fine)" gives a full-size JPEG, for the focus
               check) and puts back what was there.
POST /abort    closes the shutter of a bulb exposure in progress
POST /time     {"epoch": seconds, "force": bool}  sets the Pi's clock if it is
               not synchronised (the Pi has no clock of its own)
POST /power    {"action": "shutdown"|"reboot"}  closes the camera session and
               shuts the Pi down cleanly
GET  /camera   what is known about the camera, without waiting on a capture
GET  /battery  battery level (opens a session if none is open)
GET  /speeds, /isos, /health
"""

import json
import logging
import math as _math
import os
import shutil
import signal
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import gphoto2 as gp

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger(__name__)

SERVICE_PORT = int(os.environ.get('CAPTURE_SERVICE_PORT', '7625'))

# Seconds of silence from the camera that count as "finished with that frame".
DRAIN_QUIET_S = float(os.environ.get('DRAIN_QUIET_S', '1.0'))
DRAIN_MAX_S   = float(os.environ.get('DRAIN_MAX_S', '15'))
# How long to wait for a camera that is not on USB right now (it is restarting,
# or the cable was just put back) before giving up on a frame.
CAMERA_WAIT_S = float(os.environ.get('CAMERA_WAIT_S', '30'))
# An unused session is closed after this long, which returns the camera to the
# state it sits in between uses. The next frame opens a new one (~1.5 s).
IDLE_CLOSE_S  = float(os.environ.get('SESSION_IDLE_S', '300'))

# Last resort for a camera that is on USB but answers nothing: cut power to
# the Pi's USB ports, which the camera sees as its cable being pulled. On a
# Pi 4 the four ports switch together and only when both hubs are told to, so
# anything else plugged in loses power for the same few seconds. Empty to
# disable.
USB_POWER_HUBS  = os.environ.get('USB_POWER_CYCLE_HUBS', '2 1-1').split()
USB_POWER_OFF_S = float(os.environ.get('USB_POWER_OFF_S', '6'))
USB_POWER_MIN_GAP_S = 120    # never more often than this

_lock  = threading.Lock()    # one camera operation at a time
_abort = threading.Event()   # set by POST /abort; ends a bulb exposure early

# ── Valid discrete camera settings (Sony a6400, 1/3-stop increments) ──────────
# (seconds, gphoto2-config-string, display-label)
_SHUTTER_SPEEDS = [
    (1/32000,'1/32000','1/32000'), (1/25000,'1/25000','1/25000'),
    (1/20000,'1/20000','1/20000'), (1/16000,'1/16000','1/16000'),
    (1/13000,'1/13000','1/13000'), (1/10000,'1/10000','1/10000'),
    (1/8000, '1/8000', '1/8000'),  (1/6400, '1/6400', '1/6400'),
    (1/5000, '1/5000', '1/5000'),  (1/4000, '1/4000', '1/4000'),
    (1/3200, '1/3200', '1/3200'),  (1/2500, '1/2500', '1/2500'),
    (1/2000, '1/2000', '1/2000'),  (1/1600, '1/1600', '1/1600'),
    (1/1250, '1/1250', '1/1250'),  (1/1000, '1/1000', '1/1000'),
    (1/800,  '1/800',  '1/800'),   (1/640,  '1/640',  '1/640'),
    (1/500,  '1/500',  '1/500'),   (1/400,  '1/400',  '1/400'),
    (1/320,  '1/320',  '1/320'),   (1/250,  '1/250',  '1/250'),
    (1/200,  '1/200',  '1/200'),   (1/160,  '1/160',  '1/160'),
    (1/125,  '1/125',  '1/125'),   (1/100,  '1/100',  '1/100'),
    (1/80,   '1/80',   '1/80'),    (1/60,   '1/60',   '1/60'),
    (1/50,   '1/50',   '1/50'),    (1/40,   '1/40',   '1/40'),
    (1/30,   '1/30',   '1/30'),    (1/25,   '1/25',   '1/25'),
    (1/20,   '1/20',   '1/20'),    (1/15,   '1/15',   '1/15'),
    (1/13,   '1/13',   '1/13'),    (1/10,   '1/10',   '1/10'),
    (1/8,    '1/8',    '1/8'),     (1/6,    '1/6',    '1/6'),
    (1/5,    '1/5',    '1/5'),     (1/4,    '1/4',    '1/4'),
    (0.3,    '0.3',    '0.3'),     (0.4,    '0.4',    '0.4'),
    (0.5,    '0.5',    '0.5'),     (0.6,    '0.6',    '0.6'),
    (0.8,    '0.8',    '0.8'),     (1.0,    '1',      '1'),
    (1.3,    '1.3',    '1.3'),     (1.6,    '1.6',    '1.6'),
    (2.0,    '2',      '2'),       (2.5,    '2.5',    '2.5'),
    (3.2,    '3.2',    '3.2'),     (4.0,    '4',      '4'),
    (5.0,    '5',      '5'),       (6.0,    '6',      '6'),
    (8.0,    '8',      '8'),       (10.0,   '10',     '10'),
    (13.0,   '13',     '13'),      (15.0,   '15',     '15'),
    (20.0,   '20',     '20'),      (25.0,   '25',     '25'),
    (30.0,   '30',     '30'),
]

# (iso-int, gphoto2-string)
_ISO_VALUES = [
    (100,'100'),(125,'125'),(160,'160'),(200,'200'),(250,'250'),(320,'320'),
    (400,'400'),(500,'500'),(640,'640'),(800,'800'),(1000,'1000'),(1250,'1250'),
    (1600,'1600'),(2000,'2000'),(2500,'2500'),(3200,'3200'),(4000,'4000'),
    (5000,'5000'),(6400,'6400'),(8000,'8000'),(10000,'10000'),(12800,'12800'),
    (16000,'16000'),(20000,'20000'),(25600,'25600'),(32000,'32000'),
]

def _resolve_shutterspeed(exposure):
    """Find closest valid shutter speed in log space.
    Returns (matched, gphoto2_str, label). matched=True if within 2% of a valid value.
    """
    log_e = _math.log(exposure)
    best = min(_SHUTTER_SPEEDS, key=lambda t: abs(_math.log(t[0]) - log_e))
    matched = abs(exposure - best[0]) / best[0] <= 0.02
    return matched, best[1], best[2]

def _resolve_iso(iso):
    """Find closest valid ISO in log space.
    Returns (matched, gphoto2_str, label). matched=True if within 2% of a valid value.
    """
    log_i = _math.log(iso)
    best = min(_ISO_VALUES, key=lambda t: abs(_math.log(t[0]) - log_i))
    matched = abs(iso - best[0]) / best[0] <= 0.02
    return matched, best[1], str(best[0])


# ── Output ownership ──────────────────────────────────────────────────────────
# This service runs as root (needed for USB), so anything it creates is
# root-owned. mqtt-bridge runs as uid 1000 and writes a JSON metadata sidecar
# next to each frame - it cannot, if the directory is root-owned, and every
# capture logged "Sidecar write failed: Permission denied". setup.sh chowns
# shots/ at install time, but os.makedirs below recreates it as root whenever
# the directory is missing, so ownership drifts back.
#
# The sidecar is the only per-frame record of the ISO and exposure actually
# used, which matters for ramped timelapses where every frame differs.
SHOTS_UID = int(os.environ.get('SHOTS_UID', '1000'))
SHOTS_GID = int(os.environ.get('SHOTS_GID', '1000'))


def _ensure_output_dir(output):
    """Create the output directory owned by the bridge's uid, not root."""
    existed = os.path.isdir(output)
    os.makedirs(output, exist_ok=True)
    if not existed:
        try:
            os.chown(output, SHOTS_UID, SHOTS_GID)
        except OSError as e:
            log.warning(f'Could not chown {output}: {e}')


# ── The camera session ────────────────────────────────────────────────────────

class CameraError(Exception):
    """Something the person at the rig can act on. The text is shown to them."""


def _seconds_of(choice):
    """'1/20' -> 0.05, '32/10' -> 3.2, '30' -> 30.0. None for 'Bulb' and such."""
    try:
        if '/' in choice:
            n, d = choice.split('/')
            return float(n) / float(d)
        return float(choice)
    except (ValueError, ZeroDivisionError):
        return None


# Every duration in this file is measured with time.monotonic(). The Pi has no
# clock of its own: the first time sync after a hotspot appears can move the
# wall clock by months, which would close a bulb exposure early or hold it
# open, and skip the drain that keeps the camera from restarting.
_last_power_cycle = None


def _power_cycle_usb():
    """Cut and restore USB power. Returns True if it was done.

    Measured 2026-11-30: a session that ends without being closed (the process
    killed, the port dropped) leaves the a6400 on USB but answering nothing,
    reporting PTP status 0x2019 "busy" for good. A USB bus reset, a PTP device
    reset request and a PTP cancel request all left it that way. Six seconds
    without USB power brought it back, as pulling the cable does.
    """
    global _last_power_cycle
    if not USB_POWER_HUBS or not shutil.which('uhubctl'):
        return False
    if _last_power_cycle is not None and time.monotonic() - _last_power_cycle < USB_POWER_MIN_GAP_S:
        log.warning('USB power was cycled less than two minutes ago; not again yet')
        return False
    _last_power_cycle = time.monotonic()
    log.warning(f'Cycling USB power on hubs {" ".join(USB_POWER_HUBS)} for {USB_POWER_OFF_S:.0f}s')
    switched = 0
    try:
        for hub in USB_POWER_HUBS:
            r = subprocess.run(['uhubctl', '-l', hub, '-a', '0'], capture_output=True, text=True, timeout=20)
            if r.returncode == 0:
                switched += 1
            else:
                log.warning(f'uhubctl could not switch hub {hub} off: {(r.stderr or r.stdout).strip()[:200]}')
        time.sleep(USB_POWER_OFF_S)
    finally:
        for hub in reversed(USB_POWER_HUBS):
            r = subprocess.run(['uhubctl', '-l', hub, '-a', '1'], capture_output=True, text=True, timeout=20)
            if r.returncode != 0:
                log.error(f'uhubctl could not switch hub {hub} back ON: {(r.stderr or r.stdout).strip()[:200]}')
    time.sleep(3)
    if not switched:
        log.error('USB power was not cycled: uhubctl failed on every hub')
    return switched > 0


class Session:
    """One libgphoto2 session, opened on first use and kept.

    Every method that touches the camera must be called with _lock held.
    Any libgphoto2 error closes the session; the next call opens a new one.
    """

    def __init__(self):
        self._cam = None
        self.last_used = 0.0
        self.info = {'session': 'closed', 'model': None, 'mode': None,
                     'battery': None, 'as_of': None, 'last_error': None,
                     'usb_power_cycles': 0}
        self.note = None    # something the user should hear about this frame

    # -- open / close --

    @staticmethod
    def detect():
        """Camera models on USB right now. Fast: no session is opened."""
        cams = gp.check_result(gp.gp_camera_autodetect())
        return [cams.get_name(i) for i in range(cams.count())]

    def is_open(self):
        return self._cam is not None

    def _wait_for_camera(self):
        deadline = time.monotonic() + CAMERA_WAIT_S
        while True:
            try:
                found = self.detect()
            except gp.GPhoto2Error as e:
                found = []
                log.warning(f'USB scan failed: {e}')
            if found:
                return found[0]
            if time.monotonic() >= deadline:
                raise CameraError('No camera on USB. Is it switched on, with '
                                  'USB Connection set to PC Remote?')
            time.sleep(2)

    def _init(self, model):
        t0 = time.monotonic()
        cam = gp.Camera()
        cam.init()
        self._cam = cam
        try:
            self._drain()
        except gp.GPhoto2Error:
            # Opened but already not answering: do not leave it looking open.
            self.close('would not answer straight after opening')
            raise
        self.info.update(session='open', model=model, last_error=None)
        log.info(f'Session opened with {model} in {time.monotonic()-t0:.1f}s')
        self._refresh_info()
        self.last_used = time.monotonic()

    def open(self):
        if self._cam is not None:
            return
        model = self._wait_for_camera()
        try:
            self._init(model)
            return
        except gp.GPhoto2Error as e:
            first = e
            log.warning(f'{model} is on USB but would not open a session ({e})')
        if not _power_cycle_usb():
            raise CameraError(f'{model} is on USB but is not answering ({first}). '
                              f'Pull its USB cable out and put it back.')
        self.info['usb_power_cycles'] += 1
        model = self._wait_for_camera()
        try:
            self._init(model)
        except gp.GPhoto2Error as e:
            raise CameraError(f'{model} is still not answering after its USB power '
                              f'was cycled ({e}). Switch the camera off and on.')
        self.note = 'The camera had stopped answering; its USB power was cycled and it is back.'
        log.warning(self.note)

    def close(self, why=''):
        cam, self._cam = self._cam, None
        if cam is None:
            return
        try:
            cam.exit()
        except Exception as e:
            log.debug(f'exit: {e}')
        self.info['session'] = 'closed'
        log.info(f'Session closed{": " + why if why else ""}')

    # -- small helpers --

    def _get(self, name):
        return self._cam.get_single_config(name).get_value()

    def _choices(self, name):
        w = self._cam.get_single_config(name)
        return [w.get_choice(i) for i in range(w.count_choices())]

    def _set(self, name, value):
        """Set and read back. Returns True if the camera had to be changed."""
        w = self._cam.get_single_config(name)
        if w.get_value() == value:
            return False
        w.set_value(value)
        self._cam.set_single_config(name, w)
        got = self._get(name)
        if not self._same(got, value):
            # One more go: the a6400 steps to the value and can stop one short.
            w = self._cam.get_single_config(name)
            w.set_value(value)
            self._cam.set_single_config(name, w)
            got = self._get(name)
        if not self._same(got, value):
            raise CameraError(f'The camera would not take {name}={value} '
                              f'(it reports {got}). Is the mode dial on M?')
        return True

    @staticmethod
    def _same(got, want):
        """Is the value read back the one asked for? libgphoto2 versions name
        the same shutter speed differently ('30' and '300/10'), so numbers
        are compared as numbers."""
        if got == want:
            return True
        a, b = _seconds_of(str(got)), _seconds_of(str(want))
        return a is not None and b is not None and abs(a - b) <= 0.02 * b

    def _drain(self):
        """Read events until the camera has been silent for DRAIN_QUIET_S.

        Returns any files it announced meanwhile. See the module docstring:
        this is what stops the next shutter press restarting the camera.
        """
        start = last = time.monotonic()
        files = []
        while time.monotonic() - last < DRAIN_QUIET_S and time.monotonic() - start < DRAIN_MAX_S:
            ev, data = self._cam.wait_for_event(200)
            if ev != gp.GP_EVENT_TIMEOUT:
                last = time.monotonic()
            if ev == gp.GP_EVENT_FILE_ADDED:
                files.append((data.folder, data.name))
        return files

    def _refresh_info(self):
        try:
            self.info['mode'] = self._get('expprogram')
            self.info['battery'] = self._get('batterylevel')
            self.info['as_of'] = time.strftime('%Y-%m-%dT%H:%M:%S%z')
        except gp.GPhoto2Error as e:
            log.warning(f'Could not read mode/battery: {e}')

    def _fetch(self, folder, name, output, prefix, n):
        ext = os.path.splitext(name)[1].lstrip('.').upper() or 'ARW'
        dst = os.path.join(output, f'{prefix}_{n}.{ext}')
        self._cam.file_get(folder, name, gp.GP_FILE_TYPE_NORMAL).save(dst)
        try:
            self._cam.file_delete(folder, name)
        except gp.GPhoto2Error as e:
            log.debug(f'delete {name}: {e}')
        return dst

    # -- settings --

    def _shutter_choice(self, exposure):
        """The camera's own name for this shutter speed ('32/10', '1/20')."""
        best, best_d = None, None
        for c in self._choices('shutterspeed'):
            sec = _seconds_of(c)
            if sec is None or sec <= 0:
                continue
            d = abs(_math.log(sec) - _math.log(exposure))
            if best_d is None or d < best_d:
                best, best_d = c, d
        # Sony names 1/3-stop speeds loosely (0.3 s is '1/3', 11% away); 15%
        # covers that and is still well inside a third of a stop (26%).
        if best is None or best_d > _math.log(1.15):
            raise CameraError(f'The camera does not offer a shutter speed of '
                              f'{exposure} s (nearest: {best}).')
        return best

    def prepare(self, exposure, iso, bulb):
        """Open if needed, check the mode dial, put the settings on the camera."""
        self.open()
        mode = self._get('expprogram')
        self.info['mode'] = mode
        if mode != 'M':
            raise CameraError(f"The camera's mode dial is on '{mode}'. Turn it to M.")
        ss = 'Bulb' if bulb else self._shutter_choice(exposure)
        t0 = time.monotonic()
        changed = [n for n, v in (('shutterspeed', ss), ('iso', str(iso)))
                   if self._set(n, v)]
        if changed:
            log.info(f'Set {", ".join(changed)} in {time.monotonic()-t0:.1f}s')
        return ss

    # -- the two ways to take a frame --

    def shoot(self):
        """Discrete shutter speed: the camera times the exposure."""
        path = self._cam.capture(gp.GP_CAPTURE_IMAGE)
        return [(path.folder, path.name)]

    def shoot_bulb(self, seconds):
        """Hold the shutter open ourselves. Verified on the a6400 2026-08-20:
        '--bulb=N' does nothing on this body; the /main/actions/bulb toggle
        has to be pressed and released, with the exposure spent in between."""
        def press(v):
            w = self._cam.get_single_config('bulb')
            w.set_value(v)
            self._cam.set_single_config('bulb', w)

        files = []
        press(1)
        opened = time.monotonic()
        try:
            while time.monotonic() - opened < seconds and not _abort.is_set():
                ev, data = self._cam.wait_for_event(200)
                if ev == gp.GP_EVENT_FILE_ADDED:
                    files.append((data.folder, data.name))
        finally:
            press(0)
        held = time.monotonic() - opened
        closed = time.monotonic()
        # The file is announced a second or two after the shutter closes;
        # allow as long again as the exposure in case the camera runs its own
        # dark frame (Long Exposure NR).
        while not files and time.monotonic() - closed < seconds + 60:
            ev, data = self._cam.wait_for_event(500)
            if ev == gp.GP_EVENT_FILE_ADDED:
                files.append((data.folder, data.name))
        if not files:
            raise CameraError(f'No frame came back from a {held:.0f}s bulb exposure.')
        if _abort.is_set():
            log.info(f'Bulb exposure ended early at {held:.0f}s by abort')
        return files, held


_session = Session()


def _capture(exposure, iso, prefix, output, snap=False, quality=None):
    """Take one frame. Called with _lock held. Returns (file, exposure, iso)."""
    errors = []
    bulb = exposure > 30.0
    if not bulb:
        matched_s, _ss, ss_label = _resolve_shutterspeed(exposure)
        if snap:
            exposure = next(t[0] for t in _SHUTTER_SPEEDS if t[2] == ss_label)
        elif not matched_s:
            req = f'1/{round(1/exposure)}s' if exposure < 1 else f'{exposure}s'
            errors.append(f'invalid shutter speed {req} (closest: {ss_label}s)')
    matched_i, iso_str, iso_label = _resolve_iso(iso)
    if not matched_i:
        errors.append(f'invalid ISO {iso} (closest: {iso_label})')
    if errors:
        raise ValueError('; '.join(errors))
    iso = int(iso_str)
    seconds = max(1, int(round(exposure))) if bulb else exposure

    _ensure_output_dir(output)
    _abort.clear()
    _session.note = None

    # Settings first. Nothing has been exposed yet, so if the session turns out
    # to be dead (camera switched off and on since the last frame) it is safe
    # to open a new one and try once more.
    for attempt in (1, 2):
        try:
            ss = _session.prepare(seconds, iso, bulb)
            break
        except gp.GPhoto2Error as e:
            _session.close(f'settings failed: {e}')
            if attempt == 2:
                raise CameraError(f'The camera stopped answering while its '
                                  f'settings were being changed ({e}).')
            log.warning('Session was dead; opening a new one')

    log.info(f'Exposing: shutterspeed={ss}{f" {seconds}s" if bulb else ""} iso={iso}'
             f'{f" quality={quality}" if quality else ""}')
    t0 = time.monotonic()
    previous_quality = None
    try:
        if quality:
            previous_quality = _session._get('imagequality')
            if previous_quality == quality:
                previous_quality = None
            else:
                _session._set('imagequality', quality)
        if bulb:
            files, held = _session.shoot_bulb(seconds)
            if _abort.is_set():
                seconds = round(held, 1)    # what the frame really got
        else:
            files = _session.shoot()
        saved = [_session._fetch(f, n, output, prefix, i + 1)
                 for i, (f, n) in enumerate(files)]
        # RAW+JPEG announces its second file here.
        for f, n in _session._drain():
            saved.append(_session._fetch(f, n, output, prefix, len(saved) + 1))
        _session._refresh_info()
    except gp.GPhoto2Error as e:
        _session.close(f'capture failed: {e}')
        raise CameraError(f'The camera failed during the exposure ({e}). '
                          f'It may be restarting.')
    finally:
        # Put the image quality back whatever happened, or every later frame
        # of the night arrives as RAW+JPEG.
        if previous_quality and _session.is_open():
            try:
                _session._set('imagequality', previous_quality)
            except (gp.GPhoto2Error, CameraError) as e:
                log.error(f'Could not put image quality back to {previous_quality}: {e}')
                _session.note = (f'Image quality is still "{quality}"; it could not be put back '
                                 f'to "{previous_quality}". Set it on the camera.')
    _session.last_used = time.monotonic()
    log.info(f'Frame done in {time.monotonic()-t0:.1f}s: {", ".join(os.path.basename(p) for p in saved)}')

    jpegs = [f for f in saved if f.lower().endswith(('.jpg', '.jpeg'))]
    return (jpegs[0] if jpegs else saved[0]), float(seconds), iso


def _idle_closer():
    """Close a session nobody has used for IDLE_CLOSE_S."""
    while True:
        time.sleep(5)
        if not _session.is_open() or time.monotonic() - _session.last_used < IDLE_CLOSE_S:
            continue
        if _lock.acquire(blocking=False):
            try:
                if _session.is_open() and time.monotonic() - _session.last_used >= IDLE_CLOSE_S:
                    _session.close(f'idle {IDLE_CLOSE_S:.0f}s')
            finally:
                _lock.release()


# ── Preview extraction ────────────────────────────────────────────────────────

def _extract_preview(raw_path):
    """Extract embedded JPEG preview from a RAW file using exiftool.
    Sony ARW files always contain a full-res embedded JPEG preview.
    Returns preview_path on success, None on failure.
    """
    preview_path = os.path.splitext(raw_path)[0] + '_preview.jpg'
    try:
        r = subprocess.run(
            ['exiftool', '-b', '-PreviewImage', raw_path],
            capture_output=True, timeout=15
        )
        if r.returncode == 0 and r.stdout:
            with open(preview_path, 'wb') as f:
                f.write(r.stdout)
            log.info(f'Preview extracted: {preview_path} ({len(r.stdout)//1024}kB)')
            return preview_path
    except Exception as e:
        log.warning(f'Preview extraction failed: {e}')
    return None


# ── The Pi itself: clock and power ────────────────────────────────────────────
# This container is privileged, so it is the one place that can do these.

def _clock_synchronised():
    """True if the kernel says the clock is disciplined (NTP has synced)."""
    import ctypes
    try:
        buf = ctypes.create_string_buffer(512)      # struct timex, modes = 0: read only
        return ctypes.CDLL('libc.so.6', use_errno=True).adjtimex(buf) != 5   # 5 = TIME_ERROR
    except Exception as e:
        log.warning(f'adjtimex: {e}')
        return True     # if in doubt, leave the clock alone


def _set_clock(epoch, force=False):
    try:
        epoch = float(epoch)
    except (TypeError, ValueError):
        return {'ok': False, 'error': 'epoch must be a number of seconds'}
    if epoch < 1767225600:      # 2026-01-01: an obviously wrong phone
        return {'ok': False, 'error': 'that time is before 2026'}
    was = time.time()
    fmt = lambda t: time.strftime('%Y-%m-%d %H:%M', time.localtime(t))
    if _clock_synchronised() and not force:
        return {'ok': True, 'changed': False, 'reason': 'already synchronised from the internet'}
    if abs(epoch - was) < 30 and not force:
        return {'ok': True, 'changed': False, 'reason': 'already within 30 s'}
    try:
        time.clock_settime(time.CLOCK_REALTIME, epoch)
    except OSError as e:
        return {'ok': False, 'error': f'not allowed to set the clock ({e})'}
    log.warning(f'Clock set from {fmt(was)} to {fmt(epoch)}')
    return {'ok': True, 'changed': True, 'was': fmt(was), 'now': fmt(epoch)}


def _power(action):
    """Close the camera session, then shut down or restart the host cleanly.

    Runs systemctl in the host's namespaces, which needs `pid: host` on this
    container. A clean shutdown is what saves the clock for the next boot and
    keeps the SD card from being cut off mid-write.
    """
    if action not in ('shutdown', 'reboot'):
        return {'ok': False, 'error': 'action must be shutdown or reboot'}
    if not shutil.which('nsenter'):
        return {'ok': False, 'error': 'nsenter is not in the image'}
    try:
        host_init = open('/proc/1/comm').read().strip()
    except OSError:
        host_init = '?'
    if host_init != 'systemd':
        return {'ok': False, 'error': ("this container cannot see the Pi's own processes "
                                       "(docker-compose.yml needs pid: host for indiserver)")}
    if not _lock.acquire(timeout=45):
        return {'ok': False, 'error': 'an exposure is still running'}
    try:
        _session.close(f'{action} requested')
    finally:
        _lock.release()
    verb = 'poweroff' if action == 'shutdown' else 'reboot'
    log.warning(f'{action} requested: systemctl {verb}')
    r = subprocess.run(['nsenter', '-t', '1', '-m', '-u', '-i', '-n', '-p', '--',
                        'systemctl', verb], capture_output=True, text=True, timeout=30)
    if r.returncode != 0:
        return {'ok': False, 'error': (r.stderr or r.stdout).strip()[:200]}
    return {'ok': True}


# ── HTTP handler ──────────────────────────────────────────────────────────────

def _camera_report():
    """What is known, without waiting on a capture in progress."""
    report = dict(_session.info)
    if _lock.acquire(blocking=False):
        try:
            report['busy'] = False
            try:
                report['present'] = bool(Session.detect())
            except gp.GPhoto2Error:
                report['present'] = None
        finally:
            _lock.release()
    else:
        report['busy'] = True
        report['present'] = True
    return report


def _battery():
    """Battery level. Opens a session if there is none; cached while busy."""
    if not _lock.acquire(timeout=1):
        return {'ok': True, 'level': _session.info.get('battery'), 'cached': True}
    try:
        try:
            _session.open()
            _session._refresh_info()
            _session.last_used = time.monotonic()
        except gp.GPhoto2Error as e:
            _session.close(f'battery read failed: {e}')
            return {'ok': False, 'error': f'The camera did not answer ({e}).'}
        except CameraError as e:
            return {'ok': False, 'error': str(e)}
        return {'ok': True, 'level': _session.info.get('battery'), 'cached': False}
    finally:
        _lock.release()


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        log.debug(f'HTTP {fmt % args}')

    def do_GET(self):
        if self.path == '/health':
            self._respond(200, {'ok': True})
        elif self.path == '/camera':
            self._respond(200, dict(_camera_report(), ok=True))
        elif self.path == '/battery':
            self._respond(200, _battery())
        elif self.path == '/speeds':
            self._respond(200, {'speeds': [t[2] for t in _SHUTTER_SPEEDS]})
        elif self.path == '/isos':
            self._respond(200, {'isos': [t[0] for t in _ISO_VALUES]})
        else:
            self._respond(404, {'ok': False, 'error': 'not found'})

    def do_POST(self):
        length = int(self.headers.get('Content-Length', 0))
        try:
            data = json.loads(self.rfile.read(length) or b'{}')
        except Exception:
            self._respond(400, {'ok': False, 'error': 'bad JSON'})
            return

        if self.path == '/abort':
            _abort.set()
            self._respond(200, {'ok': True})
            return
        if self.path == '/time':
            self._respond(200, _set_clock(data.get('epoch'), bool(data.get('force'))))
            return
        if self.path == '/power':
            self._respond(200, _power(str(data.get('action', '')).lower()))
            return
        if self.path != '/capture':
            self._respond(404, {'ok': False, 'error': 'not found'})
            return

        with _lock:
            try:
                file_path, exposure, iso = _capture(
                    float(data['exposure']), int(data['iso']), data['prefix'],
                    data.get('output', '/shots'), bool(data.get('snap')),
                    data.get('quality') or None)
                preview_path = None
                if not file_path.lower().endswith(('.jpg', '.jpeg')):
                    preview_path = _extract_preview(file_path)
                _session.info['last_error'] = None
                self._respond(200, {'ok': True, 'file': file_path, 'preview': preview_path,
                                    'exposure': exposure, 'iso': iso,
                                    'battery': _session.info.get('battery'),
                                    'note': _session.note})
            except Exception as e:
                log.error(f'Capture error: {e}')
                _session.info['last_error'] = str(e)
                # A request that is wrong in itself (no such shutter speed) is
                # 'fatal': asking again cannot help. Anything to do with the
                # camera's state may clear, and is worth another frame.
                fatal = isinstance(e, (ValueError, KeyError, TypeError))
                self._respond(200, {'ok': False, 'error': str(e), 'fatal': fatal})

    def _respond(self, code, payload):
        body = json.dumps(payload).encode()
        try:
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass   # the caller gave up waiting; the frame is on disk regardless


def _shutdown(signum, _frame):
    """Leave the camera with its session closed, not cut off mid-sentence."""
    log.info(f'Signal {signum}: closing the camera session')
    _abort.set()
    if _lock.acquire(timeout=8):
        try:
            _session.close('service stopping')
        finally:
            _lock.release()
    else:
        log.warning('An exposure is still running; stopping without closing the session')
    os._exit(0)


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    threading.Thread(target=_idle_closer, daemon=True).start()
    server = ThreadingHTTPServer(('', SERVICE_PORT), _Handler)
    server.daemon_threads = True
    log.info(f'Capture service listening on :{SERVICE_PORT}')
    server.serve_forever()
