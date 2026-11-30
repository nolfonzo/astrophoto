#!/usr/bin/env python3
"""test_bridge.py - the bridge's own logic, with no camera, broker or Pi.

    python3 test_bridge.py

The capture service is replaced by a stub that writes a small file per frame,
MQTT by a list. Covers what test_mqtt.sh and test_camera.sh cannot: the run
loop, ramps, the failed-frame policy, abort, pruning, deleting, frame lookup
and malformed input. Needs only python3 and paho-mqtt.
"""
import importlib.util, json, os, sys, tempfile, threading, time

tmp = tempfile.mkdtemp(prefix='bridge-test-')
shots, config = os.path.join(tmp, 'shots'), os.path.join(tmp, 'config')
os.makedirs(shots); os.makedirs(config)
os.environ.update(SHOTS_DIR=shots, PROFILE_FILE=f'{config}/profile.json',
                  PROFILES_FILE=f'{config}/profiles.json',
                  SHARED_PROFILES_FILE=f'{config}/shared-profiles.json',
                  SHOTS_KEEP='20', MIN_FREE_GB='0')
here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('bridge', os.path.join(here, 'mqtt-bridge', 'mqtt_bridge.py'))
b = importlib.util.module_from_spec(spec); spec.loader.exec_module(b)
b.log.setLevel(100)

events = []
def fake_pub(subtopic, payload):
    if subtopic == 'status':
        b._last_status = dict(payload)
    events.append((subtopic, payload))
b.pub = fake_pub
b.load_profile()

_sleep = time.sleep          # the real one; the bridge's copy is shortened below
calls, fail_on, frame_secs = [], set(), [0.0]
try:
    from PIL import Image, ImageDraw
except ImportError:
    Image = None

def fake_capture(output, prefix, iso, exposure, snap=False, quality=None):
    calls.append({'prefix': prefix, 'iso': iso, 'exposure': exposure, 'snap': snap, 'quality': quality})
    _sleep(frame_secs[0])
    if len(calls) in fail_on:
        return {'ok': False, 'error': 'stub says no'}
    path = os.path.join(output, f'{prefix}_1.ARW')
    open(path, 'w').write('raw')
    if quality and Image:
        # what the camera sends for RAW+JPEG: a full-size JPEG, here black with
        # one bright "star" three quarters of the way across
        im = Image.new('RGB', (6000, 4000)); ImageDraw.Draw(im).ellipse((4480, 980, 4520, 1020), fill='white')
        jpg = os.path.join(output, f'{prefix}_2.JPG'); im.save(jpg)
        return {'ok': True, 'file': jpg, 'preview': None, 'exposure': exposure, 'iso': iso, 'battery': '80%'}
    open(path[:-4] + '_preview.jpg', 'w').write('jpg')
    return {'ok': True, 'file': path, 'preview': path[:-4] + '_preview.jpg',
            'exposure': exposure, 'iso': iso, 'battery': '80%'}
b.capture_one_frame = fake_capture
b._abort_exposure = lambda: None
b.time.sleep = lambda s: _sleep(min(s, 0.01))     # the 3 s retry pause

class Msg:
    def __init__(self, topic, payload):
        self.topic = f'{b.MQTT_PREFIX}/{topic}'
        self.payload = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
def send(topic, payload=None):
    b.on_message(None, None, Msg(topic, b'' if payload is None else payload))
def wait_idle(limit=20):
    t0 = time.monotonic()
    while b.run_alive() and time.monotonic() - t0 < limit:
        _sleep(0.02)
    return not b.run_alive()
def reset():
    wait_idle(); events.clear(); calls.clear(); fail_on.clear(); frame_secs[0] = 0.0
    for f in os.listdir(shots): os.remove(os.path.join(shots, f))
def said(kind, text=''):
    return [p for k, p in events if k == kind and text in json.dumps(p)]

passed = failed = 0
def check(name, cond, detail=''):
    global passed, failed
    if cond: passed += 1; print(f'  PASS  {name}')
    else: failed += 1; print(f'  FAIL  {name}\n        {detail}')

print('--- a run ---')
reset(); send('command/capture', {'frames': 3, 'exposure': 1, 'iso': 400}); wait_idle()
check('burst of 3 takes 3 frames', len(calls) == 3, calls)
check('and completes', len(said('event/complete')) == 1, events[-3:])
check('rig is idle afterwards', not b._capturing and events[-1] == ('status', {'state': 'idle', 'camera': 'a6400'}), events[-1])
check('each frame has a sidecar', len([f for f in os.listdir(shots) if f.endswith('.json')]) == 3)

print('--- ramps ---')
reset(); send('command/capture', {'frames': 6, 'interval': 0.01, 'iso_start': 100, 'iso_end': 3200,
                                  'exposure_start': 0.5, 'exposure_end': 4, 'ramp_duration': 0.04}); wait_idle()
check('ISO ramp snaps to real stops, then holds', [c['iso'] for c in calls] == [100, 320, 1000, 3200, 3200, 3200], [c['iso'] for c in calls])
check('exposure ramps and holds', [round(c['exposure'], 2) for c in calls] == [0.5, 1.0, 2.0, 4.0, 4.0, 4.0], [c['exposure'] for c in calls])
check('ramp frames ask for snapping', all(c['snap'] for c in calls))
reset(); send('command/capture', {'frames': 1, 'exposure': 1, 'iso': 400}); wait_idle()
check('a typed exposure is not snapped', calls and calls[0]['snap'] is False, calls)

print('--- failed frames ---')
reset(); fail_on.update({2, 3}); send('command/capture', {'frames': 4, 'interval': 0.01, 'exposure': 1, 'iso': 400}); wait_idle()
check('a frame that fails twice is skipped, the run goes on', len(said('event/complete')) == 1 and len(said('event/info', 'carrying on')) == 1, events)
check('the summary counts it', said('event/complete') and said('event/complete')[0].get('frames_failed') == 1)
reset(); fail_on.update(range(1, 50)); send('command/capture', {'frames': 10, 'interval': 0.01, 'exposure': 1, 'iso': 400}); wait_idle()
check('three failed frames in a row stop the run', len(calls) == 6 and len(said('event/error', 'after 3 failed frames')) == 1, (len(calls), said('event/error')))
check('with the real reason', 'stub says no' in json.dumps(said('event/error')))
reset(); fail_on.update({1, 2}); send('command/capture', {'frames': 1, 'exposure': 1, 'iso': 400}); wait_idle()
check('a single shot that fails says why and stops', len(said('event/error', 'No frame taken: stub says no')) == 1 and not said('event/complete'), events)
check('rig is idle after a failure', not b._capturing and not b.run_alive())

print('--- refusals ---')
reset(); send('command/capture', {'profile': 'timelapse-sunsett'}); wait_idle()
check('a mistyped profile takes no frame', len(calls) == 0 and said('event/error', 'Unknown profile'), (calls, events))
reset(); send('command/capture', {'exposure': 'abc'}); wait_idle()
check('a non-number is refused by name', len(calls) == 0 and said('event/error', 'exposure=abc is not a number'), events)
reset(); send('command/capture', {'exposure': '1/100', 'iso': '400'}); wait_idle()
check('"1/100" is read as a shutter speed', calls and abs(calls[0]['exposure'] - 0.01) < 1e-9, calls)
reset(); send('command/capture', b'5'); wait_idle()
check('a payload that is not an object is refused', len(calls) == 0 and said('event/error', 'JSON object'), events)
check('and does not jam the rig', not b._capturing and not b.run_alive())
reset(); send('command/capture', {'interval': 6}); wait_idle()
check('half a timelapse is refused', len(calls) == 0 and said('event/error', 'interval given without'), events)

reset(); frame_secs[0] = 0.05
send('command/capture', {'profile': 'indoor', 'interval': 30, 'duration': 7200}); _sleep(0.2)
check("a typed duration beats the profile's frames=1", said('event/info', '240 frames'), events[:2])
send('command/abort'); wait_idle()
reset(); send('command/capture', {'profile': 'timelapse-night-sky', 'frames': 2, 'interval': 0.01}); wait_idle()
check("typed frames beat the profile's duration", len(calls) == 2, len(calls))

print('--- messages, clock, power ---')
reset(); send('command/capture', {'frames': 20, 'interval': 0.02, 'exposure': 1, 'iso': 400}); wait_idle()
check('a 20-frame timelapse sends one progress line, not twenty', len(said('event/info', 'to go')) == 1, said('event/info'))
service_calls = []
b._service = lambda path, payload=None, timeout=10: (service_calls.append((path, payload)) or
             {'ok': True, 'changed': True, 'was': '2026-08-20 09:00', 'now': '2026-11-30 21:00'})
reset(); send('command/time', {'epoch': 1796000000}); _sleep(0.2)
check("the phone's time is passed to the capture service", service_calls and service_calls[0] == ('/time', {'epoch': 1796000000, 'force': False}), service_calls)
check('and a changed clock is announced', said('event/info', 'set to 2026-11-30 21:00'), events)
reset(); service_calls.clear(); frame_secs[0] = 0.3
send('command/capture', {'frames': 5, 'exposure': 1, 'iso': 400}); _sleep(0.05)
send('command/power', {'action': 'shutdown'}); _sleep(0.1)
check('shutdown is refused while a run is going', said('event/error', 'Abort it before a shutdown') and not service_calls, (events[-2:], service_calls))
send('command/abort'); wait_idle()
reset(); service_calls.clear(); send('command/power', {'action': 'reboot'}); _sleep(1.3)
check('reboot when idle reaches the capture service', ('/power', {'action': 'reboot'}) in service_calls, service_calls)
reset(); send('command/power', {'action': 'explode'})
check('an unknown power action is refused', said('event/error', 'shutdown or reboot'))

print('--- focus check ---')
reset(); send('command/capture', {'profile': 'focus-check', 'focus': True}); wait_idle()
check('a focus check asks the camera for a full-size JPEG', calls and calls[0]['quality'] == b.FOCUS_QUALITY, calls)
reset(); send('command/capture', {'frames': 1, 'exposure': 1, 'iso': 400}); wait_idle()
check('an ordinary frame does not', calls and calls[0]['quality'] is None, calls)
if Image:
    reset(); send('command/capture', {'profile': 'focus-check', 'focus': True}); wait_idle()
    pv = said('event/preview')
    crop = pv and pv[0]['path']
    check('the picture sent is the crop', bool(crop) and crop.endswith('_focus.jpg') and os.path.exists(crop), pv)
    check('at full size, 1280 x 960', bool(crop) and Image.open(crop).size == (1280, 960))
    check('taken around the brightest point', bool(crop) and max(Image.open(crop).convert('L').getdata()) > 200)
    check('with a sharpness number', said('event/info', 'sharpness') and said('event/info', '75% across, 25% down'), said('event/info'))
else:
    print('  SKIP  the crop itself (needs Pillow; run this file in the bridge image to cover it)')

print('--- abort ---')
reset(); frame_secs[0] = 0.4
send('command/capture', {'frames': 50, 'interval': 0.01, 'exposure': 1, 'iso': 400}); _sleep(0.1)
send('query/status')
st = said('status', '"total": 50')
check('status during a run carries frame and total', bool(st), events[-2:])
send('command/abort'); _sleep(0.05)
send('command/capture', {'frames': 3, 'exposure': 2, 'iso': 800})
check('a new run is refused while the old one finishes its frame', said('event/error', 'still finishing'), events[-3:])
wait_idle()
check('the aborted run stops', len(said('event/aborted')) == 1 and len(calls) <= 2, (len(calls), said('event/aborted')))
check('and only one run ever touched the camera', all(c['exposure'] == 1 for c in calls), calls)

print('--- profiles ---')
reset(); send('command/profile/add', {'name': 'bad', 'exposure': 'abc'})
check('a profile with a non-number is not saved', said('event/error', 'not a number') and 'bad' not in b.load_profiles(), events)
send('command/profile/add', {'name': 'fast', 'exposure': '1/500', 'iso': 100, 'frames': 1})
check('"1/500" is saved as a number', b.load_profiles().get('fast', {}).get('exposure') == 0.002, b.load_profiles().get('fast'))
json.dump({'broken': {'exposure': 'abc'}}, open(f'{config}/shared-profiles.json', 'w'))
events.clear(); send('query/profiles')
pl = said('event/profiles')
check('one unreadable profile does not hide the list', pl and 'timelapse-sunset' in pl[0]['profiles'] and 'unreadable' in pl[0]['profiles']['broken'], events)
os.remove(f'{config}/shared-profiles.json')
send('command/profile/add', {'name': 'timelapse-stars', 'exposure': 5, 'iso': 100, 'frames': 1})
send('command/profile/delete', {'name': 'timelapse-stars'})
check('deleting a saved copy brings the built-in back', b.load_profiles()['timelapse-stars'].get('exposure') == 20, b.load_profiles()['timelapse-stars'])
events.clear(); send('command/profile/delete', {'name': 'timelapse-stars'})
check('a built-in itself cannot be deleted', said('event/error', 'Cannot delete built-in'))
reset(); send('command/profile/load', {'name': 'timelapse-golden-hour'}); frame_secs[0] = 0.05
send('command/capture', {}); _sleep(0.3); send('command/abort'); wait_idle()
check('a loaded timelapse profile runs on a bare capture', said('event/info', '720 frames'), events[:3])
send('command/defaults/load')

print('--- files ---')
def frame(day, hhmmss, n, run=None):
    base = os.path.join(shots, f'frame_{day}_{run or hhmmss}_{n:04d}_1')
    for ext in ('.ARW', '_preview.jpg', '.json'): open(base + ext, 'w').write('x')
    return base
reset()
for n in range(1, 16): frame('20261129', '210000', n)          # night 20261130
for n in range(1, 16): frame('20261130', '213000', n)          # night 20261201
open(os.path.join(shots, 'IMG_0001.ARW'), 'w').write('stray')
b._prune_shots(shots, keep_session='20261201')
left = sorted(f for f in os.listdir(shots) if f.endswith('.ARW'))
check('prune keeps the run that just finished, even beside a stray file',
      sum('20261130_213000' in f for f in left) == 15, left)
check('prune removes the older night', sum('20261129' in f for f in left) == 0, left)
check('prune leaves a file it cannot date alone', 'IMG_0001.ARW' in left, left)
check('prune says what it deleted', said('event/info', 'deleted the night'), events)
reset(); keep = b.SHOTS_KEEP; b.SHOTS_KEEP = 0
for n in range(1, 31): frame('20261129', '210000', n)
for n in range(1, 31): frame('20261130', '213000', n)
b._prune_shots(shots, keep_session='20261201')
check('with SHOTS_KEEP=0 nothing is ever deleted automatically', len([f for f in os.listdir(shots) if f.endswith('.ARW')]) == 60)
b.SHOTS_KEEP = keep
reset(); frame('20261130', '213000', 5)
check('a frame is found by its raw file, not its sidecar', str(b.find_frame_by_id('213000_5')).endswith('.ARW'), b.find_frame_by_id('213000_5'))
outside = os.path.join(config, 'keep.json'); open(outside, 'w').write('{}')
send('command/delete', {'files': ['../config/keep.json', 'frame_20261130_213000_0005_1.ARW']})
check('delete cannot reach outside the shots folder', os.path.exists(outside))
check('delete removes the named frame', not any(f.endswith('.ARW') for f in os.listdir(shots)), os.listdir(shots))
b.write_json(f'{config}/t.json', {'a': 1})
check('settings files are written whole', json.load(open(f'{config}/t.json')) == {'a': 1} and not os.path.exists(f'{config}/t.json.tmp'))

print(f'\n=== {passed} passed, {failed} failed ===')
import shutil; shutil.rmtree(tmp, ignore_errors=True)
sys.exit(1 if failed else 0)
