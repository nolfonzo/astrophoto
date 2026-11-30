#!/bin/bash
# test_camera.sh - does this rig still drive the camera correctly?
#
# Run it on the Pi after anything that could change how the camera is driven:
# a rebuilt image, a new libgphoto2, a different camera body, a new Pi.
# It TAKES PICTURES (about 20, into shots/_camera_test, deleted afterwards)
# and needs the camera attached, switched on, on M, in PC Remote.
# It talks to the capture service directly, so nothing goes to Telegram.
#
#   bash test_camera.sh            about 4 minutes
#   bash test_camera.sh --quick    skips the long exposures, about 1 minute
#
# test_mqtt.sh is the other half: commands and profiles, no camera needed.

# To test a build before it replaces the running one, start it as a second
# container on another port with shots/ mounted, and point these at it:
#   CAPTURE_SERVICE_PORT=7626 CAPTURE_CONTAINER=capture-test bash test_camera.sh
PORT=${CAPTURE_SERVICE_PORT:-7625}
CONTAINER=${CAPTURE_CONTAINER:-indiserver}
URL=http://localhost:$PORT
OUT=/shots/_camera_test
HOST_OUT="$(cd "$(dirname "$0")" && pwd)/shots/_camera_test"
QUICK=0; [ "$1" = "--quick" ] && QUICK=1
PASS=0; FAIL=0; N=0

ok()   { PASS=$((PASS+1)); printf '  PASS  %s\n' "$1"; }
bad()  { FAIL=$((FAIL+1)); printf '  FAIL  %s\n        %s\n' "$1" "$2"; }

# shoot <exposure> <iso> [snap]  -> sets REPLY_JSON and SECS
shoot() {
  N=$((N+1))
  local snap=false; [ "$3" = snap ] && snap=true
  local body="{\"exposure\": $1, \"iso\": $2, \"prefix\": \"t_$(printf %04d $N)\", \"output\": \"$OUT\", \"snap\": $snap}"
  local t0=$(date +%s.%N)
  REPLY_JSON=$(curl -s -m 600 -X POST -d "$body" "$URL/capture")
  SECS=$(echo "$(date +%s.%N) $t0" | awk '{printf "%.1f", $1-$2}')
}
field()  { echo "$REPLY_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin).get('$1'))" 2>/dev/null; }
exif()   { docker exec "$CONTAINER" exiftool -s3 "-$2" "$1" 2>/dev/null; }
faster() { awk -v a="$1" -v b="$2" 'BEGIN{exit !(a<=b)}'; }

# Prints nothing if the kernel log cannot be read, so the check is skipped
# rather than passed without having looked.
usb_events() {
  local log
  log=$(sudo -n dmesg 2>/dev/null) || return
  echo "$log" | grep -c -E 'usb .*(USB disconnect|new (high|full)-speed USB device)'
}
USB0=$(usb_events)

echo "=== camera test against $URL (container $CONTAINER) ==="
docker exec "$CONTAINER" python3 -c "import gphoto2 as gp; print('    python-gphoto2', gp.__version__, ' libgphoto2', gp.gp_library_version(gp.GP_VERSION_SHORT)[0])" 2>/dev/null

cam=$(curl -s -m 10 "$URL/camera")
if echo "$cam" | grep -q '"present": true'; then ok "camera is on USB"
else bad "camera is on USB" "$cam"; echo "Nothing else can be tested."; exit 1; fi

bat=$(curl -s -m 90 "$URL/battery")
if echo "$bat" | grep -q '"ok": true'; then ok "session opens, battery reads $(echo "$bat" | python3 -c "import json,sys; print(json.load(sys.stdin)['level'])")"
else bad "session opens and battery reads" "$bat"; fi

echo "--- frames in one session ---"
shoot 0.05 100
[ "$(field ok)" = True ] && ok "first frame (${SECS}s)" || bad "first frame" "$REPLY_JSON"
for i in 2 3 4 5; do
  shoot 0.05 100
  if [ "$(field ok)" = True ] && faster "$SECS" 8; then ok "frame $i straight after the last (${SECS}s)"
  else bad "frame $i straight after the last, under 8s" "${SECS}s $REPLY_JSON"; fi
done

echo "--- settings ---"
shoot 0.05 800
f=$(field file)
[ "$(field ok)" = True ] && [ "$(exif "$f" ISO)" = 800 ] && ok "ISO change lands in the file (800, ${SECS}s)" || bad "ISO change lands in the file" "file says ISO $(exif "$f" ISO): $REPLY_JSON"
shoot 0.5347 800 snap
f=$(field file)
[ "$(field ok)" = True ] && [ "$(exif "$f" ExposureTime)" = 0.5 ] && ok "in-between speed is snapped for a ramp (0.5347 -> 0.5 s)" || bad "in-between speed is snapped" "file says $(exif "$f" ExposureTime): $REPLY_JSON"
shoot 0.5347 800
[ "$(field ok)" = False ] && [ "$(field fatal)" = True ] && ok "in-between speed is refused otherwise" || bad "in-between speed is refused otherwise" "$REPLY_JSON"
shoot 0.002 100
f=$(field file)
[ "$(field ok)" = True ] && [ "$(exif "$f" ExposureTime)" = 1/500 ] && ok "back to 1/500 at ISO 100 (${SECS}s)" || bad "back to 1/500" "file says $(exif "$f" ExposureTime): $REPLY_JSON"

echo "--- focus check: image quality for one frame only ---"
N=$((N+1))
REPLY_JSON=$(curl -s -m 120 -X POST -d "{\"exposure\": 0.0167, \"iso\": 1600, \"prefix\": \"t_$(printf %04d $N)\", \"output\": \"$OUT\", \"quality\": \"RAW+JPEG (Fine)\"}" "$URL/capture")
f=$(field file)
case "$f" in *.JPG|*.jpg) [ "$(exif "$f" ImageWidth)" -ge 5000 ] 2>/dev/null && ok "a full-size JPEG comes with the raw ($(exif "$f" ImageSize))" || bad "a full-size JPEG comes with the raw" "$(exif "$f" ImageSize) $REPLY_JSON" ;;
  *) bad "a full-size JPEG comes with the raw" "$REPLY_JSON" ;; esac
shoot 0.0167 1600
f=$(field file)
case "$f" in *.ARW|*.arw) ok "the next frame is raw only again" ;; *) bad "the next frame is raw only again" "$REPLY_JSON" ;; esac

if [ $QUICK = 0 ]; then
  echo "--- long exposures ---"
  shoot 30 100
  f=$(field file)
  [ "$(field ok)" = True ] && [ "$(exif "$f" ExposureTime)" = 30 ] && ok "30 s exposure (${SECS}s in all)" || bad "30 s exposure" "file says $(exif "$f" ExposureTime): $REPLY_JSON"
  shoot 35 100
  f=$(field file)
  [ "$(field ok)" = True ] && [ "$(exif "$f" ExposureTime)" = 35 ] && ok "35 s bulb exposure (${SECS}s in all)" || bad "35 s bulb exposure" "file says $(exif "$f" ExposureTime): $REPLY_JSON"
  ( sleep 25; curl -s -m 5 -X POST "$URL/abort" >/dev/null ) &
  shoot 120 100
  wait
  e=$(field exposure)
  if [ "$(field ok)" = True ] && faster "$e" 60; then ok "abort closes a 120 s bulb early (kept ${e}s)"
  else bad "abort closes a 120 s bulb early" "$REPLY_JSON"; fi
  shoot 0.05 100
  [ "$(field ok)" = True ] && ok "a normal frame after the long ones (${SECS}s)" || bad "a normal frame after the long ones" "$REPLY_JSON"
fi

echo "--- the camera stayed put ---"
USB1=$(usb_events)
if [ -z "$USB0" ] || [ -z "$USB1" ]; then echo "  SKIP  USB event count (needs passwordless sudo for dmesg)"
elif [ "$USB0" = "$USB1" ]; then ok "the camera did not drop off USB during the test"
else bad "the camera did not drop off USB" "$((USB1-USB0)) connect/disconnect events - it restarted"; fi
cyc=$(curl -s -m 10 "$URL/camera" | python3 -c "import json,sys; print(json.load(sys.stdin).get('usb_power_cycles'))")
echo "        USB power cycles since the service started: $cyc"

docker exec "$CONTAINER" rm -rf "$OUT" 2>/dev/null
echo
echo "=== $PASS passed, $FAIL failed ==="
[ $FAIL = 0 ]
