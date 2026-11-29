#!/usr/bin/env bash
# mqtt-bridge smoke tests — run after redeployment to verify all commands work
# Usage: ./test_mqtt.sh [mqtt_host]
set -euo pipefail

HOST="${1:-127.0.0.1}"
PUB="docker exec astrophoto-mosquitto mosquitto_pub -h $HOST"
PASS=0
FAIL=0

SUB_FILE=$(mktemp)
docker exec astrophoto-mosquitto mosquitto_sub -h "$HOST" -t 'astrophoto/#' -v -W 55 > "$SUB_FILE" 2>&1 &
SUB_PID=$!
sleep 0.8

pub() { $PUB -t "astrophoto/$1" -m "$2"; sleep 1.2; }

check() {
  local desc="$1" pattern="$2"
  if grep -qF "$pattern" "$SUB_FILE"; then
    echo "  PASS  $desc"
    PASS=$((PASS + 1))
  else
    echo "  FAIL  $desc  (expected: $pattern)"
    FAIL=$((FAIL + 1))
  fi
}

echo ""
echo "=== astrophoto mqtt-bridge smoke tests ==="
echo ""

echo "--- Queries ---"
pub query/camera '{}'
pub query/profile '{}'
pub query/status '{}'
pub query/profiles '{}'

echo "--- Profile set ---"
pub command/profile/set '{"exposure": 30, "iso": 1600, "frames": 10}'
pub query/profile '{}'

echo "--- Defaults ---"
pub command/defaults/set '{"exposure": 5.0, "iso": 800, "frames": 2}'
pub command/defaults/load '{}'
pub query/profile '{}'

echo "--- Named profiles ---"
pub command/profile/set '{"exposure": 120, "iso": 3200, "frames": 30}'
pub command/profile/save '{"name": "_test_nebula"}'
pub command/profile/set '{"exposure": 0.002, "iso": 100, "frames": 5}'
pub command/profile/save '{"name": "_test_moon"}'
pub command/profile/add '{"name": "_test_lapse", "interval": 6, "duration": 60, "iso_start": 100, "iso_end": 800}'
pub query/profiles '{}'
pub command/profile/load '{"name": "_test_nebula"}'
pub query/profile '{}'

echo "--- Refusals (no camera needed) ---"
pub command/capture '{"duration": 60}'
pub command/capture '{"interval": 6}'
pub command/camera '{"camera": "nosuchcamera"}'

echo "--- Cleanup ---"
pub command/profile/delete '{"name": "_test_nebula"}'
pub command/profile/delete '{"name": "_test_moon"}'
pub command/profile/delete '{"name": "_test_lapse"}'
pub command/defaults/set '{"exposure": 0.01, "iso": 400, "frames": 1}'
pub command/defaults/load '{}'

sleep 1
kill "$SUB_PID" 2>/dev/null; wait "$SUB_PID" 2>/dev/null || true

echo ""
echo "--- Results ---"
check "query/camera → event/camera"       '"camera": "a6400"'
check "event/camera has resolution"       '"resolution":'
check "event/camera has profile field"    '"profile": {'
check "query/profile → event/profile"     'event/profile'
check "query/status → status"             '"state": "idle"'
check "status has profile field"          '"profile": {'
check "query/profiles → event/profiles"   'event/profiles'
check "profiles list has the built-ins"   '"timelapse-sunset"'
check "profile/set exposure"              '"exposure": 30'
check "profile/set iso"                   '"iso": 1600'
check "profile/set frames"                '"frames": 10'
check "defaults/set persists"             '"exposure": 5.0'
check "defaults/load resets profile"      '"source": "defaults"'
check "defaults/load new values"          '"exposure": 5.0, "iso": 800'
check "profile/save nebula"               'Profile *_test_nebula* saved'
check "profile/save moon"                 'Profile *_test_moon* saved'
check "profile/add lapse"                 'Profile *_test_lapse* saved'
check "profiles list has the saved ones"  '"custom": ["_test_lapse", "_test_moon", "_test_nebula"]'
check "profile/load makes it active"      '"action": "loaded", "name": "_test_nebula"'
check "profile after profile/load"        '"exposure": 120, "iso": 3200'
check "duration without interval refused" 'duration given without interval'
check "interval without an end refused"   'interval given without frames or duration'
check "unknown camera refused"            'Unknown camera: nosuchcamera'
check "profile/delete nebula"             'Profile *_test_nebula* deleted'
check "profile/delete moon"               'Profile *_test_moon* deleted'
check "profile/delete lapse"              'Profile *_test_lapse* deleted'

echo ""
echo "=== $PASS passed, $FAIL failed ==="
rm -f "$SUB_FILE"
[ "$FAIL" -eq 0 ]
