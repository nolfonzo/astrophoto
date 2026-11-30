#!/bin/bash
# try_capture_build.sh - prove a new capture image on the camera before it
# replaces the running one.
#
# Run on the Pi, from the repo, with the camera attached, on, on M, in PC
# Remote, and no run in progress. It builds indiserver/ as a throwaway image,
# starts it on port 7626 beside the live service (which keeps port 7625),
# runs test_camera.sh against it, and removes the container and image again.
# Nothing that is running is changed.
#
#   bash try_capture_build.sh            the full camera test, about 5 minutes
#   bash try_capture_build.sh --quick    without the long exposures
set -u
cd "$(dirname "$0")"
IMG=astro-capture-try
NAME=capture-try
PORT=7626

busy=$(curl -s -m 5 localhost:7625/camera | grep -c '"busy": true')
if [ "$busy" = 1 ]; then
  echo "The live service is in the middle of a frame. Wait for the run to end."; exit 1
fi

echo "=== building $IMG from indiserver/ ==="
docker build -t "$IMG" indiserver || { echo "The build failed. Nothing was changed."; exit 1; }

docker rm -f "$NAME" >/dev/null 2>&1
docker run -d --name "$NAME" --privileged --network host \
  -e CAPTURE_SERVICE_PORT=$PORT -e TZ="${TZ:-Australia/Sydney}" \
  -v /dev/bus/usb:/dev/bus/usb -v "$PWD/shots:/shots" "$IMG" >/dev/null \
  || { echo "The new image would not start."; exit 1; }
sleep 3

CAPTURE_SERVICE_PORT=$PORT CAPTURE_CONTAINER=$NAME bash test_camera.sh "$@"
rc=$?

docker rm -f "$NAME" >/dev/null 2>&1
docker rmi "$IMG" >/dev/null 2>&1
echo
if [ $rc = 0 ]; then
  echo "The new build drives the camera correctly. To switch to it:"
  echo "    docker compose up -d --build && docker restart astrophoto-mqtt && bash test_camera.sh --quick"
else
  echo "The new build FAILED the camera test. The running service was not touched."
fi
exit $rc
