# The capture service: the only container that talks to the camera.
#
# Everything here is pinned, so the image a rig builds next year is the image
# that was tested:
#   - the base image by digest
#   - libgphoto2 inside the python-gphoto2 wheel, by version and checksum
#     (requirements.txt). The wheel carries its own libgphoto2 and camera
#     drivers; nothing is taken from the distribution.
#   - the Debian packages come from bookworm, a frozen release.
#
# To change any pin, see README "Changing what is pinned": build the new image
# beside the running one and run test_camera.sh against it first
# (try_capture_build.sh does both).
#
# History: until 2026-11-30 this image was built from Ubuntu 22.04 plus the
# INDI PPA, which silently stopped publishing for that release; a rebuild then
# gave a libgphoto2 on which the a6400 could not take long exposures.
FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1

ENV DEBIAN_FRONTEND=noninteractive PYTHONUNBUFFERED=1

#   uhubctl                 USB power switching, the last resort for a stuck camera
#   libimage-exiftool-perl  pulls the preview JPEG out of each raw frame
#   usbutils                lsusb, for the start-up log
#   util-linux              nsenter, for a clean shutdown of the Pi
RUN apt-get update && apt-get install -y --no-install-recommends \
    uhubctl \
    libimage-exiftool-perl \
    usbutils \
    util-linux \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /requirements.txt \
    && python3 -c "import gphoto2 as gp; print('python-gphoto2', gp.__version__, 'libgphoto2', gp.gp_library_version(gp.GP_VERSION_SHORT)[0])"

EXPOSE 7625

COPY entrypoint.sh /entrypoint.sh
COPY capture_service.py /capture_service.py
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
