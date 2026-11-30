FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# Add INDI official PPA for up-to-date drivers (includes Sony gphoto fixes)
RUN apt-get update && apt-get install -y software-properties-common \
    && add-apt-repository -y ppa:mutlaqja/ppa \
    && apt-get update && apt-get install -y \
    indi-bin \
    indi-gphoto \
    indi-eqmod \
    gphoto2 \
    libgphoto2-dev \
    python3 \
    udev \
    libimage-exiftool-perl \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

# Added as its own layer, after the one above, on purpose. That layer takes
# libgphoto2 from the INDI PPA at whatever version is current on the day it is
# built, and the capture service is tested against the one a rig already has
# (pi4-astro-oz: 2.5.31+202602011137). A separate layer leaves it cached.
#   python3-gphoto2  the session the capture service holds open
#   uhubctl          USB power cycling, the last resort for a stuck camera
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-gphoto2 \
    uhubctl \
    && rm -rf /var/lib/apt/lists/*

# INDI server + capture service ports
EXPOSE 7624 7625

COPY entrypoint.sh /entrypoint.sh
COPY capture_service.py /capture_service.py
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
