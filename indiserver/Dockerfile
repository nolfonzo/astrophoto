# The capture service, on top of a base image that is known to drive the
# a6400 correctly. The base cannot be rebuilt from a recipe any more
# (Dockerfile.base says why), so it is named here and must exist locally:
#
#   docker load < astrophoto-indiserver-base-2026-08.tar.gz
#
# If it is missing this build fails, which is the point: the alternative is
# a build that succeeds with a library that cannot take long exposures.
ARG BASE_IMAGE=astrophoto-indiserver-base:2026-08
FROM ${BASE_IMAGE}

ENV DEBIAN_FRONTEND=noninteractive

#   python3-gphoto2  the session the capture service holds open. It comes from
#                    Ubuntu and uses the libgphoto2 already in the base.
#   uhubctl          USB power cycling, the last resort for a stuck camera
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-gphoto2 \
    uhubctl \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -c "import gphoto2 as gp; v = gp.gp_library_version(gp.GP_VERSION_SHORT)[0]; print('libgphoto2', v); assert not v.startswith('2.5.27'), 'stock libgphoto2 2.5.27: no Bulb on the a6400'"

EXPOSE 7624 7625

COPY entrypoint.sh /entrypoint.sh
COPY capture_service.py /capture_service.py
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
