# The bridge: MQTT commands in, capture runs out. Pinned like the capture
# service: base image by digest, Python packages by version and checksum.
FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /requirements.txt

COPY mqtt_bridge.py /mqtt_bridge.py

CMD ["python", "-u", "/mqtt_bridge.py"]
