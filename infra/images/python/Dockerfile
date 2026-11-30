# PULSE services image (Tier B). Built offline: the site-packages directory is resolved and installed on the host
# for the image's platform (tools/images/build.sh: `uv pip install --target ... --python-platform`), because build
# containers here cannot reach the package index (ADR 0005).
ARG BASE=python:3.12.16-slim-bookworm
FROM ${BASE}
RUN useradd --uid 10001 --create-home pulse
COPY site-packages /opt/pulse/site
COPY lib /opt/pulse/lib
COPY app /opt/pulse/app
ENV PYTHONPATH=/opt/pulse/site:/opt/pulse/app/src \
    LD_LIBRARY_PATH=/opt/pulse/lib \
    PYTHONUNBUFFERED=1 \
    PULSE_PROFILE=kind
WORKDIR /opt/pulse/app
USER 10001
ENTRYPOINT ["python", "-m", "pulse.cli"]
