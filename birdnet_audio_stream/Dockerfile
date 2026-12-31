# syntax=docker/dockerfile:1
ARG BUILD_FROM=ghcr.io/home-assistant/base:3.25
FROM ${BUILD_FROM}

ARG BUILD_VERSION
ENV ADDON_VERSION=${BUILD_VERSION}

LABEL \
    org.opencontainers.image.title="BirdNET Audio Stream" \
    org.opencontainers.image.description="Stream ALSA microphone audio over RTSP for BirdNET using go2rtc" \
    org.opencontainers.image.source="https://github.com/bakerkj/hass-apps" \
    org.opencontainers.image.licenses="MIT"

RUN --mount=type=cache,target=/var/cache/apk set -eux; \
    apk add \
        alsa-lib=1.2.16.1-r0 \
        alsa-plugins-pulse=1.2.12-r3 \
        alsa-utils=1.2.16-r0 \
        ffmpeg=9.1-r0 \
        go2rtc=1.10.0-r0

COPY LICENSE.md /LICENSE
COPY run.sh /run.sh
RUN chmod +x /run.sh

CMD ["/run.sh"]
