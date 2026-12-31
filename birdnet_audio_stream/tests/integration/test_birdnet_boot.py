# Copyright (c) 2026 Kenneth Baker <bakerkj@umich.edu>
# All rights reserved.

"""End-to-end boot test for birdnet_audio_stream.

Exercises what matters when the HA base image rolls (and in particular
when apk brings a new ffmpeg or go2rtc major): the container boots, the
run.sh config handoff to go2rtc succeeds, the go2rtc API is reachable,
and the exact ffmpeg flag set the production run.sh uses still parses
cleanly against the apk-pinned ffmpeg.
"""

from __future__ import annotations

import time
import urllib.error
import urllib.request
from typing import Any

import pytest

pytestmark = [pytest.mark.e2e]


def _get(url: str, timeout: float = 2.0) -> tuple[int, str]:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return resp.status, resp.read().decode("utf-8", "replace")


def test_container_boots_and_renders_go2rtc_config(addon: Any) -> None:
    addon.wait_for_log("Generated go2rtc config:")
    addon.wait_for_log("Starting go2rtc")
    logs = addon.logs()
    assert "stream_name:         birdnet" in logs
    assert "codec:               opus" in logs


def test_go2rtc_api_responds_with_configured_stream(addon: Any) -> None:
    url = f"http://127.0.0.1:{addon.api_port}/api/streams"
    deadline = time.monotonic() + 10.0
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            status, body = _get(url)
            if status == 200 and "birdnet" in body:
                return
        except (OSError, urllib.error.URLError, TimeoutError) as e:
            last_err = e
        time.sleep(0.2)
    raise AssertionError(
        f"go2rtc /api/streams never served the configured stream;"
        f" last error={last_err}; logs:\n{addon.logs()[-2000:]}"
    )


def test_apk_pinned_ffmpeg_accepts_production_flags(addon: Any) -> None:
    """Run the full ffmpeg flag set from run.sh against a lavfi source.

    If a flag was renamed or removed in the current ffmpeg major (or if
    any encoder we rely on vanished), this call errors; a boot-only test
    wouldn't catch it because ffmpeg is lazy-spawned by go2rtc.
    """
    out = addon.exec(
        "ffmpeg",
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-fflags",
        "nobuffer",
        "-flags",
        "low_delay",
        "-f",
        "lavfi",
        "-i",
        "anullsrc=r=48000:cl=mono",
        "-t",
        "0.2",
        "-vn",
        "-af",
        "volume=1.5",
        "-ac",
        "1",
        "-ar",
        "48000",
        "-c:a",
        "libopus",
        "-f",
        "null",
        "-",
    )
    assert "Error" not in out, out


def test_apk_pinned_binaries_report_versions(addon: Any) -> None:
    ffmpeg_v = addon.exec("ffmpeg", "-version")
    assert ffmpeg_v.startswith("ffmpeg version "), ffmpeg_v[:200]
    go2rtc_v = addon.exec("go2rtc", "-version", check=False)
    assert "go2rtc" in go2rtc_v.lower(), go2rtc_v[:200]
