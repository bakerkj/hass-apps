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

import re
import shlex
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


_SHELL_SUBS = {
    "${FFMPEG_LOG_LEVEL}": "error",
    "${CHANNELS}": "1",
    "${SAMPLE_RATE}": "48000",
    "${FFMPEG_VOLUME}": "1.5",
}


def _extract_input_template(run_sh: str, branch: str) -> str:
    """Pull one case branch's INPUT_TEMPLATE verbatim from run.sh.

    Reads what the addon actually ships rather than a hand-copy, so a
    regression in the flag order (e.g. the ffmpeg 9 ``-thread_queue_size``
    break this PR fixes) shows up here even if the test wasn't updated.
    """
    m = re.search(
        rf'^\s*{re.escape(branch)}\)\s*\n\s*INPUT_TEMPLATE="([^"]+)"',
        run_sh,
        re.MULTILINE,
    )
    assert m, f"could not find {branch}) INPUT_TEMPLATE in run.sh"
    return m.group(1)


def _render_input_template(tpl: str) -> list[str]:
    rendered = tpl
    for shell_var, val in _SHELL_SUBS.items():
        rendered = rendered.replace(shell_var, val)
    # CI has no sound card: lavfi's anullsrc stands in for the device. The
    # alsa / pulse demuxer-specific options (-channels, -sample_rate) aren't
    # accepted by lavfi — strip them along with the format swap. The output
    # side's -ar / -ac still exercise the sample-rate conversion path.
    rendered = re.sub(r"\s*-f\s+(alsa|pulse)\b", " -f lavfi", rendered)
    rendered = re.sub(r"\s*-channels\s+\S+", "", rendered)
    rendered = re.sub(r"\s*-sample_rate\s+\S+", "", rendered)
    rendered = rendered.replace("{input}", "anullsrc=r=48000:cl=mono")
    return shlex.split(rendered)


@pytest.mark.parametrize("branch", ["alsa", "pulse"])
def test_production_input_template_parses_in_apk_pinned_ffmpeg(
    addon: Any, branch: str
) -> None:
    """Evaluate the real INPUT_TEMPLATE from run.sh against ffmpeg in the image.

    The lavfi input swap keeps CI sound-card-free; everything else is
    exactly what deploys. ``exec(check=True)`` raises CalledProcessError
    if ffmpeg rejects any flag, so no extra stdout check is needed.
    """
    run_sh = addon.exec("cat", "/run.sh")
    input_args = _render_input_template(_extract_input_template(run_sh, branch))
    addon.exec(
        "ffmpeg",
        "-nostdin",
        "-hide_banner",
        *input_args,
        "-t",
        "0.2",
        "-c:a",
        "libopus",
        "-f",
        "null",
        "-",
    )


def test_apk_pinned_binaries_report_versions(addon: Any) -> None:
    ffmpeg_v = addon.exec("ffmpeg", "-version")
    assert ffmpeg_v.startswith("ffmpeg version "), ffmpeg_v[:200]
    go2rtc_v = addon.exec("go2rtc", "-version", check=False)
    assert "go2rtc" in go2rtc_v.lower(), go2rtc_v[:200]
