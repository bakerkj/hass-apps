# Copyright (c) 2026 Kenneth Baker <bakerkj@umich.edu>
# All rights reserved.

"""Container-based e2e for frigate_compressor.

Boots the real addon image and watches for the encoder self-test log
line, which proves the apk-pinned ffmpeg accepted a real encode
invocation. With no cameras configured the addon then idles — that's
all we need to verify the ffmpeg + libx264 + Python stack in the image
still works after an apk/base rev.
"""

from __future__ import annotations

from typing import Any

import pytest

pytestmark = [pytest.mark.e2e]


def test_encoder_self_test_passes_with_cpu_encoder(addon: Any) -> None:
    addon.wait_for_log("Encoder self-test: cpu OK")


def test_startup_banner_renders(addon: Any) -> None:
    addon.wait_for_log("Frigate Compressor v")
    logs = addon.logs()
    assert "Encoder        : cpu" in logs
    assert "MQTT           : disabled" in logs
