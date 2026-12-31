# Copyright (c) 2026 Kenneth Baker <bakerkj@umich.edu>
# All rights reserved.

"""Container-based e2e for ffmpeg_snapshotter.

Runs the real add-on image, points it at a mounted MP4, and asserts the
addon's own worker produces JPEGs via the shipped apk-pinned ffmpeg.
"""

from __future__ import annotations

import struct
import time
from typing import Any

import pytest

pytestmark = [pytest.mark.e2e]


def _is_jpeg(data: bytes) -> bool:
    return data[:2] == b"\xff\xd8"


def test_addon_produces_jpegs_from_mounted_source(addon: Any) -> None:
    jpegs = addon.wait_for_jpegs(min_count=1, timeout=30)
    assert jpegs, "no JPEGs appeared"
    first = jpegs[0]
    data = first.read_bytes()
    assert _is_jpeg(data), f"not a JPEG: {first}"
    # Also check dimensions match the lavfi source (64×64).
    idx = data.find(b"\xff\xc0")
    assert idx != -1, "SOF0 marker not found"
    height, width = struct.unpack(">HH", data[idx + 5 : idx + 9])
    assert (width, height) == (64, 64), (width, height)


def test_latest_symlink_resolves_to_a_real_jpeg(addon: Any) -> None:
    jpegs = addon.wait_for_jpegs(min_count=1, timeout=30)
    latest = addon.output_dir / "e2e_stream" / "latest.jpg"
    # Worker writes the JPEG first, then updates the symlink in a later
    # syscall — the symlink can trail the file by a few ms on CI.
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and not latest.is_symlink():
        time.sleep(0.1)
    assert latest.is_symlink(), f"latest.jpg not a symlink: {latest}"
    assert latest.resolve() in {p.resolve() for p in jpegs}
