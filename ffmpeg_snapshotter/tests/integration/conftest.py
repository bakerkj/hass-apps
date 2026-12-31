# Copyright (c) 2026 Kenneth Baker <bakerkj@umich.edu>
# All rights reserved.

"""End-to-end harness: build and run the real ffmpeg_snapshotter image.

Tests exercise the shipped artifact — the apk-pinned ffmpeg inside the
addon container, invoked by the addon's own Python worker loop. The
tests mount an input video and an output dir, and watch for JPEGs on
the host side of the mount.

Run: pytest ffmpeg_snapshotter/tests/integration/ -m e2e
Requires: docker. Default pytest excludes the ``e2e`` marker.
"""

import json
import os
import shutil
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

ADDON_SOURCE_DIR = Path(__file__).resolve().parents[2]
BOOT_TIMEOUT = 30


def _docker(*args: str, check: bool = True, capture: bool = True) -> str:
    if capture:
        result = subprocess.run(
            ["docker", *args],
            check=check,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
    else:
        result = subprocess.run(["docker", *args], check=check, text=True)
    return result.stdout or ""


def _have_docker() -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        _docker("version", "--format", "{{.Server.Version}}")
    except subprocess.CalledProcessError, FileNotFoundError:
        return False
    return True


@pytest.fixture(scope="session", autouse=True)
def _require_docker() -> None:
    if not _have_docker():
        pytest.skip("docker daemon not reachable; skipping e2e suite")


@pytest.fixture(scope="session")
def addon_image() -> str:
    prebuilt = os.environ.get("FFMPEG_SNAPSHOTTER_IMAGE")
    if prebuilt:
        return prebuilt
    tag = f"ffmpeg_snapshotter_e2e:{uuid.uuid4().hex[:8]}"
    _docker(
        "build",
        "--build-arg",
        "BUILD_VERSION=e2e",
        "-t",
        tag,
        str(ADDON_SOURCE_DIR),
    )
    return tag


@pytest.fixture(scope="session")
def source_mp4(tmp_path_factory: Any, addon_image: str) -> Path:
    """Generate a tiny MP4 using the ADDON'S ffmpeg (apk-pinned).

    Using the container's own ffmpeg to produce the source file means the
    source bytes are themselves a smoke test of the pinned binary.
    """
    out = tmp_path_factory.mktemp("snap_e2e_src") / "source.mp4"
    _docker(
        "run",
        "--rm",
        "-v",
        f"{out.parent}:/out",
        "--entrypoint",
        "ffmpeg",
        addon_image,
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "lavfi",
        "-i",
        "testsrc=duration=2:size=64x64:rate=5",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-an",
        f"/out/{out.name}",
    )
    assert out.exists() and out.stat().st_size > 0
    return out


def _wait_for(
    predicate: Callable[[], bool], timeout: float, interval: float = 0.2
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class AddonHandle:
    def __init__(self, name: str, output_dir: Path) -> None:
        self.name = name
        self.output_dir = output_dir

    def logs(self) -> str:
        return _docker("logs", self.name, check=False, capture=True)

    def wait_for_jpegs(
        self, min_count: int = 1, timeout: float = BOOT_TIMEOUT
    ) -> list[Path]:
        def _ready() -> bool:
            return len(list(self.output_dir.rglob("*.jpg"))) >= min_count

        if not _wait_for(_ready, timeout):
            raise AssertionError(
                f"no {min_count} JPEG(s) within {timeout}s; logs:\n{self.logs()[-2000:]}"
            )
        return [
            p
            for p in self.output_dir.rglob("*.jpg")
            if ".tmp" not in p.parts and not p.is_symlink()
        ]

    def stop(self) -> None:
        _docker("rm", "-f", self.name, check=False, capture=True)


@pytest.fixture
def addon(tmp_path: Path, addon_image: str, source_mp4: Path) -> Iterator[AddonHandle]:
    """Boot the addon pointing at the source MP4; produce JPEGs to a mount."""
    options_path = tmp_path / "options.json"
    out_dir = tmp_path / "media"
    out_dir.mkdir()
    options_path.write_text(
        json.dumps(
            {
                "log_level": "DEBUG",
                "ffmpeg": {
                    "global_input_args": "-hide_banner -loglevel info",
                    # Empty hwaccel: CI has no /dev/dri.
                    "global_hwaccel_args": "",
                    "global_output_args": "-q:v 3",
                },
                "housekeeping": {"retention_interval_seconds": 60},
                "mqtt_host": "",
                "streams": [
                    {
                        "name": "e2e_stream",
                        "url": "/src/source.mp4",
                        "interval_seconds": 1,
                        "output_dir": "/media/e2e_stream",
                        "filename_format": "%Y%m%d-%H%M%S.jpg",
                        "date_dir_format": "%Y/%m/%d",
                        "latest_name": "latest.jpg",
                        "retain_count": 0,
                        "retain_days": 0,
                    }
                ],
            }
        )
    )
    name = f"ffmpeg_snapshotter_e2e_{uuid.uuid4().hex[:10]}"
    _docker(
        "run",
        "-d",
        "--name",
        name,
        "-v",
        f"{options_path}:/data/options.json:ro",
        "-v",
        f"{source_mp4.parent}:/src:ro",
        "-v",
        f"{out_dir}:/media",
        addon_image,
    )
    handle = AddonHandle(name, out_dir)
    try:
        yield handle
    finally:
        handle.stop()
