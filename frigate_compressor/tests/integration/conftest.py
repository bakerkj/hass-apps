# Copyright (c) 2026 Kenneth Baker <bakerkj@umich.edu>
# All rights reserved.

"""End-to-end harness: build and run the real frigate_compressor image.

The addon ships its own apk-pinned ffmpeg. This harness boots the real
container with a minimal but schema-valid Frigate DB and empty camera
config, and watches for the startup log that confirms the encoder
self-test (which spawns a real ffmpeg invocation) succeeded.

Run: pytest frigate_compressor/tests/integration/ -m e2e
Requires: docker. Default pytest excludes the ``e2e`` marker.
"""

import json
import os
import shutil
import sqlite3
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

ADDON_SOURCE_DIR = Path(__file__).resolve().parents[2]
BOOT_TIMEOUT = 45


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
    prebuilt = os.environ.get("FRIGATE_COMPRESSOR_IMAGE")
    if prebuilt:
        return prebuilt
    tag = f"frigate_compressor_e2e:{uuid.uuid4().hex[:8]}"
    _docker(
        "build",
        "--build-arg",
        "BUILD_VERSION=e2e",
        "-t",
        tag,
        str(ADDON_SOURCE_DIR),
    )
    return tag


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
    def __init__(self, name: str) -> None:
        self.name = name

    def logs(self) -> str:
        return _docker("logs", self.name, check=False, capture=True)

    def wait_for_log(self, needle: str, timeout: float = BOOT_TIMEOUT) -> None:
        if not _wait_for(lambda: needle in self.logs(), timeout):
            raise AssertionError(
                f"addon log never contained {needle!r} within {timeout}s;"
                f" recent log:\n{self.logs()[-2000:]}"
            )

    def stop(self) -> None:
        _docker("rm", "-f", self.name, check=False, capture=True)


def _write_frigate_db(path: Path) -> None:
    """Minimal Frigate recordings schema (empty, no rows)."""
    conn = sqlite3.connect(str(path))
    conn.execute(
        """
        CREATE TABLE recordings (
            id TEXT PRIMARY KEY,
            camera TEXT NOT NULL,
            path TEXT NOT NULL,
            start_time REAL NOT NULL,
            end_time REAL,
            motion INTEGER,
            objects INTEGER,
            segment_size REAL
        )
        """
    )
    conn.commit()
    conn.close()


@pytest.fixture
def addon(tmp_path: Path, addon_image: str) -> Iterator[AddonHandle]:
    """Boot the addon with cpu encoder (no /dev/dri in CI) and empty state."""
    # Supervisor-style mount layout the addon expects.
    frigate_dir = tmp_path / "frigate"
    frigate_dir.mkdir()
    frigate_db = frigate_dir / "frigate.db"
    _write_frigate_db(frigate_db)

    config_dir = tmp_path / "config"
    config_dir.mkdir()
    # Empty camera config: addon starts, self-tests ffmpeg, then idles.
    (config_dir / "config.yaml").write_text("cameras: {}\n")

    media_dir = tmp_path / "media" / "frigate" / "recordings"
    media_dir.mkdir(parents=True)

    options_path = tmp_path / "options.json"
    options_path.write_text(
        json.dumps(
            {
                "encoder": "cpu",
                "max_parallel_jobs": 1,
                "housekeeping_interval_days": 7,
                "frigate_db": "/addon_configs/frigate/frigate.db",
                "recordings_dir": "/media/frigate/recordings",
                "compress_db": "/config/compress.db",
                "config_path": "/config/config.yaml",
                "log_level": "INFO",
                "mqtt_host": "",
                "detached_ffmpeg": False,
            }
        )
    )

    name = f"frigate_compressor_e2e_{uuid.uuid4().hex[:10]}"
    _docker(
        "run",
        "-d",
        "--name",
        name,
        "-v",
        f"{options_path}:/data/options.json:ro",
        "-v",
        f"{frigate_dir}:/addon_configs/frigate:ro",
        "-v",
        f"{config_dir}:/config",
        "-v",
        f"{tmp_path / 'media'}:/media",
        addon_image,
    )
    handle = AddonHandle(name)
    try:
        yield handle
    finally:
        handle.stop()
