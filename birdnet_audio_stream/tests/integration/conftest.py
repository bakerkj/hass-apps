# Copyright (c) 2026 Kenneth Baker <bakerkj@umich.edu>
# All rights reserved.

"""End-to-end harness for birdnet_audio_stream.

Builds the real add-on image and runs the container with a minimal
options payload served by a stub Supervisor HTTP server (bashio calls
``http://supervisor/addons/self/options/config`` for config, so a plain
``-v options.json:/data/options.json`` isn't enough — we must answer the
API call). Tests then exercise the container's apk-pinned ffmpeg +
go2rtc directly, which is the whole point: the shipped artifact runs,
not a stand-in.

Run: pytest birdnet_audio_stream/tests/integration/ -m e2e
Requires: docker. Default pytest excludes the ``e2e`` marker.
"""

import json
import os
import shutil
import socket
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, ClassVar, cast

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
    """Build (or reuse) the birdnet_audio_stream image.

    Honors ``BIRDNET_AUDIO_STREAM_IMAGE`` so CI can prebuild via
    docker/build-push-action with a gha cache and skip a fresh build here.
    """
    prebuilt = os.environ.get("BIRDNET_AUDIO_STREAM_IMAGE")
    if prebuilt:
        return prebuilt
    tag = f"birdnet_audio_stream_e2e:{uuid.uuid4().hex[:8]}"
    _docker(
        "build",
        "--build-arg",
        "BUILD_VERSION=e2e",
        "-t",
        tag,
        str(ADDON_SOURCE_DIR),
    )
    return tag


# ---------------------------------------------------------------------------
# Supervisor stub (bashio reads config via GET /addons/self/options/config)
# ---------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("0.0.0.0", 0))
        return int(s.getsockname()[1])


class _SupervisorHandler(BaseHTTPRequestHandler):
    """Minimal stub: the Supervisor API wraps every response as
    ``{"result": "ok", "data": {...}}`` and bashio extracts ``.data``."""

    options: ClassVar[dict[str, Any]] = {}

    def do_GET(self) -> None:
        if self.path.rstrip("/") == "/addons/self/options/config":
            body = json.dumps({"result": "ok", "data": self.__class__.options}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def log_message(self, *_a: Any) -> None:
        pass


@pytest.fixture
def supervisor_stub() -> Iterator[tuple[HTTPServer, int]]:
    port = _free_port()
    srv = HTTPServer(("0.0.0.0", port), _SupervisorHandler)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        yield (srv, port)
    finally:
        srv.shutdown()
        srv.server_close()


# ---------------------------------------------------------------------------
# addon handle
# ---------------------------------------------------------------------------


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
    def __init__(self, name: str, api_port: int) -> None:
        self.name = name
        self.api_port = api_port

    def logs(self) -> str:
        return _docker("logs", self.name, check=False, capture=True)

    def exec(self, *cmd: str, check: bool = True) -> str:
        return _docker("exec", self.name, *cmd, check=check, capture=True)

    def wait_for_log(self, needle: str, timeout: float = BOOT_TIMEOUT) -> None:
        if not _wait_for(lambda: needle in self.logs(), timeout):
            raise AssertionError(
                f"addon log never contained {needle!r} within {timeout}s;"
                f" recent log:\n{self.logs()[-2000:]}"
            )

    def stop(self) -> None:
        _docker("rm", "-f", self.name, check=False, capture=True)


DEFAULT_OPTIONS: dict[str, Any] = {
    "stream_name": "birdnet",
    "alsa_device": "default",
    "sample_rate": 48000,
    "channels": 1,
    "codec": "opus",
    "bitrate": "96k",
    "username": "",
    "password": "",
    "input_format": "alsa",
    "go2rtc_log_level": "info",
    "ffmpeg_log_level": "warning",
    "ffmpeg_volume": 1.5,
    "mixer_control": "",
    "mixer_volume": "",
}


@pytest.fixture
def addon(
    supervisor_stub: tuple[HTTPServer, int], addon_image: str
) -> Iterator[AddonHandle]:
    """Boot the addon against a stub Supervisor API; tear down on exit.

    The ALSA device won't exist in CI — that's expected. ffmpeg only
    runs when a stream consumer connects, so the container boots and
    serves the go2rtc API fine without it. Tests exercise ffmpeg
    explicitly via ``docker exec`` with a ``lavfi`` source so no sound
    card is needed.
    """
    srv, port = supervisor_stub
    cast(type[_SupervisorHandler], srv.RequestHandlerClass).options = DEFAULT_OPTIONS
    name = f"birdnet_e2e_{uuid.uuid4().hex[:10]}"
    api_port = _free_port()
    _docker(
        "run",
        "-d",
        "--name",
        name,
        "--add-host",
        "supervisor:host-gateway",
        "-e",
        f"SUPERVISOR_API=http://supervisor:{port}",
        "-e",
        "SUPERVISOR_TOKEN=test-token-ignored-by-stub",
        "-p",
        f"{api_port}:1984",
        addon_image,
    )
    handle = AddonHandle(name, api_port)
    try:
        handle.wait_for_log("Starting go2rtc")
        yield handle
    finally:
        handle.stop()
