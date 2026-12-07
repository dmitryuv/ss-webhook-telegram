"""Shared test fixtures: a real Config from a minimal TOML, and small fakes.

The Config object has ~40 fields, so tests build it through ``config.load()``
on a temporary TOML instead of assembling it by hand. The fakes here stand in
for the pieces the capture service depends on (a resolver and a worker), so the
service can be exercised without a Synology host or ffmpeg.
"""
from __future__ import annotations

import os
import queue
import tempfile
import threading
from types import SimpleNamespace

from ss_webhook_telegram import config as config_module
from ss_webhook_telegram.worker import CameraInfo, EventWorker

BASE_TOML = """\
data_folder = "{data_folder}"
ffmpeg_working_folder = "{work_folder}"
timezone = "GMT"
log_level = "WARNING"

[synology]
base_api_url = "https://nas:5001"
user = "u"
password = "p"

[webhook]
listen = "127.0.0.1:0"
path = "{webhook_path}"

[telegram]
default_chat = "test"

[[chats]]
name = "test"
tele_bot_token = "123456:TEST"
tele_chat_id = -100

{media}
"""

MEDIA_ENABLED = """\
[media]
enabled = true
path = "/media"
wait_timeout_secs = 30
concurrency = 2
max_clip_secs = 60
"""


def load_config(media="", data_folder=None, work_folder=None,
                webhook_path="/webhook"):
    data_folder = data_folder or tempfile.mkdtemp(prefix="sst-data-")
    work_folder = work_folder or tempfile.mkdtemp(prefix="sst-work-")
    text = BASE_TOML.format(data_folder=data_folder, work_folder=work_folder,
                            webhook_path=webhook_path, media=media)
    fd, path = tempfile.mkstemp(suffix=".toml")
    os.write(fd, text.encode("utf-8"))
    os.close(fd)
    try:
        return config_module.load(path)
    finally:
        os.unlink(path)


CAM16 = CameraInfo(16, "lift", 0, 0)
CAM17 = CameraInfo(17, "roof", 1, 2)


class FakeResolver:
    """A CameraResolver look-alike backed by a fixed camera list."""

    def __init__(self, cameras=(CAM16,)):
        self._by_id = {cam.id: cam for cam in cameras}
        self._by_name = {cam.name: cam for cam in cameras}
        self.resolve_id_calls = []
        self.resolve_calls = []

    def resolve(self, name):
        self.resolve_calls.append(name)
        return self._by_name.get(name)

    def resolve_id(self, cam_id):
        self.resolve_id_calls.append(cam_id)
        return self._by_id.get(cam_id)


class FakeWorker:
    """A capture_clip look-alike that records how it was called."""

    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []

    def capture_clip(self, cam, t_ev, settings, *, tag=None, deadline=None):
        self.calls.append(SimpleNamespace(cam=cam, t_ev=t_ev, settings=settings,
                                          tag=tag, deadline=deadline))
        if self.error is not None:
            raise self.error
        return self.result


class FakeStore:
    """An EventStore look-alike that records writes (to prove none happen)."""

    def __init__(self):
        self.saved = []

    def save_episode(self, episode):
        self.saved.append(episode)

    def get_episode(self, camera):
        return None

    def gop(self, camera, default):
        return default

    def set_gop(self, camera, gop):
        pass

    def close(self):
        pass


class FakeStop:
    """A stop event whose wait() also advances a supplied fake clock."""

    def __init__(self, clock=None):
        self._stopped = False
        self._clock = clock
        self.waits = []

    def is_set(self):
        return self._stopped

    def set(self):
        self._stopped = True

    def clear(self):
        self._stopped = False

    def wait(self, secs):
        self.waits.append(secs)
        if self._clock is not None:
            self._clock["now"] += secs
        return self._stopped


def make_worker(config, stop=None, resolver=None):
    """A real EventWorker wired to fakes; never started.

    Only the pieces the capture path touches matter, so the client, notifier and
    processing pool are placeholders.
    """
    return EventWorker(
        config, client=None, store=FakeStore(), notifier=None,
        resolver=resolver or FakeResolver(), pool=None,
        event_queue=queue.Queue(), stop_event=stop or threading.Event(),
        dry_run=True,
    )
