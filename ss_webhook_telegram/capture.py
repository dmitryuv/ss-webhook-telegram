"""On-demand clip API: one HTTP request -> one clip, reusing the event pipeline.

The event path (webhook -> episode -> Telegram) stays untouched: this service
plans a window from a `timestamp`, downloads it and runs the *same* single
ffmpeg pass the episode uses, then hands the file back to the HTTP handler. It
never writes episode state or waits in a camera channel, so a manual request
cannot eat the cooldown of real events.
"""
from __future__ import annotations

import logging
import math
import threading
import time
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

from . import media, webhook
from .config import Config
from .worker import (VIDEO_READY_BUFFER_SECS, CameraResolver, EventWorker,
                     build_settings, parse_event_time)

# A request that points this far into the future is rejected instead of waiting
# the whole budget for material that can never appear.
MAX_FUTURE_SKEW_SECS = 2.0
# How long a request waits for a free slot before it is told 503.
SLOT_WAIT_SECS = 2.0

# reason -> HTTP status for a clip that was not produced.
_REASON_STATUS = {
    "no_material": 404,
    "timeout": 504,
    "stopped": 503,
    "error": 500,
}


class ClipService:
    """Handles the media callback; one instance per process."""

    def __init__(self, config: Config, worker: EventWorker,
                 resolver: CameraResolver):
        self._config = config
        self._worker = worker
        self._resolver = resolver
        self._tz = ZoneInfo(config.timezone)
        # One semaphore for the whole process: creating it per request would
        # disable the limit entirely.
        self._slots = threading.BoundedSemaphore(config.media.concurrency)

    def handle(self, payload):
        """`payload` is the parsed media body; returns a webhook.MediaReply."""
        cfg = self._config.media
        cam, error = self._camera(payload)
        if error is not None:
            return error
        if cam is None:
            return webhook.MediaReply(404, "unknown camera")

        t_ev = self._timestamp(payload)
        if t_ev is None:
            return webhook.MediaReply(400, "invalid timestamp")

        settings = self._settings(payload)
        length = settings.video_max_length_secs
        if not 0 < length <= cfg.max_clip_secs:
            return webhook.MediaReply(
                400, "clip length must be in (0, %gs]" % cfg.max_clip_secs)

        if not self._slots.acquire(timeout=SLOT_WAIT_SECS):
            logging.info("Media clip: %s @%s -> 503 (no slot)",
                         cam.name, self._stamp(t_ev))
            return webhook.MediaReply(503, "too many concurrent requests")

        tag = "cam%i_req%s" % (cam.id, uuid.uuid4().hex[:8])
        started = time.time()
        try:
            # wait_timeout_secs is a budget *on top of* the moment the window is
            # expected to be ready, not a whole-request timeout: a long clip
            # requested with timestamp=now must not be cut off early.
            ready_at = t_ev + length + VIDEO_READY_BUFFER_SECS
            deadline = max(started, ready_at) + cfg.wait_timeout_secs
            result = self._worker.capture_clip(cam, t_ev, settings,
                                               tag=tag, deadline=deadline)
        except media.MediaError as e:
            logging.error("Media clip: %s @%s -> 500 (ffmpeg: %s)",
                          cam.name, self._stamp(t_ev), e)
            return webhook.MediaReply(500, "clip failed")
        except OSError as e:
            logging.error("Media clip: %s @%s -> 500 (fs: %s)",
                          cam.name, self._stamp(t_ev), e)
            return webhook.MediaReply(500, "clip failed")
        finally:
            self._slots.release()

        elapsed = time.time() - started
        if result.path is None:
            code = _REASON_STATUS.get(result.reason, 500)
            logging.info("Media clip: %s @%s len=%.0fs -> %i tag=%s (%.1fs)",
                         cam.name, self._stamp(t_ev), length, code, tag, elapsed)
            return webhook.MediaReply(code, result.reason)

        headers = {
            "X-Clip-Duration": "%.1f" % result.actual_secs,
            "Cache-Control": "no-store",
        }
        if result.actual_secs + 0.5 < result.requested_secs:
            headers["X-Clip-Short"] = "1"
        logging.info("Media clip: %s @%s len=%.0fs -> 200 (%.1fs of %.0fs) "
                     "tag=%s (%.1fs)", cam.name, self._stamp(t_ev), length,
                     result.actual_secs, result.requested_secs, tag, elapsed)
        return webhook.MediaReply(200, path=result.path, headers=headers)

    # -- request parsing ---------------------------------------------------

    def _camera(self, payload):
        """(CameraInfo, None) or (None, error reply)."""
        if payload.get("camera_id") is not None:
            raw = payload["camera_id"]
            if isinstance(raw, bool):
                return None, webhook.MediaReply(400, "camera_id must be an integer")
            try:
                cam_id = int(raw)
            except (TypeError, ValueError):
                return None, webhook.MediaReply(400, "camera_id must be an integer")
            return self._resolver.resolve_id(cam_id), None
        name = payload.get("camera")
        if name is None or not str(name).strip():
            return None, webhook.MediaReply(400, "camera_id or camera is required")
        return self._resolver.resolve(str(name)), None

    def _timestamp(self, payload):
        if "timestamp" not in payload or payload["timestamp"] is None:
            return None
        t_ev = parse_event_time(str(payload["timestamp"]), self._tz)
        if t_ev is None or not math.isfinite(t_ev) or t_ev <= 0:
            return None
        if t_ev > time.time() + MAX_FUTURE_SKEW_SECS:
            return None
        return t_ev

    def _settings(self, payload):
        """Defaults + request overrides, with the manual-clip keys forced."""
        overrides = payload.get("config")
        overrides = dict(overrides) if isinstance(overrides, dict) else {}
        overrides["burst_photos"] = 0
        overrides["video_skip_first_n_secs"] = 0
        overrides["video_format"] = "mp4"
        return build_settings(self._config, overrides)

    def _stamp(self, t_ev):
        return datetime.fromtimestamp(t_ev, self._tz).strftime("%H:%M:%S")
