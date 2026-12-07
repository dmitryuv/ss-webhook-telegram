"""The on-demand clip service: request parsing, status mapping, slots."""
from __future__ import annotations

import time
import unittest

from ss_webhook_telegram import media
from ss_webhook_telegram.capture import ClipService
from ss_webhook_telegram.worker import ClipResult

from . import support


class CaptureTest(unittest.TestCase):
    def setUp(self):
        self.config = support.load_config(support.MEDIA_ENABLED)
        self.now = time.time()

    def make(self, result=None, error=None):
        worker = support.FakeWorker(result=result, error=error)
        return ClipService(self.config, worker, support.FakeResolver()), worker

    def body(self, **kwargs):
        payload = {"camera_id": 16, "timestamp": self.now - 5}
        payload.update(kwargs)
        return payload

    # -- success ------------------------------------------------------------

    def test_success_by_id(self):
        result = ClipResult("/clips/x.mp4", "ok", 10.0, 10.0)
        svc, worker = self.make(result=result)
        reply = svc.handle(self.body(config={"video_max_length_secs": 10}))
        self.assertEqual(reply.code, 200)
        self.assertEqual(reply.path, "/clips/x.mp4")
        self.assertEqual(reply.headers["X-Clip-Duration"], "10.0")
        self.assertNotIn("X-Clip-Short", reply.headers)
        self.assertEqual(reply.headers["Cache-Control"], "no-store")
        call = worker.calls[0]
        self.assertEqual(call.cam.id, 16)

    def test_success_by_name(self):
        result = ClipResult("/clips/y.mp4", "ok", 8.0, 8.0)
        svc, _ = self.make(result=result)
        reply = svc.handle({"camera": "lift", "timestamp": self.now - 5})
        self.assertEqual(reply.code, 200)

    def test_camera_id_wins_over_name(self):
        svc, worker = self.make(result=ClipResult("/c.mp4", "ok", 8.0, 8.0))
        svc.handle({"camera_id": 16, "camera": "lift", "timestamp": self.now - 5})
        self.assertEqual(worker.calls[0].cam.id, 16)

    def test_short_clip_sets_header(self):
        svc, _ = self.make(result=ClipResult("/c.mp4", "ok", 10.0, 4.0))
        reply = svc.handle(self.body())
        self.assertEqual(reply.headers.get("X-Clip-Short"), "1")
        self.assertEqual(reply.headers["X-Clip-Duration"], "4.0")

    # -- camera -------------------------------------------------------------

    def test_unknown_camera_404(self):
        svc, _ = self.make(result=ClipResult("/c.mp4", "ok", 8, 8))
        self.assertEqual(svc.handle({"camera_id": 99, "timestamp": self.now - 5}).code, 404)
        self.assertEqual(svc.handle({"camera": "nope", "timestamp": self.now - 5}).code, 404)

    def test_missing_camera_400(self):
        svc, _ = self.make()
        self.assertEqual(svc.handle({"timestamp": self.now - 5}).code, 400)

    def test_bad_camera_id_400(self):
        svc, _ = self.make()
        for raw in ("abc", True, [], {}):
            self.assertEqual(svc.handle(self.body(camera_id=raw)).code, 400, raw)

    # -- timestamp ----------------------------------------------------------

    def test_bad_timestamp_400(self):
        svc, _ = self.make()
        for raw in (None, "xyz", float("nan"), float("inf"), -1, 0,
                    self.now + 3600):
            payload = {"camera_id": 16}
            if raw is not None:
                payload["timestamp"] = raw
            self.assertEqual(svc.handle(payload).code, 400, raw)

    def test_slightly_future_timestamp_allowed(self):
        svc, _ = self.make(result=ClipResult("/c.mp4", "ok", 8, 8))
        self.assertEqual(svc.handle(self.body(timestamp=self.now + 1)).code, 200)

    # -- length -------------------------------------------------------------

    def test_length_out_of_range_400(self):
        svc, _ = self.make(result=ClipResult("/c.mp4", "ok", 8, 8))
        self.assertEqual(
            svc.handle(self.body(config={"video_max_length_secs": 0})).code, 400)
        self.assertEqual(
            svc.handle(self.body(config={"video_max_length_secs": 61})).code, 400)

    # -- forced settings ----------------------------------------------------

    def test_forcing_of_manual_clip_keys(self):
        svc, worker = self.make(result=ClipResult("/c.mp4", "ok", 8, 8))
        svc.handle(self.body(config={"burst_photos": 9, "video_skip_first_n_secs": 3,
                                     "video_format": "gif"}))
        settings = worker.calls[0].settings
        self.assertEqual(settings.burst_photos, 0)
        self.assertEqual(settings.video_skip_first_n_secs, 0)
        self.assertEqual(settings.video_format, "mp4")

    # -- failure reasons ----------------------------------------------------

    def test_reason_to_status(self):
        mapping = {"no_material": 404, "timeout": 504, "stopped": 503,
                   "error": 500}
        for reason, code in mapping.items():
            svc, _ = self.make(result=ClipResult(None, reason, 8.0, 0.0))
            reply = svc.handle(self.body())
            self.assertEqual(reply.code, code, reason)
            self.assertIsNone(reply.path)

    def test_ffmpeg_error_500(self):
        svc, _ = self.make(error=media.MediaError("boom"))
        self.assertEqual(svc.handle(self.body()).code, 500)

    def test_filesystem_error_500(self):
        svc, _ = self.make(error=OSError("disk"))
        self.assertEqual(svc.handle(self.body()).code, 500)

    # -- concurrency --------------------------------------------------------

    def test_busy_503(self):
        svc, _ = self.make(result=ClipResult("/c.mp4", "ok", 8, 8))
        for _ in range(self.config.media.concurrency):
            svc._slots.acquire()
        self.assertEqual(svc.handle(self.body()).code, 503)

    def test_slot_released_after_request(self):
        svc, _ = self.make(result=ClipResult("/c.mp4", "ok", 8, 8))
        svc.handle(self.body())
        for _ in range(self.config.media.concurrency):
            self.assertTrue(svc._slots.acquire(blocking=False))
        for _ in range(self.config.media.concurrency):
            svc._slots.release()

    # -- deadline and tags --------------------------------------------------

    def test_deadline_covers_the_window(self):
        svc, worker = self.make(result=ClipResult("/c.mp4", "ok", 10, 10))
        before = time.time()
        svc.handle({"camera_id": 16, "timestamp": before - 5,
                    "config": {"video_max_length_secs": 10}})
        call = worker.calls[0]
        # t_ev + length + 1s ready buffer, then the wait budget on top.
        self.assertGreaterEqual(
            call.deadline,
            call.t_ev + 10 + 1 + self.config.media.wait_timeout_secs - 0.01)

    def test_unique_tags(self):
        svc, worker = self.make(result=ClipResult("/c.mp4", "ok", 8, 8))
        svc.handle(self.body())
        svc.handle(self.body())
        self.assertNotEqual(worker.calls[0].tag, worker.calls[1].tag)
        self.assertTrue(worker.calls[0].tag.startswith("cam16_req"))


if __name__ == "__main__":
    unittest.main()
