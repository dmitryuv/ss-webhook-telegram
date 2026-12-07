"""EventWorker: capture_clip stays out of episode state, and _wait honours deadlines."""
from __future__ import annotations

import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from ss_webhook_telegram import media
from ss_webhook_telegram.worker import (Capture, ClipResult, PlanGap, PlanWait,
                                       Segment, build_settings)

from . import support


class CaptureClipTest(unittest.TestCase):
    def setUp(self):
        self.config = support.load_config()
        self.worker = support.make_worker(self.config)
        self.workdir = Path(self.config.ffmpeg_working_folder)
        self.settings = build_settings(self.config, {"recording_stream": "main"})
        self.cam = support.CAM16

    def _fragment(self, name="cam16_req_test_00.mp4"):
        path = self.workdir / name
        path.write_bytes(b"frag")
        return {"segments": [{"path": str(path)}], "fragment": 3.0,
                "episode_start": time.time() - 5}

    def test_capture_clip_returns_file_and_cleans_fragments(self):
        fragment = self._fragment()
        clip = str(self.workdir / "cam16_req_test_clip.mp4")
        self.worker._download_segments = lambda *a, **k: Capture(fragment, "ok")
        self.worker._process_clip = lambda *a, **k: (clip, [])
        result = self.worker.capture_clip(self.cam, time.time() - 5,
                                          self.settings, tag="cam16_req_test")
        self.assertEqual(result, ClipResult(clip, "ok", 8.0, 3.0))
        self.assertFalse(Path(fragment["segments"][0]["path"]).exists())
        self.assertEqual(self.worker._store.saved, [])

    def test_capture_clip_passes_tag_and_deadline(self):
        seen = {}
        def fake_download(cam, t_ev, window, kind, settings, *, tag=None,
                          deadline=None, fail_fast=False):
            seen.update(tag=tag, deadline=deadline, fail_fast=fail_fast)
            return Capture(None, "no_material")
        self.worker._download_segments = fake_download
        result = self.worker.capture_clip(self.cam, time.time() - 5,
                                          self.settings, tag="cam16_req_ab", deadline=123.0)
        self.assertEqual(result.reason, "no_material")
        self.assertEqual(seen["tag"], "cam16_req_ab")
        self.assertEqual(seen["deadline"], 123.0)
        self.assertTrue(seen["fail_fast"])

    def test_media_error_cleans_output_and_reraises(self):
        fragment = self._fragment()
        clip = self.workdir / "cam16_req_test_clip.mp4"
        clip.write_bytes(b"partial")
        self.worker._download_segments = lambda *a, **k: Capture(fragment, "ok")

        def boom(*a, **k):
            raise media.MediaError("ffmpeg")
        self.worker._process_clip = boom
        with self.assertRaises(media.MediaError):
            self.worker.capture_clip(self.cam, time.time() - 5, self.settings,
                                     tag="cam16_req_test")
        self.assertFalse(clip.exists())
        self.assertFalse(Path(fragment["segments"][0]["path"]).exists())

    # -- _download_segments reason mapping ---------------------------------

    def test_no_material_reason(self):
        self.worker.plan_window = lambda *a, **k: PlanGap((), time.time() - 5, None)
        cap = self.worker._download_segments(self.cam, time.time() - 100, 8,
                                             "ep", self.settings)
        self.assertEqual(cap, Capture(None, "no_material"))

    def test_stopped_reason(self):
        stop = support.FakeStop()
        stop.set()
        worker = support.make_worker(self.config, stop=stop)
        cap = worker._download_segments(self.cam, time.time() - 100, 8,
                                        "ep", self.settings)
        self.assertEqual(cap.reason, "stopped")

    def test_ok_reason(self):
        self.worker.plan_window = lambda *a, **k: [Segment(None, 0, 8)]
        self.worker._download_plan = lambda *a, **k: {
            "segments": [], "lead": 0.0, "snap": 0.0, "fragment": 8.0,
            "recording_ids": [], "episode_start": time.time() - 5}
        cap = self.worker._download_segments(self.cam, time.time() - 100, 8,
                                             "ep", self.settings)
        self.assertEqual(cap.reason, "ok")
        self.assertIsNotNone(cap.fragment)


class PlanWindowTest(unittest.TestCase):
    """plan_window: absent material is reported, not waited on."""

    class FakeIndex:
        def __init__(self, page=(), at=None, after=None):
            self.page = list(page)
            self._at = at
            self._after = after

        def find_record_at(self, *a, **k):
            return self._at

        def find_record_after(self, *a, **k):
            return self._after

        def list_recordings(self, *a, **k):
            return list(self.page), len(self.page)

    def setUp(self):
        self.config = support.load_config()
        self.worker = support.make_worker(self.config)
        self.cam = support.CAM16

    def idle_chunk(self, age):
        return SimpleNamespace(recording=False, complete=True,
                               stop_time=time.time() - age)

    def live_chunk(self):
        return SimpleNamespace(recording=True, complete=False, stop_time=0.0)

    def test_absent_material_is_a_gap_not_a_wait(self):
        self.worker._client = self.FakeIndex(page=[self.idle_chunk(3600)])
        plan = self.worker.plan_window(self.cam, time.time() - 5, 10)
        self.assertIsInstance(plan, PlanGap)
        self.assertEqual(plan.segments, ())

    def test_recording_now_still_waits(self):
        self.worker._client = self.FakeIndex(page=[self.live_chunk()])
        plan = self.worker.plan_window(self.cam, time.time() - 5, 10)
        self.assertIsInstance(plan, PlanWait)

    def test_window_fully_in_the_past_is_a_gap_even_if_recording(self):
        self.worker._client = self.FakeIndex(page=[self.live_chunk()])
        plan = self.worker.plan_window(self.cam, time.time() - 100, 10)
        self.assertIsInstance(plan, PlanGap)

    def test_recording_now_treats_a_just_closed_chunk_as_active(self):
        self.worker._client = self.FakeIndex(page=[self.idle_chunk(1)])
        self.assertTrue(self.worker._recording_now(self.cam, None, {}))

    def test_recording_now_false_for_an_old_chunk(self):
        self.worker._client = self.FakeIndex(page=[self.idle_chunk(100)])
        self.assertFalse(self.worker._recording_now(self.cam, None, {}))

    def test_fail_fast_returns_no_material_for_an_idle_camera(self):
        # Nothing at or after the start and the camera is idle: report it before
        # the wait rather than sleeping for the window's ready moment.
        self.worker._client = self.FakeIndex(page=[self.idle_chunk(3600)])
        settings = build_settings(self.config, {"recording_stream": "main"})
        cap = self.worker._download_segments(self.cam, time.time() - 5, 10,
                                             "ep", settings, tag="cam16_req_x",
                                             fail_fast=True)
        self.assertEqual(cap, Capture(None, "no_material"))

    def test_has_material_true_when_recording(self):
        self.worker._client = self.FakeIndex(page=[self.live_chunk()])
        self.assertTrue(self.worker._has_material(self.cam, time.time() - 5, 10, None))

    def test_has_material_false_when_idle(self):
        self.worker._client = self.FakeIndex(page=[self.idle_chunk(3600)])
        self.assertFalse(self.worker._has_material(self.cam, time.time() - 5, 10, None))

    def test_fail_fast_does_not_skip_the_ready_wait(self):
        # Material present: the request still waits for the window's ready
        # moment and downloads in one pass, with no short-fragment retry.
        now = time.time()
        rec = SimpleNamespace(start_time=now - 100, stop_time=now + 100,
                              recording=False, complete=True)
        self.worker._client = self.FakeIndex(page=[rec], at=rec)
        self.worker._wait = mock.Mock(return_value=False)
        self.worker._download_plan = lambda *a, **k: {
            "segments": [], "lead": 0.0, "snap": 0.0, "fragment": 10.0,
            "recording_ids": [], "episode_start": now - 5}
        settings = build_settings(self.config, {"recording_stream": "main"})
        cap = self.worker._download_segments(self.cam, now - 5, 10, "ep",
                                             settings, tag="cam16_req_x",
                                             fail_fast=True)
        self.assertEqual(cap.reason, "ok")
        self.worker._wait.assert_called()  # the ready moment was awaited
        self.assertGreaterEqual(self.worker._wait.call_args[0][0], 5.0)


class WaitTest(unittest.TestCase):
    def setUp(self):
        self.config = support.load_config()

    def _worker(self, now=0.0):
        self.clock = {"now": now}
        self.stop = support.FakeStop(self.clock)
        worker = support.make_worker(self.config, stop=self.stop)
        patch = mock.patch("ss_webhook_telegram.worker.time.time",
                           lambda: self.clock["now"])
        patch.start()
        self.addCleanup(patch.stop)
        return worker

    def test_full_wait_not_truncated_to_30s(self):
        worker = self._worker()
        self.assertFalse(worker._wait(100))
        self.assertEqual(self.stop.waits, [30, 30, 30, 10])

    def test_deadline_in_the_past_aborts_at_once(self):
        worker = self._worker(now=5.0)
        self.assertTrue(worker._wait(100, deadline=1.0))
        self.assertEqual(self.stop.waits, [])

    def test_deadline_bounds_the_wait(self):
        worker = self._worker(now=0.0)
        self.assertTrue(worker._wait(100, deadline=3.0))
        self.assertEqual(self.stop.waits, [1, 1, 1])

    def test_stop_aborts(self):
        worker = self._worker()
        self.stop.set()
        self.assertTrue(worker._wait(100))

    def test_abort_reason(self):
        worker = self._worker()
        self.assertEqual(worker._abort_reason(), "timeout")
        self.stop.set()
        self.assertEqual(worker._abort_reason(), "stopped")


if __name__ == "__main__":
    unittest.main()
