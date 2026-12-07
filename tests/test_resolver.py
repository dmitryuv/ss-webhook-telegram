"""CameraResolver: id lookup, cache reuse and refresh-on-miss."""
from __future__ import annotations

import unittest

from ss_webhook_telegram.worker import CameraResolver

CAMS = [
    {"id": 16, "name": "lift", "dsId": 0},
    {"id": 17, "name": "roof", "ownerDsId": 1},
]


class FakeClient:
    def __init__(self, cameras):
        self._cameras = cameras
        self.calls = 0

    def cameras(self):
        self.calls += 1
        return self._cameras


class ResolverTest(unittest.TestCase):
    def setUp(self):
        self.client = FakeClient(CAMS)
        self.resolver = CameraResolver(self.client)

    def test_resolve_id_populates_and_caches(self):
        cam = self.resolver.resolve_id(16)
        self.assertEqual(cam.name, "lift")
        self.assertEqual(self.client.calls, 1)
        self.assertEqual(self.resolver.generation, 1)
        # Cached: no second Camera.List read.
        self.assertEqual(self.resolver.resolve_id(16).name, "lift")
        self.assertEqual(self.client.calls, 1)

    def test_unknown_id_refreshes_then_none(self):
        self.resolver.resolve_id(16)
        self.assertEqual(self.client.calls, 1)
        self.assertIsNone(self.resolver.resolve_id(99))
        self.assertEqual(self.client.calls, 2)
        self.assertEqual(self.resolver.generation, 2)

    def test_resolve_id_rejects_garbage(self):
        self.assertIsNone(self.resolver.resolve_id("abc"))
        self.assertIsNone(self.resolver.resolve_id(None))

    def test_name_and_id_share_the_cache(self):
        self.resolver.resolve_id(17)  # ds_id > 0 -> src_type 2
        self.assertEqual(self.client.calls, 1)
        by_name = self.resolver.resolve("roof")
        self.assertEqual(by_name.id, 17)
        self.assertEqual(by_name.src_type, 2)
        self.assertEqual(self.client.calls, 1)


if __name__ == "__main__":
    unittest.main()
