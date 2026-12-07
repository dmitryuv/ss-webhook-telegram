"""The [media] section: defaults, computed clip path, and validation."""
from __future__ import annotations

import unittest

from ss_webhook_telegram import config as config_module

from . import support


class MediaConfigTest(unittest.TestCase):
    def test_disabled_by_default(self):
        media = support.load_config().media
        self.assertFalse(media.enabled)
        self.assertEqual(media.path, "/media")
        self.assertEqual(media.clip_path, "/media/clip")
        self.assertEqual(media.max_clip_secs, 60)
        self.assertEqual(media.concurrency, 2)
        self.assertIsNone(media.auth)

    def test_enabled_section_parsed(self):
        media = support.load_config(support.MEDIA_ENABLED).media
        self.assertTrue(media.enabled)
        self.assertEqual(media.wait_timeout_secs, 30)

    def test_path_gets_a_leading_slash(self):
        text = "[media]\npath = \"clips\"\n"
        self.assertEqual(support.load_config(text).media.clip_path, "/clips/clip")

    def test_auth_parsed(self):
        text = ('[media]\n[media.auth]\nuser = "bot"\npassword = "x"\n')
        media = support.load_config(text).media
        self.assertEqual(media.auth.user, "bot")
        self.assertEqual(media.auth.password, "x")

    def test_path_collision_raises(self):
        with self.assertRaises(config_module.ConfigError):
            support.load_config('[media]\npath = "/webhook"\n')

    def test_clip_path_collision_raises(self):
        with self.assertRaises(config_module.ConfigError):
            support.load_config('[media]\npath = "/media"\n',
                                webhook_path="/media/clip")

    def test_bad_values_raise(self):
        for text in ('[media]\nconcurrency = 0\n',
                     '[media]\nmax_clip_secs = 0\n',
                     '[media]\nwait_timeout_secs = -1\n'):
            with self.assertRaises(config_module.ConfigError, msg=text):
                support.load_config(text)


if __name__ == "__main__":
    unittest.main()
