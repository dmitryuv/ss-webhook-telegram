"""HTTP routing: webhook paths unchanged, media paths added, auth and bodies."""
from __future__ import annotations

import base64
import http.client
import json
import os
import tempfile
import threading
import unittest

from ss_webhook_telegram import webhook

from . import support

MEDIA_AUTH = """\
[media]
enabled = true
path = "/media"
wait_timeout_secs = 30
concurrency = 2
max_clip_secs = 60
[media.auth]
user = "bot"
password = "s3cret"
"""


class RoutingTest(unittest.TestCase):
    def setUp(self):
        self.payloads = []
        self.media_calls = []

    def on_payload(self, payload):
        self.payloads.append(payload)

    def start(self, config, on_media=None):
        httpd = webhook.serve(config, self.on_payload, on_media)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.shutdown)
        self.addCleanup(httpd.server_close)
        self.port = httpd.server_address[1]

    def request(self, method, path, body=None, auth=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        headers = {}
        if auth:
            token = base64.b64encode(auth.encode()).decode()
            headers["Authorization"] = "Basic " + token
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        result = (resp.status, data, dict(resp.getheaders()))
        conn.close()
        return result

    def media_reply(self, code=200, path=None, error=None, headers=None):
        def on_media(payload):
            self.media_calls.append(payload)
            return webhook.MediaReply(code, error=error, path=path,
                                      headers=headers or {})
        return on_media

    def test_event_path_unchanged(self):
        self.start(support.load_config())
        self.assertEqual(self.request("GET", "/webhook")[0], 200)
        status, body, _ = self.request(
            "POST", "/webhook",
            body=json.dumps({"camera": "lift", "time": "2025-12-07 12:00:00"}))
        self.assertEqual(status, 200)
        self.assertEqual(len(self.payloads), 1)
        self.assertEqual(self.payloads[0]["camera"], "lift")
        self.assertEqual(self.request("POST", "/webhook", body=b"{bad")[0], 400)
        self.assertEqual(self.request("GET", "/nope")[0], 404)

    def test_media_routing_when_enabled(self):
        self.start(support.load_config(support.MEDIA_ENABLED),
                   self.media_reply(200, error="unused"))
        self.assertEqual(self.request("GET", "/media")[0], 200)
        status, _body, headers = self.request("GET", "/media/clip")
        self.assertEqual(status, 405)
        self.assertEqual(headers.get("Allow"), "POST")
        self.assertEqual(self.request("POST", "/media")[0], 405)
        self.assertEqual(self.request("POST", "/media/clip", body=b"{bad")[0], 400)

    def test_media_disabled_is_404(self):
        self.start(support.load_config(), self.media_reply(200))
        for method in ("GET", "POST"):
            self.assertEqual(self.request(method, "/media/clip")[0], 404, method)
        self.assertEqual(self.request("GET", "/media")[0], 404)

    def test_media_auth(self):
        self.start(support.load_config(MEDIA_AUTH), self.media_reply(404, error="x"))
        body = json.dumps({"camera_id": 16}).encode()
        self.assertEqual(self.request("POST", "/media/clip", body=body)[0], 401)
        self.assertEqual(self.request("POST", "/media/clip", body=body,
                                       auth="bot:wrong")[0], 401)
        self.assertEqual(self.request("POST", "/media/clip", body=body,
                                       auth="bot:s3cret")[0], 404)

    def test_media_returns_the_file_and_deletes_it(self):
        clip = tempfile.NamedTemporaryFile(suffix=".mp4", delete=False)
        clip.write(b"MP4PAYLOAD" * 50)
        clip.close()
        with open(clip.name, "rb") as fh:
            chunk = fh.read()
        self.start(support.load_config(support.MEDIA_ENABLED),
                   self.media_reply(200, path=clip.name,
                                    headers={"X-Clip-Duration": "5.0"}))
        body = json.dumps({"camera_id": 16, "timestamp": 1}).encode()
        status, data, headers = self.request("POST", "/media/clip", body=body)
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "video/mp4")
        self.assertEqual(headers["Content-Length"], str(len(chunk)))
        self.assertEqual(headers["X-Clip-Duration"], "5.0")
        self.assertEqual(data, chunk)
        self.assertFalse(os.path.exists(clip.name))
        self.assertEqual(self.media_calls[0]["camera_id"], 16)

    def test_media_callback_error_becomes_json(self):
        def boom(_payload):
            raise RuntimeError("kaboom")
        self.start(support.load_config(support.MEDIA_ENABLED), boom)
        status, data, _ = self.request("POST", "/media/clip",
                                       body=json.dumps({"camera_id": 16}).encode())
        self.assertEqual(status, 500)
        self.assertEqual(json.loads(data)["error"], "internal error")


if __name__ == "__main__":
    unittest.main()
