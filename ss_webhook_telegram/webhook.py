"""HTTP receiver for Surveillance Station Action Rule -> Webhook.

Accepts a POST on a configured path (Basic auth optional), parses the JSON body
and hands the event to the caller's callback. GET answers 200 as a no-op,
because SS "AUTO" tries GET first.

Also serves the on-demand clip API when ``[media]`` is enabled: a POST to
``{media.path}/clip`` runs the capture pipeline and returns the clip body.
"""
from __future__ import annotations

import base64
import hmac
import json
import logging
import os
import shutil
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_BODY_BYTES = 64 * 1024

# Well-known keys, plus tolerant aliases for the camera name. Any other key in
# the body is ignored.
KEY_ALIASES = {
    "camera": "camera",
    "device": "camera",
    "device_name": "camera",
    "name": "camera",
    "time": "time",
    "event_time": "time",
    "chat": "chat",
    "config": "config",
}

# Keys of the on-demand clip request body; kept verbatim (no %TOKEN% cleanup,
# no type coercion - the capture service validates).
MEDIA_KEYS = ("camera_id", "camera", "timestamp", "config")


@dataclass(frozen=True)
class MediaReply:
    """What the media callback returns: an error, or a clip file to stream."""

    code: int
    error: str | None = None
    path: str | None = None
    headers: dict = field(default_factory=dict)


def _clean(value):
    """Drop a value that is still an unsubstituted %TOKEN% or empty."""
    if value is None:
        return None
    if not isinstance(value, str):
        return value
    value = value.strip()
    if not value or (value.startswith("%") and value.endswith("%")):
        return None
    return value


def _normalize(raw):
    payload = {}
    for key, value in raw.items():
        target = KEY_ALIASES.get(str(key).strip().lower())
        if target is None:
            logging.debug("webhook: ignoring unknown key %r", key)
            continue
        if target == "config":
            payload["config"] = value if isinstance(value, dict) else None
        else:
            payload[target] = _clean(value)
    return payload


def _json_object(body):
    """Decode a JSON object body, or raise ValueError."""
    text = body.decode("utf-8", "replace").strip()
    if not text:
        raise ValueError("empty body")
    if text[:1] not in "{[":
        raise ValueError("body is not JSON: %r" % text[:200])
    try:
        raw = json.loads(text)
    except json.JSONDecodeError as e:
        raise ValueError("invalid JSON: %s" % e)
    if not isinstance(raw, dict):
        raise ValueError("JSON body is not an object")
    return raw


def parse_payload(body):
    """Parse a JSON webhook body into a normalized dict, or raise ValueError."""
    return _normalize(_json_object(body))


def parse_media_payload(body):
    """Parse an on-demand clip request into {camera_id, camera, timestamp, config}."""
    raw = _json_object(body)
    return {key: raw[key] for key in MEDIA_KEYS if key in raw}


def _authorized(auth, header):
    """Check Basic auth against a WebhookAuth (or allow everything if None)."""
    if auth is None:
        return True
    if not header or not header.startswith("Basic "):
        return False
    try:
        decoded = base64.b64decode(header[6:]).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return False
    user, _, password = decoded.partition(":")
    return (hmac.compare_digest(user, auth.user)
            and hmac.compare_digest(password, auth.password))


def _make_handler(config, on_payload, on_media):
    media = config.media
    media_on = on_media is not None

    class Handler(BaseHTTPRequestHandler):
        server_version = "ss_webhook_telegram"
        protocol_version = "HTTP/1.1"

        def setup(self):
            # Python 3.14 names a thread after its target function, so a request
            # thread would log as "Thread-N (process_request_thread)". Give it a
            # short, stable name so the log columns stay aligned; the request is
            # identified by its camera/tag anyway.
            threading.current_thread().name = "http"
            super().setup()

        def _path(self):
            return self.path.split("?", 1)[0]

        def handle_one_request(self):
            # A peer that closes a keep-alive connection (or vanishes mid-parse)
            # must not print a socketserver traceback; just drop the connection.
            try:
                super().handle_one_request()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                self.close_connection = True

        def _reply(self, code, text="ok"):
            body = text.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _reply_json(self, code, error, extra=None):
            body = json.dumps({"error": error}).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            for key, value in (extra or {}).items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)

        def _read_body(self):
            """Read and return the request body, or reply 400 and return None."""
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                self._reply_json(400, "bad length")
                return None
            if length <= 0 or length > MAX_BODY_BYTES:
                self._reply_json(400, "bad length")
                return None
            return self.rfile.read(length)

        def _send_media(self, reply):
            if reply.path is None:
                self._reply_json(reply.code, reply.error or "error",
                                 extra=reply.headers)
                return
            path = reply.path
            try:
                size = os.path.getsize(path)
            except OSError as e:
                logging.error("media: cannot stat the clip %s: %s", path, e)
                _unlink(path)
                self._reply_json(500, "clip file missing")
                return
            self.send_response(reply.code)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Content-Length", str(size))
            self.send_header("Connection", "close")
            for key, value in reply.headers.items():
                self.send_header(key, value)
            self.end_headers()
            try:
                with open(path, "rb") as fh:
                    shutil.copyfileobj(fh, self.wfile, 64 * 1024)
            except (BrokenPipeError, ConnectionResetError):
                logging.warning("media: client went away while sending %s", path)
            finally:
                self.close_connection = True
                _unlink(path)

        # -- la POST/webhook: as before -------------------------------------

        def _handle_webhook(self):
            if not _authorized(config.webhook_auth,
                               self.headers.get("Authorization")):
                logging.warning("webhook: rejected request from %s (bad auth)",
                                self.client_address[0])
                self._reply(401, "unauthorized")
                return
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                self._reply(400, "bad length")
                return
            if length <= 0 or length > MAX_BODY_BYTES:
                self._reply(400, "bad length")
                return
            body = self.rfile.read(length)
            try:
                payload = parse_payload(body)
            except ValueError as e:
                logging.warning("webhook: unparsable body from %s: %s",
                                self.client_address[0], e)
                self._reply(400, "bad payload")
                return
            if not payload.get("camera"):
                logging.warning("webhook: payload without a camera name: %r", payload)
                self._reply(400, "no camera")
                return
            payload["_received_at"] = time.time()
            on_payload(payload)
            self._reply(200, "ok")

        def _handle_media(self):
            if not _authorized(media.auth, self.headers.get("Authorization")):
                logging.warning("media: rejected request from %s (bad auth)",
                                self.client_address[0])
                self._reply_json(401, "unauthorized")
                return
            body = self._read_body()
            if body is None:
                return
            try:
                payload = parse_media_payload(body)
            except ValueError as e:
                logging.warning("media: unparsable body from %s: %s",
                                self.client_address[0], e)
                self._reply_json(400, "bad payload")
                return
            try:
                reply = on_media(payload)
            except Exception:
                logging.exception("media: request handler failed")
                self._reply_json(500, "internal error")
                return
            self._send_media(reply)

        def do_GET(self):  # SS "AUTO" probes with GET first
            path = self._path()
            if path == config.webhook_path:
                self._reply(200, "ok")
                return
            if media_on and path == media.path:
                self._reply(200, "ok")
                return
            if media_on and path == media.clip_path:
                self._reply_json(405, "method not allowed",
                                 extra={"Allow": "POST"})
                return
            self._reply(404, "not found")

        def do_POST(self):
            path = self._path()
            if path == config.webhook_path:
                self._handle_webhook()
                return
            if media_on and path == media.clip_path:
                self._handle_media()
                return
            if media_on and path == media.path:
                self._reply_json(405, "method not allowed",
                                 extra={"Allow": "GET"})
                return
            self._reply(404, "not found")

        def log_message(self, fmt, *args):
            logging.debug("webhook %s - %s", self.address_string(), fmt % args)

    return Handler


def _unlink(path):
    try:
        os.unlink(path)
    except OSError:
        pass


def serve(config, on_payload, on_media=None):
    """Build (but do not start) the HTTP server for config.webhook_listen.

    `on_media` is the on-demand clip callback; pass None (or leave [media]
    disabled) and the media paths answer 404.
    """
    host, _, port = config.webhook_listen.rpartition(":")
    if not host:
        host = "0.0.0.0"
    try:
        port = int(port)
    except ValueError:
        raise ValueError("webhook.listen must be host:port, got %r"
                         % config.webhook_listen)
    handler = _make_handler(config, on_payload,
                            on_media if config.media.enabled else None)
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    return httpd
