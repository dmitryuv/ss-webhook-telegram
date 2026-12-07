# On-demand clip API

A synchronous endpoint that returns a ready clip for a given camera and start
time. It is an **additional** module: the event path (Action Rule webhook ->
episode -> Telegram) is unchanged, and the endpoint is **off by default**.

It exists so an external consumer (for example a chat bot) can ask the service
for a clip over HTTP and get the MP4 in the response body, instead of
re-implementing the recording download and the ffmpeg cut, and instead of
depending on the station's live snapshot API.

## Enabling

```toml
[media]
enabled = true             # off by default
path = "/media"            # the clip endpoint is POST <path>/clip
wait_timeout_secs = 30     # budget on top of the window's expected ready moment
concurrency = 2            # simultaneous requests; extra ones get 503
max_clip_secs = 60         # upper bound for config.video_max_length_secs

[media.auth]               # optional, but recommended
user = "bot"
password = "CHANGE_ME"
```

The endpoint listens on the same address and port as `[webhook]` (`listen`).
With `enabled = false` (the default) the media paths answer `404` and nothing
else changes.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Turn the endpoint on |
| `path` | `/media` | Base path; the clip endpoint is `<path>/clip` |
| `wait_timeout_secs` | `30` | Budget **on top of** the moment the material is expected to be ready |
| `concurrency` | `2` | Simultaneous requests; a request that waits too long for a free slot gets `503` |
| `max_clip_secs` | `60` | Upper bound for the requested clip length |
| `auth.user`, `auth.password` | - | Optional Basic auth (`[media.auth]`). The endpoint runs ffmpeg, so set it unless the listener is on a trusted network |

## Request

`POST <path>/clip`, `Content-Type: application/json`:

```json
{
  "camera_id": 16,
  "timestamp": 1733573000,
  "config": { "video_max_length_secs": 10 }
}
```

- **`camera_id`** (integer) is the preferred key: it is the camera id from
  `Camera.List` and survives a rename. **`camera`** (the name, as in the webhook
  body) is an optional fallback. If both are present, `camera_id` wins.
- **`timestamp`** is epoch seconds and marks the **start** of the clip. It uses
  its own name (`time` is the webhook's `%EVENT_TIME%` string, which carries no
  zone). "The last N seconds" is `timestamp = now - N`; "N seconds from now" is
  `timestamp = now`, and the service waits for the material to exist. A
  timestamp more than a couple of seconds in the future is rejected.
- **`config`** uses the **same keys** as `[defaults]` and the webhook `config`
  object. Only the clip-relevant keys apply: the endpoint forces
  `burst_photos = 0`, `video_skip_first_n_secs = 0` and `video_format = "mp4"`.
  The length is `config.video_max_length_secs` (bounded by `max_clip_secs`); the
  default comes from `[defaults]`.

## Response

| Status | Body | When |
|---|---|---|
| `200` | `video/mp4` | The clip; the file is removed after it is sent |
| `400` | `{"error": ...}` | Malformed JSON, no `camera_id`/`camera`, bad or future `timestamp`, length out of range |
| `401` | `{"error": ...}` | Bad Basic auth (when `[media.auth]` is set) |
| `404` | `{"error": ...}` | Unknown camera, no recording covers the interval, or the API is disabled |
| `405` | `{"error": ...}` | `GET <path>/clip` |
| `503` | `{"error": ...}` | All `concurrency` slots are busy, or the service is shutting down |
| `504` | `{"error": ...}` | The material did not appear within the wait budget |
| `500` | `{"error": ...}` | ffmpeg / file-system / station error |

A `200` carries `Content-Length` and these headers:

- `X-Clip-Duration` - the actual length of the returned clip, in seconds;
- `X-Clip-Short: 1` - the clip is shorter than requested (a hole in the
  recording, or the retries were exhausted). The body is still a valid clip;
- `Cache-Control: no-store`.

`GET <path>` answers `200` (health check). `GET <path>/clip` answers `405`.

## Example

```bash
curl -sS -u bot:CHANGE_ME -X POST http://<host>:8099/media/clip \
  -H 'Content-Type: application/json' \
  -d '{"camera_id":16,"timestamp":'"$(( $(date +%s) - 10 ))"',"config":{"video_max_length_secs":10}}' \
  -D - -o clip.mp4
ffprobe clip.mp4
```

## Notes

- The endpoint shares the event pipeline: it plans a recording window from
  `timestamp`, downloads it and runs the same single ffmpeg pass an episode
  uses. It never writes episode state, so a manual request cannot eat the
  cooldown of real events.
- It also shares the `processing_threads` ffmpeg pool, so a manual clip can
  delay an event clip by one encode.
- The clip and its intermediate fragments are removed after the response.
- The endpoint answers from the recording index, not by retrying forever: if
  the requested interval has no recording at all (for example a camera that
  records only on events, asked at a quiet moment), it returns `404` at once.
  `504` is reserved for material that is genuinely still being written.
