# Logging, errors and metrics

## Logging from the Rust core

The gateway, REST client, cache and cluster mesh run in Rust and report through Python's
`logging`, so a bot needs nothing beyond its usual logging setup:

```python
import logging

logging.basicConfig(level=logging.INFO)
logging.getLogger("luna.core.gateway").setLevel(logging.DEBUG)
```

Each Rust module logs under `luna.core.<area>`:

| Logger | What it reports |
| --- | --- |
| `luna.core.gateway.shard` | connects, resumes, invalid sessions, close codes, missed heartbeats |
| `luna.core.http` | rate limits hit (route, wait, global or bucket), a rejected bot token |
| `luna.core.ratelimit.bucket` | DEBUG: requests waiting for a bucket to reset |
| `luna.core.cache` | DEBUG: gateway events the cache could not parse |
| `luna.core.mesh` | cluster links dropped or idle, rejected peers |
| `luna.core.db.memory` | the JSON database failing to write on close |

Structured fields are appended to the message (`rate limited route=GET /gateway/bot retry_after=1.2s`)
and are also available as `record.fields`, a `dict[str, str]`, for JSON formatters. The record's
`pathname`, `lineno`, `threadName` and `created` describe where and when the event happened in
Rust. Rust's TRACE level arrives as level 5, registered under the name `TRACE`.

Logger levels are pushed down to Rust, so an event below its logger's effective level is skipped
before it is even formatted. A level change takes effect within a second, or immediately after
`luna.log.refresh()`. Events are handed to Python through a queue drained by a daemon thread,
so a shard never waits for the GIL; if 10,000 events pile up, newer ones are dropped and counted
in `luna.log.stats().dropped`. `luna.log.flush()` logs everything queued so far, which is useful
in tests. `luna.log.uninstall()` stops forwarding altogether.

Logs written through the `log` crate by Rust dependencies (the HTTP and TLS stacks) are not
forwarded.

## Errors

Luna raises two families of exceptions. `luna.errors` re-exports both, so import from there.

```text
LunaError                      raised by the Python layer
├── HTTPException              Discord answered with a non-2xx status
│   ├── BadRequest             400
│   ├── Unauthorized           401
│   ├── Forbidden              403
│   ├── NotFound               404
│   ├── RateLimited            429 after retries ran out
│   └── DiscordServerError     5xx after retries ran out
├── SearchIndexing             message search answered 202
├── ClusterRequestError        another cluster failed a request
│   └── ClusterTimeout
└── DatabaseError              luna.database
    ├── DatabaseUnavailable, SchemaError, QueryError, RecordNotFound
    ├── UniqueViolation, UnsupportedOperation
    └── TransactionConflict, TransactionClosed

LunaNativeError               raised by the Rust core before or instead of an HTTP answer
├── RequestsHalted             invalid request budget nearly spent; nothing was sent
├── TokenRejected              the bot token got a 401 earlier; nothing was sent
├── DeadWebhook                the webhook returned 404 earlier; nothing was sent
├── InvalidRoute               a route template or parameter was rejected
├── TransportError             the connection failed or timed out
├── GatewayError, VoiceError, RedisError, SnapshotError
└── MeshError
```

To catch everything Luna raises, catch `(LunaError, LunaNativeError)`.

Every `HTTPException` carries what you need to act on it or report it:

| Attribute | Meaning |
| --- | --- |
| `status` | HTTP status |
| `code` | Discord's [JSON error code](https://docs.discord.com/developers/topics/opcodes-and-status-codes#json), 0 when the body had none |
| `text` | Discord's message |
| `errors` | the per-field `errors` object, as JSON, for 400s |
| `route` | `"METHOD /template"`, such as `"POST /channels/{channel_id}/messages"` |
| `request_id` | `x-request-id`, or Cloudflare's `cf-ray` when Discord sends none; quote it to Discord support |

`RateLimited` adds `retry_after` (seconds) and `is_global`. The route never contains IDs or
tokens, so it is safe to log and to use as a metric label.

The REST errors from the native core (`RequestsHalted`, `TokenRejected`, `DeadWebhook`,
`TransportError`) carry the same `route`. `RequestsHalted.retry_after` is how long until the
budget recovers and `DeadWebhook.webhook_id` names the webhook.

```python
from luna.errors import Forbidden, RateLimited

try:
    await channel.send("hi")
except Forbidden as e:
    log.warning("missing permissions on %s (code %d, request %s)", e.route, e.code, e.request_id)
except RateLimited as e:
    log.warning("still rate limited on %s after retries; retry in %.1fs", e.route, e.retry_after)
```

## Metrics

Pass any `luna.metrics.MetricsSink` to the bot. Luna ships `PrometheusSink`, `PostHogSink`,
`CallbackSink` and, with the `otel` extra, an OpenTelemetry sink:

```console
pip install 'luna[otel]'
```

```python
from luna.metrics.otel import OpenTelemetrySink

sink = OpenTelemetrySink()  # the global meter and tracer providers
```

Counters, gauges and histograms go to the meter provider; `event` calls become zero-length spans
with the properties as attributes. The sink never flushes or shuts the providers down: the
application configures and owns them, together with their exporters.
