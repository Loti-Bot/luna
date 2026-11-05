# Metrics and the loop watchdog

## Sinks

Pass `metrics=` one object, or a list of them, implementing `MetricsSink`:

```{literalinclude} snippets/metrics.py
:language: python
:start-after: "# [docs:sinks]"
:end-before: "# [/docs:sinks]"
```

| Sink | What it does |
| --- | --- |
| `PrometheusSink(port=9464)` | Serves `/metrics` on 127.0.0.1, with a cap on the number of series (`max_series`). |
| `PostHogSink(api_key)` | Sends events to PostHog in batches from a bounded buffer, with HTTP off the event loop. |
| `CallbackSink(fn)` | Calls `fn` with every measurement, for StatsD, Datadog or anything else. |

```{literalinclude} snippets/metrics.py
:language: python
:start-after: "# [docs:callback]"
:end-before: "# [/docs:callback]"
```

A custom sink implements `increment`, `gauge`, `observe` and `event`.

## What is measured

| Area | Metrics |
| --- | --- |
| Gateway | `luna_gateway_events_total`, `luna_gateway_events_forwarded_total`, `luna_gateway_decode_errors_total` |
| Shards | `luna_shard_latency_seconds`, `luna_shard_up`, `luna_shard_status_changes_total` |
| REST | `luna_rest_requests_total`, `luna_rest_client_errors_total`, `luna_rest_server_errors_total`, `luna_rest_rate_limited_total`, `luna_rest_halted_total`, `luna_rest_buckets` |
| Invalid requests | `luna_rest_invalid_requests_window`, `luna_rest_invalid_requests_limit` (see [Rate limits](rate-limits.md)) |
| Cache | `luna_cache_entries`, `luna_cache_evictions` |
| Commands | `luna_command_invocations_total`, `luna_command_errors_total`, `luna_command_duration_seconds`, and a `command_used` event |
| Handlers | `luna_handlers_in_flight`, `luna_handler_errors_total`, `luna_handler_duration_seconds` |
| Loops and jobs | `luna_loop_errors_total`, `luna_jobs_total`, `luna_job_duration_seconds`, `luna_job_lateness_seconds` |
| Event loop | `luna_event_loop_blocks_total`, `luna_event_loop_blocked_seconds`, and an `event_loop_blocked` event |

## Blocked event loops

The loop watchdog samples the event loop thread's Python stack from a separate thread while the
loop is stalled. It reports how long the stall lasted and the line most often on top of the
stack, for example `cogs/music.py:88 in fetch_lyrics`, as a log warning, metrics, and a
`LoopBlocked` event:

```{literalinclude} snippets/metrics.py
:language: python
:start-after: "# [docs:watchdog]"
:end-before: "# [/docs:watchdog]"
```

`threshold` is how long the loop must be stuck before it counts (0.25 seconds by default), and
`interval` how often the loop checks in. Time spent in a C extension that released the GIL
still counts toward the duration, and the reported line is the Python call that entered it.
