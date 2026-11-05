# REST and rate limits

## The REST client

`bot.rest` has a typed method for every documented HTTP endpoint (see the
[coverage report](coverage.md)). The methods are grouped by Discord resource under
`luna/rest/endpoints/`, and request bodies are `...Payload` structs from {mod}`luna.models`,
where an unset field is left out and `None` clears a value:

```{literalinclude} snippets/rest.py
:language: python
:start-after: "# [docs:payload]"
:end-before: "# [/docs:payload]"
:dedent:
```

Webhook and interaction token routes are sent without the bot token. Routes that need a user's
OAuth2 token go through `bot.rest.oauth2(access_token)`: it shares the invalid-request budget
(which is per IP) but gets its own rate limit buckets, and a rejected user token never disables
the bot token.

```{literalinclude} snippets/rest.py
:language: python
:start-after: "# [docs:oauth2]"
:end-before: "# [/docs:oauth2]"
:dedent:
```

Anything else is still reachable with `bot.rest.raw(Route.of(...), json=...)`, which returns the
response body:

```{literalinclude} snippets/rest.py
:language: python
:start-after: "# [docs:raw]"
:end-before: "# [/docs:raw]"
```

`RestConfig` (`Bot(rest=RestConfig(...))`) sets the timeout, retries, the global requests per
second and the invalid-request thresholds described below.

## The Cloudflare ban

Discord bans an IP for a while after **10,000 responses with status 401, 403 or 429 in 10
minutes**; 429s with `X-RateLimit-Scope: shared` are exempt
([Discord's documentation](https://docs.discord.com/developers/topics/rate-limits#invalid-request-limit-aka-cloudflare-bans)).
Luna counts these responses in a one-second-resolution sliding window and **stops sending before
the threshold** (90% by default, `RestConfig.invalid_halt_ratio`), raising `RequestsHalted` with
the time until the window drains:

```{literalinclude} snippets/rest.py
:language: python
:start-after: "# [docs:halted]"
:end-before: "# [/docs:halted]"
```

It also:

- disables authenticated requests after the first 401, since a rejected token fails every
  request after it;
- never retries a webhook that returned 404 (Discord restricts repeated calls to deleted
  webhooks);
- learns per-route buckets from `X-RateLimit-*` headers instead of hard-coding them, keyed by
  major parameters;
- enforces the 50 requests/second global limit (interaction callbacks are exempt, as Discord
  specifies);
- splits the global and invalid-request budgets between the workers of one supervisor, since
  both limits are per token or per IP, not per process;
- percent-encodes every route parameter and rejects `.`/`..`, so user input cannot redirect a
  request to another endpoint.

`RestClient.stats()` (`bot.rest.stats()`) exposes the live 401/403/429 counts; they are also
exported as [metrics](metrics.md).

## Gateway limits

On the gateway, Luna respects 120 sends per 60 seconds (with headroom for heartbeats),
identifies in `shard_id % max_concurrency` buckets five seconds apart, and refuses to identify
once only `identify_reserve` daily session starts remain (`ShardConfig.identify_reserve`, 10 by
default). Running out of them makes Discord reset the token. With Redis, the identify buckets and
the session budget are shared by every process using the same token; see
[Clustering](clustering.md#restarts-and-snapshots).
