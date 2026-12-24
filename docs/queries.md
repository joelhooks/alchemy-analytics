# Saved queries

The pipeline writes every event as JSON into the `value` column of `default.events_raw`. It uses `SELECT *`, so there is no fixed column schema. Read fields with Cloudflare's JSON functions.

Delivery is best-effort. A sink failure can lose an event, and a retry can duplicate one. Count `DISTINCT messageId`, not rows. Sinks flush on their own cadence, so recent writes may not show yet.

Replace `app.example.com` with the `host` your Worker records. Set `host` in `withEventCapture` for a fixed service label. Several Workers can share one stream, so group by host before you count traffic.

## Traffic by path and agent

```sql
SELECT json_get_str(value, 'server', 'host') AS service,
       json_get_str(value, 'body', 'method') AS method,
       json_get_str(value, 'body', 'path') AS path,
       json_get_str(value, 'server', 'userAgent') AS user_agent,
       count(DISTINCT json_get_str(value, 'messageId')) AS requests
FROM default.events_raw
WHERE json_get_str(value, 'server', 'host') = 'app.example.com'
  AND json_get_str(value, 'body', 'type') = 'request'
GROUP BY service, method, path, user_agent
ORDER BY requests DESC;
```

`userAgent` is the raw header the client sent. Bucket it in your own body schema if you need fewer groups.

## 5xx by path and release

`releaseVersion` is not a base field. The example assumes you add it to your own body schema. Replace the two ISO bounds with your observation window.

```sql
WITH requests AS (
  SELECT json_get_str(value, 'messageId') AS id,
         json_get_str(value, 'body', 'path') AS path,
         json_get_str(value, 'body', 'releaseVersion') AS release,
         json_get_int(value, 'body', 'status') AS status
  FROM default.events_raw
  WHERE json_get_str(value, 'server', 'host') = 'app.example.com'
    AND json_get_str(value, 'server', 'receivedAt') >= '2026-01-01T00:00:00.000Z'
    AND json_get_str(value, 'server', 'receivedAt') < '2026-01-01T01:00:00.000Z'
), deduplicated AS (
  SELECT DISTINCT id, path, release, status FROM requests
)
SELECT path, release, count(*) AS requests,
       sum(CASE WHEN status >= 500 THEN 1 ELSE 0 END) AS errors,
       1.0 * sum(CASE WHEN status >= 500 THEN 1 ELSE 0 END) / count(*) AS error_rate
FROM deduplicated
GROUP BY path, release;
```

An absent release, a path with no events, or a pending flush means "unknown". It does not mean "clean".

## Discovery traffic

```sql
SELECT json_get_str(value, 'body', 'path') AS path,
       json_get_str(value, 'body', 'accept') AS accept,
       count(DISTINCT json_get_str(value, 'messageId')) AS requests
FROM default.events_raw
WHERE json_get_str(value, 'server', 'host') = 'app.example.com'
  AND json_get_str(value, 'body', 'path') IN ('/', '/llms.txt', '/robots.txt')
GROUP BY path, accept;
```

## Latency percentiles

`durationMs` runs from the start of the handler until its response exists. It excludes streaming body delivery, background capture and sink flush. Restrict to a `receivedAt` window and one service for operational use.

```sql
WITH requests AS (
  SELECT DISTINCT json_get_str(value, 'messageId') AS id,
         json_get_str(value, 'server', 'host') AS service,
         json_get_str(value, 'body', 'path') AS path,
         json_get_float(value, 'body', 'durationMs') AS duration
  FROM default.events_raw
  WHERE json_get_str(value, 'body', 'type') = 'request'
)
SELECT service, path, count(*) AS requests,
       approx_percentile_cont(duration, 0.50) AS p50_ms,
       approx_percentile_cont(duration, 0.95) AS p95_ms,
       approx_percentile_cont(duration, 0.99) AS p99_ms
FROM requests
GROUP BY service, path;
```

The queries above use Cloudflare's documented JSON and aggregate functions. They have not been run against a live catalog from this repository.

## Wide events

Rows written through `alchemy-analytics/wide`. Replace `acme`, the time window and the example values. These were run on Basin's live engine on 2026-12-24, over made-up rows.

Bound `__ingest_ts` as well as `receivedAt`. The first lets the engine skip files: for one day of a 3-million-row table it read 7 MB instead of 192 MB, for the same answer. Start it 5 minutes before the events and end it a day after, since the collector takes rows stamped up to 5 minutes ahead and up to a day old.

Always filter by tenant, and return it. When several customers share a table, check it again on every row that comes back.

### Who is being refused, and why

```sql
WITH wide AS (
  SELECT DISTINCT json_get_str(value, 'messageId') AS id,
         json_get_str(value, 'server', 'receivedAt') AS at,
         json_get_str(value, 'body', 'tenant') AS tenant,
         json_get_str(value, 'body', 'operation') AS operation,
         json_get_str(value, 'body', 'role') AS role,
         json_get_str(value, 'body', 'denyReason') AS deny_reason,
         json_get_str(value, 'body', 'actorRef') AS actor_ref
  FROM default.events_raw
  WHERE json_get_str(value, 'body', 'type') = 'wide'
    AND json_get_str(value, 'body', 'tenant') = 'acme'
    AND __ingest_ts >= '2025-12-31T23:55:00Z'
    AND __ingest_ts < '2026-01-03T00:00:00Z'
    AND json_get_str(value, 'server', 'receivedAt') >= '2026-01-01T00:00:00.000Z'
    AND json_get_str(value, 'server', 'receivedAt') < '2026-01-02T00:00:00.000Z'
)
SELECT tenant, operation, role, deny_reason,
       count(*) AS refusals, count(DISTINCT actor_ref) AS people
FROM wide
WHERE deny_reason IS NOT NULL
GROUP BY tenant, operation, role, deny_reason
ORDER BY refusals DESC
LIMIT 50;
```

### What is slow or failing

`toolName` is an example of an app's own field.

```sql
WITH wide AS (
  SELECT DISTINCT json_get_str(value, 'messageId') AS id,
         json_get_str(value, 'server', 'receivedAt') AS at,
         json_get_str(value, 'body', 'tenant') AS tenant,
         json_get_str(value, 'body', 'toolName') AS tool_name,
         json_get_str(value, 'body', 'outcome') AS outcome,
         json_get_float(value, 'body', 'durationMs') AS duration_ms
  FROM default.events_raw
  WHERE json_get_str(value, 'body', 'type') = 'wide'
    AND json_get_str(value, 'body', 'tenant') = 'acme'
    AND __ingest_ts >= '2025-12-31T23:55:00Z'
    AND __ingest_ts < '2026-01-03T00:00:00Z'
    AND json_get_str(value, 'server', 'receivedAt') >= '2026-01-01T00:00:00.000Z'
    AND json_get_str(value, 'server', 'receivedAt') < '2026-01-02T00:00:00.000Z'
)
SELECT tenant, tool_name, count(*) AS calls,
       sum(CASE WHEN outcome = 'error' THEN 1 ELSE 0 END) AS errors,
       approx_percentile_cont(duration_ms, 0.50) AS p50_ms,
       approx_percentile_cont(duration_ms, 0.95) AS p95_ms
FROM wide
GROUP BY tenant, tool_name
ORDER BY p95_ms DESC
LIMIT 50;
```

### Everything one person did

Get the refs with `refsOf(scope, "actor", accountId)`, one for each key version still held. Never put the account id in a query.

```sql
WITH wide AS (
  SELECT DISTINCT json_get_str(value, 'messageId') AS id,
         json_get_str(value, 'server', 'receivedAt') AS at,
         json_get_str(value, 'body', 'tenant') AS tenant,
         json_get_str(value, 'body', 'actorRef') AS actor_ref,
         json_get_str(value, 'body', 'operation') AS operation,
         json_get_str(value, 'body', 'decision') AS decision,
         json_get_str(value, 'body', 'outcome') AS outcome,
         json_get_str(value, 'body', 'errorTag') AS error_tag,
         json_get_float(value, 'body', 'durationMs') AS duration_ms,
         json_get_str(value, 'body', 'traceId') AS trace_id
  FROM default.events_raw
  WHERE json_get_str(value, 'body', 'type') = 'wide'
    AND json_get_str(value, 'body', 'tenant') = 'acme'
    AND __ingest_ts >= '2025-12-31T23:55:00Z'
    AND __ingest_ts < '2026-01-03T00:00:00Z'
    AND json_get_str(value, 'server', 'receivedAt') >= '2026-01-01T00:00:00.000Z'
    AND json_get_str(value, 'server', 'receivedAt') < '2026-01-02T00:00:00.000Z'
)
SELECT tenant, at, operation, decision, outcome, error_tag, duration_ms, trace_id
FROM wide
WHERE actor_ref IN ('r1_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')
ORDER BY at DESC
LIMIT 100;
```

### Did the last release break something

```sql
WITH wide AS (
  SELECT DISTINCT json_get_str(value, 'messageId') AS id,
         json_get_str(value, 'server', 'receivedAt') AS at,
         json_get_str(value, 'body', 'tenant') AS tenant,
         json_get_str(value, 'body', 'release') AS release,
         json_get_str(value, 'body', 'operation') AS operation,
         json_get_str(value, 'body', 'outcome') AS outcome
  FROM default.events_raw
  WHERE json_get_str(value, 'body', 'type') = 'wide'
    AND json_get_str(value, 'body', 'tenant') = 'acme'
    AND __ingest_ts >= '2025-12-31T23:55:00Z'
    AND __ingest_ts < '2026-01-03T00:00:00Z'
    AND json_get_str(value, 'server', 'receivedAt') >= '2026-01-01T00:00:00.000Z'
    AND json_get_str(value, 'server', 'receivedAt') < '2026-01-02T00:00:00.000Z'
)
SELECT tenant, release, operation, count(*) AS calls,
       1.0 * sum(CASE WHEN outcome = 'error' THEN 1 ELSE 0 END) / count(*) AS error_rate
FROM wide
GROUP BY tenant, release, operation
ORDER BY error_rate DESC
LIMIT 50;
```

### How many events landed each hour

Compare `landed` with the app's own count for the same hour. `at` is the time of the event, so a late row lands in the right hour.

```sql
SELECT json_get_str(value, 'body', 'tenant') AS tenant,
       substr(json_get_str(value, 'server', 'receivedAt'), 1, 13) AS hour,
       count(DISTINCT json_get_str(value, 'messageId')) AS landed,
       count(*) - count(DISTINCT json_get_str(value, 'messageId')) AS repeats
FROM default.events_raw
WHERE json_get_str(value, 'body', 'type') = 'wide'
  AND json_get_str(value, 'body', 'tenant') = 'acme'
  AND __ingest_ts >= '2025-12-31T23:55:00Z'
  AND __ingest_ts < '2026-01-03T00:00:00Z'
  AND json_get_str(value, 'server', 'receivedAt') >= '2026-01-01T00:00:00.000Z'
  AND json_get_str(value, 'server', 'receivedAt') < '2026-01-02T00:00:00.000Z'
GROUP BY json_get_str(value, 'body', 'tenant'),
         substr(json_get_str(value, 'server', 'receivedAt'), 1, 13)
ORDER BY hour
LIMIT 200;
```
