# Spoor

Capture-first, privacy-first request analytics for [Effect](https://effect.website) apps, with infrastructure declared through [Alchemy](https://alchemy.run).

A Cloudflare Worker gets one layer, `Spoor({ id })`. It declares an R2 bucket, a Pipelines stream, an R2 Data Catalog, an Iceberg sink and the pipeline. Then it hands your app an `EventSink`. A Node process gets `NodeEventSink`, which posts batches to an ingest route on your own Worker.

Capture never changes a response or a caller's result. A broken sink is logged and ignored.

Spoor is the trail an animal leaves behind. This is the package that was called `alchemy-analytics`, and the repository still is. **Basin** here always means Cloudflare's service: Basin Pipelines, Catalog and SQL.

<details>
<summary>Moving from <code>alchemy-analytics</code></summary>

1. In `package.json`, change the dependency's name to `@rat-stack/spoor` and point it at a new commit. The GitHub address stays the same. Check the `allowBuilds` line below. Change the name in your imports too; the paths after it are the same.
2. Change `Basin({ id })` to `Spoor({ id })`. **Keep your `id`.** Your storage is named from it, so the same id keeps the same bucket and table.
3. Read the deploy plan. It should replace and delete nothing. If it does, stop.

`basinFoundation`, `basinStream` and `icebergSink` keep their names, because they declare Cloudflare Basin storage. The table, event format, refs and environment variables haven't changed.

</details>

## Install

```sh
pnpm add github:joelhooks/alchemy-analytics#<commit> effect@4.2.0
# Workers that declare infrastructure also need Alchemy:
pnpm add alchemy@2.0.0-beta.87 @alchemy.run/cloudflare@2.0.0-beta.87
```

Effect is a peer dependency, `~4.2.0`, so your app and this package share one runtime. Alchemy and `@alchemy.run/cloudflare` are optional peers. Only `@rat-stack/spoor/basin` imports them.

**Spoor isn't on npm.** Install it from GitHub at a commit you've chosen, and import it as `@rat-stack/spoor`. The `prepare` script builds `dist`, and pnpm runs it only if your `pnpm-workspace.yaml` allows it. **The line depends on your pnpm version,** and each version refuses the other's line:

```yaml
allowBuilds:
  # pnpm 11.29. Change it whenever you change the commit.
  "@rat-stack/spoor@https://codeload.github.com/joelhooks/alchemy-analytics/tar.gz/<commit>": true
```

```yaml
allowBuilds:
  # pnpm 11.3. It allows any commit, so pin the commit in package.json.
  "@rat-stack/spoor": true
```

We tried only those two versions. If yours fails with `ERR_PNPM_INVALID_VERSION_UNION`, use the short line. If it fails with `ERR_PNPM_GIT_DEP_PREPARE_NOT_ALLOWED`, use the long one.

## Entry points

| Import                            | What it gives you                                                                                                                                                                                              |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@rat-stack/spoor`                | `withEventCapture`, `DEFAULT_CAPTURE_TIMEOUT`, `redactIdSegments`, `captureEvent`, `EventSink`, `EventSinkError`, `VisitorSalt`, `VISITOR_COOKIE`, the schemas, `rawEventSchema`, `toRawEvent`, `fromRawEvent` |
| `@rat-stack/spoor/basin`          | `Spoor`, `basinFoundation`, `basinStream`, `icebergSink`, `EVENTS_TABLE`                                                                                                                                       |
| `@rat-stack/spoor/ingest`         | `withIngestRoute`, `ingestEvents`, `IngestBatchSchema`, the ingest limits                                                                                                                                      |
| `@rat-stack/spoor/node`           | `NodeEventSink`, `nodeEventSink`, the buffer defaults                                                                                                                                                          |
| `@rat-stack/spoor/memory`         | `memoryEventsLayer`, `EventSinkMemory` for tests                                                                                                                                                               |
| `@rat-stack/spoor/wide`           | `wideEvent`, `wideLayer`, the field kinds, `refOf`, `refsOf`, `wideSender`, `TokenUnavailable`                                                                                                                 |
| `@rat-stack/spoor/wide-collector` | `withWideCollector`, `CheckUnavailable`                                                                                                                                                                        |
| `@rat-stack/spoor/wide-reader`    | `wideReader`, `WideReader`, `ReadScope`                                                                                                                                                                        |
| `@rat-stack/spoor/wide-operator`  | `operatorScope`, for reads across every customer                                                                                                                                                               |

## Worker: one layer, one line

```ts
import { withEventCapture } from "@rat-stack/spoor";
import { Spoor } from "@rat-stack/spoor/basin";
import * as Cloudflare from "@alchemy.run/cloudflare";
import { Effect, Layer } from "effect";

const inBackground = (effect: Effect.Effect<void>) =>
  Effect.gen(function* () {
    const execution = yield* Cloudflare.WorkerExecutionContext;
    yield* execution.waitUntil(effect);
  });

// Inside your Worker's Effect:
const events = yield * Layer.build(Spoor({ id: "app" }));

const fetch = withEventCapture({
  identityMode: "daily",
  runInBackground: inBackground,
})(app).pipe(Effect.provideContext(events));
```

`Spoor({ id })` declares these resources. Each is retained on removal.

| Logical id            | Resource                                                            |
| --------------------- | ------------------------------------------------------------------- |
| `${id}EventsBucket`   | R2 bucket                                                           |
| `${id}EventsStream`   | Pipelines stream, with public HTTP ingest off                       |
| `${id}VisitorSalt`    | Alchemy `Random`, the salt for visitor and IP hashes                |
| `${id}EventsCatalog`  | R2 Data Catalog on the bucket                                       |
| `${id}EventsSink`     | Iceberg sink: zstd Parquet, namespace `default`, table `events_raw` |
| `${id}EventsPipeline` | `INSERT INTO <sink> SELECT * FROM <stream>`                         |

The catalog, sink and pipeline are declared at deploy time only. They need `EVENTS_SINK_TOKEN`, an R2 admin read-and-write token, in the deploying process's environment. The token is never bound to the Worker. **It can read and write every bucket in your Cloudflare account.** We tried one limited to a single bucket's files and catalog, and Cloudflare refused to make the sink: "the provided token is not authorized the provided bucket or account_id". So use it only when you deploy, and never put it in an app.

Cloudflare also keeps a token to run compaction and expiry with. Set `EVENTS_CATALOG_TOKEN` to one that can read and write only this bucket's files and catalog; our live test's clean-up ran on a token like that. Then a sink token that expires doesn't stop deleted rows from being cleared. Without it, the catalog gets the sink's token, as before. Each token reaches one bucket, so two Spoors in one app need two: name them with `Spoor({ id, catalogTokenVariable })`.

Rows you delete stay in old files until their snapshots expire, and `Spoor` doesn't turn that on by itself. Pass `maintenance` to set it; [the delete tool's README](tools/erase/README.md#deleted-isnt-erased-yet) has the settings. Once a snapshot expires you can't restore it.

Changing a catalog's compaction or expiry also needs "Workers R2 Data Catalog Write" for the whole account, on the token you deploy with. To declare only the bucket, stream and salt and send nothing, use `basinFoundation({ id })`. It needs neither token, so start there if your clean-up token has to name a bucket that doesn't exist yet.

### Identity modes

- `"daily"` sets no cookie. Each UTC day it derives a day salt from the stored salt, `hash(salt, "day", utcDay)`. The anonymous id is a hash of the day salt, IP and user agent, and `ipHash` is a hash of the day salt and IP. Nothing on a daily event is hashed with the permanent salt, so two days of the same visitor share no identifier.
- `"persistent"` sets a first-party `rat_vid` cookie with a random id on HTML responses. `ipHash` uses the permanent salt, so it stays stable across days.

### Capture options

| Option            | Default            | Meaning                                                                                                                                          |
| ----------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `identityMode`    | —                  | `"daily"` or `"persistent"`. See [Identity modes](#identity-modes).                                                                              |
| `runInBackground` | —                  | Runs the sink write off the response path, e.g. `waitUntil`. It should fork and return, not await the sink.                                      |
| `captureTimeout`  | `250 millis`       | The longest capture may hold the response. On timeout the response goes out unchanged and the event is dropped. Named `DEFAULT_CAPTURE_TIMEOUT`. |
| `captureCity`     | `false`            | Also records `request.cf.city`.                                                                                                                  |
| `captureQuery`    | `[]`               | Query keys whose values are recorded, e.g. `["utm_source", "utm_medium"]`. Every other key is dropped.                                           |
| `host`            | request            | A fixed service label instead of the request's `Host` header.                                                                                    |
| `redactPath`      | `redactIdSegments` | Rewrites the path and referrer path before they are recorded. `false` records them verbatim.                                                     |
| `skip`            | none               | `(path) => boolean`: paths that are never captured.                                                                                              |

## Node: a sink that posts to your own Worker

A CLI or server outside a Worker sends events to an ingest route on the project's Worker. The Worker writes them to its stream binding. Public stream ingest stays off, and no new Cloudflare token is involved. The project authenticates the route with its own secret.

On the Worker, mount the route in front of capture:

```ts
import { withIngestRoute } from "@rat-stack/spoor/ingest";
import { Config } from "effect";

const secret = yield * Config.Redacted("ANALYTICS_INGEST_SECRET");

const fetch = withIngestRoute({ secret })(
  withEventCapture({ identityMode: "daily", runInBackground: inBackground })(app),
).pipe(Effect.provideContext(events));
```

In the Node process:

```ts
import { captureEvent } from "@rat-stack/spoor";
import { NodeEventSink } from "@rat-stack/spoor/node";
import { Effect, Redacted, Schema } from "effect";

const track = captureEvent({
  anonymousId: installationId,
  body: Schema.Json,
  host: "cli",
});

const program = Effect.gen(function* () {
  yield* track({ command: "sync", type: "command" });
}).pipe(
  Effect.provide(
    NodeEventSink({
      secret: Redacted.make(process.env.ANALYTICS_INGEST_SECRET ?? ""),
      url: "https://app.example.com/_analytics/ingest",
    }),
  ),
);
```

`send` puts events in a bounded buffer and returns at once. A background fiber posts batches on an interval. Closing the layer's scope flushes whatever is left. A full buffer drops the new events and logs a warning. A failed or timed-out post logs a warning and drops that batch, with no retry. Closing stops the background loop, aborting any in-flight post, then posts everything still unsent. It takes at most `closeTimeout` in total, even against a hung endpoint, and no post starts after the scope has closed. At most the one aborted in-flight batch is lost. After close the queue is shut down, and `send` logs and drops. The caller is never blocked and never fails.

| `NodeEventSink` option | Default        | Meaning                                                                                                                                                                                                                      |
| ---------------------- | -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `url`                  | —              | The ingest route's full URL. It must be `https://`, or `http://` only for `localhost`, `127.0.0.1` or `[::1]`. Any other url logs one warning and the sink sends nothing; the app keeps running and the secret is never sent |
| `secret`               | —              | Sent as `Authorization: Bearer <secret>`                                                                                                                                                                                     |
| `maxBuffer`            | `1000`         | Events held before new ones are dropped                                                                                                                                                                                      |
| `maxBatch`             | `100`          | Events per POST. Keep it at or under the route's `maxEvents`                                                                                                                                                                 |
| `flushInterval`        | `"5 seconds"`  | Time between background posts                                                                                                                                                                                                |
| `requestTimeout`       | `"10 seconds"` | Per-POST timeout                                                                                                                                                                                                             |
| `closeTimeout`         | `"10 seconds"` | Total time scope close may spend stopping the loop and flushing. Unsent events after that are dropped                                                                                                                        |

Use `nodeEventSink(options)` to supply your own `HttpClient`. `NodeEventSink` provides the fetch client.

### Ingest route limits

The route checks in this order, and it reads the body only after authentication passes.

1. Anything except `POST` gets `405`.
2. A missing or wrong bearer secret gets `401`. The comparison runs in constant time over SHA-256 digests, and the body is never read.
3. A declared `Content-Length` over `maxBodyBytes` gets `413` before the body is read. A header that is not plain decimal digits is ignored, and the streamed count decides.
4. The body is streamed and counted. Once it passes `maxBodyBytes`, the route stops reading and returns `413`.
5. A batch with more than `maxEvents` events gets `413`, and none of it is written.
6. Any invalid event gets `400`, and none of the batch is written. So does a wide event, which has [its own collector](#receiving-them).
7. A sink failure gets `502`. Success is `202` with `{ "accepted": n }`.

| `withIngestRoute` option | Default                | Name in code             |
| ------------------------ | ---------------------- | ------------------------ |
| `secret`                 | —                      |                          |
| `maxBodyBytes`           | `1048576` (1 MiB)      | `DEFAULT_MAX_BODY_BYTES` |
| `maxEvents`              | `500`                  | `DEFAULT_MAX_EVENTS`     |
| `path`                   | `"/_analytics/ingest"` | `INGEST_PATH`            |

### Alternative: Pipelines HTTP ingest (not wired)

A Pipelines stream can expose its own HTTP endpoint. With Alchemy, `Cloudflare.Pipelines.Stream(name, { http: true })` enables it with API-token authentication. The flag is mutable in place, and the stream's `endpoint` output holds the URL. A client then POSTs a JSON array of events with a token that has `Pipelines Send` permission.

This package does not wire that path. It needs a Cloudflare token on every client, it opens a public endpoint, and it skips the route's own limits. Prefer the ingest route unless you have a reason not to.

## Extending the event schema

`RawEventSchema` is the wire format. Its `body` is any JSON. Give your project a typed body without forking:

```ts
import { captureEvent, rawEventSchema, toRawEvent, fromRawEvent } from "@rat-stack/spoor";
import type { RawEventOf } from "@rat-stack/spoor";
import { Schema } from "effect";

const SignupBody = Schema.Struct({
  plan: Schema.Literals(["free", "pro"]),
  seats: Schema.Int,
  type: Schema.Literal("signup"),
});

export const SignupEvent = rawEventSchema(SignupBody);
export type SignupEvent = RawEventOf<typeof SignupBody>;

const track = captureEvent({ anonymousId, body: SignupBody, host: "api" });

const encode = toRawEvent(SignupEvent); // SignupEvent -> RawEvent for any EventSink
const decode = fromRawEvent(SignupEvent); // RawEvent -> SignupEvent when reading back
```

The body schema's encoded form must be JSON. A property test round-trips a generated extended event through the base event and the ingest wire.

## Wide events: one row per unit of work

Request capture records visits. A wide event records work: a tool call, a permission check, a delivery. Each unit writes one row that says what ran, who asked, what was decided and how it ended.

```ts
import { flag, label, wideEvent, wideLayer } from "@rat-stack/spoor/wide";
import { Effect, Redacted } from "effect";

// Declare each event once, with every label it may use.
const toolCall = wideEvent({
  name: "hub.tool",
  operations: ["tools/call"],
  roles: ["creator", "staff"],
  denyReasons: ["missing-permission"],
  errorTags: ["UpstreamDown"],
  fields: { toolName: label(["summary", "orders"]) },
  steps: { names: ["orders"], fields: { cached: flag } },
});

const answer = toolCall.observe(
  "tools/call",
  Effect.gen(function* () {
    yield* toolCall.note({
      actorRef: accountId,
      role: "creator",
      toolName: "summary",
      verified: true,
    });

    return yield* toolCall.step("orders", readOrders, { cached: false });
  }),
);

// Provide this once. Without it, `observe` only runs the work.
const events = wideLayer({
  keys: { current: { secret: Redacted.make(process.env.REF_KEY ?? ""), version: 1 } },
  release: process.env.GIT_SHA ?? "unknown",
  service: "hub",
  tenant: "t_8f3k", // an opaque id, never a customer's name
}); // needs an EventSink
```

**What it promises**

- The work's answer or failure comes back unchanged, whatever happens to the event.
- Writing takes at most `handoffDeadline`, 1 second by default. Pass `runInBackground` to send after the response. Give it something that outlives the request, such as `waitUntil` or a detached fork. A plain child fork ends with the write, and takes the send with it.
- An event is written on success, refusal, failure, crash and interruption. A host that kills the process first leaves none, so this is not an audit log.

**What it keeps out**

There is no field kind for free text. `label` takes a list written in code, and any other word becomes `unlisted`, in the app and again in the collector. `count` stops at a million, `millis` at one day and `time` runs from 2000 to 2100, because a phone number or an account number is a number too. `measure` takes your own range. `flag` is true or false. `ref` and `personRef` store a keyed hash, never the identifier. A value that doesn't fit is left out and counted in `dropped`.

A `personRef`, a `clientRef` and a trace id that came from the caller are recorded only when `verified` is `true`. Error messages are never read, in the row, the span or the log. People are left off spans, where an erase can't reach; the trace id joins the two.

**One layer for each customer**

`wideLayer` belongs to one tenant. An app that serves many customers builds a layer for each, and takes the tenant and its ref keys from one lookup on the signed-in session, so the two can't come apart. A single shared layer files everybody's work under one customer.

**Refs and keys**

A ref looks like `r2_` and 32 hex digits; the number is the key's version. To rotate, give the new key the next version and move the old one to `previous`. `refsOf` returns a value's ref under every key you still hold, which is what finding or erasing a person needs. `toolCall.personFields` lists the fields to look in.

### Sending from a host that isn't a Worker

A serverless host can freeze a process as soon as it has answered, so a sink that sends on a timer may never send. `wideSender` posts each event once, when you run it.

```ts
const events = wideLayer({
  ...origin,
  // Next.js on Vercel. `after` keeps the function alive until the send ends.
  runInBackground: (send) => Effect.sync(() => after(() => Effect.runPromise(send))),
}).pipe(
  Layer.provide(wideSender({ secret, url: "https://collector.example.com/_analytics/wide" })),
);
```

It tries 3 times when the collector is busy, broken or out of reach, with the same `messageId` each time, so a repeat counts once. A refusal that won't change isn't tried again. With neither `secret` nor `url` it sends nothing.

**Without a stored secret.** If your host signs short-lived tokens, pass `token` instead of `secret`. The app then holds nothing worth stealing for long:

```ts
wideSender({
  token: Effect.tryPromise({
    try: () => getVercelOidcToken({ audience: "https://collector.example.com" }),
    catch: (cause) => new TokenUnavailable({ cause }),
  }).pipe(Effect.map((token) => Redacted.make(token))),
  url: "https://collector.example.com/_analytics/wide",
});
```

It gets a token for each try, and posts nothing without one. Getting it has the same time limit as a post. With no `url` it never asks. We haven't tried this with a real host's token yet.

### Receiving them

On your Worker, `withWideCollector` checks each event against its contract again and writes it to the `EventSink`, such as `Spoor`.

```ts
const fetch = withWideCollector({
  accepted: (counts) => addToCounter(counts),
  admit: (tenant, events, service) => allowance(`${tenant}/${service}`, events),
  credentials: [
    { events: ["hub.tool"], secrets: [customerSecret], services: ["hub"], tenant: "t_8f3k" },
    {
      events: ["hub.tool"],
      owns: (tenant) => findCustomer(tenant),
      secrets: [productSecret],
      services: ["hub"],
    },
  ],
  events: [toolCall],
})(app).pipe(Effect.provideContext(spoor));
```

- **`202` means kept.** It is sent only after the stream confirms the rows.
- **Who may write for whom.** A customer's secret writes for that customer only. A product's secret writes for the customers it owns; the product takes the tenant from the caller it has just authenticated, never from the request.
- **A signed token instead of a secret:** pass `identify`. It gets the bearer token, checks it however you like, and answers with the same `events`, `services`, and `tenant` or `owns` as a credential, without `secrets`. `Option.none()` is a final no, answered with `401`. If the signing keys can't be read, fail with `CheckUnavailable`, and the app tries again. A stored secret never reaches it. If everyone uses tokens, pass `credentials: []`.
- **Check the token's audience in `identify`.** It must name this collector and nothing else, or another service could pass on a token it was sent. A copied token works until it expires.
- **A credential also lists its events and services.** Without that, a customer could write rows that look like your own record of them.
- **`owns` and `admit` may fail.** Do a real lookup, and turn a database error into `CheckUnavailable`. The collector answers `503` and the app tries again. A `false` is final, and those events are gone.
- **Two secrets can work at once,** so you can replace one without losing events. A secret listed for two callers is refused.
- **`accepted`** counts rows per tenant and hour. Keep it outside the table. It counts repeats, so compare it with `landed + repeats` from the hourly query, not with `landed`.
- **`admit`** is your limit. Count each tenant's services apart. With one count for a whole tenant, bots on a public form could use it up, and records from that customer's other apps would be turned away.
- **A batch holds one tenant and one service.** `wideSender` always sends it that way.
- A batch with any event outside its contract is refused whole. The log says how many events and which kind of error, never a value.

- **Add to the collector first, then to the app. Take away in the app first, then in the collector.** An event or a field the collector doesn't know gets a `400` for the whole batch, and the app doesn't try a `400` again. A new word in a `label` is the one safe exception: the collector keeps the event, stores `unlisted` and logs the field's name. The real word is lost for those rows.
- **It can't tell where a trace id came from.** The app leaves out one that a stranger sent. The collector only checks the shape.

When an event isn't written, the app logs why, such as `NotAccepted 401` for a wrong secret or token, `NotAccepted 503` for an outage, `NotAccepted 0` for no answer or `NoToken` when it couldn't get one.

The general ingest route refuses wide events, because it takes any body. Give the two routes different secrets.

### Reading them back

When several customers share a table, one missing filter shows somebody else's rows. `WideReader` is the only way this package reads wide events, and nothing in it takes SQL.

```ts
import { ReadScope, WideReader, wideReader } from "@rat-stack/spoor/wide-reader";

const speed = Effect.gen(function* () {
  const reader = yield* WideReader;
  // From the credential you have just checked, never from a parameter.
  const scope = yield* ReadScope.forTenant(session.tenant);

  return yield* reader.read(scope, "speed", { from, to });
}).pipe(Effect.provide(wideReader({ accountId, bucket, token })));
```

| Report     | What it answers                                                                       |
| ---------- | ------------------------------------------------------------------------------------- |
| `refusals` | Who was refused, by operation, role and reason                                        |
| `speed`    | Calls, errors and typical and slow times, by operation                                |
| `releases` | Errors by release                                                                     |
| `landed`   | Rows and repeats each hour, to compare with the collector's count                     |
| `person`   | What one person did. Give it their refs from `refsOf` and the event's `personFields`. |

- **Two checks.** The query filters by tenant before it removes repeats. Then every row that comes back is checked again. One row of another tenant stops the whole read, logs an error and runs `onCrossing`, which is where your alarm goes. The alarm gets 3 seconds.
- **A scope can't be faked.** Only `ReadScope.forTenant` and `operatorScope` make one. An empty or odd tenant is refused; it never means everyone.
- **`operatorScope` sees every customer.** It has its own import, `@rat-stack/spoor/wide-operator`, so a lint rule or a search can prove customer-facing code never uses it. Use it only behind an operator's own credential. Only operators are told what a read cost, since that hints at how busy everyone is.
- **An answer holds 200 rows** and covers at most 31 days. `truncated` says there was more.
- **Failures are plain.** `ReadFailed` says `unavailable`, `malformed` or `another-tenant`, and nothing about whose row it was.

**Never give a tenant id to a second customer.** The id is all that separates them. If one customer leaves and a new one gets the same id, the new one sees any row that was left behind, and both checks pass. Use random ids, and keep a list of retired ones. Deleting the old rows isn't enough by itself, since one can arrive late.

**Treat the token as able to read every Basin table in your Cloudflare account.** Cloudflare grants SQL reading for the whole account, not for one bucket. We haven't tested whether limiting its file access holds it back, so don't count on that. Make it read-only, keep it inside the one service that owns the data, never give it to a customer, and keep the ref keys where it can't reach them. This package can't stop an app that uses the token with its own SQL, so don't give the token to anything else.

## Queries

[`docs/queries.md`](docs/queries.md) has Basin SQL for traffic by path, 5xx by path and release, discovery traffic, latency percentiles and wide events.

## Privacy guarantees

Request capture records the method, path, status, duration, `Accept`, response content type, whether a `signature-agent` header was present, the referrer's origin and path, the user agent, coarse `request.cf` geography and a salted IP hash.

Paths are captured with id-like segments redacted by default. `redactIdSegments` checks each segment:

- An email becomes `:email`.
- A UUID becomes `:id`.
- A segment of 4 or more digits and nothing else becomes `:id`. Years from 1900 to 2099 pass through.
- A high-entropy token becomes `:id`. That is 16 or more characters, no file extension, and either all hex, or mostly base64url with few separators, a digit, and either mixed case or at least a fifth digits.

So `/reset/3f9c0a6e1b2d4c5e8f7a` becomes `/reset/:id`, `/accounts/ada@example.com/orders/40213` becomes `/accounts/:email/orders/:id`, and `/orders/1234567` becomes `/orders/:id`. The same redaction applies to the referrer path.

Dated, versioned and file-name segments pass through: `/blog/2026/10/21/post`, `/2026-10-hello-world`, `/changelog/2026-q3`, `/docs/es2015`, `/css/main.1234.css`, `/img/hero-1920x1080.png`, `/releases/v1.2.3456`. So do readable slugs such as `/blog/how-to-use-effect`.

Short numeric ids such as `/members/123` or `/api/v1/members/42` are not redacted. If those identify people in your app, pass your own rule. Redaction is a heuristic, so do the same for any route that carries other secrets. You can compose with the default:

```ts
import { redactIdSegments, withEventCapture } from "@rat-stack/spoor";

withEventCapture({
  identityMode: "daily",
  redactPath: (path) => redactIdSegments(path).replace(/^\/members\/\d+/u, "/members/:id"),
  runInBackground: inBackground,
});
```

`redactPath: false` turns redaction off and records paths verbatim.

Long values are cut, not dropped:

| Field                                               | Cap                        |
| --------------------------------------------------- | -------------------------- |
| user agent, `Accept`, response content type, `host` | 256 characters             |
| path and referrer                                   | 1024 characters            |
| each recorded query value                           | 512 characters             |
| recorded query keys                                 | 20 keys, 10 values per key |

It never records:

- request or response bodies
- query-string values, except under keys you list in `captureQuery`
- cookies, other than the package's own `rat_vid` visitor id in `persistent` mode
- `Authorization`, `Proxy-Authorization`, API-key headers or other credentials
- the raw IP address, which is only ever a salted hash
- latitude, longitude, postal code or metro code, and city only with `captureCity`
- the referrer's query string or fragment

A property test sends generated requests that carry secrets in every one of those places. It also puts them in path and referrer-path segments, past the length caps of the user agent, `Accept`, content type, `host` and query values, and under query keys that are not listed. It asserts that none of them reach an encoded event, and that listed query values and ordinary path segments still do.

## Capture-first guarantees

- `withEventCapture` returns the app's response with byte-identical status, headers and body, whatever the sink or salt does. The only thing it adds is the visitor cookie in `persistent` mode.
- Capture holds the response for at most `captureTimeout`, even when the salt or sink never answers.
- A malformed request target or a throwing `skip` is logged, and the response goes out unchanged.
- A sink failure or defect inside `runInBackground` is caught and logged there, so it never fails the background task.
- An app failure passes through unchanged.
- `captureEvent` always succeeds for its caller.
- `NodeEventSink.send` never fails and never waits on the network.

Model tests drive these guarantees with failing, throwing and hanging sinks, throwing and hanging salts, malformed request targets, and a refused, erroring or hanging ingest route. The tests run `runInBackground` as a real fork, the way `waitUntil` does. Each guard was also broken on purpose to confirm a test catches it.

## Development

```sh
pnpm install
pnpm build && pnpm typecheck && pnpm lint && pnpm test
```

## License

MIT. See [`LICENSE`](LICENSE) and [`PROVENANCE.md`](PROVENANCE.md).
