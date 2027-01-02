import { describe, expect, it } from "@effect/vitest";
import {
  Cause,
  DateTime,
  Effect,
  Layer,
  Logger,
  Option,
  Predicate,
  Redacted,
  Schema,
} from "effect";
import * as Arbitrary from "effect/Arbitrary";
import type { Duration } from "effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { TestClock } from "effect/testing";

import { EventSink, EventSinkError } from "../src/index.js";
import type { RawEvent } from "../src/index.js";
import { describeFailure } from "../src/describe-failure.js";
import { ingestEvents } from "../src/ingest.js";
import { CheckUnavailable, WIDE_COLLECTOR_PATH, withWideCollector } from "../src/wide-collector.js";
import type { Accepted, WideCollectorOptions } from "../src/wide-collector.js";
import {
  TokenUnavailable,
  count,
  label,
  personRef,
  wideEvent,
  wideLayer,
  wideSenderWith,
} from "../src/wide.js";

const URL_ = `https://collector.example.test${WIDE_COLLECTOR_PATH}`;

const secretOf = (name: string) => Redacted.make(`fake-secret-of-${name}`);

const NOW = "2026-01-01T09:30:00.000Z";

const tools = wideEvent({
  denyReasons: ["missing-permission"],
  fields: { ownerRef: personRef("actor"), rows: count, tool: label(["summary"]) },
  name: "test.tool",
  operations: ["tools/call"],
});

const PRIVATE = "someone@example.com said hello";

const writes = { events: ["test.tool"], services: ["hub"] };

const wideRow = (changes: {
  readonly body?: Readonly<Record<string, unknown>>;
  readonly envelope?: Readonly<Record<string, unknown>>;
  readonly id?: number;
  readonly receivedAt?: string;
}) => ({
  anonymousId: "none",
  body: {
    durationMs: 12,
    event: "test.tool",
    operation: "tools/call",
    outcome: "ok",
    release: "0a1b2c3",
    service: "hub",
    tenant: "acme",
    type: "wide",
    ...changes.body,
  },
  identityMode: "daily",
  messageId: `0199a3b2-6f1e-7c3d-8a4b-${String(changes.id ?? 1).padStart(12, "0")}`,
  server: { host: "hub", receivedAt: changes.receivedAt ?? NOW },
  source: "node",
  v: 1,
  ...changes.envelope,
});

/** An event with a label in every place one can be. */
const worded = wideEvent({
  denyReasons: ["missing-permission"],
  errorTags: ["Broken"],
  fields: { tool: label(["summary"]) },
  name: "test.tool",
  operations: ["tools/call"],
  roles: ["owner"],
  rules: ["own-rows"],
  steps: { fields: { table: label(["rows"]) }, names: ["read"] },
  upstreamStatuses: ["timeout"],
});

const LISTED = {
  denyReason: "missing-permission",
  errorTag: "Broken",
  operation: "tools/call",
  role: "owner",
  rule: "own-rows",
  "steps.errorTag": "Crashed",
  "steps.name": "read",
  "steps.table": "rows",
  "steps.upstreamStatus": "timeout",
  tool: "summary",
  upstreamStatus: "timeout",
} as const;

const LABELS = [
  "denyReason",
  "errorTag",
  "operation",
  "role",
  "rule",
  "steps.errorTag",
  "steps.name",
  "steps.table",
  "steps.upstreamStatus",
  "tool",
  "upstreamStatus",
] as const;

/** A row with this value in one of its labels, beside a step that is fine. */
const wordedRow = (
  place: (typeof LABELS)[number],
  value: unknown,
  body: Readonly<Record<string, unknown>> = {},
) => {
  const step = { durationMs: 1, name: "read", outcome: "ok" };
  const inStep = place.startsWith("steps.") ? { [place.slice("steps.".length)]: value } : undefined;

  return wideRow({
    body:
      inStep === undefined
        ? { ...body, [place]: value }
        : { ...body, steps: [step, { ...step, ...inStep }] },
    id: 2,
  });
};

/** A collector with its table, its counter and its log all in memory. */
const collector = (overrides: Partial<WideCollectorOptions> = {}) => {
  const landed: RawEvent[] = [];
  const counted: Accepted[] = [];
  const lines: string[] = [];
  const trouble = { counter: false, sink: false };

  const options: WideCollectorOptions = {
    accepted: (counts) =>
      trouble.counter
        ? Effect.die(new Error(PRIVATE))
        : Effect.sync(() => {
            counted.push(...counts);
          }),
    admit: () => Effect.succeed(true),
    credentials: [
      { secrets: [secretOf("acme"), secretOf("acme-next")], tenant: "acme", ...writes },
      {
        owns: (tenant) => Effect.succeed(["one", "two"].includes(tenant)),
        ...writes,
        secrets: [secretOf("product")],
      },
    ],
    events: [tools],
    ...overrides,
  };

  const context = Layer.mergeAll(
    Layer.succeed(EventSink, {
      send: (events) =>
        trouble.sink
          ? Effect.fail(new EventSinkError({ cause: new TypeError(PRIVATE) }))
          : Effect.sync(() => {
              landed.push(...events);
            }),
    }),
    Logger.layer([
      Logger.make((log) => {
        lines.push(`${JSON.stringify(log.message)} ${Cause.pretty(log.cause)}`);
      }),
    ]),
  );

  const handle = (request: Request) =>
    withWideCollector(options)(Effect.succeed(HttpServerResponse.empty({ status: 404 }))).pipe(
      Effect.provideService(
        HttpServerRequest.HttpServerRequest,
        HttpServerRequest.fromWeb(request),
      ),
      Effect.provide(context),
    );

  const send = (events: readonly unknown[], secret = secretOf("acme")) =>
    handle(
      new Request(URL_, {
        body: JSON.stringify({ events }),
        headers: { authorization: `Bearer ${Redacted.value(secret)}` },
        method: "POST",
      }),
    );

  return {
    answer: (events: readonly unknown[]) =>
      send(events).pipe(Effect.map((answer) => HttpServerResponse.toWeb(answer))),
    counted,
    handle,
    landed,
    lines,
    post: (events: readonly unknown[], secret?: Redacted.Redacted) =>
      send(events, secret).pipe(Effect.map(({ status }) => status)),
    trouble,
  };
};

const atNow = <A, E, R>(work: Effect.Effect<A, E, R>) =>
  Effect.gen(function* setClock() {
    yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe(NOW)));

    return yield* work;
  });

const Reply = Schema.Literals(["fine", "lostReply", "broken", "busy", "refused"]);

type Collector = ReturnType<typeof collector>;

/** Carries each post to the collector, with whatever goes wrong on the way there or back. */
const network = (target: Collector, replies: readonly (typeof Reply.Type)[]) => {
  const tries: string[] = [];

  const layer = Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make((request, url) =>
      Effect.gen(function* carry() {
        const reply = replies[tries.length] ?? "fine";
        const body =
          request.body._tag === "Uint8Array" ? new TextDecoder().decode(request.body.body) : "";
        tries.push(body);

        const answer = (status: number) =>
          HttpClientResponse.fromWeb(request, new Response(null, { status }));

        if (reply === "broken" || reply === "busy") {
          return answer(reply === "busy" ? 429 : 503);
        }

        const unreachable = new HttpClientError.HttpClientError({
          reason: new HttpClientError.TransportError({ request }),
        });

        if (reply === "refused") {
          return yield* unreachable;
        }

        const { status } = yield* target.handle(
          new Request(url, { body, headers: { ...request.headers }, method: "POST" }),
        );

        return reply === "lostReply" ? yield* unreachable : answer(status);
      }),
    ),
  );

  return { layer, tries };
};

/** These tests run on the real clock, and a busy machine must not look like a slow collector. */
const PATIENT = "20 seconds";

const sendFrom = (
  net: ReturnType<typeof network>,
  {
    attemptTimeout = PATIENT,
    secret = secretOf("acme"),
    tenant = "acme",
    token,
  }: {
    readonly attemptTimeout?: Duration.Input;
    readonly secret?: Redacted.Redacted;
    readonly tenant?: string;
    readonly token?: Effect.Effect<Redacted.Redacted, TokenUnavailable>;
  } = {},
) =>
  tools.observe("tools/call", tools.note({ rows: 3, tool: "summary" })).pipe(
    Effect.provide(
      wideLayer({
        handoffDeadline: PATIENT,
        keys: { current: { secret: Redacted.make("k".repeat(40)), version: 1 } },
        release: "0a1b2c3",
        runInBackground: (send) => send,
        sendDeadline: PATIENT,
        service: "hub",
        tenant,
      }).pipe(
        Layer.provide(
          wideSenderWith({
            attemptTimeout,
            retryDelay: "1 millis",
            url: URL_,
            ...(token === undefined ? { secret } : { token }),
          }).pipe(Layer.provide(net.layer)),
        ),
      ),
    ),
  );

const bodyOf = (event: RawEvent | undefined, name: string) =>
  Predicate.hasProperty(event?.body, name) ? event.body[name] : undefined;

describe("from the app to the table", () => {
  it.live.prop(
    "one event survives a bad network, and a repeat keeps its id",
    { replies: Arbitrary.array(Arbitrary.schema(Reply), { maxLength: 4 }) },
    ({ replies }) =>
      Effect.gen(function* badNetwork() {
        const target = collector();
        const net = network(target, replies);
        yield* sendFrom(net);

        const firstThree = [0, 1, 2].map((index) => replies[index] ?? "fine");
        const settled = firstThree.indexOf("fine");
        const expectedTries = settled === -1 ? 3 : settled + 1;
        const arrived = firstThree
          .slice(0, expectedTries)
          .filter((reply) => reply === "fine" || reply === "lostReply").length;

        expect(net.tries).toHaveLength(expectedTries);
        expect(new Set(net.tries).size).toBe(1);
        expect(target.landed).toHaveLength(arrived);
        expect(new Set(target.landed.map(({ messageId }) => messageId)).size).toBe(
          Math.min(arrived, 1),
        );
      }),
    { arbitrary: { runs: 60 } },
  );

  it.live("a refusal that will not change is not tried again", () =>
    Effect.gen(function* refusedForGood() {
      const target = collector();
      const net = network(target, []);
      yield* sendFrom(net, { secret: secretOf("nobody") });
      yield* sendFrom(net, { tenant: "someone-else" });

      expect(net.tries).toHaveLength(2);
      expect(target.landed).toHaveLength(0);
    }),
  );

  it.live("the app's log tells a wrong secret from an outage", () =>
    Effect.gen(function* whichFailure() {
      const lineFor = (replies: readonly (typeof Reply.Type)[], secret = secretOf("acme")) =>
        Effect.gen(function* sendAndRead() {
          const lines: string[] = [];

          yield* sendFrom(network(collector(), replies), { secret }).pipe(
            Effect.provide(
              Logger.layer([
                Logger.make((log) => {
                  lines.push(JSON.stringify(log.message));
                }),
              ]),
            ),
          );

          return lines.join("\n");
        });

      expect(yield* lineFor([], secretOf("nobody"))).toContain("NotAccepted 401");
      expect(yield* lineFor(["broken", "broken", "broken"])).toContain("NotAccepted 503");
      expect(yield* lineFor(["refused", "refused", "refused"])).toContain("NotAccepted 0");
    }),
  );

  it("a thrown record's name is a person's, not an error's", () => {
    expect(describeFailure(Cause.die({ name: "Sam" }))).toBe("unnamed");
    expect(describeFailure(Cause.die(new TypeError("Sam")))).toBe("TypeError");
    expect(describeFailure(Cause.fail({ _tag: "Busy", status: 503 }))).toBe("Busy 503");
  });

  it.live("with no collector set the sender is silent, and half a setting is reported", () =>
    Effect.gen(function* senderOff() {
      const target = collector();

      for (const [settings, warned] of [
        [{ secret: undefined, url: undefined }, 0],
        [{ secret: secretOf("acme"), url: undefined }, 1],
        [{ secret: secretOf("acme"), url: "http://collector.example.test/x" }, 1],
        [{ token: Effect.succeed(secretOf("acme")), url: undefined }, 0],
        [{ token: Effect.succeed(secretOf("acme")), url: "http://collector.example.test/x" }, 1],
      ] as const) {
        const net = network(target, []);
        const lines: string[] = [];

        yield* Effect.gen(function* send() {
          yield* (yield* EventSink).send([]);
        }).pipe(
          Effect.provide(
            wideSenderWith(settings).pipe(
              Layer.provide(net.layer),
              Layer.provideMerge(
                Logger.layer([
                  Logger.make((log) => {
                    lines.push(JSON.stringify(log.message));
                  }),
                ]),
              ),
            ),
          ),
        );

        expect(net.tries).toHaveLength(0);
        expect(lines).toHaveLength(warned);
      }
    }),
  );
});

const tokenOf = (name: string) => Redacted.make(`fake-signed-token-of-${name}`);

/** Stands in for a check of signed tokens. `asked` holds what reached it. */
const signedTokens = () => {
  const asked: string[] = [];

  const identify: NonNullable<WideCollectorOptions["identify"]> = (token) => {
    const shown = Redacted.value(token);
    asked.push(shown);

    if (shown === Redacted.value(tokenOf("throws"))) {
      throw new TypeError(shown);
    }

    if (shown === Redacted.value(tokenOf("keys-down"))) {
      return Effect.fail(new CheckUnavailable({ cause: new Error(shown) }));
    }

    if (shown === Redacted.value(tokenOf("hub"))) {
      return Effect.succeed(Option.some({ tenant: "acme", ...writes }));
    }

    return shown === Redacted.value(tokenOf("platform"))
      ? Effect.succeed(
          Option.some({
            owns: (tenant: string) => Effect.succeed(["one", "two"].includes(tenant)),
            ...writes,
          }),
        )
      : Effect.succeed(Option.none());
  };

  return { asked, identify };
};

describe("callers with a signed token instead of a secret", () => {
  it.effect.prop(
    "a token writes only what its grant allows, and is never logged",
    {
      caller: Arbitrary.schema(
        Schema.Literals(["hub", "platform", "stranger", "keys-down", "throws"]),
      ),
      changed: Arbitrary.schema(Schema.Literals(["nothing", "service"])),
      tenant: Arbitrary.schema(Schema.Literals(["acme", "one", "two", "other"])),
    },
    ({ caller, changed, tenant }) =>
      Effect.gen(function* byToken() {
        const target = collector({ identify: signedTokens().identify });
        const service = changed === "service" ? { service: "billing" } : {};
        const token = tokenOf(caller);

        const writesFor = {
          hub: ["acme"],
          "keys-down": [],
          platform: ["one", "two"],
          stranger: [],
          throws: [],
        }[caller];

        const unknown = {
          hub: undefined,
          "keys-down": 503,
          platform: undefined,
          stranger: 401,
          throws: 503,
        }[caller];

        const allowed = changed === "nothing" && writesFor.some((one) => one === tenant);
        const expected = unknown ?? (allowed ? 202 : 403);

        expect(yield* target.post([wideRow({ body: { tenant, ...service } })], token)).toBe(
          expected,
        );
        expect(target.landed).toHaveLength(expected === 202 ? 1 : 0);
        expect(target.lines.join("\n")).not.toContain(Redacted.value(token));
      }).pipe(atNow),
    { arbitrary: { runs: 80 } },
  );

  it.effect("a stored secret, and a request that shows nothing, never reach the token check", () =>
    Effect.gen(function* keptApart() {
      const { asked, identify } = signedTokens();
      const twice = { secrets: [secretOf("shared")], ...writes };
      const target = collector({
        credentials: [
          { secrets: [secretOf("acme")], tenant: "acme", ...writes },
          { tenant: "one", ...twice },
          { tenant: "two", ...twice },
        ],
        identify,
      });

      const statuses = yield* Effect.forEach(
        [secretOf("acme"), secretOf("shared"), Redacted.make("")],
        (shown) => target.post([wideRow({})], shown),
      );

      expect(statuses).toStrictEqual([202, 401, 401]);
      expect(asked).toStrictEqual([]);

      expect(yield* target.post([wideRow({})], tokenOf("hub"))).toBe(202);
      expect(asked).toStrictEqual([Redacted.value(tokenOf("hub"))]);
    }).pipe(atNow),
  );

  it.live.prop(
    "the app gets a token for each try, and posts nothing without one",
    {
      tokens: Arbitrary.array(
        Arbitrary.schema(Schema.Literals(["good", "fails", "throws", "hangs", "empty"])),
        { maxLength: 4 },
      ),
    },
    ({ tokens }) =>
      Effect.gen(function* freshToken() {
        const target = collector({ identify: signedTokens().identify });
        const net = network(target, []);
        const lines: string[] = [];
        let asked = 0;

        const token = Effect.suspend(() => {
          const next = tokens[asked] ?? "good";
          asked += 1;

          return {
            empty: Effect.succeed(Redacted.make("")),
            fails: Effect.fail(
              new TokenUnavailable({ cause: new Error(Redacted.value(tokenOf("hub"))) }),
            ),
            good: Effect.succeed(tokenOf("hub")),
            hangs: Effect.never,
            throws: Effect.die(new Error(Redacted.value(tokenOf("hub")))),
          }[next];
        });

        yield* sendFrom(net, {
          attemptTimeout: tokens.includes("hangs") ? "150 millis" : PATIENT,
          token,
        }).pipe(
          Effect.provide(
            Logger.layer([
              Logger.make((log) => {
                lines.push(`${JSON.stringify(log.message)} ${Cause.pretty(log.cause)}`);
              }),
            ]),
          ),
        );

        const settled = [0, 1, 2].findIndex((index) => (tokens[index] ?? "good") === "good");

        expect(asked).toBe(settled === -1 ? 3 : settled + 1);
        expect(net.tries).toHaveLength(settled === -1 ? 0 : 1);
        expect(target.landed).toHaveLength(settled === -1 ? 0 : 1);
        expect(lines.join("\n")).not.toContain(Redacted.value(tokenOf("hub")));
        expect(lines.join("\n").includes("NoToken")).toBe(settled === -1);
      }),
    { arbitrary: { runs: 40 } },
  );

  it.live("with no url the app never asks for a token", () =>
    Effect.gen(function* noUrl() {
      let asked = 0;
      const net = network(collector(), []);

      const token = Effect.sync(() => {
        asked += 1;

        return tokenOf("hub");
      });

      yield* EventSink.pipe(
        Effect.flatMap((sink) => sink.send([])),
        Effect.provide(wideSenderWith({ token, url: undefined }).pipe(Layer.provide(net.layer))),
      );

      expect([asked, net.tries.length]).toStrictEqual([0, 0]);
    }),
  );
});

describe("the collector checks everything again", () => {
  it.effect.prop(
    "a row outside the contract is refused whole, and nothing of it is kept or logged",
    {
      bad: Arbitrary.schema(
        Schema.Literals([
          "actorRef",
          "event",
          "callerKind",
          "ownerRef",
          "release",
          "rows",
          "service",
          "steps",
          "traceId",
          "undeclared",
        ]),
      ),
      goodFirst: Arbitrary.schema(Schema.Boolean),
    },
    ({ bad, goodFirst }) =>
      Effect.gen(function* outsideContract() {
        const target = collector();
        const wrong = wideRow({ body: { [bad]: PRIVATE }, id: 2 });

        expect(yield* target.post(goodFirst ? [wideRow({}), wrong] : [wrong])).toBe(400);
        expect(target.landed).toHaveLength(0);
        expect(target.counted).toHaveLength(0);
        expect(target.lines).toHaveLength(1);
        expect(target.lines[0]).toContain(`a batch of ${goodFirst ? "2" : "1"}`);
        expect(target.lines.join("\n")).not.toContain("someone@example.com");
      }).pipe(atNow),
  );

  it.effect.prop(
    "nobody is named by a caller who proved nothing",
    {
      name: Arbitrary.schema(Schema.Literals(["actorRef", "clientRef", "ownerRef"])),
      verified: Arbitrary.schema(Schema.Literals([true, false, "unsaid"])),
    },
    ({ name, verified }) =>
      Effect.gen(function* unproven() {
        const target = collector();

        const status = yield* target.post([
          wideRow({
            body: {
              [name]: `r1_${"a".repeat(32)}`,
              ...(verified === "unsaid" ? {} : { verified }),
            },
          }),
        ]);

        expect(status).toBe(verified === true ? 202 : 400);
        expect(target.landed).toHaveLength(verified === true ? 1 : 0);
      }).pipe(atNow),
  );

  it.effect.prop(
    "a word the collector doesn't know is kept as unlisted, and is never stored, logged or answered",
    {
      place: Arbitrary.schema(Schema.Literals(LABELS)),
      word: Arbitrary.schema(
        Schema.Literals([PRIVATE, "NewError", "", "__proto__", "x".repeat(300)]),
      ),
    },
    ({ place, word }) =>
      Effect.gen(function* newWord() {
        const target = collector({ events: [worded] });
        const answer = yield* target.answer([wideRow({}), wordedRow(place, word)]);

        expect(answer.status).toBe(202);
        expect(target.landed.map(({ body }) => body)).toStrictEqual([
          wideRow({}).body,
          wordedRow(place, "unlisted").body,
        ]);
        expect(target.counted).toStrictEqual([
          { events: 2, hour: "2026-01-01T09", tenant: "acme" },
        ]);
        expect(target.lines).toHaveLength(1);
        expect(target.lines[0]).toContain(`unlisted: test.tool ${place} 1.`);

        // oxlint-disable-next-line typescript/promise-function-async -- the web Response owns this Promise-returning boundary.
        const answered = yield* Effect.promise(() => answer.arrayBuffer());

        if (word !== "") {
          expect([new TextDecoder().decode(answered), ...target.lines].join(" ")).not.toContain(
            word,
          );
        }
      }).pipe(atNow),
  );

  it.effect.prop(
    "only a word is swapped: any other value in a label is refused",
    {
      place: Arbitrary.schema(Schema.Literals(LABELS)),
      value: Arbitrary.schema(Schema.Literals(["number", "nothing", "list", "object", "flag"])),
    },
    ({ place, value }) =>
      Effect.gen(function* wrongType() {
        const target = collector({ events: [worded] });
        const wrong = {
          flag: true,
          list: [PRIVATE],
          nothing: null,
          number: 7,
          object: { a: PRIVATE },
        };

        expect(yield* target.post([wideRow({}), wordedRow(place, wrong[value])])).toBe(400);
        expect([target.landed, target.counted]).toStrictEqual([[], []]);
        expect(target.lines).toHaveLength(1);
        expect(target.lines[0]).toContain("refused a batch of 2");
        expect(target.lines[0]).not.toContain("someone@example.com");
      }).pipe(atNow),
  );

  it.effect("words that are listed are kept as they are, without a line in the log", () =>
    Effect.gen(function* listedWords() {
      const target = collector({ events: [worded] });
      const rows = LABELS.flatMap((place) => [
        wordedRow(place, LISTED[place]),
        wordedRow(place, "unlisted"),
      ]);

      expect(yield* target.post(rows)).toBe(202);
      expect(target.landed.map(({ body }) => body)).toStrictEqual(rows.map(({ body }) => body));
      expect(target.lines).toStrictEqual([]);
    }).pipe(atNow),
  );

  it.effect("a swap is logged once, when the rows are safe, however often the app had to try", () =>
    Effect.gen(function* loggedOnce() {
      const busy = { now: true };
      const target = collector({ admit: () => Effect.sync(() => !busy.now), events: [worded] });
      const rows = [
        wordedRow("tool", "one"),
        wordedRow("tool", "two"),
        wordedRow("steps.name", "three"),
      ];
      const swaps = () => target.lines.filter((line) => line.includes("unlisted"));

      expect(yield* target.post(rows, secretOf("nobody"))).toBe(401);
      expect(yield* target.post([wordedRow("tool", "one", { tenant: "two" })])).toBe(403);
      expect(yield* target.post(rows)).toBe(429);
      busy.now = false;
      target.trouble.sink = true;
      expect(yield* target.post(rows)).toBe(502);
      expect(swaps()).toStrictEqual([]);

      target.trouble.sink = false;
      target.trouble.counter = true;
      expect(yield* target.post(rows)).toBe(202);
      expect(swaps()).toHaveLength(1);
      expect(swaps()[0]).toContain("unlisted: test.tool tool 2, test.tool steps.name 1.");
    }).pipe(atNow),
  );

  it.effect("whatever surrounds the row is rebuilt, never copied", () =>
    Effect.gen(function* rebuilt() {
      const target = collector();

      yield* target.post([
        wideRow({
          envelope: {
            anonymousId: PRIVATE,
            identityMode: "persistent",
            server: {
              city: PRIVATE,
              host: PRIVATE,
              ipHash: PRIVATE,
              receivedAt: NOW,
              userAgent: PRIVATE,
            },
          },
        }),
      ]);

      expect(JSON.stringify(target.landed)).not.toContain("someone@example.com");
      expect(target.landed[0]).toMatchObject({
        anonymousId: "none",
        identityMode: "daily",
        server: { host: "hub", receivedAt: NOW },
      });
      expect(target.counted).toStrictEqual([{ events: 1, hour: "2026-01-01T09", tenant: "acme" }]);
    }).pipe(atNow),
  );

  it.effect("an event from the far past or the future is refused", () =>
    Effect.gen(function* times() {
      const target = collector();

      const statuses = yield* Effect.forEach(
        [
          "2025-12-31T09:29:59.000Z",
          "2026-01-01T09:35:01.000Z",
          PRIVATE,
          "2026-01-01T09:34:59.000Z",
        ],
        (receivedAt) => target.post([wideRow({ receivedAt })]),
      );

      expect(statuses).toStrictEqual([400, 400, 400, 202]);
    }).pipe(atNow),
  );

  it.effect("the general ingest route will not take a wide event", () =>
    Effect.gen(function* sideDoor() {
      const landed: RawEvent[] = [];

      const response = yield* ingestEvents({ secret: secretOf("general") }).pipe(
        Effect.provideService(
          HttpServerRequest.HttpServerRequest,
          HttpServerRequest.fromWeb(
            new Request("https://app.example.test/_analytics/ingest", {
              body: JSON.stringify({ events: [wideRow({ body: { note: PRIVATE } })] }),
              headers: { authorization: `Bearer ${Redacted.value(secretOf("general"))}` },
              method: "POST",
            }),
          ),
        ),
        Effect.provideService(EventSink, {
          send: (events) =>
            Effect.sync(() => {
              landed.push(...events);
            }),
        }),
      );

      expect(response.status).toBe(400);
      expect(landed).toHaveLength(0);
    }),
  );
});

const twoRows = (tenant: string) => [
  wideRow({ body: { tenant } }),
  wideRow({ body: { tenant }, id: 2 }),
];

describe("one customer cannot write as another", () => {
  it.effect.prop(
    "a credential writes only for the tenants it speaks for",
    {
      secret: Arbitrary.schema(Schema.Literals(["acme", "acme-next", "product", "nobody", ""])),
      tenant: Arbitrary.schema(
        Schema.Literals(["acme", "acme2", "acm", "one", "two", "three", "unknown"]),
      ),
    },
    ({ secret, tenant }) =>
      Effect.gen(function* tenants() {
        const target = collector();
        const status = yield* target.post([wideRow({ body: { tenant } })], secretOf(secret));

        const allowed: Readonly<Record<string, readonly string[]>> = {
          acme: ["acme"],
          "acme-next": ["acme"],
          product: ["one", "two"],
        };

        const isKnown = Object.hasOwn(allowed, secret);
        const isAllowed = allowed[secret]?.includes(tenant) === true;
        const refused = isKnown ? 403 : 401;

        expect(status).toBe(isAllowed ? 202 : refused);
        expect(target.landed.map((event) => bodyOf(event, "tenant"))).toStrictEqual(
          isAllowed ? [tenant] : [],
        );
      }).pipe(atNow),
  );

  it.effect("a credential writes only its own events, as its own services", () =>
    Effect.gen(function* scoped() {
      const other = wideEvent({ name: "test.other", operations: ["tools/call"] });
      const target = collector({ events: [tools, other] });

      expect(yield* target.post([wideRow({ body: { service: "billing" } })])).toBe(403);
      expect(yield* target.post([wideRow({ body: { event: "test.other" } })])).toBe(403);
      expect(
        yield* target.post([wideRow({}), wideRow({ body: { service: "billing" }, id: 2 })]),
      ).toBe(403);
      expect(target.landed).toHaveLength(0);
      expect(yield* target.post([wideRow({})])).toBe(202);
    }).pipe(atNow),
  );

  it.effect("a check that fails is worth another try, and is never a refusal", () =>
    Effect.gen(function* unsure() {
      const broken = Effect.fail(new CheckUnavailable({ cause: new TypeError(PRIVATE) }));

      const lookup = collector({
        credentials: [{ owns: () => broken, secrets: [secretOf("product")], ...writes }],
      });
      const limit = collector({ admit: () => broken });

      expect(yield* lookup.post([wideRow({})], secretOf("product"))).toBe(503);
      expect(yield* limit.post([wideRow({})])).toBe(503);
      expect([...lookup.landed, ...limit.landed]).toHaveLength(0);
      expect([...lookup.lines, ...limit.lines].join("\n")).toContain(
        "CheckUnavailable < TypeError",
      );
      expect([...lookup.lines, ...limit.lines].join("\n")).not.toContain("someone@example.com");
    }).pipe(atNow),
  );

  it.effect("a batch holds one tenant, and a shared secret proves nobody", () =>
    Effect.gen(function* mixed() {
      const target = collector();

      expect(
        yield* target.post(
          [wideRow({ body: { tenant: "one" } }), wideRow({ body: { tenant: "two" }, id: 2 })],
          secretOf("product"),
        ),
      ).toBe(400);

      const shared = collector({
        credentials: [
          { secrets: [secretOf("same")], tenant: "acme", ...writes },
          { secrets: [secretOf("same")], tenant: "other", ...writes },
        ],
      });

      expect(yield* shared.post([wideRow({})], secretOf("same"))).toBe(401);
      expect(shared.lines.join("\n")).toContain("credentials 1 and 2");

      const empty = collector({
        credentials: [{ secrets: [Redacted.make("")], tenant: "acme", ...writes }],
      });

      expect(yield* empty.post([wideRow({})], Redacted.make(""))).toBe(401);
      expect([...target.landed, ...shared.landed, ...empty.landed]).toHaveLength(0);
    }).pipe(atNow),
  );

  it.effect("a tenant over its limit is turned away, and the others are not", () =>
    Effect.gen(function* limits() {
      const target = collector({
        admit: (tenant, events) => Effect.succeed(tenant !== "one" || events < 2),
      });

      expect(yield* target.post(twoRows("one"), secretOf("product"))).toBe(429);
      expect(yield* target.post(twoRows("two"), secretOf("product"))).toBe(202);
      expect(target.landed.map((event) => bodyOf(event, "tenant"))).toStrictEqual(["two", "two"]);
    }).pipe(atNow),
  );

  it.effect.prop(
    "a flood on one service never uses up another's limit, and a mixed batch reaches neither",
    {
      batches: Arbitrary.array(
        Arbitrary.schema(
          Schema.Struct({
            first: Schema.Literals(["hub", "site"]),
            second: Schema.Literals(["hub", "site", "none"]),
          }),
        ),
        { maxLength: 12 },
      ),
    },
    ({ batches }) =>
      Effect.gen(function* flood() {
        const LIMIT = 4;
        const used = { hub: 0, site: 0 };
        const kept = { hub: 0, site: 0 };
        const asked = new Map<string, number>();

        const target = collector({
          admit: (tenant, events, service) =>
            Effect.sync(() => {
              const key = `${tenant}/${service}`;
              const total = (asked.get(key) ?? 0) + events;
              asked.set(key, total);

              return total <= LIMIT;
            }),
          credentials: [
            {
              events: ["test.tool"],
              secrets: [secretOf("acme")],
              services: ["hub", "site"],
              tenant: "acme",
            },
          ],
        });

        for (const { first, second } of batches) {
          const services = second === "none" ? [first] : [first, second];
          const mixed = services.some((service) => service !== first);

          if (!mixed) {
            used[first] += services.length;
          }

          const allowed = !mixed && used[first] <= LIMIT;

          if (allowed) {
            kept[first] += services.length;
          }

          const status = yield* target.post(
            services.map((service, index) => wideRow({ body: { service }, id: index + 1 })),
          );

          const unmixed = allowed ? 202 : 429;

          expect(status).toBe(mixed ? 400 : unmixed);
        }

        const landed = (service: string) =>
          target.landed.filter((event) => bodyOf(event, "service") === service).length;

        expect({ hub: landed("hub"), site: landed("site") }).toStrictEqual(kept);
      }).pipe(atNow),
    { arbitrary: { runs: 60 } },
  );
});

describe("accepted means kept", () => {
  it.effect("no 202 without the stream's word, and a lost count does not undo one", () =>
    Effect.gen(function* confirmed() {
      const target = collector();
      target.trouble.sink = true;

      expect(yield* target.post([wideRow({})])).toBe(502);
      expect(target.counted).toHaveLength(0);

      target.trouble.sink = false;
      target.trouble.counter = true;

      expect(yield* target.post([wideRow({})])).toBe(202);
      expect(target.landed).toHaveLength(1);
      expect(target.lines[0]).toContain("EventSinkError < TypeError");
      expect(target.lines).toHaveLength(2);
      expect(target.lines.join("\n")).not.toContain("someone@example.com");
    }).pipe(atNow),
  );

  it.effect("other paths and methods are left alone", () =>
    Effect.gen(function* routes() {
      const target = collector();

      expect((yield* target.handle(new Request("https://collector.example.test/"))).status).toBe(
        404,
      );
      expect((yield* target.handle(new Request(URL_))).status).toBe(405);
    }),
  );
});
