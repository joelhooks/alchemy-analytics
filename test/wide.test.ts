import { describe, expect, it } from "@effect/vitest";
import {
  Cause,
  Clock,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Logger,
  Predicate,
  Redacted,
  Schema,
  Tracer,
} from "effect";
import * as Arbitrary from "effect/Arbitrary";

import { EventSink, EventSinkError } from "../src/index.js";
import type { RawEvent } from "../src/index.js";
import {
  MAX_STEPS,
  count,
  flag,
  label,
  measure,
  millis,
  personRef,
  ref,
  refOf,
  refsOf,
  time,
  wideEvent,
  wideLayer,
} from "../src/wide.js";
import type { RefKeys, WideOptions } from "../src/wide.js";

const oldKey = { secret: Redacted.make("a".repeat(40)), version: 1 };
const newKey = { secret: Redacted.make("b".repeat(40)), version: 2 };
const keys: RefKeys = { current: newKey, previous: [oldKey] };

const tools = wideEvent({
  denyReasons: ["missing-permission"],
  errorTags: ["UpstreamDown"],
  fields: {
    door: label(["http", "mcp"]),
    ownerRef: personRef("actor"),
    rows: count,
    score: measure({ maximum: 1, minimum: 0 }),
    settledAt: time,
    threadRef: ref("thread"),
    waitMs: millis,
    warm: flag,
  },
  name: "test.tool",
  operations: ["tools/call"],
  roles: ["creator"],
  rules: ["reads-only"],
  steps: { fields: { cached: flag }, names: ["orders", "signups"] },
  upstreamStatuses: ["ok", "timeout"],
});

const strictBody = Schema.decodeUnknownEffect(tools.body, { onExcessProperty: "error" });

class UpstreamDown extends Schema.TaggedError<UpstreamDown>()("UpstreamDown", {
  message: Schema.String,
}) {}

/** Everything a run leaves behind: rows, every span with its exit, and every log line. */
const recording = (options: Partial<WideOptions> = {}, sink?: EventSink["Service"]["send"]) => {
  const events: RawEvent[] = [];
  const lines: string[] = [];
  const spans: Tracer.NativeSpan[] = [];

  const tracer = Tracer.make({
    span: (spanOptions) => {
      const span = new Tracer.NativeSpan(spanOptions);
      spans.push(span);

      return span;
    },
  });

  const layer = wideLayer({
    keys,
    release: "0a1b2c3",
    service: "hub",
    tenant: "acme",
    ...options,
  }).pipe(
    Layer.provide(
      Layer.succeed(EventSink, {
        send:
          sink ??
          ((sent) =>
            Effect.sync(() => {
              events.push(...sent);
            })),
      }),
    ),
    Layer.provideMerge(
      Logger.layer([
        Logger.make((log) => {
          lines.push(`${JSON.stringify(log.message)} ${Cause.pretty(log.cause)}`);
        }),
      ]),
    ),
  );

  const spanText = () =>
    spans
      .map((span) => {
        const ended = span.status._tag === "Ended" ? span.status.exit : Exit.void;

        return [
          span.name,
          JSON.stringify([...span.attributes]),
          JSON.stringify(span.events.map(([name, , attributes]) => [name, attributes])),
          Exit.isFailure(ended) ? Cause.pretty(ended.cause) : "",
        ].join(" ");
      })
      .join("\n");

  const everything = () => [JSON.stringify(events), lines.join("\n"), spanText()].join("\n");

  return {
    bodies: () => events.map(({ body }) => body),
    events,
    everything,
    lines,
    run: <A, E, R>(work: Effect.Effect<A, E, R>) =>
      work.pipe(Effect.provide(layer), Effect.withTracer(tracer)),
    spans,
  };
};

const at = (body: unknown, name: string) =>
  Predicate.hasProperty(body, name) ? body[name] : undefined;

const PRIVATE = [
  "fake-secret-for-tests-only",
  "Bearer fake-token-for-tests-only",
  "someone@example.com",
  "Hi Sam, your refund is on its way",
  "did:plc:abcdefghijklmnopqrstuvwx",
  "3f2b8c1e-7a4d-4e5f-9b6a-0c1d2e3f4a5b",
] as const;

const privateValue = Arbitrary.schema(Schema.Literals(PRIVATE));

const FACT_NAMES = [
  "actorRef",
  "callerKind",
  "clientRef",
  "decision",
  "denyReason",
  "door",
  "errorTag",
  "ownerRef",
  "requestRef",
  "role",
  "rows",
  "rule",
  "score",
  "settledAt",
  "status",
  "threadRef",
  "upstreamStatus",
  "waitMs",
  "warm",
  // Names the event never declared, including ones the contract writes itself.
  "tenant",
  "message",
  "someone@example.com",
] as const;

/** Numbers that are easy to pass by mistake: microseconds, a phone number, the edges of a date. */
const OddNumber = Schema.Literals([
  1_798_000_000_000_000, 14_155_550_123, -1, 0.5, 8_640_000_000_000_000, 4_102_444_800_000,
]);

const junk = Arbitrary.all({
  ending: Arbitrary.schema(Schema.Literals(["succeeds", "fails", "dies", "failsPlain"])),
  names: Arbitrary.array(Arbitrary.schema(Schema.Literals(FACT_NAMES)), { maxLength: 22 }),
  value: privateValue,
  verified: Arbitrary.schema(Schema.Boolean),
});

const ending = (how: string, text: string): Effect.Effect<string, UpstreamDown | string> => {
  switch (how) {
    case "fails": {
      return Effect.fail(new UpstreamDown({ message: text }));
    }

    case "failsPlain": {
      return Effect.fail(text);
    }

    case "dies": {
      return Effect.die(new Error(text));
    }

    default: {
      return Effect.succeed(text);
    }
  }
};

describe("a wide event keeps private values out", () => {
  it.effect.prop(
    "nothing private reaches a row, a span or a log line, whatever the app puts in",
    { generated: junk },
    ({ generated }) =>
      Effect.gen(function* plantSecrets() {
        const { names, value, verified } = generated;
        const run = recording();
        const facts = Object.fromEntries(names.map((name) => [name, value]));

        yield* run
          .run(
            tools.observe(
              value,
              Effect.gen(function* work() {
                yield* tools.note({ ...facts, verified });
                yield* tools
                  .step(value, ending(generated.ending, value), {
                    ...Object.fromEntries([["cached", value]]),
                    upstreamStatus: value,
                  })
                  .pipe(Effect.exit);

                return yield* ending(generated.ending, value);
              }),
            ),
          )
          .pipe(Effect.exit);

        expect(run.events).toHaveLength(1);

        for (const secret of PRIVATE) {
          expect(run.everything()).not.toContain(secret);
        }

        yield* strictBody(run.bodies()[0]);
      }),
  );

  it.effect.prop(
    "a value that doesn't fit costs that value, never the event",
    {
      name: Arbitrary.schema(Schema.Literals(FACT_NAMES)),
      value: Arbitrary.schema(
        Schema.Union([Schema.Finite, Schema.String, Schema.Boolean, Schema.Null, OddNumber]),
      ),
    },
    ({ name, value }) =>
      Effect.gen(function* oddValues() {
        const run = recording();
        yield* run.run(
          tools.observe("tools/call", tools.note(Object.fromEntries([[name, value]]))),
        );

        expect(run.events).toHaveLength(1);
        yield* strictBody(run.bodies()[0]);
      }),
  );

  it.effect("a phone number fits no number a row keeps", () =>
    Effect.gen(function* phoneNumbers() {
      const run = recording();
      const phone = 14_155_550_123;
      yield* run.run(
        tools.observe("tools/call", tools.note({ rows: phone, settledAt: phone, waitMs: phone })),
      );

      expect(run.bodies()[0]).toHaveProperty("dropped", 3);
      expect(run.everything()).not.toContain("14155550123");
    }),
  );

  it.effect("the envelope carries nothing about a visitor", () =>
    Effect.gen(function* envelope() {
      const run = recording();
      yield* run.run(tools.observe("tools/call", Effect.void));

      expect(run.events[0]).toMatchObject({
        anonymousId: "none",
        identityMode: "daily",
        server: { host: "hub", receivedAt: "1970-01-01T00:00:00.000Z" },
      });
      expect(Object.keys(run.events[0]?.server ?? {}).toSorted()).toStrictEqual([
        "host",
        "receivedAt",
      ]);
    }),
  );

  it.effect.prop(
    "a person is kept only for a caller who proved who they are",
    { verified: Arbitrary.schema(Schema.Literals([true, false, "unsaid"])) },
    ({ verified }) =>
      Effect.gen(function* personGate() {
        const run = recording();

        yield* run.run(
          tools.observe(
            "tools/call",
            tools.note({
              actorRef: "user-1",
              clientRef: "app-1",
              ownerRef: "user-2",
              threadRef: "thread-1",
              ...(verified === "unsaid" ? {} : { verified }),
            }),
          ),
        );

        const [body] = run.bodies();
        const scope = { keys, tenant: "acme" };
        const isProven = verified === true;

        expect(body).toHaveProperty("threadRef", yield* refOf(scope, "thread", "thread-1"));

        const onSpan = [...(run.spans[0]?.attributes.keys() ?? [])];
        expect(onSpan).toContain("wide.threadRef");
        expect(onSpan.filter((name) => /actorRef|clientRef|ownerRef/u.test(name))).toStrictEqual(
          [],
        );
        expect(at(body, "actorRef") !== undefined).toBe(isProven);
        expect(at(body, "ownerRef") !== undefined).toBe(isProven);
        expect(at(body, "clientRef") !== undefined).toBe(isProven);

        if (isProven) {
          expect(body).toHaveProperty("ownerRef", yield* refOf(scope, "actor", "user-2"));
        }
      }),
  );

  it.effect.prop(
    "a trace id chosen by the caller is kept only once they are verified",
    { verified: Arbitrary.schema(Schema.Boolean) },
    ({ verified }) =>
      Effect.gen(function* callersTrace() {
        const run = recording();
        const traceId = PRIVATE[5].replaceAll("-", "");
        const caller = Tracer.externalSpan({ spanId: "00f067aa0ba902b7", traceId });

        yield* run.run(
          tools
            .observe("tools/call", tools.note({ verified }))
            .pipe(Effect.withSpan("GET /mcp", { parent: caller })),
        );

        expect(at(run.bodies()[0], "traceId")).toBe(verified ? traceId : undefined);
      }),
    { arbitrary: { runs: 10 } },
  );

  it("an erase can find every field that points at a person", () => {
    expect(tools.personFields).toStrictEqual([
      { kind: "actor", name: "actorRef" },
      { kind: "actor", name: "ownerRef" },
    ]);
    expect(() =>
      wideEvent({
        name: "bad",
        operations: ["x"],
        steps: { fields: { who: personRef("actor") }, names: ["y"] },
      }),
    ).toThrow("person in its steps");
  });

  it("an app cannot give one of the contract's names a new meaning", () => {
    for (const name of ["durationMs", "errorTag", "name", "outcome", "upstreamStatus"]) {
      expect(() =>
        wideEvent({
          name: "bad",
          operations: ["x"],
          steps: { fields: { [name]: flag }, names: ["y"] },
        }),
      ).toThrow(`redefines the step field ${name}`);
    }
    for (const name of ["actorRef", "outcome", "tenant", "steps"]) {
      expect(() =>
        wideEvent({ fields: { [name]: count }, name: "bad", operations: ["x"] }),
      ).toThrow(`redefines the field ${name}`);
    }
  });
});

describe("refs", () => {
  it.effect.prop(
    "a ref changes with the tenant, the kind, the value and the key",
    { value: Arbitrary.schema(Schema.NonEmptyString) },
    ({ value }) =>
      Effect.gen(function* separateRefs() {
        const scope = { keys, tenant: "acme" };

        const refs = [
          yield* refOf(scope, "actor", value),
          yield* refOf({ keys, tenant: "Acme" }, "actor", value),
          yield* refOf({ keys, tenant: "acme2" }, "actor", value),
          yield* refOf(scope, "client", value),
          yield* refOf(scope, "actor", `${value}x`),
          yield* refOf({ keys: { current: oldKey }, tenant: "acme" }, "actor", value),
        ];

        expect(new Set(refs).size).toBe(refs.length);
        expect(yield* refOf(scope, "actor", value)).toBe(refs[0]);
        // Found under every key still held, so an erase reaches rows from before a rotation.
        expect(yield* refsOf(scope, "actor", value)).toStrictEqual([refs[0], refs[5]]);
      }),
    { arbitrary: { runs: 30 } },
  );

  it.effect("weak or repeated keys leave wide events off, and the app still runs", () =>
    Effect.gen(function* badKeys() {
      for (const bad of [
        { current: { secret: Redacted.make("short"), version: 1 } },
        { current: newKey, previous: [{ ...oldKey, version: 2 }] },
      ]) {
        const run = recording({ keys: bad });

        expect(yield* run.run(tools.observe("tools/call", Effect.succeed("answer")))).toBe(
          "answer",
        );
        expect(run.events).toHaveLength(0);
        expect(run.lines.join("\n")).toContain("Wide events are off");
        expect(run.everything()).not.toContain("short,");
      }
    }),
  );
});

describe("one unit of work writes one event", () => {
  it.effect("a refusal, a failure, a crash and an interruption each say what happened", () =>
    Effect.gen(function* endings() {
      const run = recording();
      const observe = <A, E>(work: Effect.Effect<A, E>) =>
        run.run(tools.observe("tools/call", work)).pipe(Effect.exit);

      yield* observe(Effect.succeed("fine"));
      yield* observe(tools.note({ decision: "deny", denyReason: "missing-permission" }));
      yield* observe(tools.note({ decision: "hold" }));
      yield* observe(tools.note({ decision: "allow", status: 503 }));
      yield* observe(Effect.fail(new UpstreamDown({ message: "down" })));
      yield* observe(Effect.die("boom"));

      const started = yield* Deferred.make<boolean>();
      const fiber = yield* Effect.forkChild(
        observe(Deferred.succeed(started, true).pipe(Effect.andThen(Effect.never))),
      );
      yield* Deferred.await(started);
      yield* Fiber.interrupt(fiber);

      expect(
        run
          .bodies()
          .map((body) => [at(body, "outcome"), at(body, "decision"), at(body, "errorTag")]),
      ).toStrictEqual([
        ["ok", undefined, undefined],
        ["denied", "deny", undefined],
        ["held", "hold", undefined],
        ["error", "allow", undefined],
        ["error", undefined, "UpstreamDown"],
        ["error", undefined, "Crashed"],
        ["error", undefined, "Interrupted"],
      ]);

      const failedSpans = run.spans.map(
        ({ status }) => status._tag === "Ended" && Exit.isFailure(status.exit),
      );

      expect(failedSpans).toStrictEqual([false, true, false, true, true, true, true]);
      expect(new Set(run.spans.map(({ name }) => name))).toStrictEqual(new Set(["test.tool"]));
      expect(run.bodies()[0]).toHaveProperty("spanId", run.spans[0]?.spanId);
      expect(run.bodies()[0]).toHaveProperty("traceId", run.spans[0]?.traceId);
    }),
  );

  it.effect("a refusal may fail and stay a refusal, but a crash after one is a crash", () =>
    Effect.gen(function* refusedThen() {
      const run = recording();
      const refuse = tools.note({ decision: "deny", errorTag: "UpstreamDown" });

      yield* run
        .run(tools.observe("tools/call", refuse.pipe(Effect.andThen(Effect.fail("refused")))))
        .pipe(Effect.exit);
      yield* run
        .run(tools.observe("tools/call", refuse.pipe(Effect.andThen(Effect.die("boom")))))
        .pipe(Effect.exit);

      expect(run.bodies()[0]).toMatchObject({ decision: "deny", outcome: "denied" });
      expect(run.bodies()[1]).toMatchObject({
        decision: "deny",
        errorTag: "Crashed",
        outcome: "error",
      });
    }),
  );

  it.effect("facts and steps reach their own event from inside another one", () =>
    Effect.gen(function* nested() {
      const run = recording();
      const check = wideEvent({ name: "test.check", operations: ["check"] });

      yield* run.run(
        tools.observe(
          "tools/call",
          check.observe(
            "check",
            Effect.gen(function* inside() {
              yield* tools.note({ rows: 7 });
              yield* tools.step("orders", Effect.void);
              yield* check.note({ decision: "allow" });
            }),
          ),
        ),
      );

      expect(run.bodies()).toHaveLength(2);
      expect(run.bodies()[0]).toMatchObject({ decision: "allow", event: "test.check" });
      expect(run.bodies()[1]).toMatchObject({
        event: "test.tool",
        rows: 7,
        steps: [{ name: "orders" }],
      });
      expect(at(run.bodies()[1], "decision")).toBeUndefined();
    }),
  );

  it.effect("sent in the background, the answer comes first and the row still lands", () =>
    Effect.gen(function* background() {
      const release = yield* Deferred.make<boolean>();
      const sends: Fiber.Fiber<void>[] = [];
      const landed: RawEvent[] = [];

      const run = recording(
        {
          // What `waitUntil` does: it keeps the send going after the request is over.
          runInBackground: (send) =>
            Effect.forkDetach(send).pipe(
              Effect.flatMap((fiber) => Effect.sync(() => sends.push(fiber))),
              Effect.asVoid,
            ),
        },
        (sent) =>
          Deferred.await(release).pipe(
            Effect.andThen(
              Effect.sync(() => {
                landed.push(...sent);
              }),
            ),
          ),
      );

      expect(yield* run.run(tools.observe("tools/call", Effect.succeed("answer")))).toBe("answer");
      expect(landed).toHaveLength(0);

      yield* Deferred.succeed(release, true);
      yield* Fiber.joinAll(sends);
      expect(landed).toHaveLength(1);
    }),
  );

  it.effect("steps keep the order they finished in, and an inner failure under a good answer", () =>
    Effect.gen(function* steps() {
      const run = recording();

      yield* run.run(
        tools.observe(
          "tools/call",
          Effect.gen(function* work() {
            yield* tools.step("signups", Effect.void, { cached: true, upstreamStatus: "ok" });
            yield* tools
              .step("orders", Effect.fail(new UpstreamDown({ message: "x" })), {
                upstreamStatus: "timeout",
              })
              .pipe(Effect.ignore);
          }),
        ),
      );

      expect(run.bodies()[0]).toMatchObject({
        outcome: "ok",
        steps: [
          { cached: true, name: "signups", outcome: "ok", upstreamStatus: "ok" },
          {
            errorTag: "UpstreamDown",
            name: "orders",
            outcome: "error",
            upstreamStatus: "timeout",
          },
        ],
      });

      yield* run.run(
        tools.observe(
          "tools/call",
          Effect.forEach(Array.from({ length: MAX_STEPS + 3 }), () =>
            tools.step("orders", Effect.void),
          ),
        ),
      );

      expect(run.bodies()[1]).toHaveProperty("stepsDropped", 3);
    }),
  );

  it.effect("the nearest cause wins, and a later note replaces an earlier one", () =>
    Effect.gen(function* precedence() {
      const run = recording();

      yield* run.run(
        tools.observe(
          "tools/call",
          Effect.gen(function* work() {
            yield* tools.note({ door: "mcp", role: "creator" });
            yield* tools.noteUnlessKnown({ door: "http", rows: 3 });
            yield* tools.note({ role: "stranger" });
          }),
        ),
      );

      expect(run.bodies()[0]).toMatchObject({ door: "mcp", role: "unlisted", rows: 3 });
    }),
  );
});

const endOf = <A, E>(exit: Exit.Exit<A, E>) =>
  Exit.isSuccess(exit) ? exit.value : Cause.squash(exit.cause);

const Trouble = Schema.Literals([
  "none",
  "sinkFails",
  "sinkDies",
  "sinkHangs",
  "sinkWontStop",
  "backgroundDies",
  "backgroundHangs",
  "backgroundWontStop",
]);

const sinks: Partial<Record<typeof Trouble.Type, EventSink["Service"]["send"]>> = {
  sinkDies: () => Effect.die("someone@example.com"),
  sinkFails: () => Effect.fail(new EventSinkError({ cause: "someone@example.com" })),
  sinkHangs: () => Effect.never,
  sinkWontStop: () => Effect.uninterruptible(Effect.sleep("2 seconds")),
};

describe("a wide event never gets in the way", () => {
  it.live.prop(
    "the work's result or failure is the same, and arrives by the deadline",
    {
      how: Arbitrary.schema(Schema.Literals(["succeeds", "fails", "dies", "failsPlain"])),
      trouble: Arbitrary.schema(Trouble),
    },
    ({ how, trouble }) =>
      Effect.gen(function* brokenSinks() {
        const work = ending(how, "the answer");

        const run = recording(
          {
            handoffDeadline: "30 millis",
            ...(trouble === "backgroundDies"
              ? { runInBackground: () => Effect.die("someone@example.com") }
              : {}),
            ...(trouble === "backgroundHangs" ? { runInBackground: () => Effect.never } : {}),
            ...(trouble === "backgroundWontStop"
              ? { runInBackground: () => Effect.uninterruptible(Effect.sleep("2 seconds")) }
              : {}),
          },
          sinks[trouble],
        );

        const bare = yield* Effect.exit(work);
        const started = yield* Clock.currentTimeMillis;
        const observed = yield* Effect.exit(run.run(tools.observe("tools/call", work)));
        const elapsed = (yield* Clock.currentTimeMillis) - started;

        // The very same error or answer, not one that looks like it.
        expect(endOf(observed)).toBe(endOf(bare));
        expect(Exit.isSuccess(observed)).toBe(Exit.isSuccess(bare));
        expect(elapsed).toBeLessThan(1000);
        expect(run.events).toHaveLength(trouble === "none" ? 1 : 0);
        expect(run.lines.filter((line) => line.includes("was not written"))).toHaveLength(
          trouble === "none" ? 0 : 1,
        );
        expect(run.everything()).not.toContain("someone@example.com");
      }),
    { arbitrary: { runs: 60 } },
  );

  it.effect("with no layer the work just runs", () =>
    Effect.gen(function* switchedOff() {
      const answer = tools.observe(
        "tools/call",
        tools
          .note({ rows: 1 })
          .pipe(Effect.andThen(tools.step("orders", Effect.succeed("answer")))),
      );

      expect(yield* answer).toBe("answer");
      expect(yield* tools.note({ rows: 1 })).toBeUndefined();
      expect(yield* tools.step("orders", Effect.succeed(1))).toBe(1);
    }),
  );
});
