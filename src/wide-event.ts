import {
  Cause,
  Clock,
  Context,
  DateTime,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Predicate,
  Ref,
  Schema,
} from "effect";
import type { Duration, Tracer } from "effect";

import { describeFailure } from "./describe-failure.js";
import { EventSink } from "./event-sink.js";
import { RawEventSchema } from "./schemas.js";
import type { EventSource } from "./schemas.js";
import { randomUuidV7 } from "./web-crypto.js";
import {
  MAX_DURATION_MS,
  UNLISTED,
  assertLabels,
  count,
  flag,
  label,
  measure,
  millis,
  oneOf,
  personRef,
  ref,
} from "./wide-fields.js";
import type { Field, Hash, InputOf, Stored } from "./wide-fields.js";
import { areUsableKeys, refOf } from "./wide-refs.js";
import type { RefKeys } from "./wide-refs.js";

export const DEFAULT_HANDOFF_DEADLINE: Duration.Input = "1 second";

export const DEFAULT_SEND_DEADLINE: Duration.Input = "10 seconds";

export const MAX_STEPS = 50;

export interface WideOrigin {
  readonly keys: RefKeys;
  /** A git sha, a version or a deployment UUID. Anything else is kept as `unknown`. */
  readonly release: string;
  readonly service: string;
  /** An opaque id for the customer, never their name. */
  readonly tenant: string;
}

export interface WideOptions extends WideOrigin {
  /** The longest writing one event may take. After it, the event is lost and the work goes on. */
  readonly handoffDeadline?: Duration.Input;
  /** Runs the send after the response, e.g. `waitUntil`. It should return at once. */
  readonly runInBackground?: (send: Effect.Effect<void>) => Effect.Effect<void>;
  /** With `runInBackground`, the longest one send may take, tries included. */
  readonly sendDeadline?: Duration.Input;
  readonly source?: EventSource;
}

interface Writer {
  readonly deadline: Duration.Input;
  readonly hash: Hash;
  readonly origin: Pick<WideOrigin, "release" | "service" | "tenant">;
  readonly runInBackground: (send: Effect.Effect<void>) => Effect.Effect<void>;
  readonly send: EventSink["Service"]["send"];
  readonly sendDeadline: Duration.Input;
  readonly source: EventSource;
}

/** Off unless a layer turns it on. Work observed while it is off just runs. */
const CurrentWriter = Context.Reference<Option.Option<Writer>>("@rat-stack/spoor/wide/Writer", {
  defaultValue: () => Option.none(),
});

export const ORIGIN_LABEL = /^[a-z0-9][a-z0-9._-]{0,62}$/u;

const RELEASE =
  /^(?:[0-9a-f]{7,40}|v?\d{1,5}\.\d{1,5}\.\d{1,5}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})$/u;

const off = (why: string) =>
  Effect.logWarning(
    `Wide events are off: ${why}. The app runs as usual and nothing is recorded.`,
  ).pipe(Effect.as(Option.none<Writer>()));

/** Turns wide events on, writing through the `EventSink` in context. Bad settings leave them off. */
export const wideLayer = (options: WideOptions) =>
  Layer.effect(
    CurrentWriter,
    Effect.gen(function* buildWriter() {
      const sink = yield* EventSink;
      const { keys, release, service, tenant } = options;

      if (!ORIGIN_LABEL.test(tenant) || !ORIGIN_LABEL.test(service)) {
        return yield* off("tenant and service must be short lower-case names");
      }

      if (!areUsableKeys(keys)) {
        return yield* off("each ref key needs its own version from 1 and at least 32 characters");
      }

      return Option.some<Writer>({
        deadline: options.handoffDeadline ?? DEFAULT_HANDOFF_DEADLINE,
        hash: (kind, value) => refOf({ keys, tenant }, kind, value),
        origin: { release: RELEASE.test(release) ? release : "unknown", service, tenant },
        runInBackground: options.runInBackground ?? ((send) => send),
        send: sink.send,
        sendDeadline: options.sendDeadline ?? DEFAULT_SEND_DEADLINE,
        source: options.source ?? "node",
      });
    }),
  );

type Fields = Readonly<Record<string, Field>>;

/** An event with no fields of its own. */
type NoFields = Readonly<Record<string, never>>;

/** What an app may state. An event that declares no fields adds none, and forbids none. */
type FactsOf<F> = string extends keyof F
  ? unknown
  : { readonly [Name in keyof F]?: InputOf<F[Name]> | undefined };

export interface WideEventOptions<F, S> {
  readonly denyReasons?: readonly string[];
  readonly errorTags?: readonly string[];
  /** The app's own fields. A name the contract already uses is refused. */
  readonly fields?: F;
  readonly name: string;
  readonly operations: readonly string[];
  readonly roles?: readonly string[];
  readonly rules?: readonly string[];
  /** Inner calls, such as the reads under one tool. */
  readonly steps?: { readonly fields?: S; readonly names: readonly string[] };
  readonly upstreamStatuses?: readonly string[];
}

/** What every step has, whatever fields an app adds. */
const STEP_NAMES: ReadonlySet<string> = new Set([
  "durationMs",
  "errorTag",
  "name",
  "outcome",
  "upstreamStatus",
]);

const CRASHED = "Crashed";
const INTERRUPTED = "Interrupted";
const OUTCOMES = ["ok", "denied", "held", "error"] as const;

type Outcome = (typeof OUTCOMES)[number];

const SERVER_ERROR = 500;

const TRACE_ID = /^[0-9a-f]{32}$/u;
const SPAN_ID = /^[0-9a-f]{16}$/u;

const sharedFields = (options: WideEventOptions<unknown, unknown>) => ({
  actorRef: personRef("actor"),
  callerKind: oneOf(["agent", "human", "service"]),
  clientRef: ref("client"),
  decision: oneOf(["allow", "deny", "hold"]),
  denyReason: label(options.denyReasons ?? []),
  errorTag: label([...(options.errorTags ?? []), CRASHED, INTERRUPTED]),
  requestRef: ref("request"),
  role: label(options.roles ?? []),
  rule: label(options.rules ?? []),
  status: measure({ maximum: 599, minimum: 100 }),
  upstreamStatus: label(options.upstreamStatuses ?? []),
  verified: flag,
});

type SharedFacts = FactsOf<ReturnType<typeof sharedFields>>;

/** Written by the contract itself, so no app field may take these names. */
const writtenFields = (options: WideEventOptions<unknown, unknown>) => ({
  dropped: Schema.optionalKey(count.stored),
  durationMs: millis.stored,
  event: Schema.Literal(options.name),
  operation: label(options.operations).stored,
  outcome: Schema.Literals(OUTCOMES),
  release: Schema.Union([
    Schema.Literal("unknown"),
    Schema.String.check(Schema.isPattern(RELEASE)),
  ]),
  service: Schema.String.check(Schema.isPattern(ORIGIN_LABEL)),
  spanId: Schema.optionalKey(Schema.String.check(Schema.isPattern(SPAN_ID))),
  stepsDropped: Schema.optionalKey(count.stored),
  tenant: Schema.String.check(Schema.isPattern(ORIGIN_LABEL)),
  traceId: Schema.optionalKey(Schema.String.check(Schema.isPattern(TRACE_ID))),
  type: Schema.Literal("wide"),
});

const optionalStored = (fields: Fields) =>
  Object.fromEntries(
    Object.entries(fields).map(([name, field]) => [name, Schema.optionalKey(field.stored)]),
  );

type Facts = Readonly<Record<string, unknown>>;

interface Current {
  readonly event: string;
  readonly facts: Ref.Ref<Facts>;
  readonly steps: Ref.Ref<readonly Facts[]>;
}

/** Every event around this work, outermost first. */
const CurrentEvents = Context.Reference<readonly Current[]>("@rat-stack/spoor/wide/Events", {
  defaultValue: () => [],
});

const known = (facts: Facts): Facts =>
  Object.fromEntries(Object.entries(facts).filter(([, value]) => value !== undefined));

/** The failure's tag, for a label to accept or refuse. Its message is never read. */
const tagOf = (exit: Exit.Exit<unknown, unknown>) => {
  if (Exit.isSuccess(exit)) {
    return Option.none<string>();
  }

  if (Cause.hasDies(exit.cause)) {
    return Option.some(CRASHED);
  }

  const failure = Cause.findErrorOption(exit.cause);

  if (Option.isSome(failure)) {
    const { value } = failure;

    return Option.some(
      Predicate.hasProperty(value, "_tag") && Predicate.isString(value._tag) ? value._tag : "",
    );
  }

  return Option.some(INTERRUPTED);
};

/** A refusal can fail with its own error and stay a refusal. A crash after one is a crash. */
const outcomeOf = (facts: Facts): Outcome => {
  if (facts.errorTag === CRASHED) {
    return "error";
  }

  if (facts.decision === "deny") {
    return "denied";
  }

  if (facts.decision === "hold") {
    return "held";
  }

  return facts.errorTag !== undefined ||
    (Predicate.isNumber(facts.status) && facts.status >= SERVER_ERROR)
    ? "error"
    : "ok";
};

const storeAll = Effect.fnUntraced(function* storeAll(fields: Fields, facts: Facts, hash: Hash) {
  const kept: Record<string, Stored> = {};
  const misfits: string[] = [];
  let dropped = 0;

  for (const [name, value] of Object.entries(facts)) {
    const field = Object.hasOwn(fields, name) ? fields[name] : undefined;

    const stored =
      field === undefined
        ? Option.none<Stored>()
        : yield* field.store(value, hash).pipe(Effect.orElseSucceed(() => Option.none<Stored>()));

    if (Option.isSome(stored)) {
      kept[name] = stored.value;
    } else {
      dropped += 1;

      // A name nobody declared could itself be private, so only declared names are reported.
      if (field !== undefined) {
        misfits.push(name);
      }
    }
  }

  return { dropped, kept, misfits };
});

const sinceStart = (started: number, now: number) =>
  Math.min(Math.max(0, now - started), MAX_DURATION_MS);

/** Whether this trace began in another process, so its id came from there. */
const startedOutside = (span: Tracer.AnySpan): boolean =>
  span._tag === "ExternalSpan" || Option.exists(span.parent, startedOutside);

const idIf = (pattern: RegExp, id: string) => (pattern.test(id) ? id : undefined);

const decodeRawEvent = Schema.decodeUnknownEffect(RawEventSchema);

/** The words each label may hold, by the label's name. */
type Words = ReadonlyMap<string, ReadonlySet<string>>;

const wordsOf = (fields: Fields): Words =>
  new Map(
    Object.entries(fields).flatMap(([name, { words }]) =>
      Option.match(words, { onNone: () => [], onSome: (listed) => [[name, listed] as const] }),
    ),
  );

/** What a declared event tells whoever checks its rows: its name and the exact shape of its body. */
export interface WideBody {
  readonly body: Schema.Codec<unknown, unknown>;
  readonly name: string;
  readonly words: { readonly row: Words; readonly steps: Words };
}

/** Only a string is swapped. Anything else in a label is a wrong type, and the contract refuses it. */
const swapWords = (words: Words, sent: unknown) => {
  if (!Predicate.isObject(sent)) {
    return { swapped: [], value: sent };
  }

  const swapped = [...words].flatMap(([name, listed]) => {
    const word = Object.hasOwn(sent, name) ? sent[name] : undefined;

    return Predicate.isString(word) && !listed.has(word) ? [name] : [];
  });

  return {
    swapped,
    value: { ...sent, ...Object.fromEntries(swapped.map((name) => [name, UNLISTED])) },
  };
};

const swapStepWords = (words: Words, row: unknown) => {
  if (!Predicate.isObject(row) || !Array.isArray(row.steps)) {
    return { swapped: [], value: row };
  }

  const steps = row.steps.map((step: unknown) => swapWords(words, step));

  return {
    swapped: steps.flatMap(({ swapped }) => swapped.map((name) => `steps.${name}`)),
    value: { ...row, steps: steps.map(({ value }) => value) },
  };
};

/**
 * Reads a row body by its contract. A label word the contract doesn't list becomes `unlisted`, as it
 * does in the app, and `swapped` names its field. Then the contract decides: a key it doesn't list,
 * or a value of the wrong shape, is refused.
 */
export const decodeWideBody = Effect.fnUntraced(function* decodeWideBody(
  { body, words }: WideBody,
  sent: unknown,
) {
  const row = swapWords(words.row, sent);
  const withSteps = swapStepWords(words.steps, row.value);

  return {
    stored: yield* Schema.decodeUnknownEffect(body, { onExcessProperty: "error" })(withSteps.value),
    swapped: [...row.swapped, ...withSteps.swapped],
  };
});

const WHAT_WENT_WRONG = "A wide event was not written";

/**
 * Lets go at the deadline and never fails. The work runs in a fiber of its own, because a sink that
 * can't be interrupted would otherwise hold the caller until it finished. The cause can hold the
 * row, so only the names of its errors are logged.
 */
const bounded = <E>(deadline: Duration.Input, work: Effect.Effect<void, E>) =>
  Effect.gen(function* letGo() {
    const fiber = yield* Effect.forkDetach(Effect.interruptible(work));

    const settled = yield* Fiber.await(fiber).pipe(
      Effect.interruptible,
      Effect.timeoutOption(deadline),
    );

    if (Option.isNone(settled)) {
      yield* Effect.forkDetach(Fiber.interrupt(fiber));
      yield* Effect.logWarning(`${WHAT_WENT_WRONG}: it took too long`);
    } else if (Exit.isFailure(settled.value)) {
      yield* Effect.logWarning(`${WHAT_WENT_WRONG}: ${describeFailure(settled.value.cause)}`);
    }
  }).pipe(
    // A background runner that throws would otherwise reach the caller.
    Effect.catchCause(() => Effect.logWarning(`${WHAT_WENT_WRONG}: it could not be started`)),
  );

/**
 * Declares one kind of wide event. `observe` runs work and writes one event when it ends; `note`
 * and `step` add to that event from inside the work.
 */
export const wideEvent = <const F extends Fields = NoFields, const S extends Fields = NoFields>(
  options: WideEventOptions<F, S>,
) => {
  assertLabels([options.name]);

  const shared = sharedFields(options);
  const written = writtenFields(options);

  const taken = Object.keys(options.fields ?? {}).find(
    (name) => Object.hasOwn(shared, name) || Object.hasOwn(written, name) || name === "steps",
  );

  if (taken !== undefined) {
    throw new TypeError(
      `Wide event ${options.name} redefines the field ${taken}. The contract already gives it a meaning. Fix: rename the field.`,
    );
  }

  const takenInSteps = Object.keys(options.steps?.fields ?? {}).find((name) =>
    STEP_NAMES.has(name),
  );

  if (takenInSteps !== undefined) {
    throw new TypeError(
      `Wide event ${options.name} redefines the step field ${takenInSteps}. The contract already gives it a meaning. Fix: rename the field.`,
    );
  }

  const person = Object.entries<Field>(options.steps?.fields ?? {}).find(([, { personKind }]) =>
    Option.isSome(personKind),
  );

  if (person !== undefined) {
    throw new TypeError(
      `Wide event ${options.name} has a person in its steps, in ${person[0]}. An erase looks for people in the event's own fields. Fix: move the field to \`fields\`.`,
    );
  }

  const fields: Fields = { ...shared, ...options.fields };

  const stepFields: Fields = {
    errorTag: shared.errorTag,
    upstreamStatus: shared.upstreamStatus,
    ...options.steps?.fields,
    durationMs: millis,
    name: label(options.steps?.names ?? []),
    outcome: oneOf(OUTCOMES),
  };

  const personKindOf = (name: string) =>
    Object.hasOwn(fields, name)
      ? Option.flatMap(Option.fromUndefinedOr(fields[name]), ({ personKind }) => personKind)
      : Option.none<string>();

  /** Fields that name somebody. They count only once the caller has proved who they are. */
  const needsProof = (name: string) => name === "clientRef" || Option.isSome(personKindOf(name));

  const operations = label(options.operations);

  /** The exact shape of this event's row body. A key it doesn't list is refused. */
  const body = Schema.Struct({
    ...optionalStored(fields),
    ...written,
    steps: Schema.optionalKey(
      Schema.Array(Schema.Struct(optionalStored(stepFields))).check(Schema.isMaxLength(MAX_STEPS)),
    ),
  }).check(
    Schema.makeFilter((row: Facts) => row.verified === true || !Object.keys(row).some(needsProof), {
      expected: "nobody named by an unverified caller",
    }),
  );

  /** The nearest event of this kind around this work, whatever other events are in between. */
  const mine = CurrentEvents.pipe(
    Effect.map((around) =>
      Option.fromUndefinedOr(around.findLast(({ event }) => event === options.name)),
    ),
  );

  const addFacts = (facts: Facts, keep: "earlier" | "later") =>
    Effect.gen(function* add() {
      const current = yield* mine;

      if (Option.isSome(current)) {
        yield* Ref.update(current.value.facts, (before) =>
          keep === "later" ? { ...before, ...known(facts) } : { ...known(facts), ...before },
        );
      }
    });

  const rowOf = Effect.fnUntraced(function* rowOf(
    writer: Writer,
    operation: string,
    current: Current,
    exit: Exit.Exit<unknown, unknown>,
    durationMs: number,
    span: Tracer.Span,
  ) {
    const noted = yield* Ref.get(current.facts);
    const all: Facts = Option.match(tagOf(exit), {
      onNone: () => noted,
      onSome: (errorTag) =>
        errorTag === CRASHED ? { ...noted, errorTag } : { errorTag, ...noted },
    });

    // An unproven name is only a claim, so neither a person nor a client is recorded for it.
    const facts = Object.fromEntries(
      Object.entries(all).filter(([name]) => all.verified === true || !needsProof(name)),
    );

    const { dropped, kept, misfits } = yield* storeAll(fields, facts, writer.hash);
    const steps = yield* Ref.get(current.steps);

    const storedSteps = yield* Effect.forEach(steps.slice(0, MAX_STEPS), (step) =>
      storeAll(stepFields, step, writer.hash),
    );

    const droppedInSteps = storedSteps.reduce((sum, step) => sum + step.dropped, 0);
    const allMisfits = new Set([...misfits, ...storedSteps.flatMap((step) => step.misfits)]);

    if (allMisfits.size > 0) {
      yield* Effect.logWarning(
        `Wide event ${options.name} left out values that did not fit: ${[...allMisfits].join(", ")}`,
      );
    }

    return {
      ...kept,
      ...writer.origin,
      ...known({
        dropped: dropped + droppedInSteps === 0 ? undefined : dropped + droppedInSteps,
        spanId: idIf(SPAN_ID, span.spanId),
        steps: storedSteps.length === 0 ? undefined : storedSteps.map((step) => step.kept),
        stepsDropped: steps.length > MAX_STEPS ? steps.length - MAX_STEPS : undefined,
        // A caller can choose the trace id it sends, and an account id fits the pattern.
        traceId:
          all.verified === true || !startedOutside(span) ? idIf(TRACE_ID, span.traceId) : undefined,
      }),
      durationMs,
      event: options.name,
      operation: yield* operations
        .store(operation, writer.hash)
        .pipe(Effect.map(Option.getOrElse((): Stored => UNLISTED))),
      outcome: outcomeOf(all),
      type: "wide",
    };
  });

  const write = Effect.fnUntraced(function* write(writer: Writer, row: Facts) {
    const event = yield* decodeRawEvent({
      anonymousId: "none",
      body: yield* Schema.decodeUnknownEffect(body, { onExcessProperty: "error" })(row),
      identityMode: "daily",
      messageId: yield* randomUuidV7,
      server: {
        host: writer.origin.service,
        receivedAt: DateTime.formatIso(yield* DateTime.now),
      },
      source: writer.source,
      v: 1,
    });

    yield* writer.runInBackground(bounded(writer.sendDeadline, writer.send([event])));
  });

  const finish = Effect.fnUntraced(function* finish(
    writer: Option.Option<Writer>,
    operation: string,
    current: Current,
    started: number,
    span: Tracer.Span,
    exit: Exit.Exit<unknown, unknown>,
  ) {
    const durationMs = sinceStart(started, yield* Clock.currentTimeMillis);

    if (Option.isSome(writer)) {
      yield* bounded(
        writer.value.deadline,
        rowOf(writer.value, operation, current, exit, durationMs, span).pipe(
          Effect.tap((row) =>
            Effect.sync(() => {
              for (const [name, value] of Object.entries(row)) {
                // An erase can't reach the trace store. The trace id already joins the two.
                if (name !== "steps" && !needsProof(name)) {
                  span.attribute(`wide.${name}`, value);
                }
              }
            }),
          ),
          Effect.flatMap((row) => write(writer.value, row)),
        ),
      );
    }

    const facts = yield* Ref.get(current.facts);
    const failed = Exit.isFailure(exit) || !["held", "ok"].includes(outcomeOf(facts));

    // The real failure can quote private text, so the span learns only that there was one.
    span.end(yield* Clock.currentTimeNanos, failed ? Exit.fail("failed") : Exit.void);
  });

  return {
    /** The shape a row body must have. */
    body,
    name: options.name,

    /** Adds facts to the event around this work. Later facts win. Outside `observe` it does nothing. */
    note: (facts: SharedFacts & FactsOf<F>) => addFacts(facts, "later"),

    /** Adds facts that something nearer the cause has not already stated. */
    noteUnlessKnown: (facts: SharedFacts & FactsOf<F>) => addFacts(facts, "earlier"),

    /**
     * Runs `work` in its own span and writes one event when it ends, however it ends. The result or
     * failure of `work` is returned unchanged, whatever happens to the event.
     */
    observe: <A, E, R>(operation: string, work: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
      Effect.gen(function* observe() {
        const writer = yield* CurrentWriter;
        const around = yield* CurrentEvents;

        const current: Current = {
          event: options.name,
          facts: yield* Ref.make<Facts>({}),
          steps: yield* Ref.make<readonly Facts[]>([]),
        };

        const started = yield* Clock.currentTimeMillis;
        const span = yield* Effect.makeSpan(options.name);

        return yield* work.pipe(
          Effect.provideService(CurrentEvents, [...around, current]),
          Effect.withParentSpan(span),
          Effect.onExit((exit) => finish(writer, operation, current, started, span, exit)),
        );
      }),

    /** Every field that can point at a person, with the kind its refs are made with. */
    personFields: Object.entries(fields).flatMap(([name, { personKind }]) =>
      Option.match(personKind, { onNone: () => [], onSome: (kind) => [{ kind, name }] }),
    ),

    /** Runs one inner call and records it, in the order calls finish, on the event around it. */
    step: <A, E, R>(
      name: string,
      work: Effect.Effect<A, E, R>,
      facts: FactsOf<S> & Pick<SharedFacts, "errorTag" | "upstreamStatus"> = {},
    ): Effect.Effect<A, E, R> =>
      Effect.gen(function* observeStep() {
        const current = yield* mine;

        if (Option.isNone(current)) {
          return yield* work;
        }

        const started = yield* Clock.currentTimeMillis;

        return yield* work.pipe(
          Effect.onExit((exit) =>
            Effect.gen(function* recordStep() {
              const durationMs = sinceStart(started, yield* Clock.currentTimeMillis);
              const step = known({
                errorTag: Option.getOrUndefined(tagOf(exit)),
                ...known(facts),
                durationMs,
                name,
              });

              yield* Ref.update(current.value.steps, (steps) => [
                ...steps,
                { ...step, outcome: outcomeOf(step) },
              ]);
            }),
          ),
        );
      }),

    /** The words its labels may hold. The collector keeps any other word as `unlisted`. */
    words: { row: wordsOf({ ...fields, operation: operations }), steps: wordsOf(stepFields) },
  };
};
