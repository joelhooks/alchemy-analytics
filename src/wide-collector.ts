import { Clock, DateTime, Effect, Option, Redacted, Schema } from "effect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import type * as HttpServerResponse from "effect/http/HttpServerResponse";

import { describeFailure } from "./describe-failure.js";
import { EventSink } from "./event-sink.js";
import {
  IngestRejection,
  bearerOf,
  pathOf,
  readBatch,
  reject,
  respond,
  respondToRejection,
  secretMatches,
} from "./ingest-request.js";
import type { BatchLimits } from "./ingest-request.js";
import { EventSourceSchema, MessageIdSchema, RawEventSchema } from "./schemas.js";
import type { RawEvent } from "./schemas.js";
import { decodeWideBody } from "./wide-event.js";
import type { WideBody } from "./wide-event.js";

export const WIDE_COLLECTOR_PATH = "/_analytics/wide";

/** What `identify`, `owns` and `admit` fail with when they can't tell, such as when a database is down. */
export class CheckUnavailable extends Schema.TaggedError<CheckUnavailable>()("CheckUnavailable", {
  cause: Schema.Defect(),
}) {}

/**
 * What a caller may write. A customer's own grant names the customer. A product's grant sends for
 * all its customers, so the product says which one, from the caller it has just authenticated, and
 * `owns` looks up that the customer is the product's. If the lookup fails, let it fail: `false` is final,
 * and the app would drop the events.
 */
export type WideGrant = {
  /** The events it may write, by name. Otherwise a customer could write rows that look like yours. */
  readonly events: readonly string[];
  /** The services it may write as. */
  readonly services: readonly string[];
} & (
  | {
      readonly owns: (tenant: string) => Effect.Effect<boolean, CheckUnavailable>;
      readonly tenant?: never;
    }
  | { readonly owns?: never; readonly tenant: string }
);

/** A grant for whoever holds one of these secrets. */
export type WideCredential = WideGrant & {
  /** Two secrets may work at once, so one can be replaced without losing events. */
  readonly secrets: readonly Redacted.Redacted[];
};

export interface Accepted {
  readonly events: number;
  /** The UTC hour the events happened in, such as `2026-01-01T09`. */
  readonly hour: string;
  readonly tenant: string;
}

export interface WideCollectorOptions extends BatchLimits {
  /** Counts what the stream confirmed, somewhere other than the table, so loss can be seen. */
  readonly accepted: (counts: readonly Accepted[]) => Effect.Effect<void>;
  /**
   * Whether this tenant's service may write this many more events now. Count each service apart, or a
   * flood on a public page uses up the limit its other services need. If it can't tell, let it fail.
   */
  readonly admit: (
    tenant: string,
    events: number,
    service: string,
  ) => Effect.Effect<boolean, CheckUnavailable>;
  readonly credentials: readonly WideCredential[];
  /** Every event this collector takes. Any other is refused. */
  readonly events: readonly WideBody[];
  /**
   * Says what a caller without a stored secret may write, such as one with a token its platform
   * signed. `none` is a final no. If the check couldn't be made, let it fail, and the app tries again.
   */
  readonly identify?: (
    token: Redacted.Redacted,
  ) => Effect.Effect<Option.Option<WideGrant>, CheckUnavailable>;
  readonly path?: string;
}

const MAX_AGE_MS = 24 * 60 * 60 * 1000;
const MAX_AHEAD_MS = 5 * 60 * 1000;
const HOUR_LENGTH = "2026-01-01T09".length;

const decodeSent = Schema.decodeUnknownEffect(
  Schema.Struct({
    body: Schema.Struct({ event: Schema.String, service: Schema.String, tenant: Schema.String }),
    messageId: MessageIdSchema,
    server: Schema.Struct({ receivedAt: Schema.String }),
    source: EventSourceSchema,
  }),
);

const decodeRawEvent = Schema.decodeUnknownEffect(RawEventSchema);

const HasBody = Schema.decodeUnknownEffect(Schema.Struct({ body: Schema.Unknown }));

/** A check that couldn't be made is not a no. The app tries a 503 again, and never a 401 or 403. */
const answered = <A>(what: string, check: Effect.Effect<A, CheckUnavailable>) =>
  check.pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning(`wide collector could not check ${what}: ${describeFailure(cause)}`).pipe(
        Effect.andThen(reject(503, "try again")),
      ),
    ),
  );

const grantFor = Effect.fnUntraced(function* grantFor(
  presented: string,
  { credentials, identify }: Pick<WideCollectorOptions, "credentials" | "identify">,
) {
  // Every secret is compared, so the time taken says nothing about which one was close.
  // oxlint-disable-next-line unicorn/no-array-method-this-argument -- Effect.filter is the Effect combinator, not an array method.
  const matches = yield* Effect.filter(credentials, ({ secrets }) =>
    // oxlint-disable-next-line unicorn/no-array-method-this-argument -- Effect.forEach is the Effect combinator, not an array method.
    Effect.forEach(secrets, (secret) => secretMatches(presented, secret)).pipe(
      Effect.map((results) => results.includes(true)),
    ),
  );

  if (matches.length > 1) {
    const positions = matches.map((match) => String(credentials.indexOf(match) + 1)).join(" and ");

    yield* Effect.logWarning(
      `wide collector refused a secret that belongs to credentials ${positions}. A secret listed for two callers proves neither. Fix: give each its own.`,
    );

    return Option.none<WideGrant>();
  }

  const [match] = matches;

  if (match !== undefined) {
    return Option.some<WideGrant>(match);
  }

  // A stored secret never reaches `identify`, and neither does a request that shows nothing.
  return identify === undefined || presented === ""
    ? Option.none<WideGrant>()
    : yield* answered(
        "a caller",
        Effect.suspend(() => identify(Redacted.make(presented))),
      );
});

const timeWithin = (sent: string, now: number) =>
  DateTime.make(sent).pipe(
    Option.filter((instant) => {
      const at = DateTime.toEpochMillis(instant);

      return at >= now - MAX_AGE_MS && at <= now + MAX_AHEAD_MS;
    }),
    Option.map((instant) => DateTime.formatIso(instant)),
  );

/** Checks one event against its contract and rebuilds everything around the body. */
const checkEvent = (contracts: ReadonlyMap<string, WideBody>, now: number) =>
  Effect.fnUntraced(function* check(sent: unknown) {
    const { body, messageId, server, source } = yield* decodeSent(sent);
    const contract = yield* Effect.fromOption(Option.fromUndefinedOr(contracts.get(body.event)));
    const receivedAt = yield* Effect.fromOption(timeWithin(server.receivedAt, now));
    const { stored, swapped } = yield* decodeWideBody(contract, (yield* HasBody(sent)).body);

    const event = yield* decodeRawEvent({
      anonymousId: "none",
      body: stored,
      identityMode: "daily",
      messageId,
      server: { host: body.service, receivedAt },
      source,
      v: 1,
    });

    return {
      event,
      name: body.event,
      service: body.service,
      swapped: swapped.map((field) => `${contract.name} ${field}`),
      tenant: body.tenant,
    };
  });

/** Every name in this line comes from the contract. The words themselves are never logged. */
const logSwapped = (swapped: readonly string[]) => {
  const times = new Map<string, number>();

  for (const field of swapped) {
    times.set(field, (times.get(field) ?? 0) + 1);
  }

  return times.size === 0
    ? Effect.void
    : Effect.logWarning(
        `wide collector kept words it doesn't know as unlisted: ${[...times].map(([field, count]) => `${field} ${String(count)}`).join(", ")}. Fix: list the app's new words in this collector's contract.`,
      );
};

const mayWrite = (grant: WideGrant, tenant: string) =>
  grant.owns === undefined ? Effect.succeed(grant.tenant === tenant) : grant.owns(tenant);

const countsOf = (tenant: string, events: readonly RawEvent[]): readonly Accepted[] => {
  const hours = new Map<string, number>();

  for (const { server } of events) {
    const hour = server.receivedAt.slice(0, HOUR_LENGTH);
    hours.set(hour, (hours.get(hour) ?? 0) + 1);
  }

  return [...hours].map(([hour, count]) => ({ events: count, hour, tenant }));
};

export const collectWideEvents = (options: WideCollectorOptions) => {
  const contracts = new Map(options.events.map((contract) => [contract.name, contract]));

  return Effect.gen(function* handleWideBatch() {
    const request = yield* HttpServerRequest.HttpServerRequest;

    if (request.method !== "POST") {
      return yield* reject(405, "method not allowed");
    }

    const grant = yield* grantFor(bearerOf(request.headers.authorization), options);

    if (Option.isNone(grant)) {
      return yield* reject(401, "unauthorized");
    }

    const now = yield* Clock.currentTimeMillis;

    const checked = yield* readBatch(request, options).pipe(
      Effect.flatMap((batch) =>
        // oxlint-disable-next-line unicorn/no-array-method-this-argument -- Effect.forEach is the Effect combinator, not an array method.
        Effect.forEach(batch, checkEvent(contracts, now)).pipe(
          Effect.tapCause((cause) =>
            Effect.logWarning(
              `wide collector refused a batch of ${String(batch.length)}: ${describeFailure(cause)}`,
            ),
          ),
          Effect.mapError(() => new IngestRejection({ reason: "invalid event", status: 400 })),
        ),
      ),
    );

    const [first] = checked;

    if (first === undefined) {
      return respond(202, { accepted: 0 });
    }

    const { service, tenant } = first;

    // One tenant to a batch, so one that is over its limit never holds up another.
    if (checked.some((event) => event.tenant !== tenant)) {
      return yield* reject(400, "a batch holds one tenant");
    }

    const { events: mayWriteEvents, services } = grant.value;

    if (
      checked.some(
        (event) => !mayWriteEvents.includes(event.name) || !services.includes(event.service),
      )
    ) {
      return yield* reject(403, "not this credential's service or event");
    }

    // Each service has its own limit, so a batch can't be counted against two.
    if (checked.some((event) => event.service !== service)) {
      return yield* reject(400, "a batch holds one service");
    }

    if (!(yield* answered("a tenant", mayWrite(grant.value, tenant)))) {
      return yield* reject(403, "not this credential's tenant");
    }

    if (!(yield* answered("a limit", options.admit(tenant, checked.length, service)))) {
      return yield* reject(429, "too many events for now");
    }

    const sink = yield* EventSink;
    const events = checked.map(({ event }) => event);

    yield* sink
      .send(events)
      .pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning(
            `wide collector could not write a batch of ${String(events.length)}: ${describeFailure(cause)}`,
          ).pipe(Effect.andThen(reject(502, "sink unavailable"))),
        ),
      );

    // Only now, so that a stranger can't write to the log and a repeat isn't logged twice.
    yield* logSwapped(checked.flatMap(({ swapped }) => swapped));

    // The rows are safe by now. A lost count must not make the app send them again.
    yield* options
      .accepted(countsOf(tenant, events))
      .pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning(
            `wide collector could not count ${String(events.length)} events: ${describeFailure(cause)}`,
          ),
        ),
      );

    return respond(202, { accepted: events.length });
  }).pipe(
    Effect.catchTag("IngestRejection", (rejection) =>
      Effect.succeed(respondToRejection(rejection)),
    ),
  );
};

export const withWideCollector =
  (options: WideCollectorOptions) =>
  <E, R>(app: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>) =>
    Effect.gen(function* routeWide() {
      const request = yield* HttpServerRequest.HttpServerRequest;

      return pathOf(request) === (options.path ?? WIDE_COLLECTOR_PATH)
        ? yield* collectWideEvents(options)
        : yield* app;
    });
