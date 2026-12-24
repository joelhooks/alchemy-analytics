import { Effect, Predicate, Schema } from "effect";
import type { Redacted } from "effect";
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
import { RawEventSchema } from "./schemas.js";
import type { RawEvent } from "./schemas.js";

export { DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_EVENTS, secretMatches } from "./ingest-request.js";

export const INGEST_PATH = "/_analytics/ingest";

export interface IngestOptions extends BatchLimits {
  readonly path?: string;
  readonly secret: Redacted.Redacted;
}

export const IngestBatchSchema = Schema.Struct({
  events: Schema.Array(RawEventSchema),
});

export type IngestBatch = typeof IngestBatchSchema.Type;

const decodeEvents = Schema.decodeUnknownEffect(Schema.Array(RawEventSchema));

const isWide = ({ body }: RawEvent) => Predicate.hasProperty(body, "type") && body.type === "wide";

export const ingestEvents = (options: IngestOptions) =>
  Effect.gen(function* handleIngest() {
    const request = yield* HttpServerRequest.HttpServerRequest;

    if (request.method !== "POST") {
      return yield* reject(405, "method not allowed");
    }

    if (!(yield* secretMatches(bearerOf(request.headers.authorization), options.secret))) {
      return yield* reject(401, "unauthorized");
    }

    const events = yield* readBatch(request, options).pipe(
      Effect.flatMap((batch) =>
        decodeEvents(batch).pipe(
          Effect.mapError(() => new IngestRejection({ reason: "invalid event", status: 400 })),
        ),
      ),
    );

    // This route takes any body, so a wide event here would skip the check that keeps it private.
    if (events.some(isWide)) {
      return yield* reject(400, "wide events go to the wide collector");
    }

    if (events.length > 0) {
      const sink = yield* EventSink;

      yield* sink
        .send(events)
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning(
              `event sink rejected an ingest batch of ${String(events.length)}: ${describeFailure(cause)}`,
            ).pipe(Effect.andThen(reject(502, "sink unavailable"))),
          ),
        );
    }

    return respond(202, { accepted: events.length });
  }).pipe(
    Effect.catchTag("IngestRejection", (rejection) =>
      Effect.succeed(respondToRejection(rejection)),
    ),
  );

export const withIngestRoute =
  (options: IngestOptions) =>
  <E, R>(app: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>) =>
    Effect.gen(function* routeIngest() {
      const request = yield* HttpServerRequest.HttpServerRequest;

      return pathOf(request) === (options.path ?? INGEST_PATH)
        ? yield* ingestEvents(options)
        : yield* app;
    });
