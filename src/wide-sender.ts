import { Effect, Layer, Redacted, Schedule, Schema } from "effect";
import type { Duration } from "effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { EventSinkError } from "./event-sink-error.js";
import { EventSink } from "./event-sink.js";
import { IngestBatchSchema } from "./ingest.js";
import { isSafeIngestUrl } from "./node.js";

export const DEFAULT_ATTEMPTS = 3;

export const DEFAULT_ATTEMPT_TIMEOUT: Duration.Input = "2 seconds";

export const DEFAULT_RETRY_DELAY: Duration.Input = "100 millis";

export interface WideSenderOptions {
  /** How many times one batch is posted, counting the first. */
  readonly attempts?: number;
  readonly attemptTimeout?: Duration.Input;
  readonly retryDelay?: Duration.Input;
  /** The collector's secret for this app. Leave out both this and `url` to send nothing. */
  readonly secret: Redacted.Redacted | undefined;
  readonly url: string | undefined;
}

/** `status` is 0 when no answer came back at all. */
class NotAccepted extends Schema.TaggedError<NotAccepted>()("NotAccepted", {
  status: Schema.Int,
}) {}

const NO_ANSWER = 0;
const ACCEPTED = 202;
const TOO_MANY = 429;
const SERVER_ERROR = 500;

/** Another try can only help when the collector was busy, broken or out of reach. */
const isWorthRetrying = ({ status }: NotAccepted) =>
  status === NO_ANSWER || status === TOO_MANY || status >= SERVER_ERROR;

const encodeBatch = Schema.encodeEffect(Schema.fromJsonString(IngestBatchSchema));

const sendNothing = { send: () => Effect.void };

/**
 * Posts each batch as it is given, for hosts that freeze between requests. Run it after the response
 * with `wideLayer`'s `runInBackground`. Every try posts the same bytes, so a repeat has the same
 * `messageId` and counts once.
 */
export const wideSenderWith = (options: WideSenderOptions) =>
  Layer.effect(
    EventSink,
    Effect.gen(function* buildWideSender() {
      const { secret, url } = options;

      if (secret === undefined && url === undefined) {
        return sendNothing;
      }

      if (
        secret === undefined ||
        url === undefined ||
        Redacted.value(secret) === "" ||
        !isSafeIngestUrl(url)
      ) {
        yield* Effect.logWarning(
          "Wide events are not being sent: the collector needs both a secret and an https:// url.",
        );

        return sendNothing;
      }

      const client = yield* HttpClient.HttpClient;
      const attempts = Math.max(1, options.attempts ?? DEFAULT_ATTEMPTS);

      const post = (body: string) =>
        client
          .execute(
            HttpClientRequest.post(url).pipe(
              HttpClientRequest.bearerToken(Redacted.value(secret)),
              HttpClientRequest.bodyText(body, "application/json"),
            ),
          )
          .pipe(
            Effect.timeout(options.attemptTimeout ?? DEFAULT_ATTEMPT_TIMEOUT),
            Effect.mapError(() => new NotAccepted({ status: NO_ANSWER })),
            Effect.flatMap(({ status }) =>
              status === ACCEPTED ? Effect.void : Effect.fail(new NotAccepted({ status })),
            ),
          );

      return {
        send: (events) =>
          encodeBatch({ events }).pipe(
            Effect.flatMap((body) =>
              post(body).pipe(
                Effect.retry({
                  schedule: Schedule.exponential(options.retryDelay ?? DEFAULT_RETRY_DELAY),
                  times: attempts - 1,
                  while: isWorthRetrying,
                }),
              ),
            ),
            Effect.mapError((cause) => new EventSinkError({ cause })),
          ),
      } satisfies EventSink["Service"];
    }),
  );

export const wideSender = (options: WideSenderOptions) =>
  wideSenderWith(options).pipe(Layer.provide(FetchHttpClient.layer));
