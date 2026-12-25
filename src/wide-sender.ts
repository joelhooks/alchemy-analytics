import { Effect, Layer, Redacted, Schedule, Schema } from "effect";
import type { Duration } from "effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { EventSinkError } from "./event-sink-error.js";
import { EventSink } from "./event-sink.js";
import { IngestBatchSchema } from "./ingest.js";
import { NoToken } from "./no-token.js";
import { isSafeIngestUrl } from "./node.js";
import type { TokenUnavailable } from "./token-unavailable.js";

export const DEFAULT_ATTEMPTS = 3;

export const DEFAULT_ATTEMPT_TIMEOUT: Duration.Input = "2 seconds";

export const DEFAULT_RETRY_DELAY: Duration.Input = "100 millis";

export type WideSenderOptions = {
  /** How many times one batch is posted, counting the first. */
  readonly attempts?: number;
  readonly attemptTimeout?: Duration.Input;
  readonly retryDelay?: Duration.Input;
  /** Leave this out, along with any `secret`, to send nothing. */
  readonly url: string | undefined;
} & (
  | {
      /** The collector's secret for this app. */
      readonly secret: Redacted.Redacted | undefined;
      readonly token?: never;
    }
  | {
      readonly secret?: never;
      /**
       * Gets a short-lived token instead of a stored secret. It runs once for each try, so cache it
       * there if getting one is slow. With no `url` it never runs.
       */
      readonly token: Effect.Effect<Redacted.Redacted, TokenUnavailable>;
    }
);

/** `status` is 0 when no answer came back at all. */
class NotAccepted extends Schema.TaggedError<NotAccepted>()("NotAccepted", {
  status: Schema.Int,
}) {}

const NO_ANSWER = 0;
const ACCEPTED = 202;
const TOO_MANY = 429;
const SERVER_ERROR = 500;

/** Another try can only help when the collector was busy, broken or out of reach. */
const isWorthRetrying = (failure: NotAccepted | NoToken) =>
  failure._tag === "NoToken" ||
  failure.status === NO_ANSWER ||
  failure.status === TOO_MANY ||
  failure.status >= SERVER_ERROR;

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
      const { secret, token, url } = options;

      if (secret === undefined && url === undefined) {
        return sendNothing;
      }

      const held = token ?? (secret === undefined ? undefined : Effect.succeed(secret));

      if (
        held === undefined ||
        url === undefined ||
        (secret !== undefined && Redacted.value(secret) === "") ||
        !isSafeIngestUrl(url)
      ) {
        yield* Effect.logWarning(
          "Wide events are not being sent: the collector needs an https:// url, and a secret or a token.",
        );

        return sendNothing;
      }

      const client = yield* HttpClient.HttpClient;
      const attempts = Math.max(1, options.attempts ?? DEFAULT_ATTEMPTS);

      const limit = options.attemptTimeout ?? DEFAULT_ATTEMPT_TIMEOUT;

      const bearer = held.pipe(
        Effect.timeout(limit),
        Effect.catchCause(() => Effect.fail(new NoToken())),
        Effect.map((value) => Redacted.value(value)),
        Effect.flatMap((value) =>
          value === "" ? Effect.fail(new NoToken()) : Effect.succeed(value),
        ),
      );

      const postAs = (shown: string, body: string) =>
        client
          .execute(
            HttpClientRequest.post(url).pipe(
              HttpClientRequest.bearerToken(shown),
              HttpClientRequest.bodyText(body, "application/json"),
            ),
          )
          .pipe(
            Effect.timeout(limit),
            Effect.mapError(() => new NotAccepted({ status: NO_ANSWER })),
            Effect.flatMap(({ status }) =>
              status === ACCEPTED ? Effect.void : Effect.fail(new NotAccepted({ status })),
            ),
          );

      const post = (body: string) => bearer.pipe(Effect.flatMap((shown) => postAs(shown, body)));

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
