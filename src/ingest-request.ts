import { Effect, Redacted, Schema, Stream } from "effect";
import * as Digest from "effect/crypto/Digest";
import type * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { webCryptoLayer } from "./web-crypto.js";

export const DEFAULT_MAX_BODY_BYTES = 1_048_576;

export const DEFAULT_MAX_EVENTS = 500;

export interface BatchLimits {
  readonly maxBodyBytes?: number | undefined;
  readonly maxEvents?: number | undefined;
}

export class IngestRejection extends Schema.TaggedError<IngestRejection>()("IngestRejection", {
  reason: Schema.String,
  status: Schema.Int,
}) {}

export const reject = (status: number, reason: string) =>
  Effect.fail(new IngestRejection({ reason, status }));

const encoder = new TextEncoder();

export const bearerOf = (header: string | undefined) =>
  header?.startsWith("Bearer ") === true ? header.slice(7) : "";

export const secretMatches = (presented: string, secret: Redacted.Redacted) =>
  Effect.gen(function* compareSecrets() {
    const digest = yield* Digest.Digest;

    const [left, right] = yield* Effect.all([
      digest.digest(Digest.sha256, encoder.encode(presented)),
      digest.digest(Digest.sha256, encoder.encode(Redacted.value(secret))),
    ]);

    // oxlint-disable-next-line eslint/no-bitwise -- constant-time digest comparison needs XOR accumulation.
    let difference = left.length ^ right.length;

    for (const [index, byte] of left.entries()) {
      // oxlint-disable-next-line eslint/no-bitwise -- constant-time digest comparison needs XOR accumulation.
      difference |= byte ^ (right[index] ?? 0);
    }

    return difference === 0 && Redacted.value(secret).length > 0;
  }).pipe(
    Effect.provide(webCryptoLayer),
    Effect.orElseSucceed(() => false),
  );

const DECIMAL = /^\d+$/u;

const declaredLength = (header: string | undefined) => {
  const length = Number(header);

  return header !== undefined && DECIMAL.test(header) && Number.isSafeInteger(length)
    ? length
    : undefined;
};

const readCapped = (request: HttpServerRequest.HttpServerRequest, maxBytes: number) =>
  Effect.suspend(() => {
    const chunks: Uint8Array[] = [];

    return request.stream.pipe(
      Stream.mapError(() => new IngestRejection({ reason: "unreadable body", status: 400 })),
      Stream.runFoldEffect(
        () => 0,
        (size, chunk) => {
          if (size + chunk.length > maxBytes) {
            return reject(413, "body too large");
          }

          chunks.push(chunk);

          return Effect.succeed(size + chunk.length);
        },
      ),
      Effect.map((size) => {
        const bytes = new Uint8Array(size);
        let offset = 0;

        for (const chunk of chunks) {
          bytes.set(chunk, offset);
          offset += chunk.length;
        }

        return new TextDecoder().decode(bytes);
      }),
    );
  });

const decodeEnvelope = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Struct({ events: Schema.Array(Schema.Unknown) })),
);

/** Reads a batch within its limits. Call it only after the caller is authenticated. */
export const readBatch = Effect.fnUntraced(function* readBatch(
  request: HttpServerRequest.HttpServerRequest,
  limits: BatchLimits,
) {
  const maxBodyBytes = limits.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  const length = declaredLength(request.headers["content-length"]);

  if (length !== undefined && length > maxBodyBytes) {
    return yield* reject(413, "body too large");
  }

  const text = yield* readCapped(request, maxBodyBytes);

  const { events } = yield* decodeEnvelope(text).pipe(
    Effect.mapError(() => new IngestRejection({ reason: "invalid batch", status: 400 })),
  );

  if (events.length > (limits.maxEvents ?? DEFAULT_MAX_EVENTS)) {
    return yield* reject(413, "too many events");
  }

  return events;
});

export const respond = (status: number, body: Readonly<Record<string, number | string>>) =>
  HttpServerResponse.text(JSON.stringify(body), { contentType: "application/json", status });

export const respondToRejection = ({ reason, status }: IngestRejection) =>
  status === 401
    ? HttpServerResponse.setHeader(respond(status, { error: reason }), "www-authenticate", "Bearer")
    : respond(status, { error: reason });

export const pathOf = (request: HttpServerRequest.HttpServerRequest) =>
  URL.canParse(request.url, "https://localhost")
    ? new URL(request.url, "https://localhost").pathname
    : undefined;
