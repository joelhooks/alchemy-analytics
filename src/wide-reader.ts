import { Context, Effect, Layer, Redacted, Schema } from "effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { makeReader } from "./wide-read.js";
import type { ReadOptions, Table } from "./wide-read.js";
import { TableUnavailable } from "./wide-table-unavailable.js";

export { DEFAULT_READ_DEADLINE, MAX_ROWS, MAX_WINDOW_DAYS } from "./wide-read.js";

export { ReadFailed } from "./wide-read-failed.js";

export { ReadRefused } from "./wide-read-refused.js";

export { ReadScope } from "./wide-read-scope.js";

export type {
  PersonQuestion,
  ReadAnswer,
  ReadOptions,
  ReadWindow,
  ReportName,
  ReportRow,
  Scan,
} from "./wide-read.js";

export interface WideReaderOptions extends ReadOptions {
  readonly accountId: string;
  readonly bucket: string;
  /**
   * Can read every customer's rows, and most likely every Basin table in the account, because
   * Cloudflare doesn't grant SQL for one bucket. Make it read-only and keep it in this one service.
   * It is never the sink's token.
   */
  readonly token: Redacted.Redacted;
}

const OK = 200;

const decodeAnswer = Schema.decodeUnknownEffect(
  Schema.Struct({
    result: Schema.Struct({
      metrics: Schema.Struct({ bytes_scanned: Schema.Finite, files_scanned: Schema.Finite }),
      rows: Schema.Array(Schema.Unknown),
    }),
    success: Schema.Literal(true),
  }),
);

const basinTable = Effect.fnUntraced(function* basinTable(options: WideReaderOptions) {
  const client = yield* HttpClient.HttpClient;

  const url = `https://api.sql.cloudflarestorage.com/api/v1/accounts/${encodeURIComponent(options.accountId)}/r2-sql/query/${encodeURIComponent(options.bucket)}`;

  return {
    query: Effect.fnUntraced(function* query(sql) {
      const response = yield* client
        .execute(
          HttpClientRequest.post(url).pipe(
            HttpClientRequest.bearerToken(Redacted.value(options.token)),
            HttpClientRequest.bodyText(JSON.stringify({ query: sql }), "application/json"),
          ),
        )
        .pipe(Effect.mapError(() => new TableUnavailable({ status: 0 })));

      if (response.status !== OK) {
        return yield* new TableUnavailable({ status: response.status });
      }

      const { result } = yield* response.json.pipe(
        Effect.flatMap(decodeAnswer),
        Effect.mapError(() => new TableUnavailable({ status: response.status })),
      );

      return {
        rows: result.rows,
        scan: { bytes: result.metrics.bytes_scanned, files: result.metrics.files_scanned },
      };
    }),
  } satisfies Table;
});

/** The only way to read wide events. Every read names a scope and one of the fixed reports. */
export class WideReader extends Context.Service<
  WideReader,
  { readonly read: ReturnType<typeof makeReader> }
>()("alchemy-analytics/WideReader") {}

export const wideReaderWith = (options: WideReaderOptions) =>
  Layer.effect(
    WideReader,
    basinTable(options).pipe(Effect.map((table) => ({ read: makeReader(table, options) }))),
  );

export const wideReader = (options: WideReaderOptions) =>
  wideReaderWith(options).pipe(Layer.provide(FetchHttpClient.layer));
