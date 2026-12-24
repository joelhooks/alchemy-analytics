import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Output from "alchemy/Output";
import { Random } from "alchemy/Random";
import { retain } from "alchemy/RemovalPolicy";
import * as RuntimeContext from "alchemy/RuntimeContext";
import { Config, ConfigProvider, Effect, Layer, Option, Redacted, Schema } from "effect";

import { EventSinkError } from "./event-sink-error.js";
import { EventSink } from "./event-sink.js";
import { RawEventSchema } from "./schemas.js";
import { VisitorSalt } from "./visitor-salt.js";

export interface BasinOptions {
  /**
   * The environment variable with this bucket's clean-up token. Two Basins in one app need two
   * names, because each token reaches one bucket.
   */
  readonly catalogTokenVariable?: string;
  readonly id: string;
  /** Compaction and snapshot expiry. Left out, deleted rows can stay in old files. */
  readonly maintenance?: CatalogMaintenance;
}

export const EVENTS_TABLE = "events_raw";

const encodeRawEvent = Schema.encodeEffect(RawEventSchema);

export const unstructuredRow = (event: typeof RawEventSchema.Type) =>
  encodeRawEvent(event).pipe(Effect.map((value) => ({ value })));

export const basinStream = (name: string) =>
  Effect.gen(function* declareBasinStream() {
    const bucket = yield* Cloudflare.R2.Bucket(`${name}Bucket`, {}).pipe(retain());

    const stream = yield* Cloudflare.Pipelines.Stream(`${name}Stream`, {
      http: { enabled: false },
    }).pipe(retain());

    return { bucket, stream } as const;
  });

export const basinFoundation = ({ id }: BasinOptions) =>
  Effect.gen(function* declareBasinFoundation() {
    const { bucket, stream } = yield* basinStream(`${id}Events`);
    const salt = yield* Random(`${id}VisitorSalt`).pipe(retain());

    return { bucket, salt, stream } as const;
  });

const sinkToken = Config.Redacted("EVENTS_SINK_TOKEN").pipe(
  Effect.provideService(ConfigProvider.ConfigProvider, ConfigProvider.fromEnv()),
);

export const CATALOG_TOKEN_VARIABLE = "EVENTS_CATALOG_TOKEN";

/** Cloudflare keeps this token and runs clean-up with it. Unset or empty, it is the sink's. */
const catalogTokenFrom = Effect.fnUntraced(function* catalogTokenFrom(
  variable: string | undefined,
  fallback: Redacted.Redacted,
) {
  if (variable === undefined) {
    return fallback;
  }

  const token = yield* Config.option(Config.Redacted(variable)).pipe(
    Effect.provideService(ConfigProvider.ConfigProvider, ConfigProvider.fromEnv()),
  );

  return Option.isSome(token) ? token.value : fallback;
});

export type CatalogMaintenance = Pick<
  Cloudflare.R2.DataCatalogProps,
  "compaction" | "snapshotExpiration"
>;

export interface IcebergSinkOptions {
  readonly bucketName: Output.Output<string>;
  /** See `BasinOptions`. Left out, clean-up runs on the sink's token. */
  readonly catalogTokenVariable?: string | undefined;
  readonly maintenance?: CatalogMaintenance;
  readonly name: string;
  readonly streamName: Output.Output<string>;
  readonly table: string;
}

export const icebergSink = ({
  bucketName,
  catalogTokenVariable,
  maintenance = {},
  name,
  streamName,
  table,
}: IcebergSinkOptions) =>
  Effect.gen(function* declareIcebergSink() {
    const token = yield* sinkToken;

    const catalog = yield* Cloudflare.R2.DataCatalog(`${name}Catalog`, {
      ...maintenance,
      bucketName,
      token: yield* catalogTokenFrom(catalogTokenVariable, token),
    }).pipe(retain());

    const sink = yield* Cloudflare.Pipelines.Sink(`${name}Sink`, {
      config: {
        bucket: catalog.bucketName,
        namespace: "default",
        tableName: table,
        token,
      },
      format: { compression: "zstd", type: "parquet" },
      type: "r2_data_catalog",
    }).pipe(retain());

    return yield* Cloudflare.Pipelines.Pipeline(`${name}Pipeline`, {
      sql: Output.interpolate`INSERT INTO ${sink.name} SELECT * FROM ${streamName}`,
    }).pipe(retain());
  });

export const Basin = ({
  catalogTokenVariable = CATALOG_TOKEN_VARIABLE,
  id,
  maintenance = {},
}: BasinOptions) =>
  Layer.unwrap(
    Effect.gen(function* buildBasinEvents() {
      const { bucket, salt, stream } = yield* basinFoundation({ id });

      if (globalThis.__ALCHEMY_RUNTIME__ !== true) {
        yield* icebergSink({
          bucketName: bucket.bucketName,
          catalogTokenVariable,
          maintenance,
          name: `${id}Events`,
          streamName: stream.name,
          table: EVENTS_TABLE,
        });
      }

      const saltValue = yield* salt.text;
      const writer = yield* Cloudflare.Pipelines.WriteStream(stream);

      return Layer.mergeAll(
        Layer.succeed(EventSink, {
          send: (events) =>
            Effect.all(events.map((event) => unstructuredRow(event))).pipe(
              Effect.flatMap((records) => writer.send(records)),
              Effect.mapError((cause) => new EventSinkError({ cause })),
              Effect.provide(RuntimeContext.RuntimeContext.phantom),
            ),
        }),
        Layer.succeed(VisitorSalt, {
          salt: saltValue.pipe(Effect.map((secret) => Redacted.value(secret))),
        }),
      );
    }),
  ).pipe(Layer.provide(Cloudflare.Pipelines.WriteStreamBinding));
