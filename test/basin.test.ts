import * as Cloudflare from "@alchemy.run/cloudflare";
import { expect, it } from "@effect/vitest";
import { Stack, Stage } from "alchemy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import { collection } from "alchemy/Provider";
import { inMemoryState } from "alchemy/State";
import { Effect, Layer, Predicate, Redacted, Schema } from "effect";
import * as Arbitrary from "effect/Arbitrary";
import { afterAll, vi } from "vitest";

import { Spoor, basinFoundation, basinStream, icebergSink } from "../src/basin.js";

const WIDE = "fake-sink-token";

afterAll(() => vi.unstubAllEnvs());

const tokenIn = (props: unknown) => {
  const token = Predicate.hasProperty(props, "token") ? props.token : undefined;

  return Redacted.isRedacted(token) ? Redacted.value(token) : undefined;
};

const Setting = Schema.Literals(["not named", "unset", "empty", "set"]);

it.effect.prop(
  "each catalog cleans up on its own token, or on the sink's when it has none",
  { first: Arbitrary.schema(Setting), second: Arbitrary.schema(Setting) },
  (settings) =>
    Effect.gen(function* twoTables() {
      vi.unstubAllEnvs();
      vi.stubEnv("EVENTS_SINK_TOKEN", WIDE);

      const tables = Object.entries(settings).map(([name, setting]) => ({ name, setting }));

      for (const { name, setting } of tables) {
        if (setting === "set" || setting === "empty") {
          vi.stubEnv(`${name}_TOKEN`, setting === "set" ? `fake-${name}-token` : "");
        }
      }

      const stack = yield* Stack(
        "CatalogTokens",
        {
          providers: Layer.effect(Cloudflare.Providers, collection([])),
          state: inMemoryState(),
        },
        Effect.gen(function* declareBoth() {
          for (const { name, setting } of tables) {
            const { bucket, stream } = yield* basinStream(name);

            yield* icebergSink({
              bucketName: bucket.bucketName,
              catalogTokenVariable: setting === "not named" ? undefined : `${name}_TOKEN`,
              name,
              streamName: stream.name,
              table: "events_raw",
            });
          }
        }),
      );

      for (const { name, setting } of tables) {
        const sink: unknown = stack.resources[`${name}Sink`]?.Props;

        expect(tokenIn(stack.resources[`${name}Catalog`]?.Props)).toBe(
          setting === "set" ? `fake-${name}-token` : WIDE,
        );
        expect(tokenIn(Predicate.hasProperty(sink, "config") ? sink.config : undefined)).toBe(WIDE);
      }
    }).pipe(
      Effect.provideService(Stage, "test"),
      Effect.provideService(AlchemyContext, { adopt: false, dev: false, dotAlchemy: ".alchemy" }),
      Effect.scoped,
    ),
  { arbitrary: { runs: 30 } },
);

const catalogOf = (options: Parameters<typeof Spoor>[0]) =>
  Stack(
    "SpoorLayer",
    {
      providers: Layer.effect(Cloudflare.Providers, collection([])),
      state: inMemoryState(),
    },
    Cloudflare.Worker(
      "Host",
      { main: import.meta.filename },
      Effect.gen(function* host() {
        yield* Layer.build(Spoor(options));

        return {};
      }),
    ),
  ).pipe(Effect.map((stack): unknown => stack.resources.appEventsCatalog?.Props));

it.effect(
  "Spoor passes its clean-up settings and token to the catalog, and nothing by default",
  () =>
    Effect.gen(function* oneLayer() {
      const snapshotExpiration = {
        maxSnapshotAge: "7d",
        minSnapshotsToKeep: 1,
        state: "enabled",
      } as const;

      vi.unstubAllEnvs();
      vi.stubEnv("EVENTS_SINK_TOKEN", WIDE);
      vi.stubEnv("EVENTS_CATALOG_TOKEN", "fake-default-token");
      vi.stubEnv("SECOND_TOKEN", "fake-second-token");

      const plain = yield* catalogOf({ id: "app" });
      const tuned = yield* catalogOf({
        catalogTokenVariable: "SECOND_TOKEN",
        id: "app",
        maintenance: { snapshotExpiration },
      });

      expect(tokenIn(plain)).toBe("fake-default-token");
      expect(plain).not.toHaveProperty("snapshotExpiration");
      expect(tokenIn(tuned)).toBe("fake-second-token");
      expect(tuned).toMatchObject({ snapshotExpiration });
    }).pipe(
      Effect.provideService(Stage, "test"),
      Effect.provideService(AlchemyContext, { adopt: false, dev: false, dotAlchemy: ".alchemy" }),
      Effect.scoped,
    ),
);

const retained = (types: Record<string, string>) =>
  Object.fromEntries(Object.entries(types).map(([name, type]) => [name, `${type} retain`]));

it.effect.prop(
  "storage is named from the app's id alone, so an upgrade keeps the same bucket and table",
  { id: Arbitrary.schema(Schema.String.check(Schema.isPattern(/^[A-Za-z][A-Za-z0-9]{0,20}$/u))) },
  ({ id }) =>
    Effect.gen(function* names() {
      vi.unstubAllEnvs();
      vi.stubEnv("EVENTS_SINK_TOKEN", WIDE);

      const foundation = {
        [`${id}EventsBucket`]: "Cloudflare.R2.Bucket",
        [`${id}EventsStream`]: "Cloudflare.Pipelines.Stream",
        [`${id}VisitorSalt`]: "Alchemy.Random",
      };

      const declared = (part: "everything" | "foundation") =>
        Stack(
          "Names",
          {
            providers: Layer.effect(Cloudflare.Providers, collection([])),
            state: inMemoryState(),
          },
          Cloudflare.Worker(
            "Host",
            { main: import.meta.filename },
            Effect.gen(function* host() {
              yield* part === "everything" ? Layer.build(Spoor({ id })) : basinFoundation({ id });

              return {};
            }),
          ),
        );

      const full = yield* declared("everything");
      const first = yield* declared("foundation");

      const kept = (stack: typeof full) =>
        Object.fromEntries(
          Object.values(stack.resources)
            .filter(({ FQN }) => FQN !== "Host")
            .map(({ FQN, RemovalPolicy, Type }) => [FQN, `${Type} ${RemovalPolicy}`]),
        );

      expect(kept(first)).toEqual(retained(foundation));
      expect(kept(full)).toEqual(
        retained({
          ...foundation,
          [`${id}EventsCatalog`]: "Cloudflare.R2.DataCatalog",
          [`${id}EventsPipeline`]: "Cloudflare.Pipelines.Pipeline",
          [`${id}EventsSink`]: "Cloudflare.Pipelines.Sink",
        }),
      );
      expect(full.resources[`${id}EventsSink`]?.Props).toMatchObject({
        config: { namespace: "default", tableName: "events_raw" },
      });
    }).pipe(
      Effect.provideService(Stage, "test"),
      Effect.provideService(AlchemyContext, { adopt: false, dev: false, dotAlchemy: ".alchemy" }),
      Effect.scoped,
    ),
  { arbitrary: { runs: 20 } },
);
