import * as Cloudflare from "@alchemy.run/cloudflare";
import { expect, it } from "@effect/vitest";
import { Stack, Stage } from "alchemy";
import { AlchemyContext } from "alchemy/AlchemyContext";
import { collection } from "alchemy/Provider";
import { inMemoryState } from "alchemy/State";
import { Effect, Layer, Predicate, Redacted, Schema } from "effect";
import * as Arbitrary from "effect/Arbitrary";
import { afterAll, vi } from "vitest";

import { basinStream, icebergSink } from "../src/basin.js";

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
