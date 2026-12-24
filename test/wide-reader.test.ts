import { DatabaseSync } from "node:sqlite";

import { describe, expect, it } from "@effect/vitest";
import {
  Cause,
  DateTime,
  Effect,
  Exit,
  Fiber,
  Layer,
  Logger,
  Option,
  Predicate,
  Redacted,
  Schema,
} from "effect";
import * as Arbitrary from "effect/Arbitrary";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { TestClock } from "effect/testing";

import { MAX_ROWS, REPORTS, makeReader } from "../src/wide-read.js";
import type { Table } from "../src/wide-read.js";
import { operatorScope } from "../src/wide-operator.js";
import * as publicReader from "../src/wide-reader.js";
import { ReadScope, WideReader, wideReaderWith } from "../src/wide-reader.js";
import { TableUnavailable } from "../src/wide-table-unavailable.js";

const HOUR = 3_600_000;
const FROM = Date.UTC(2026, 0, 1);
const window = { from: FROM, to: FROM + 24 * HOUR };

/** Names that catch a sloppy filter: a prefix, another case, quotes, a wildcard and an injection. */
const TENANTS = ["acme", "acme2", "acm", "Acme", "acme'", "' OR '1'='1", "%", "a_me", ""] as const;

const PERSON = `r1_${"a".repeat(32)}`;
const person = { fields: ["actorRef", "ownerRef"], refs: [PERSON] };

const StoredRow = Schema.Struct({
  decision: Schema.Literals(["allow", "deny"]),
  hour: Schema.Int.check(Schema.isBetween({ maximum: 23, minimum: 0 })),
  // Few ids on purpose, so two tenants often share one.
  id: Schema.Int.check(Schema.isBetween({ maximum: 6, minimum: 0 })),
  ms: Schema.Int.check(Schema.isBetween({ maximum: 9000, minimum: 1 })),
  tenant: Schema.Literals(TENANTS),
});

type Row = typeof StoredRow.Type;

const rowsOf = Arbitrary.array(Arbitrary.schema(StoredRow), { maxLength: 40 });

/** Basin's `json_get_*`: walks into the JSON, and gives null for anything that isn't there. */
const jsonGet = (json: unknown, ...path: unknown[]) => {
  let found: unknown = JSON.parse(String(json));

  for (const key of path) {
    found = Predicate.hasProperty(found, String(key)) ? found[String(key)] : undefined;
  }

  return Predicate.isString(found) || Predicate.isNumber(found) ? found : null;
};

const asText = (value: unknown) =>
  Predicate.isString(value) || Predicate.isNumber(value) ? `${value}` : "";

const isoAt = (hour: number) => DateTime.formatIso(DateTime.makeUnsafe(FROM + hour * HOUR));

/** The reader's own SQL, run for real. SQLite lacks three of Basin's functions, so they are added. */
const sqlTable = (rows: readonly Row[], rewrite: (sql: string) => string = (sql) => sql) => {
  const db = new DatabaseSync(":memory:");
  const asked: string[] = [];
  db.exec("CREATE TABLE events_raw (__ingest_ts TEXT, value TEXT)");

  db.function("json_get_str", { varargs: true }, jsonGet);
  db.function("json_get_float", { varargs: true }, jsonGet);
  // SQLite hands the running total back between rows, so it is kept as text: the share, then values.
  db.aggregate("approx_percentile_cont", {
    result: (state) => {
      const [share = 0, ...values] = asText(state).split(" ").map(Number);

      return (
        values.toSorted((left, right) => left - right).at(Math.ceil(share * values.length) - 1) ??
        null
      );
    },
    start: "",
    step: (state, value, share) =>
      state === "" ? `${asText(share)} ${asText(value)}` : `${asText(state)} ${asText(value)}`,
  });

  const insert = db.prepare("INSERT INTO events_raw VALUES (?, ?)");

  for (const { decision, hour, id, ms, tenant } of rows) {
    const time = isoAt(hour);

    insert.run(
      time,
      JSON.stringify({
        body: {
          actorRef: PERSON,
          decision,
          durationMs: ms,
          event: "test.tool",
          operation: `op-${String(id % 2)}`,
          outcome: decision === "deny" ? "denied" : "ok",
          release: "0a1b2c3",
          tenant,
          type: "wide",
        },
        messageId: `m${String(id)}`,
        server: { receivedAt: time },
      }),
    );
  }

  const table: Table = {
    query: (sql) =>
      Effect.sync(() => {
        asked.push(sql);

        return {
          rows: db
            .prepare(rewrite(sql).replace("default.events_raw", "events_raw"))
            .all()
            .map((row) => ({ ...row })),
          scan: { bytes: rows.length, files: 1 },
        };
      }),
  };

  return { asked, table };
};

const reportName = Arbitrary.schema(
  Schema.Literals(["landed", "person", "refusals", "releases", "speed"]),
);

it("every report is tested", () => {
  expect(Object.keys(REPORTS).toSorted()).toStrictEqual([
    "landed",
    "person",
    "refusals",
    "releases",
    "speed",
  ]);
});

const logged = <A, E, R>(work: Effect.Effect<A, E, R>) => {
  const lines: string[] = [];

  return Effect.exit(work).pipe(
    Effect.map((exit) => ({ exit, text: lines.join("\n") })),
    Effect.provide(
      Logger.layer([
        Logger.make((log) => {
          lines.push(`${log.logLevel} ${JSON.stringify(log.message)}`);
        }),
      ]),
    ),
  );
};

describe("one customer never sees another's rows", () => {
  it.effect.prop(
    "an answer is the same whether or not anyone else is in the table",
    { name: reportName, rows: rowsOf },
    ({ name, rows }) =>
      Effect.gen(function* alone() {
        for (const tenant of ["acme", "acme2", "acm"]) {
          const scope = yield* ReadScope.forTenant(tenant);

          const [together, byThemselves] = yield* Effect.forEach(
            [rows, rows.filter((row) => row.tenant === tenant)],
            (some) => makeReader(sqlTable(some).table)(scope, name, window, person),
          );

          expect(together).toStrictEqual(byThemselves);
          expect(together?.rows.every((row) => row.tenant === tenant)).toBe(true);
        }
      }),
    { arbitrary: { runs: 60 } },
  );

  it.effect.prop(
    "if the query stops filtering, the read stops, and says nothing about whose row it was",
    { name: reportName, rows: rowsOf },
    ({ name, rows }) =>
      Effect.gen(function* brokenFilter() {
        const { table } = sqlTable(rows, (sql) =>
          sql.replace("json_get_str(value, 'body', 'tenant') = 'acme'", "1 = 1"),
        );

        let alarms = 0;

        const read = makeReader(table, {
          onCrossing: Effect.sync(() => {
            alarms += 1;
          }),
        });

        const { exit, text } = yield* logged(
          read(yield* ReadScope.forTenant("acme"), name, window, person),
        );

        const seen = rows.filter((row) => name !== "refusals" || row.decision === "deny");
        const crossed = seen.some((row) => row.tenant !== "acme");

        expect(Exit.isFailure(exit)).toBe(crossed);
        expect(alarms).toBe(crossed ? 1 : 0);

        if (Exit.isFailure(exit)) {
          expect(Cause.pretty(exit.cause)).toContain("ReadFailed");
          expect(text).toContain("another tenant's row");
          expect(text + Cause.pretty(exit.cause)).not.toMatch(/acme2|Acme|OR '1'|m\d/u);
        }
      }),
    { arbitrary: { runs: 60 } },
  );

  it.effect("a tenant that is empty, missing or oddly shaped is refused, never everyone", () =>
    Effect.gen(function* oddTenants() {
      for (const tenant of ["", " ", "Acme", "acme'", "' OR '1'='1", "%", "acme\u0000", "*"]) {
        const exit = yield* Effect.exit(ReadScope.forTenant(tenant));

        expect(Exit.isFailure(exit)).toBe(true);
      }
    }),
  );

  it.effect("a tenant that isn't text is refused, not crashed on", () =>
    Effect.gen(function* untyped() {
      for (const wrong of [undefined, null, 1, ["acme"], { toString: () => "acme" }]) {
        // @ts-expect-error -- plain JavaScript can pass anything; the types already refuse it.
        const exit = yield* Effect.exit(ReadScope.forTenant(wrong));

        expect(Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined).toHaveProperty(
          "reason",
          "tenant",
        );
      }
    }),
  );

  it.effect("an alarm that hangs or throws doesn't hold the answer, and the rows stay back", () =>
    Effect.gen(function* stuckAlarm() {
      const foreign: Row = { decision: "allow", hour: 1, id: 1, ms: 5, tenant: "acme2" };
      const { table } = sqlTable([foreign], (sql) =>
        sql.replace("json_get_str(value, 'body', 'tenant') = 'acme'", "1 = 1"),
      );

      for (const onCrossing of [Effect.never, Effect.die(new Error("pager down"))]) {
        const read = makeReader(table, { onCrossing });
        const fiber = yield* Effect.forkChild(
          Effect.exit(read(yield* ReadScope.forTenant("acme"), "landed", window)),
        );
        yield* TestClock.adjust("4 seconds");
        const exit = yield* Fiber.join(fiber);

        expect(Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined).toHaveProperty(
          "reason",
          "another-tenant",
        );
      }
    }),
  );

  it.effect("an object shaped like a scope is not one", () =>
    Effect.gen(function* forged() {
      const { asked, table } = sqlTable([]);
      const read = makeReader(table);
      const copies = [{ tenant: Option.none<string>() }, { tenant: Option.some("acme") }];

      for (const copy of copies) {
        const exit = yield* Effect.exit(
          // @ts-expect-error -- the types refuse a look-alike too; this checks the running code does.
          read(copy, "landed", window),
        );

        expect(Exit.isFailure(exit)).toBe(true);
      }

      expect(asked).toHaveLength(0);
    }),
  );

  it.effect("only an operator sees everyone, and what a read cost", () =>
    Effect.gen(function* operators() {
      const rows = TENANTS.map((tenant, id): Row => ({
        decision: "deny",
        hour: 1,
        id,
        ms: 5,
        tenant,
      }));

      const read = makeReader(sqlTable(rows).table);
      const everyone = yield* read(operatorScope(), "refusals", window);
      const one = yield* read(yield* ReadScope.forTenant("acme"), "refusals", window);

      expect(new Set(everyone.rows.map(({ tenant }) => tenant))).toStrictEqual(new Set(TENANTS));
      expect(everyone.scan).toStrictEqual(Option.some({ bytes: rows.length, files: 1 }));
      expect(one.rows).toHaveLength(1);
      expect(one.scan).toStrictEqual(Option.none());
    }),
  );
});

describe("what a read may ask", () => {
  it.effect("repeats count once, and are reported", () =>
    Effect.gen(function* repeats() {
      const row: Row = { decision: "allow", hour: 9, id: 1, ms: 5, tenant: "acme" };
      const read = makeReader(sqlTable([row, row, { ...row, id: 2 }]).table);
      const answer = yield* read(yield* ReadScope.forTenant("acme"), "landed", window);

      expect(answer.rows).toStrictEqual([
        { hour: "2026-01-01T09", landed: 2, repeats: 1, tenant: "acme" },
      ]);
    }),
  );

  it.effect("a long answer is cut, and says so", () =>
    Effect.gen(function* longAnswer() {
      const rows = Array.from({ length: MAX_ROWS + 5 }, (_, id): Row => ({
        decision: "allow",
        hour: 1,
        id,
        ms: 5,
        tenant: "acme",
      }));

      const read = makeReader(sqlTable(rows).table);
      const answer = yield* read(yield* ReadScope.forTenant("acme"), "person", window, person);

      expect(answer.rows).toHaveLength(MAX_ROWS);
      expect(answer.truncated).toBe(true);
    }),
  );

  it.effect("a bad window, ref or field never reaches the table", () =>
    Effect.gen(function* badQuestions() {
      const { asked, table } = sqlTable([]);
      const read = makeReader(table);
      const scope = yield* ReadScope.forTenant("acme");
      const day = 24 * HOUR;

      const exits = [
        yield* Effect.exit(read(scope, "landed", { from: FROM, to: FROM })),
        yield* Effect.exit(read(scope, "landed", { from: FROM, to: FROM + 32 * day })),
        yield* Effect.exit(read(scope, "landed", { from: Number.NaN, to: FROM })),
        yield* Effect.exit(read(scope, "person", window)),
        yield* Effect.exit(
          read(scope, "person", window, { fields: ["actorRef"], refs: ["account-1"] }),
        ),
        yield* Effect.exit(
          read(scope, "person", window, { fields: ["actorRef"], refs: [`${PERSON}' OR 1=1 --`] }),
        ),
        yield* Effect.exit(
          read(scope, "person", window, { fields: ["x') OR 1=1 --"], refs: [PERSON] }),
        ),
        yield* Effect.exit(read(scope, "person", window, { fields: [], refs: [PERSON] })),
      ];

      expect(exits.map((exit) => exit._tag)).toStrictEqual(exits.map(() => "Failure"));
      expect(asked).toHaveLength(0);
    }),
  );

  it.effect("a broken table gives a plain failure, not its own words", () =>
    Effect.gen(function* brokenTable() {
      const scope = yield* ReadScope.forTenant("acme");

      for (const [query, reason] of [
        [() => Effect.fail(new TableUnavailable({ status: 403 })), "unavailable"],
        [() => Effect.die(new Error("someone@example.com")), "unavailable"],
        [
          () =>
            Effect.succeed({
              rows: [{ hour: "someone@example.com", tenant: "acme" }],
              scan: { bytes: 0, files: 0 },
            }),
          "malformed",
        ],
      ] as const) {
        const { exit, text } = yield* logged(makeReader({ query })(scope, "landed", window));
        const failure = Exit.isFailure(exit) ? Cause.pretty(exit.cause) : "";

        expect(Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined).toHaveProperty(
          "reason",
          reason,
        );
        expect(text + failure).not.toContain("someone@example.com");
      }
    }),
  );
});

describe("the public door", () => {
  it("offers customers' code no way to ask for everyone", () => {
    expect(Object.getOwnPropertyNames(ReadScope).toSorted()).toStrictEqual([
      "forTenant",
      "length",
      "name",
      "prototype",
      "tenantOf",
    ]);
  });

  it("offers no way to send SQL", () => {
    expect(Object.keys(publicReader).toSorted()).toStrictEqual([
      "DEFAULT_READ_DEADLINE",
      "MAX_ROWS",
      "MAX_WINDOW_DAYS",
      "ReadFailed",
      "ReadRefused",
      "ReadScope",
      "WideReader",
      "wideReader",
      "wideReaderWith",
    ]);
  });

  it.effect("asks Basin with the reader's token, and reads its answer", () =>
    Effect.gen(function* overHttp() {
      const sent: { readonly token: string | undefined; readonly url: string }[] = [];

      const client = HttpClient.make((request, url) => {
        sent.push({ token: request.headers.authorization, url: url.toString() });

        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            Response.json({
              result: {
                metrics: { bytes_scanned: 7, files_scanned: 1 },
                rows: [{ hour: "2026-01-01T09", landed: 1, repeats: 0, tenant: "acme" }],
              },
              success: true,
            }),
          ),
        );
      });

      const answer = yield* Effect.gen(function* read() {
        const reader = yield* WideReader;

        return yield* reader.read(yield* ReadScope.forTenant("acme"), "landed", window);
      }).pipe(
        Effect.provide(
          wideReaderWith({
            accountId: "account",
            bucket: "bucket",
            token: Redacted.make("fake-reader-token"),
          }).pipe(Layer.provide(Layer.succeed(HttpClient.HttpClient, client))),
        ),
      );

      expect(answer.rows).toHaveLength(1);
      expect(sent).toStrictEqual([
        {
          token: "Bearer fake-reader-token",
          url: "https://api.sql.cloudflarestorage.com/api/v1/accounts/account/r2-sql/query/bucket",
        },
      ]);
    }),
  );
});
