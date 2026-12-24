import { DateTime, Effect, Option, Predicate, Schema } from "effect";
import type { Duration } from "effect";

import { describeFailure } from "./describe-failure.js";
import { ReadFailed } from "./wide-read-failed.js";
import { ReadRefused } from "./wide-read-refused.js";
import { ReadScope } from "./wide-read-scope.js";
import { REF_PATTERN } from "./wide-refs.js";
import type { TableUnavailable } from "./wide-table-unavailable.js";

/**
 * Everything here is internal except what `wide-reader.ts` exports. Nothing public takes SQL, so an
 * app can't ask the shared table a question that skips the tenant.
 */

export const MAX_WINDOW_DAYS = 31;

export const MAX_ROWS = 200;

export const DEFAULT_READ_DEADLINE: Duration.Input = "20 seconds";

const ALARM_DEADLINE: Duration.Input = "3 seconds";

const MAX_REFS = 50;
const DAY_MS = 24 * 60 * 60 * 1000;
const AHEAD_MS = 5 * 60 * 1000;

const FIELD_NAME = /^[a-z][A-Za-z0-9]{0,63}$/u;

/** Times are epoch milliseconds. `to` is not included. */
export interface ReadWindow {
  readonly from: number;
  readonly to: number;
}

const Text = Schema.NullOr(Schema.String);
const Whole = Schema.Int;
const Millis = Schema.NullOr(Schema.Finite);

const tenant = { tenant: Schema.String };

/** Every row of every report names its tenant, or the second check would have nothing to look at. */
export const REPORTS = {
  landed: {
    columns:
      "tenant, substr(at, 1, 13) AS hour, count(*) AS landed, sum(copies) - count(*) AS repeats",
    group: "tenant, substr(at, 1, 13)",
    order: "hour, tenant",
    row: Schema.Struct({ ...tenant, hour: Schema.String, landed: Whole, repeats: Whole }),
    where: "TRUE",
  },
  person: {
    columns:
      "tenant, at, event, operation, decision, deny_reason, outcome, error_tag, duration_ms, trace_id",
    group: undefined,
    order: "at DESC, id",
    row: Schema.Struct({
      ...tenant,
      at: Schema.String,
      decision: Text,
      deny_reason: Text,
      duration_ms: Millis,
      error_tag: Text,
      event: Text,
      operation: Text,
      outcome: Text,
      trace_id: Text,
    }),
    where: "TRUE",
  },
  refusals: {
    columns:
      "tenant, operation, role, deny_reason, count(*) AS refusals, count(DISTINCT actor_ref) AS people",
    group: "tenant, operation, role, deny_reason",
    order: "refusals DESC, tenant, operation, role, deny_reason",
    row: Schema.Struct({
      ...tenant,
      deny_reason: Text,
      operation: Text,
      people: Whole,
      refusals: Whole,
      role: Text,
    }),
    where: "outcome = 'denied'",
  },
  releases: {
    columns:
      "tenant, release, operation, count(*) AS calls, sum(CASE WHEN outcome = 'error' THEN 1 ELSE 0 END) AS errors",
    group: "tenant, release, operation",
    order: "errors DESC, tenant, release, operation",
    row: Schema.Struct({ ...tenant, calls: Whole, errors: Whole, operation: Text, release: Text }),
    where: "TRUE",
  },
  speed: {
    columns:
      "tenant, operation, count(*) AS calls, sum(CASE WHEN outcome = 'error' THEN 1 ELSE 0 END) AS errors, approx_percentile_cont(duration_ms, 0.50) AS p50_ms, approx_percentile_cont(duration_ms, 0.95) AS p95_ms",
    group: "tenant, operation",
    order: "p95_ms DESC, tenant, operation",
    row: Schema.Struct({
      ...tenant,
      calls: Whole,
      errors: Whole,
      operation: Text,
      p50_ms: Millis,
      p95_ms: Millis,
    }),
    where: "TRUE",
  },
} as const;

export type ReportName = keyof typeof REPORTS;

export type ReportRow<Name extends ReportName> = (typeof REPORTS)[Name]["row"]["Type"];

export interface PersonQuestion {
  /** The event's person fields to look in, from `personFields`. */
  readonly fields: readonly string[];
  /** Every ref the person may have, from `refsOf`. */
  readonly refs: readonly string[];
}

const literal = (text: string) => `'${text.replaceAll("'", "''")}'`;

const inBody = (name: string) => `json_get_str(value, 'body', ${literal(name)})`;

const iso = (at: number) => DateTime.make(at).pipe(Option.map((time) => DateTime.formatIso(time)));

const windowOf = ({ from, to }: ReadWindow) =>
  Option.all({
    from: iso(from),
    ingestedFrom: iso(from - AHEAD_MS),
    ingestedTo: iso(to + DAY_MS),
    to: iso(to),
  }).pipe(Option.filter(() => from < to && to - from <= MAX_WINDOW_DAYS * DAY_MS));

/** Writes the one query a report may run. The tenant is filtered first, before repeats are removed. */
export const renderRead = Effect.fnUntraced(function* renderRead(
  tenantOnly: Option.Option<string>,
  name: ReportName,
  window: ReadWindow,
  person: PersonQuestion | undefined,
) {
  const times = yield* Effect.fromOption(windowOf(window)).pipe(
    Effect.mapError(() => new ReadRefused({ reason: "window" })),
  );

  const refs = person?.refs ?? [];
  const fields = person?.fields ?? [];

  if (
    name === "person" &&
    (refs.length === 0 || refs.length > MAX_REFS || !refs.every((one) => REF_PATTERN.test(one)))
  ) {
    return yield* new ReadRefused({ reason: "refs" });
  }

  if (name === "person" && (fields.length === 0 || !fields.every((one) => FIELD_NAME.test(one)))) {
    return yield* new ReadRefused({ reason: "fields" });
  }

  const report = REPORTS[name];

  const filters = [
    `${inBody("type")} = 'wide'`,
    ...Option.match(tenantOnly, {
      onNone: () => [`${inBody("tenant")} IS NOT NULL`],
      onSome: (one) => [`${inBody("tenant")} = ${literal(one)}`],
    }),
    `__ingest_ts >= ${literal(times.ingestedFrom)}`,
    `__ingest_ts < ${literal(times.ingestedTo)}`,
    `json_get_str(value, 'server', 'receivedAt') >= ${literal(times.from)}`,
    `json_get_str(value, 'server', 'receivedAt') < ${literal(times.to)}`,
    ...(name === "person"
      ? [
          `(${fields
            .map((field) => `${inBody(field)} IN (${refs.map(literal).join(", ")})`)
            .join(" OR ")})`,
        ]
      : []),
  ];

  return [
    "WITH scoped AS (",
    "  SELECT json_get_str(value, 'messageId') AS id,",
    "    json_get_str(value, 'server', 'receivedAt') AS at,",
    `    ${inBody("tenant")} AS tenant, ${inBody("event")} AS event,`,
    `    ${inBody("operation")} AS operation, ${inBody("role")} AS role,`,
    `    ${inBody("decision")} AS decision, ${inBody("denyReason")} AS deny_reason,`,
    `    ${inBody("outcome")} AS outcome, ${inBody("errorTag")} AS error_tag,`,
    `    ${inBody("release")} AS release, ${inBody("actorRef")} AS actor_ref,`,
    `    ${inBody("traceId")} AS trace_id,`,
    "    json_get_float(value, 'body', 'durationMs') AS duration_ms",
    "  FROM default.events_raw",
    `  WHERE ${filters.join("\n    AND ")}`,
    "), wide AS (",
    "  SELECT id, at, tenant, event, operation, role, decision, deny_reason, outcome, error_tag,",
    "    release, actor_ref, trace_id, duration_ms, count(*) AS copies",
    "  FROM scoped",
    "  GROUP BY id, at, tenant, event, operation, role, decision, deny_reason, outcome, error_tag,",
    "    release, actor_ref, trace_id, duration_ms",
    ")",
    `SELECT ${report.columns}`,
    "FROM wide",
    `WHERE ${report.where}`,
    ...(report.group === undefined ? [] : [`GROUP BY ${report.group}`]),
    `ORDER BY ${report.order}`,
    `LIMIT ${String(MAX_ROWS + 1)}`,
  ].join("\n");
});

export interface Scan {
  readonly bytes: number;
  readonly files: number;
}

export interface Table {
  readonly query: (
    sql: string,
  ) => Effect.Effect<{ readonly rows: readonly unknown[]; readonly scan: Scan }, TableUnavailable>;
}

export interface ReadAnswer<Row> {
  readonly rows: readonly Row[];
  /** What the read cost. Only operators get it, because it hints at how busy everyone is. */
  readonly scan: Option.Option<Scan>;
  /** There were more rows than one answer holds. Ask about a shorter window. */
  readonly truncated: boolean;
}

const isAnotherTenants = (tenantOnly: Option.Option<string>, row: unknown) =>
  Option.exists(tenantOnly, (own) => !Predicate.hasProperty(row, "tenant") || row.tenant !== own);

const failed = (reason: ReadFailed["reason"]) => Effect.fail(new ReadFailed({ reason }));

export interface ReadOptions {
  readonly deadline?: Duration.Input;
  /** Told when a row of another tenant came back. The read has already been stopped. */
  readonly onCrossing?: Effect.Effect<void>;
}

export const makeReader = (table: Table, options: ReadOptions = {}) =>
  Effect.fnUntraced(function* read<Name extends ReportName>(
    scope: ReadScope,
    name: Name,
    window: ReadWindow,
    person?: PersonQuestion,
  ) {
    const tenantOnly = yield* ReadScope.tenantOf(scope);
    const sql = yield* renderRead(tenantOnly, name, window, person);

    const { rows, scan } = yield* table.query(sql).pipe(
      Effect.timeout(options.deadline ?? DEFAULT_READ_DEADLINE),
      Effect.catchCause((cause) =>
        Effect.logWarning(`wide reader got no answer: ${describeFailure(cause)}`).pipe(
          Effect.andThen(failed("unavailable")),
        ),
      ),
    );

    // The query already filtered. If it ever stops filtering, this is what stands in the way.
    if (rows.some((row) => isAnotherTenants(tenantOnly, row))) {
      yield* Effect.logError(
        "wide reader stopped a read: the table returned another tenant's row. The query's tenant filter is broken.",
      );
      yield* (options.onCrossing ?? Effect.void).pipe(
        Effect.timeoutOrElse({
          duration: ALARM_DEADLINE,
          orElse: () => Effect.logError("wide reader's crossing alarm took too long"),
        }),
        Effect.catchCause(() => Effect.logError("wide reader's crossing alarm failed")),
      );

      return yield* failed("another-tenant");
    }

    const row: Schema.Codec<ReportRow<Name>, unknown> = REPORTS[name].row;

    const decoded = yield* Schema.decodeUnknownEffect(Schema.Array(row), {
      onExcessProperty: "error",
    })(rows).pipe(Effect.catch(() => failed("malformed")));

    return {
      rows: decoded.slice(0, MAX_ROWS),
      scan: Option.isNone(tenantOnly) ? Option.some(scan) : Option.none<Scan>(),
      truncated: decoded.length > MAX_ROWS,
    } satisfies ReadAnswer<ReportRow<Name>>;
  });
