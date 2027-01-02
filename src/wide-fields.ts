import { DateTime, Effect, Option, Predicate, Schema } from "effect";
import type { CryptoError } from "effect/crypto/CryptoError";

import { REF_PATTERN } from "./wide-refs.js";

export type Stored = boolean | number | string;

export type Hash = (kind: string, value: string) => Effect.Effect<string, CryptoError>;

/**
 * One field of a wide event. `store` turns what the app gave into what the table keeps, or into
 * nothing when it doesn't fit. `stored` is the shape it must have in a row, checked again by
 * whoever writes the row. There is no kind for free text, on purpose.
 */
export interface Field<Input = never> {
  readonly "~input"?: (input: Input) => void;
  /** Set when the value points at a person, so an erase can find every such field. */
  readonly personKind: Option.Option<string>;
  readonly store: (value: unknown, hash: Hash) => Effect.Effect<Option.Option<Stored>, CryptoError>;
  readonly stored: Schema.Codec<Stored>;
  /** Set on a label: every word a row may hold, so whoever checks the row can swap any other. */
  readonly words: Option.Option<ReadonlySet<string>>;
}

const isStoredType = (value: unknown): value is Stored =>
  Predicate.isString(value) || Predicate.isNumber(value) || Predicate.isBoolean(value);

export type InputOf<F> = F extends Field<infer Input> ? Input : never;

/** What a label becomes when its value is not on its list. */
export const UNLISTED = "unlisted";

export const MAX_COUNT = 1_000_000;

/** One day. Longer than that has as many digits as a phone number. */
export const MAX_DURATION_MS = 24 * 60 * 60 * 1000;

const MAX_REF_INPUT = 1024;

const LABEL = /^[A-Za-z0-9][A-Za-z0-9 ._/:-]{0,79}$/u;

const ISO_INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/u;

/**
 * Builds a kind. Whatever `convert` makes is checked against `stored` before it is kept, so a value
 * the row would refuse costs that value and never the whole event.
 */
const kindOf = <Input>(
  stored: Schema.Codec<Stored>,
  convert: Field["store"] = (value) => Effect.succeed(Option.liftPredicate(isStoredType)(value)),
  personKind: Option.Option<string> = Option.none(),
): Field<Input> => {
  const isStored = Schema.is(stored);

  return {
    personKind,
    store: (value, hash) => convert(value, hash).pipe(Effect.map(Option.filter(isStored))),
    stored,
    words: Option.none(),
  };
};

/** Labels are written in code. One that isn't label-shaped is a mistake in that code. */
export const assertLabels = (names: readonly string[]) => {
  const wrong = names.find((name) => !LABEL.test(name));

  if (wrong !== undefined) {
    throw new TypeError(
      `A wide event label is not label-shaped: ${JSON.stringify(wrong)}. Labels are short names written in code, never values. Fix: use 1 to 80 letters, digits, spaces or \`._/:-\`.`,
    );
  }

  return names;
};

/** One of a list written in code. Anything else is kept as `unlisted`, never as itself. */
export const label = (names: readonly string[]): Field<string> => {
  const listed = new Set(assertLabels(names));

  return {
    ...kindOf<string>(Schema.Literals([...listed, UNLISTED]), (value) =>
      Effect.succeed(
        Option.liftPredicate(Predicate.isString)(value).pipe(
          Option.map((name): Stored => (listed.has(name) ? name : UNLISTED)),
        ),
      ),
    ),
    words: Option.some(new Set([...listed, UNLISTED])),
  };
};

/** One of a short list the code itself acts on. A value off the list is left out. */
export const oneOf = <const Name extends string>(names: readonly Name[]): Field<Name> =>
  kindOf<Name>(Schema.Literals(names));

/**
 * How many. Above a million it is left out, because a phone number or an account number is a whole
 * number too. Use `measure` for something that is really larger.
 */
export const count: Field<number> = kindOf(
  Schema.Int.check(Schema.isBetween({ maximum: MAX_COUNT, minimum: 0 })),
);

export const flag: Field<boolean> = kindOf(Schema.Boolean);

export const measure = (range: {
  readonly maximum: number;
  readonly minimum: number;
}): Field<number> => kindOf(Schema.Finite.check(Schema.isBetween(range)));

export const millis: Field<number> = measure({ maximum: MAX_DURATION_MS, minimum: 0 });

const EARLIEST_MS = Date.UTC(2000, 0, 1);
const LATEST_MS = Date.UTC(2100, 0, 1);

/** An instant from 2000 to 2100, given as epoch milliseconds and kept as UTC. */
export const time: Field<number> = kindOf(
  Schema.String.check(Schema.isPattern(ISO_INSTANT)),
  (value) =>
    Effect.succeed(
      Option.liftPredicate(Predicate.isNumber)(value).pipe(
        Option.filter((at) => at >= EARLIEST_MS && at < LATEST_MS),
        Option.flatMap((at) => DateTime.make(at)),
        Option.map((instant): Stored => DateTime.formatIso(instant)),
      ),
    ),
);

const hashed = (kind: string, person: boolean): Field<string> => {
  assertLabels([kind]);

  return kindOf(
    Schema.String.check(Schema.isPattern(REF_PATTERN)),
    (value, hash) =>
      Predicate.isString(value) && value.length > 0 && value.length <= MAX_REF_INPUT
        ? hash(kind, value).pipe(Effect.map(Option.some))
        : Effect.succeed(Option.none<Stored>()),
    person ? Option.some(kind) : Option.none(),
  );
};

/** An identifier, kept only as a keyed hash. Fields that should join share a `kind`. */
export const ref = (kind: string): Field<string> => hashed(kind, false);

/** A ref to a person: left out for callers who haven't proved who they are, and listed for erasure. */
export const personRef = (kind: string): Field<string> => hashed(kind, true);
