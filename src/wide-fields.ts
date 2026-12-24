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
}

export type InputOf<F> = F extends Field<infer Input> ? Input : never;

/** What a label becomes when its value is not on its list. */
export const UNLISTED = "unlisted";

export const MAX_DURATION_MS = 366 * 24 * 60 * 60 * 1000;

const MAX_REF_INPUT = 1024;

const LABEL = /^[A-Za-z0-9][A-Za-z0-9 ._/:-]{0,79}$/u;

const ISO_INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/u;

const fits = <Input>(stored: Schema.Codec<Stored>): Field<Input> => {
  const isStored = Schema.is(stored);

  return {
    personKind: Option.none(),
    store: (value) => Effect.succeed(isStored(value) ? Option.some(value) : Option.none<Stored>()),
    stored,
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
    personKind: Option.none(),
    store: (value) =>
      Effect.succeed(
        Predicate.isString(value)
          ? Option.some<Stored>(listed.has(value) ? value : UNLISTED)
          : Option.none<Stored>(),
      ),
    stored: Schema.Literals([...listed, UNLISTED]),
  };
};

/** One of a short list the code itself acts on. A value off the list is left out. */
export const oneOf = <const Name extends string>(names: readonly Name[]): Field<Name> =>
  fits<Name>(Schema.Literals(names));

export const count: Field<number> = fits(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)));

export const flag: Field<boolean> = fits(Schema.Boolean);

export const measure = (range: {
  readonly maximum: number;
  readonly minimum: number;
}): Field<number> => fits(Schema.Finite.check(Schema.isBetween(range)));

export const millis: Field<number> = measure({ maximum: MAX_DURATION_MS, minimum: 0 });

/** An instant, given as epoch milliseconds and kept as UTC. */
export const time: Field<number> = {
  personKind: Option.none(),
  store: (value) =>
    Effect.succeed(
      Predicate.isNumber(value)
        ? Option.map(DateTime.make(value), (instant): Stored => DateTime.formatIso(instant))
        : Option.none<Stored>(),
    ),
  stored: Schema.String.check(Schema.isPattern(ISO_INSTANT)),
};

const hashed = (kind: string, person: boolean): Field<string> => {
  assertLabels([kind]);

  return {
    personKind: person ? Option.some(kind) : Option.none(),
    store: (value, hash) =>
      Predicate.isString(value) && value.length > 0 && value.length <= MAX_REF_INPUT
        ? hash(kind, value).pipe(Effect.map(Option.some))
        : Effect.succeed(Option.none<Stored>()),
    stored: Schema.String.check(Schema.isPattern(REF_PATTERN)),
  };
};

/** An identifier, kept only as a keyed hash. Fields that should join share a `kind`. */
export const ref = (kind: string): Field<string> => hashed(kind, false);

/** A ref to a person: left out for callers who haven't proved who they are, and listed for erasure. */
export const personRef = (kind: string): Field<string> => hashed(kind, true);
