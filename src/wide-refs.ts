import { Effect, Layer, Redacted } from "effect";
import * as Mac from "effect/crypto/Mac";
import * as SecureRandom from "effect/crypto/SecureRandom";

/** One tenant's key for refs. A new key gets the next version; versions are never reused. */
export interface RefKey {
  readonly secret: Redacted.Redacted;
  readonly version: number;
}

export interface RefKeys {
  readonly current: RefKey;
  /** Keys that rows still in the table were written with. */
  readonly previous?: readonly RefKey[];
}

export interface RefScope {
  readonly keys: RefKeys;
  readonly tenant: string;
}

export const MIN_REF_SECRET_LENGTH = 32;

export const REF_PATTERN = /^r[1-9]\d{0,3}_[0-9a-f]{32}$/u;

const HEX_LENGTH = 32;

const encoder = new TextEncoder();

const macLayer = Mac.layerWebCrypto.pipe(Layer.provide(SecureRandom.layerWebCrypto));

const toHex = (bytes: Uint8Array) =>
  [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("");

const refWith = Effect.fnUntraced(function* refWith(
  key: RefKey,
  tenant: string,
  kind: string,
  value: string,
) {
  const mac = yield* Mac.Mac;
  const secret = yield* Mac.key(Mac.hmacSha256, encoder.encode(Redacted.value(key.secret)));
  // A JSON array keeps the three parts apart, so no two inputs can run together.
  const tag = yield* mac.sign(secret, encoder.encode(JSON.stringify([tenant, kind, value])));

  return `r${String(key.version)}_${toHex(tag).slice(0, HEX_LENGTH)}`;
}, Effect.provide(macLayer));

/** The ref new rows are written with. */
export const refOf = ({ keys, tenant }: RefScope, kind: string, value: string) =>
  refWith(keys.current, tenant, kind, value);

/** Every ref this value may have in the table, newest key first. Use it to find or erase rows. */
export const refsOf = ({ keys, tenant }: RefScope, kind: string, value: string) =>
  Effect.forEach([keys.current, ...(keys.previous ?? [])], (key) =>
    refWith(key, tenant, kind, value),
  );

const isUsable = ({ secret, version }: RefKey) =>
  Number.isInteger(version) &&
  version >= 1 &&
  version <= 9999 &&
  Redacted.value(secret).length >= MIN_REF_SECRET_LENGTH;

export const areUsableKeys = ({ current, previous = [] }: RefKeys) => {
  const all = [current, ...previous];

  return all.every(isUsable) && new Set(all.map(({ version }) => version)).size === all.length;
};
