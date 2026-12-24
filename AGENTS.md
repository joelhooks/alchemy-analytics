# Agent instructions

Capture-first, privacy-first request analytics for [Alchemy](https://alchemy.run) and [Effect](https://effect.website).

- The repo is public. It carries no hostnames, account ids, project or customer names, private paths or tokens. Examples use `example.com` and `example.test` hosts and generic ids such as `app`.
- Capture never changes a response or a caller's result. Every sink, salt and transport failure is logged and swallowed. Change a guard only together with a model test that breaks when the guard does. `test/capture-first.model.test.ts` and `test/node-sink.test.ts` are those tests.
- Privacy is an allow-list. Add a captured field only after extending `test/privacy.test.ts` so that it generates the new input with secrets in it.
- `Spoor` resource ids (`${id}EventsBucket`, `${id}EventsStream`, `${id}VisitorSalt`, `${id}EventsCatalog`, `${id}EventsSink`, `${id}EventsPipeline`) and the `events_raw` table are a compatibility contract with existing deployments. Renaming one replaces a retained resource. `test/basin.test.ts` pins them. "Spoor" is this package; "Basin" is Cloudflare's service.
- The ingest route authenticates before it reads the body. Keep the order: method, then auth, then declared length, then streamed length, then batch bound, then decode.
- Effect is a `~4.2.0` peer so consumers share one runtime; the dev pin stays at the floor, `4.2.0`. Effect 4.1 replaced `Crypto` with `effect/crypto/*`, so hashing uses `Digest`, and the package still builds its own UUIDv7 in `web-crypto.ts` so capture needs no `SecureRandom` service. `pnpm test:matrix` runs the suite on 4.2.0 and 4.2.2. `test/visitor-digests.test.ts` replays visitor hashes captured on Effect 4.0.0 at `9d9c3e1` (`scripts/capture-visitor-digests.mjs`); a change to any hash fails it. `alchemy` and `@alchemy.run/cloudflare` stay optional exact peers; only `src/basin.ts` imports them.
- The Node sink drain is interruptible. Taking from the queue moves events into a pending `Ref` in one uninterruptible step, so an interrupt loses at most the in-flight POST. Never make the whole drain uninterruptible or detach the loop: close then waits on it, or it posts after close.
- Effect `4.0.0` `Queue.takeBetween(queue, 0, n)` returns an empty array even when the queue holds items. The Node sink drains with `Queue.clear` instead.
- The root entry exports only the public surface pinned in `test/exports.test.ts`. Every root export is a semver commitment, so internal helpers stay in their own modules.
- Gates: `pnpm build && pnpm typecheck && pnpm lint && pnpm test`. Prefer property and model tests over examples.
- See `PROVENANCE.md` for where the code came from.
