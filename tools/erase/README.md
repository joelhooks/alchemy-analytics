# Erase events

Deletes rows from a Basin table: one person's, a departing customer's, or single messages. It isn't part of the npm package.

The event is JSON text in one column, so Iceberg can't filter on what's inside. This reads the rows, picks them in Python and deletes them by their exact text. Iceberg then rewrites the files that held them.

```sh
export BASIN_CATALOG_URI=... BASIN_WAREHOUSE=... BASIN_CATALOG_TOKEN=...

# Count one person's rows. Get the refs from `refsOf` and the fields from `personFields`.
uv run --locked erase.py --tenant t_8f3k --ref r1_... --ref r2_... --field actorRef

# Really delete them.
uv run --locked erase.py --tenant t_8f3k --ref r1_... --ref r2_... --field actorRef --delete
```

- **It only counts unless you add `--delete`.**
- **A whole customer has to be asked for by name,** with `--whole-tenant` and no refs. A bare `--tenant` is refused, so an empty shell variable can't turn one person's request into a customer's whole history.
- **A 0 explains itself.** It prints how many rows it read, how many are that tenant's, and how many of those have each field. If no row of the tenant has a field you named, it stops with an error, because the name is probably misspelt. If the tenant really never used it, add `--unused-ok`.
- **Run it again until it finds nothing.** One pass deletes what it can see. The collector takes events up to a day old, so run it again a day later too.
- **It lets other writers carry on.** The first delete sets the table's `write.delete.isolation-level` to `snapshot`. If compaction gets in first, it starts over.
- **It waits its turn.** Basin refuses a commit when a table has had too many. We saw about 26 go through in 80 seconds. The tool waits 20 seconds and tries again.

## Keep events for so long and no longer

Nothing in Basin deletes old rows. Run this on a schedule:

```sh
uv run --locked erase.py --older-than-days 90 --delete
```

It takes every row in the table that arrived before then, of any kind and any customer. The shortest it accepts is 7 days.

## Deleted isn't erased yet

The old files still hold the rows until their snapshots expire. Turn on snapshot expiry, and don't tell anyone their data is gone until you've checked the files.

**Set how many snapshots to keep to 1.** Cloudflare clears a snapshot only when it's older than your limit and it isn't one of the newest few. Set both yourself, because the defaults depend on how the catalog was set up. Cloudflare documents 30 days and the newest 5 for `wrangler`. One we made through Alchemy showed 7 days and the newest 100. On a quiet table, those can go back weeks and still hold the deleted rows. `Basin` leaves expiry alone unless you pass it:

```ts
Basin({
  id: "app",
  maintenance: {
    snapshotExpiration: { maxSnapshotAge: "7d", minSnapshotsToKeep: 1, state: "enabled" },
  },
});
```

**Clean-up can stop without telling you.** Cloudflare runs it with a token the catalog stores. We expect it to stop if that token expires. Each table's `maintenance-configs` in Cloudflare's API has a `next_eligible_at`. It moves forward after a run, so check daily that it isn't stuck in the past.

### What we measured

On December 24, 2026 we ran this on a real Basin table: 10,058 made-up rows, 4,244 of them deleted while another writer added more. Expiry was set to 1 minute, keeping 1 snapshot.

| Where a deleted row could be | Right after the delete | After Cloudflare's first clean-up |
| --- | --- | --- |
| The table itself | 0 | 0 |
| Data files | all of them | 0 |
| Older snapshots | all of them | 0 |
| Data file footers | 32 | 0 |
| Index files | 17 | 0 |

- The delete finished at 17:17 UTC. Clean-up was scheduled for 18:11. The search at 18:03 found everything, and the one at 18:13 found nothing.
- All 5,814 rows that should have stayed were there, unchanged.
- The search decoded every file in the bucket, and found every deleted row on its first run, so a 0 means something.
- **Old table descriptions stay.** Iceberg's `metadata.json` files still held a test value we had put in a table property. They never held a row. Don't put anything private in a table property.

**So expect the expiry age plus about an hour, for each delete.** A departing customer's wait counts from the second delete, a day after the first. With a 7-day expiry, tell them 10 days. That was one table and one clean-up run, so check the files each time before you promise anything.

When a customer leaves:

1. Stop their credential.
2. Delete their rows, and again a day later.
3. Wait for the expiry age and the next clean-up, then check the files.
4. Destroy their ref keys last. You need the keys to find a person's rows.
5. Never give their tenant id to anyone else.

## Check it

`uv run --locked proof.py 40` runs the job on 40 random histories of a local table. It checks that exactly the right rows go, that repeats and neighbours stay, that a second pass finds nothing, that late rows are caught, and that another writer doesn't stop it.
