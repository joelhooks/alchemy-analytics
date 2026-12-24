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

The old files still hold the rows until their snapshots expire. Turn on snapshot expiry. Cloudflare runs it with a token the catalog stores, so if that token expires, clean-up stops and nothing says so. Check that it still runs. Don't tell anyone their data is gone until you've checked the files. Iceberg's index files may also keep a short sample of a removed row, 16 characters with PyIceberg.

When a customer leaves:

1. Stop their credential.
2. Delete their rows, and again a day later.
3. Wait for the old files to go, and check.
4. Destroy their ref keys last. You need the keys to find a person's rows.
5. Never give their tenant id to anyone else.

## Check it

`uv run --locked proof.py 40` runs the job on 40 random histories of a local table. It checks that exactly the right rows go, that repeats and neighbours stay, that a second pass finds nothing, that late rows are caught, and that another writer doesn't stop it.
