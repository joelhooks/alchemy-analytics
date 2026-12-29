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

**Set how many snapshots to keep to 1.** Cloudflare clears a snapshot only when it's older than your limit and it isn't one of the newest few. Set both yourself, because the defaults depend on how the catalog was set up. Cloudflare documents 30 days and the newest 5 for `wrangler`. One we made through Alchemy showed 7 days and the newest 100. On a quiet table, those can go back weeks and still hold the deleted rows. `Spoor` leaves expiry alone unless you pass it:

```ts
Spoor({
  id: "app",
  maintenance: {
    snapshotExpiration: { maxSnapshotAge: "7d", minSnapshotsToKeep: 1, state: "enabled" },
  },
});
```

**Clean-up can stop without telling you.** Cloudflare runs it with a token the catalog stores. We expect it to stop if that token expires. Each table's `maintenance-configs` in Cloudflare's API has a `next_eligible_at`. It moves forward after a run, so check daily that it isn't stuck in the past.

## Sweep up what refused writes leave behind

**Snapshot expiry doesn't remove everything.** It only clears files that a snapshot once used. Cloudflare's docs say so: "Files that were not previously referenced by a snapshot will not be cleaned up." We found two kinds:

- **Whole rows, left by this tool.** When Basin refuses a delete because of too many commits, the files already written stay in storage. They're copies of the rows that were being kept. If one of those people asks to be deleted later, `erase.py` can't reach the copies.
- **Samples of rows, in index files.** Iceberg notes the lowest and highest value of each column. Here that can be a whole event. After its first clean-up, a table with three months of history still had 80 unused index files, and nine of them held events. We don't know which writes left them.

It takes the same variables as `erase.py`:

```sh
uv run --locked sweep.py            # count
uv run --locked sweep.py --delete   # really delete. This can't be undone.
```

- It takes a file only if no kept snapshot uses it and it's at least 3 days old, so a write in progress is safe.
- It stops if it can't read an index file, or if any file a kept snapshot uses isn't in the storage listing. Writes that land while it runs are fine.
- It only touches `.parquet` and `.avro` files in the table's own folder.
- The token has to be able to list and delete objects in the bucket.

**It works on Cloudflare.** On that same table it found exactly the 80 files another check had listed, plus 7 newer ones, in 59 seconds. It then deleted all 87, in two goes. The row count didn't change, and the leftover index files that had held events were gone. Try yours with `--older-than-days 60` first, then check the table.

## Run it every day

One sweep isn't enough, because a refused write can leave new files at any time. `daily.py` does the day's work and records how it went:

```sh
# Once a day. Leave out --keep-days to keep rows for good.
uv run --locked daily.py run --state last.json --keep-days 90 --delete --retry

# Every hour. Exits with 1 when someone should look. Needs only plain Python.
python3 daily.py check --state last.json
```

- **`run`** applies the age limit, sweeps, and checks that nothing unused is left. It also looks for snapshots that should have expired, which is how you find out that Cloudflare's clean-up has stopped or its settings changed. If your `maxSnapshotAge` isn't 7 days, pass `--snapshot-days`.
- **`--max-share 10`** is a safety stop for `--keep-days`. If more than 10% of the rows are past the limit, or that can't be counted, it deletes nothing that day and records a problem. A wrong clock or a wrong table would otherwise empty it. To let a big day through after you've looked, run it once by hand with a higher number.
- **It checks the clock first.** Ages decide what is deleted. If this machine's clock and Cloudflare's are more than an hour apart, or Cloudflare's can't be read, nothing is deleted. A clock that runs days ahead would make a file that is still being written look old. `sweep.py` and `erase.py --older-than-days` do the same.
- **One failed step doesn't skip the others.** It exits with 1, and records the kind of error but never its text, which could quote a row.
- **`--retry`** tries again after a problem, up to twice, 10 minutes apart. Clean-up can remove a file while the sweep is reading it, and that shouldn't raise an alarm. A problem that lasts still does.
- **An empty table is fine,** unless old files are sitting in its folder.
- **`check`** complains when the last good run is over 26 hours old, when the last run had a problem, or when the job is only counting. While you're still trying it out, add `--count-ok`.
- **Raise an alarm when either one exits with 1.** Run the check on its own schedule, so a job that never starts still gets noticed.
- **If the machine dies, both go quiet.** Have something on another machine notice that.
- Don't run two at once.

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

**This table was too new to show the leftovers above.** So don't promise a customer a number of days until one made-up customer has gone through every step below on your own table, and a search of every file, index files included, finds nothing. We're aiming for 10 days with a 7-day expiry: the second delete a day after the first, then 7 days, then clean-up.

Cloudflare cleared about 10,000 snapshots per hourly run on a table with 23,621. If you turn expiry on late, allow for that.

When a customer leaves:

1. Stop their credential.
2. Delete their rows, and again a day later.
3. Make sure something else is written to the table after the last delete. Until then, the delete's own index file still holds a sample of what it removed.
4. Wait for the expiry age, the next clean-up and the daily sweep. Then search every file in the bucket for their tenant id, index files included.
5. Destroy their ref keys last. You need the keys to find a person's rows.
6. Never give their tenant id to anyone else.

## Check it

`uv run --locked proof.py 40` runs the job on 40 random histories of a local table. It checks that exactly the right rows go, that repeats and neighbours stay, that a second pass finds nothing, that late rows are caught, and that another writer doesn't stop it.

`uv run --locked sweep_proof.py 20` does the same for the sweep. It has commits refused partway, then checks that every kept snapshot still reads the same, that no data file holds a row nobody can read, and that a write landing mid-sweep is left alone.

`uv run --locked daily_proof.py` checks the daily job and its alarm: what gets counted and deleted, a step that breaks, expiry that has stopped, and a record that is old, missing or damaged.
