"""The daily clean-up job for a Basin table, and the check that it still runs.

  daily.py run --state last.json [--keep-days 90 [--max-share 10]] [--delete]
  daily.py check --state last.json

`run` applies the age limit, sweeps files no snapshot uses, and looks for old snapshots that should
have expired. One failed step doesn't skip the others. `check` needs only plain Python, so it still
works when the job's own packages don't. Schedule both, and raise an alarm when either exits with 1.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyiceberg.table import Table

GRACE_DAYS = 1
MAX_AGE_HOURS = 26
TRIES = 3
WAIT_SECONDS = 600
CLOCK_LIMIT = dt.timedelta(hours=1)


class Problem(RuntimeError):
    """Something an operator has to look at. Its text is safe to log."""


def right_clock(uri: str, now: dt.datetime) -> None:
    """Stops when this machine's clock and the catalog's disagree. File and row ages decide what is deleted,
    and the times they are measured from come from the catalog's side. No token is sent."""
    asked = urllib.request.Request(uri, headers={"Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(asked, timeout=30) as answer:
            date = answer.headers["Date"]
    except urllib.error.HTTPError as refused:
        date = refused.headers["Date"]
    if not date:
        raise Problem("the catalog didn't say what time it is, so ages can't be trusted. Nothing was deleted.")
    off = now - parsedate_to_datetime(date)
    if abs(off) > CLOCK_LIMIT:
        way = "ahead of" if off > dt.timedelta() else "behind"
        raise Problem(f"this machine's clock is {abs(off) / dt.timedelta(hours=1):.1f} hours {way} the catalog's. Nothing was deleted.")


def overdue(table: Table, now: dt.datetime, days: int) -> int:
    """Snapshots that expiry should have removed by now. The newest is always kept, however old."""
    table.refresh()
    limit = (now - dt.timedelta(days=days + GRACE_DAYS)).timestamp() * 1000
    newest = table.current_snapshot()
    return sum(one.timestamp_ms < limit for one in table.metadata.snapshots if one.snapshot_id != newest.snapshot_id)


def run(table: Table, now: dt.datetime, *, keep_days: int | None, snapshot_days: int, delete: bool, max_share: float | None = None) -> dict:
    """Does every step it can. Returns what happened, with a list of problems that is empty on a good day."""
    import erase
    import sweep

    did: dict = {"deletes": delete, "problems": []}

    def step(name: str, work: Callable[[], object]) -> None:
        try:
            did[name] = work()
        except (Problem, sweep.Mismatch) as problem:
            did["problems"].append(f"{name}: {problem}")
        except Exception as error:
            # Only the kind of error. Its text could quote a row.
            did["problems"].append(f"{name}: {type(error).__name__}")

    def expired() -> int:
        found = overdue(table, now, snapshot_days)
        if found:
            raise Problem(f"{found} snapshots are more than {snapshot_days + GRACE_DAYS} days old. Expiry has stopped, or its settings changed.")
        return 0

    def swept() -> dict | str:
        table.refresh()
        if not table.metadata.snapshots:
            # Nothing has been written yet, so there is nothing to check a listing against.
            before = now - dt.timedelta(days=sweep.MIN_AGE_DAYS)
            old = [one for one in sweep.stored(table) if one.path.endswith(sweep.KINDS) and one.modified < before]
            if old:
                raise Problem(f"the table is empty, but {len(old)} old files are in its folder")
            return "the table is empty"
        found = sweep.sweep(table, now, sweep.MIN_AGE_DAYS, dry_run=not delete)
        if delete:
            left = len(sweep.unused(table, now, sweep.MIN_AGE_DAYS))
            if left:
                raise Problem(f"{left} unused files are still in storage after the sweep")
        return found

    if keep_days is not None:
        limit = erase.Older(keep_days)
        moment = now.replace(tzinfo=None)

        def share() -> str:
            old = erase.expire(table, limit, moment, dry_run=True)
            rows = table.scan().count()
            if old * 100 > max_share * rows:
                raise Problem(f"{old} of {rows} rows are past the age limit, more than {max_share:g}%. Nothing was deleted.")
            return f"{old} of {rows}"

        if max_share is not None:
            step("share of rows to delete", share)
            # Also when the count itself failed: without it, nobody knows how much would go.
            if did["problems"]:
                delete = did["deletes"] = False
        step("rows past the age limit", lambda: erase.expire(table, limit, moment, dry_run=not delete))
    step("unused files", swept)
    step("overdue snapshots", expired)
    return did


def until_good(attempt: Callable[[], dict]) -> dict:
    """Tries again after a wait. Expiry can remove a file while the sweep is reading it, and a fresh look is fine."""
    for left in reversed(range(TRIES)):
        did = attempt()
        if not did["problems"] or not left:
            return did
        print(json.dumps({"trying again in seconds": WAIT_SECONDS, **did}), flush=True)
        time.sleep(WAIT_SECONDS)
    raise AssertionError("unreachable")


def remember(path: str, now: dt.datetime, did: dict) -> None:
    """Saves the result in one move, so a crash can't leave half a file."""
    last = recall(path)
    good = now.isoformat() if not did["problems"] else last.get("last good")
    with open(path + ".new", "w") as handle:
        json.dump({"last run": now.isoformat(), "last good": good, **did}, handle)
    os.replace(path + ".new", path)


def recall(path: str) -> dict:
    try:
        with open(path) as handle:
            found = json.load(handle)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def trouble(path: str, now: dt.datetime, *, max_age_hours: int, count_ok: bool) -> str | None:
    """Why someone should look, or None. Anything unreadable counts as trouble."""
    last = recall(path)
    try:
        good = dt.datetime.fromisoformat(last["last good"])
        age = (now - good).total_seconds() / 3600
    except (KeyError, TypeError, ValueError):
        return "the daily job has no good run on record"
    if age < 0:
        return "the last good run is dated in the future"
    if age > max_age_hours:
        return f"the daily job's last good run was {age:.0f} hours ago"
    if last.get("problems"):
        return "the daily job's last run had a problem"
    if last.get("deletes") is not True and not count_ok:
        return "the daily job is only counting, so nothing is being deleted"
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Daily clean-up for a Basin table.")
    commands = parser.add_subparsers(dest="command", required=True)
    doing = commands.add_parser("run", help="do the day's work")
    doing.add_argument("--state", required=True, help="where to record the result")
    doing.add_argument("--table", default="default.events_raw")
    doing.add_argument("--keep-days", type=int, help="delete rows that arrived longer ago than this; at least 7. Left out, rows are kept.")
    doing.add_argument("--max-share", type=float, help="with --keep-days: if more than this percentage of rows is past the limit, delete nothing and record a problem")
    doing.add_argument("--snapshot-days", type=int, default=7, help="the catalog's maxSnapshotAge, in days")
    doing.add_argument("--delete", action="store_true", help="really delete. Without it, everything is only counted.")
    doing.add_argument("--retry", action="store_true", help=f"after a problem, try again up to {TRIES - 1} times, {WAIT_SECONDS // 60} minutes apart")
    looking = commands.add_parser("check", help="exit with 1 when the job has stopped or failed")
    looking.add_argument("--state", required=True)
    looking.add_argument("--max-age-hours", type=int, default=MAX_AGE_HOURS)
    looking.add_argument("--count-ok", action="store_true", help="accept a job that only counts")
    options = parser.parse_args()
    now = dt.datetime.now(dt.timezone.utc)

    if options.command == "check":
        found = trouble(options.state, now, max_age_hours=options.max_age_hours, count_ok=options.count_ok)
        print(found or "ok")
        sys.exit(1 if found else 0)

    if options.keep_days is not None and options.keep_days < 7:
        parser.error("--keep-days is at least 7")
    if options.max_share is not None and (options.keep_days is None or not 0 <= options.max_share <= 100):
        parser.error("--max-share is a percentage from 0 to 100, and needs --keep-days")

    def attempt() -> dict:
        now = dt.datetime.now(dt.timezone.utc)
        try:
            right_clock(os.environ["BASIN_CATALOG_URI"], now)
        except Problem as problem:
            return {"deletes": False, "problems": [f"clock: {problem}"]}
        except Exception as error:
            return {"deletes": False, "problems": [f"couldn't check the clock: {type(error).__name__}"]}
        try:
            from pyiceberg.catalog.rest import RestCatalog

            catalog = RestCatalog("basin", uri=os.environ["BASIN_CATALOG_URI"], warehouse=os.environ["BASIN_WAREHOUSE"], token=os.environ["BASIN_CATALOG_TOKEN"])
            return run(catalog.load_table(options.table), now, keep_days=options.keep_days, snapshot_days=options.snapshot_days, delete=options.delete, max_share=options.max_share)
        except Exception as error:
            return {"deletes": options.delete, "problems": [f"couldn't open the table: {type(error).__name__}"]}

    # Recorded once, at the end, so a check that runs during the wait doesn't see a problem that may clear.
    did = until_good(attempt) if options.retry else attempt()
    remember(options.state, dt.datetime.now(dt.timezone.utc), did)
    print(json.dumps(did))
    sys.exit(1 if did["problems"] else 0)


if __name__ == "__main__":
    main()
