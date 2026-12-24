"""Remove files that no snapshot of an Iceberg table uses.

A write that is refused can leave its files behind. They can hold whole rows, or a row's text as an
index file's sample, and snapshot expiry never removes them, because no snapshot ever used them.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from pyiceberg.table import Table

MIN_AGE_DAYS = 3
KINDS = (".parquet", ".avro")
READERS = 16


class Mismatch(RuntimeError):
    """What the table says it uses isn't what is in storage, so nothing can be judged unused."""


@dataclass(frozen=True)
class Stored:
    path: str
    bytes: int
    modified: dt.datetime


def bare(location: str) -> str:
    """The path without its scheme, so `s3://bucket/key` and `bucket/key` compare equal."""
    return location.split("://", 1)[-1]


def stored(table: Table) -> list[Stored]:
    """Every file under the table's own folder."""
    from pyarrow.fs import FileSelector, FileType
    from pyiceberg.io.pyarrow import PyArrowFileIO

    scheme, netloc, _ = PyArrowFileIO.parse_location(table.location())
    files = PyArrowFileIO(table.io.properties).fs_by_scheme(scheme, netloc)
    found = files.get_file_info(FileSelector(bare(table.location()).rstrip("/") + "/", recursive=True))
    return [Stored(one.path, one.size, one.mtime) for one in found if one.type == FileType.File]


def used(table: Table) -> tuple[set[str], set[str]]:
    """What the kept snapshots use: every file, and the data files of the newest one.

    Any file that can't be read stops the run. Guessing here would delete live data.
    """
    snapshots = table.metadata.snapshots
    with ThreadPoolExecutor(READERS) as pool:
        lists = list(pool.map(lambda one: one.manifests(table.io), snapshots))
        manifests = {manifest.manifest_path: manifest for group in lists for manifest in group}
        entries = pool.map(lambda one: one.fetch_manifest_entry(table.io, discard_deleted=True), manifests.values())
        data = {path: {bare(entry.data_file.file_path) for entry in group} for path, group in zip(manifests, entries)}
    newest = table.current_snapshot()
    now = set().union(*(data[one.manifest_path] for one in newest.manifests(table.io))) if newest else set()
    every = {bare(one.manifest_list) for one in snapshots} | {bare(path) for path in manifests}
    return every.union(*data.values()), now


def unused(table: Table, now: dt.datetime, days: int) -> list[Stored]:
    if days < MIN_AGE_DAYS:
        raise ValueError(f"a file must be at least {MIN_AGE_DAYS} days old, so a write in progress is safe")
    # List first, then read the table. A file that gets used in between is then seen as used.
    files = stored(table)
    table.refresh()
    every, newest = used(table)
    missing = newest - {one.path for one in files}
    if missing or not files:
        raise Mismatch(f"{len(missing)} files the table uses weren't found in storage; nothing was deleted")
    before = now - dt.timedelta(days=days)
    return [one for one in files if one.path.endswith(KINDS) and one.modified < before and one.path not in every]


def remove(table: Table, files: Iterable[Stored]) -> None:
    scheme = table.location().split("://", 1)[0] + "://" if "://" in table.location() else ""
    for one in files:
        table.io.delete(scheme + one.path)


def report(files: list[Stored]) -> dict:
    """Counts and dates only. A path can hold a partition value."""
    dates = sorted(one.modified for one in files)
    return {
        "data files": sum(one.path.endswith(".parquet") for one in files),
        "index files": sum(one.path.endswith(".avro") for one in files),
        "bytes": sum(one.bytes for one in files),
        "oldest": dates[0].isoformat() if dates else None,
        "newest": dates[-1].isoformat() if dates else None,
    }


def sweep(table: Table, now: dt.datetime, days: int, *, dry_run: bool) -> dict:
    files = unused(table, now, days)
    if not dry_run:
        remove(table, files)
    return report(files)


def main() -> None:
    parser = argparse.ArgumentParser(description="Count files no snapshot uses. Deletes them only with --delete.")
    parser.add_argument("--table", default="default.events_raw")
    parser.add_argument("--older-than-days", type=int, default=MIN_AGE_DAYS, help=f"at least {MIN_AGE_DAYS}")
    parser.add_argument("--delete", action="store_true", help="really delete. This can't be undone.")
    options = parser.parse_args()
    if options.older_than_days < MIN_AGE_DAYS:
        parser.error(f"--older-than-days is at least {MIN_AGE_DAYS}")

    from pyiceberg.catalog.rest import RestCatalog

    catalog = RestCatalog(
        "basin",
        uri=os.environ["BASIN_CATALOG_URI"],
        warehouse=os.environ["BASIN_WAREHOUSE"],
        token=os.environ["BASIN_CATALOG_TOKEN"],
    )
    found = sweep(catalog.load_table(options.table), dt.datetime.now(dt.timezone.utc), options.older_than_days, dry_run=not options.delete)
    print(json.dumps({"deleted" if options.delete else "would delete": found}))


if __name__ == "__main__":
    main()
