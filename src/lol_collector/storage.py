"""SQLite storage: collected rows, the crawl frontier and caches.

Everything lives in one file so a collection can be stopped and resumed at any
time. Each match is written in a single transaction, so an interrupted run never
leaves half a match behind.
"""

from __future__ import annotations

import json
import sqlite3
import zlib
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Any

from .columns import TABLES, Column
from .static_data import Item

PRIMARY_KEYS = {
    "matches": ("match_id",),
    "participants": ("match_id", "participant_id"),
    "teams": ("match_id", "team_id"),
    "minutes": ("match_id", "minute"),
}

AUX_SCHEMA = """
CREATE TABLE IF NOT EXISTS players (
    puuid TEXT PRIMARY KEY,
    depth INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    added_at_utc TEXT NOT NULL,
    platform TEXT
);
CREATE INDEX IF NOT EXISTS players_pending ON players (status, depth);
CREATE TABLE IF NOT EXISTS rank_cache (
    puuid TEXT PRIMARY KEY,
    entries_json TEXT NOT NULL,
    fetched_at_utc TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mastery_cache (
    puuid TEXT NOT NULL,
    champion_id INTEGER NOT NULL,
    mastery_json TEXT NOT NULL,
    fetched_at_utc TEXT NOT NULL,
    PRIMARY KEY (puuid, champion_id)
);
CREATE TABLE IF NOT EXISTS raw_matches (
    match_id TEXT PRIMARY KEY,
    match_json BLOB NOT NULL,
    timeline_json BLOB
);
CREATE TABLE IF NOT EXISTS champions (
    champion_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS items (
    item_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    gold_total INTEGER,
    completed INTEGER NOT NULL
);
"""


# Players a run may crawl. A NULL parameter means no restriction.
IN_SCOPE = (
    "(:platform IS NULL OR platform IS NULL OR platform = :platform)"
    " AND (:max_depth IS NULL OR depth <= :max_depth)"
)


@dataclass(frozen=True)
class ProcessedMatch:
    """What an earlier run decided about a match."""

    collected: bool
    reason: str | None
    duration_s: int | None
    age: timedelta


def _age(stamp: str) -> timedelta:
    moment = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    return datetime.now(UTC) - moment


def utc_now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _create_table_sql(name: str, columns: Sequence[Column]) -> str:
    keys = PRIMARY_KEYS[name]
    # SQLite allows NULL in non-integer primary keys unless told otherwise.
    cols = ", ".join(
        f'"{c.name}" {c.sql_type}' + (" NOT NULL" if c.name in keys else "") for c in columns
    )
    pk = ", ".join(keys)
    return f"CREATE TABLE IF NOT EXISTS {name} ({cols}, PRIMARY KEY ({pk}))"


class Store:
    """Thin wrapper over a SQLite database file."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._db = sqlite3.connect(path)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._create_schema()

    def __enter__(self) -> Store:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self._db.close()

    def _create_schema(self) -> None:
        with self._db:
            for name, columns in TABLES.items():
                self._db.execute(_create_table_sql(name, columns))
                # Columns added in newer versions of the collector.
                existing = {row[1] for row in self._db.execute(f"PRAGMA table_info({name})")}
                for column in columns:
                    if column.name not in existing:
                        self._db.execute(
                            f'ALTER TABLE {name} ADD COLUMN "{column.name}" {column.sql_type}'
                        )
            self._db.executescript(AUX_SCHEMA)
            self._add_player_platform()

    def _add_player_platform(self) -> None:
        """Databases created before 2.1 did not record the platform of queued players."""
        if any(row[1] == "platform" for row in self._db.execute("PRAGMA table_info(players)")):
            return
        self._db.execute("ALTER TABLE players ADD COLUMN platform TEXT")
        platforms = self._db.execute(
            "SELECT DISTINCT platform_id FROM matches WHERE platform_id IS NOT NULL LIMIT 2"
        ).fetchall()
        if len(platforms) == 1:  # otherwise unknown: such players match every platform
            self._db.execute("UPDATE players SET platform = ?", platforms[0])

    # ------------------------------------------------------------- frontier
    # A crawl only touches players of its own platform: PUUIDs of another region would
    # come back with empty histories and be marked as done.

    def add_seeds(self, puuids: Iterable[str], platform: str | None = None) -> None:
        """Queue seed players at depth 0, re-queueing them if they were crawled before."""
        now = utc_now()
        with self._db:
            self._db.executemany(
                "INSERT INTO players (puuid, depth, status, added_at_utc, platform)"
                " VALUES (?, 0, 'pending', ?, ?) ON CONFLICT (puuid)"
                " DO UPDATE SET depth = 0, status = 'pending', platform = excluded.platform",
                [(p, now, platform) for p in puuids],
            )

    def add_players(self, puuids: Iterable[str], depth: int, platform: str | None = None) -> None:
        now = utc_now()
        with self._db:
            self._db.executemany(
                "INSERT INTO players (puuid, depth, added_at_utc, platform) VALUES (?, ?, ?, ?)"
                " ON CONFLICT (puuid) DO UPDATE SET depth = min(depth, excluded.depth)",
                [(p, depth, now, platform) for p in puuids],
            )

    def players_in(self, match_ids: Iterable[str]) -> list[str]:
        """Everyone who played in the given collected matches."""
        puuids: dict[str, None] = {}
        for match_id in match_ids:
            rows = self._db.execute(
                "SELECT puuid FROM participants WHERE match_id = ?", (match_id,)
            )
            puuids.update((r[0], None) for r in rows if r[0] and r[0] != "BOT")
        return list(puuids)

    def queue_unexpanded(self, platform: str, max_depth: int | None) -> None:
        """Queue players of stored matches that an earlier, lower depth limit left out."""
        with self._db:
            self._db.execute(
                "INSERT INTO players (puuid, depth, added_at_utc, platform)"
                " SELECT new.puuid, min(known.depth) + 1, :now, :platform"
                " FROM participants new"
                " JOIN participants other ON other.match_id = new.match_id"
                " JOIN players known ON known.puuid = other.puuid"
                " WHERE new.puuid IS NOT NULL AND new.puuid NOT IN ('', 'BOT')"
                " AND new.puuid NOT IN (SELECT puuid FROM players)"
                " AND (known.platform IS NULL OR known.platform = :platform)"
                " GROUP BY new.puuid"
                " HAVING :max_depth IS NULL OR min(known.depth) < :max_depth",
                {"now": utc_now(), "platform": platform, "max_depth": max_depth},
            )

    def next_player(
        self, platform: str | None = None, max_depth: int | None = None
    ) -> tuple[str, int] | None:
        row = self._db.execute(
            f"SELECT puuid, depth FROM players WHERE status = 'pending' AND {IN_SCOPE} "
            "ORDER BY depth, rowid LIMIT 1",
            {"platform": platform, "max_depth": max_depth},
        ).fetchone()
        return (row[0], row[1]) if row else None

    def set_player_status(self, puuid: str, status: str) -> None:
        """``pending`` -> ``scheduled`` (history queued) -> ``done``, or ``retry`` on failure."""
        with self._db:
            self._db.execute("UPDATE players SET status = ? WHERE puuid = ?", (status, puuid))

    def mark_player_done(self, puuid: str) -> None:
        self.set_player_status(puuid, "done")

    def reset_unfinished(self) -> None:
        """Re-queue players left ``scheduled`` by an interrupted run or marked ``retry``."""
        with self._db:
            self._db.execute(
                "UPDATE players SET status = 'pending' WHERE status IN ('scheduled', 'retry')"
            )

    def pending_players(self, platform: str | None = None, max_depth: int | None = None) -> int:
        """Players not crawled yet, including those an interrupted run left unfinished."""
        return int(
            self._db.execute(
                f"SELECT COUNT(*) FROM players WHERE status != 'done' AND {IN_SCOPE}",
                {"platform": platform, "max_depth": max_depth},
            ).fetchone()[0]
        )

    # -------------------------------------------------------------- matches

    def processed(self, match_ids: Iterable[str]) -> dict[str, ProcessedMatch]:
        """The stored outcome of the given matches; unseen ones are left out."""
        found = {}
        for match_id in match_ids:
            row = self._db.execute(
                "SELECT status, skip_reason, game_duration_s, collected_at_utc FROM matches"
                " WHERE match_id = ?",
                (match_id,),
            ).fetchone()
            if row:
                found[match_id] = ProcessedMatch(
                    row[0] == "collected", row[1], row[2], _age(row[3])
                )
        return found

    def _insert(self, table: str, rows: Iterable[dict[str, Any]]) -> None:
        names = [c.name for c in TABLES[table]]
        quoted = ", ".join(f'"{n}"' for n in names)
        sql = f"INSERT OR REPLACE INTO {table} ({quoted}) VALUES ({', '.join('?' * len(names))})"
        self._db.executemany(sql, [tuple(row.get(n) for n in names) for row in rows])

    def save_match(
        self,
        match_row: dict[str, Any],
        participants: Sequence[dict[str, Any]] = (),
        teams: Sequence[dict[str, Any]] = (),
        minutes: Sequence[dict[str, Any]] = (),
        raw: tuple[dict[str, Any], dict[str, Any] | None] | None = None,
    ) -> None:
        """Store a processed (or skipped) match atomically."""
        with self._db:
            for table in ("participants", "teams", "minutes"):  # a rebuild may yield fewer rows
                self._db.execute(
                    f"DELETE FROM {table} WHERE match_id = ?", (match_row["match_id"],)
                )
            self._insert("matches", [match_row])
            self._insert("participants", participants)
            self._insert("teams", teams)
            self._insert("minutes", minutes)
            if raw is not None:
                match_json, timeline_json = raw
                self._db.execute(
                    "INSERT OR REPLACE INTO raw_matches VALUES (?, ?, ?)",
                    (
                        match_row["match_id"],
                        zlib.compress(json.dumps(match_json).encode()),
                        (
                            zlib.compress(json.dumps(timeline_json).encode())
                            if timeline_json is not None
                            else None
                        ),
                    ),
                )

    def raw_match_ids(self) -> list[str]:
        rows = self._db.execute("SELECT match_id FROM raw_matches ORDER BY match_id")
        return [r[0] for r in rows]

    def raw_match(self, match_id: str) -> tuple[dict[str, Any], dict[str, Any] | None]:
        """Match and timeline JSON stored by ``--keep-raw``."""
        match_json, timeline_json = self._db.execute(
            "SELECT match_json, timeline_json FROM raw_matches WHERE match_id = ?", (match_id,)
        ).fetchone()
        return (
            json.loads(zlib.decompress(match_json)),
            json.loads(zlib.decompress(timeline_json)) if timeline_json is not None else None,
        )

    def stored_values(self, match_id: str, columns: Sequence[str]) -> dict[int, dict[str, Any]]:
        """Selected participant columns of one match, by participant ID."""
        names = ", ".join(f'"{c}"' for c in columns)
        rows = self._db.execute(
            f"SELECT participant_id, {names} FROM participants WHERE match_id = ?", (match_id,)
        )
        return {row[0]: dict(zip(columns, row[1:], strict=True)) for row in rows}

    def match_status(self, match_id: str) -> tuple[str, str] | None:
        """``(status, collected_at_utc)`` of a processed match."""
        row = self._db.execute(
            "SELECT status, collected_at_utc FROM matches WHERE match_id = ?", (match_id,)
        ).fetchone()
        return (row[0], row[1]) if row else None

    # ---------------------------------------------------------------- caches

    def cached_rank(self, puuid: str, max_age: timedelta) -> tuple[list[Any], str] | None:
        row = self._db.execute(
            "SELECT entries_json, fetched_at_utc FROM rank_cache WHERE puuid = ?", (puuid,)
        ).fetchone()
        if row is None:
            return None
        if _age(row[1]) > max_age:
            return None
        return json.loads(row[0]), row[1]

    def save_rank(self, puuid: str, entries: list[Any], fetched_at: str) -> None:
        with self._db:
            self._db.execute(
                "INSERT OR REPLACE INTO rank_cache VALUES (?, ?, ?)",
                (puuid, json.dumps(entries), fetched_at),
            )

    def cached_mastery(
        self, puuid: str, champion_id: int, max_age: timedelta
    ) -> tuple[dict[str, Any] | None, str] | None:
        row = self._db.execute(
            "SELECT mastery_json, fetched_at_utc FROM mastery_cache "
            "WHERE puuid = ? AND champion_id = ?",
            (puuid, champion_id),
        ).fetchone()
        if row is None:
            return None
        if _age(row[1]) > max_age:
            return None
        return json.loads(row[0]), row[1]

    def save_mastery(
        self, puuid: str, champion_id: int, mastery: dict[str, Any] | None, fetched_at: str
    ) -> None:
        with self._db:
            self._db.execute(
                "INSERT OR REPLACE INTO mastery_cache VALUES (?, ?, ?, ?)",
                (puuid, champion_id, json.dumps(mastery), fetched_at),
            )

    def save_champions(self, names: dict[int, str]) -> None:
        with self._db:
            self._db.executemany("INSERT OR REPLACE INTO champions VALUES (?, ?)", names.items())

    def save_items(self, items: Iterable[Item]) -> None:
        with self._db:
            self._db.executemany(
                "INSERT OR REPLACE INTO items VALUES (?, ?, ?, ?)",
                [(i.item_id, i.name, i.gold_total, int(i.completed)) for i in items],
            )

    # ---------------------------------------------------------------- reading

    @staticmethod
    def select_sql(table: str) -> str:
        """``SELECT`` of all columns of ``table`` in primary-key order."""
        names = ", ".join(f'"{c.name}"' for c in TABLES[table])
        return f"SELECT {names} FROM {table} ORDER BY {', '.join(PRIMARY_KEYS[table])}"

    def iter_rows(self, table: str) -> Iterator[dict[str, Any]]:
        columns = TABLES[table]
        cursor = self._db.execute(self.select_sql(table))
        for values in cursor:
            yield {
                c.name: bool(v) if c.kind == "bool" and v is not None else v
                for c, v in zip(columns, values, strict=True)
            }

    def connection(self) -> sqlite3.Connection:
        return self._db

    def summary(self) -> dict[str, Any]:
        q = self._db.execute
        status_counts = dict(q("SELECT status, COUNT(*) FROM matches GROUP BY status").fetchall())
        player_counts = dict(q("SELECT status, COUNT(*) FROM players GROUP BY status").fetchall())
        first, last = q(
            "SELECT MIN(game_start_utc), MAX(game_start_utc) FROM matches"
            " WHERE status = 'collected'"
        ).fetchone()
        return {
            "matches_collected": status_counts.get("collected", 0),
            "matches_skipped": status_counts.get("skipped", 0),
            "participant_rows": q("SELECT COUNT(*) FROM participants").fetchone()[0],
            "players_crawled": player_counts.get("done", 0),
            "players_pending": sum(n for s, n in player_counts.items() if s != "done"),
            "first_game_utc": first,
            "last_game_utc": last,
            "patches": [
                r[0]
                for r in q(
                    "SELECT patch, COUNT(*) FROM matches WHERE status = 'collected' "
                    "GROUP BY patch ORDER BY COUNT(*) DESC"
                )
            ],
            "queues": dict(
                q(
                    "SELECT queue_id, COUNT(*) FROM matches WHERE status = 'collected' "
                    "GROUP BY queue_id"
                ).fetchall()
            ),
        }
