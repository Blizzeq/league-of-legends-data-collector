"""Breadth-first crawl over players and their match histories."""

from __future__ import annotations

import asyncio
import logging
import random
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from .client import AuthenticationError, ForbiddenError, RiotApiError, RiotClient
from .routing import account_region, match_region, platform_from_match_id, platform_host
from .static_data import StaticData, StaticDataError, StaticDataProvider, patch_of
from .storage import ProcessedMatch, Store, utc_now
from .transform import (
    MatchFilter,
    Row,
    mastery_columns,
    match_row,
    minute_rows,
    participant_rows,
    rank_columns,
    skip_reason,
    team_rows,
)

log = logging.getLogger(__name__)

PAGE_SIZE = 100  # match-v5 returns at most 100 IDs per request
APEX_TIERS = ("CHALLENGER", "GRANDMASTER", "MASTER")
TIERS = ("DIAMOND", "EMERALD", "PLATINUM", "GOLD", "SILVER", "BRONZE", "IRON")
DIVISIONS = ("I", "II", "III", "IV")
RANKED_QUEUE_TYPES = {420: "RANKED_SOLO_5x5", 440: "RANKED_FLEX_SR"}

PERMANENT_SKIPS = frozenset({"remake", "aborted", "no participants", "forbidden"})
NOT_FOUND_RETRY = timedelta(hours=24)  # a 404 can be a match that was not published yet

QueueItem = tuple[str, int, str]  # match ID, crawl depth, PUUID whose history listed it


class SeedError(ValueError):
    """A seed could not be parsed or resolved to a PUUID."""


@dataclass(frozen=True)
class CrawlConfig:
    platform: str
    max_matches: int
    queues: frozenset[int] | None = frozenset({420})
    start_time_s: int | None = None
    end_time_s: int | None = None
    matches_per_player: int = 20
    max_depth: int | None = None
    min_duration_s: int = 300
    concurrency: int = 8
    timeline: bool = True
    rank: bool = True
    mastery: bool = True
    keep_raw: bool = False
    rank_max_age: timedelta = timedelta(hours=24)

    @property
    def match_filter(self) -> MatchFilter:
        return MatchFilter(
            queues=self.queues,
            min_duration_s=self.min_duration_s,
            start_time_s=self.start_time_s,
            end_time_s=self.end_time_s,
        )


@dataclass
class CrawlStats:
    collected: int = 0
    skipped: int = 0
    failed: int = 0
    players: int = 0
    started: float = field(default_factory=time.monotonic)

    @property
    def elapsed_s(self) -> float:
        return time.monotonic() - self.started


@dataclass
class _PlayerProgress:
    """Matches of one player's history that are queued or being processed."""

    outstanding: int = 0
    complete: bool = False  # every match of the history has been queued
    failed: bool = False


def is_puuid(value: str) -> bool:
    return len(value) == 78 and "#" not in value


class Crawler:
    """Collects matches starting from seed players and expanding to everyone they played with."""

    def __init__(
        self,
        client: RiotClient,
        store: Store,
        config: CrawlConfig,
        static: StaticDataProvider | None = None,
        progress_interval_s: float = 30.0,
    ) -> None:
        self.client = client
        self.store = store
        self.config = config
        self.stats = CrawlStats()
        self._static = static
        self._static_versions_saved: set[str] = set()
        self._filter = config.match_filter
        self._in_flight: set[str] = set()
        self._processed: set[str] = set()  # stored during this run
        self._failed: set[str] = set()  # not tried again until the next run
        self._players: dict[str, _PlayerProgress] = {}
        self._busy = 0
        self._stop = asyncio.Event()
        self._fatal: BaseException | None = None
        self._rank_tasks: dict[tuple[str, str], asyncio.Task[Row]] = {}
        self._mastery_tasks: dict[tuple[str, int, str], asyncio.Task[Row]] = {}
        self._progress_interval_s = progress_interval_s
        store.queue_unexpanded(config.platform, config.max_depth)

    # ---------------------------------------------------------------- seeds

    async def resolve_seed(self, seed: str) -> str:
        """Return the PUUID for a Riot ID (``Name#TAG``) or pass a PUUID through."""
        seed = seed.strip()
        if is_puuid(seed):
            return seed
        name, sep, tag = seed.rpartition("#")
        if not sep or not name or not tag:
            raise SeedError(f"'{seed}' is neither a Riot ID (Name#TAG) nor a PUUID.")
        account = await self.client.account_by_riot_id(
            account_region(self.config.platform), name, tag
        )
        if not account or not account.get("puuid"):
            raise SeedError(f"Riot ID '{seed}' was not found.")
        return str(account["puuid"])

    async def ladder_seeds(self, spec: str, size: int) -> list[str]:
        """Random PUUIDs from a ranked tier, e.g. ``CHALLENGER`` or ``DIAMOND:II``."""
        tier, _, division = spec.upper().partition(":")
        queue_ids = sorted(self.config.queues or {420})
        queue_type = RANKED_QUEUE_TYPES.get(queue_ids[0], "RANKED_SOLO_5x5")
        host = platform_host(self.config.platform)
        entries: list[dict[str, Any]] = []
        if tier in APEX_TIERS:
            league = await self.client.apex_league(host, tier, queue_type)
            entries = list((league or {}).get("entries", []))
        elif tier in TIERS:
            if division and division not in DIVISIONS:
                raise SeedError(f"Unknown division '{division}' in '{spec}'.")
            for div in [division] if division else DIVISIONS:
                entries += await self.client.league_entries_by_tier(host, queue_type, tier, div)
        else:
            raise SeedError(f"Unknown tier '{tier}'. Use one of {', '.join(APEX_TIERS + TIERS)}.")
        puuids = [e["puuid"] for e in entries if e.get("puuid")]
        if not puuids:
            raise SeedError(f"No ranked players found for '{spec}' on {self.config.platform}.")
        return random.sample(puuids, min(size, len(puuids)))

    # ------------------------------------------------------------------ run

    def stop(self) -> None:
        """Finish the matches in progress, then return from :meth:`run`."""
        if not self._stop.is_set():
            log.info("Stopping after the matches in progress (Ctrl+C again to quit now)...")
        self._stop.set()

    def pending_players(self) -> int:
        """Queued players this run may crawl."""
        return self.store.pending_players(self.config.platform, self.config.max_depth)

    def _settled(self, seen: ProcessedMatch) -> bool:
        """Whether an earlier decision about a match still holds with this run's filters."""
        if seen.collected or seen.reason in PERMANENT_SKIPS:
            return True
        if seen.reason == "too short":
            return (seen.duration_s or 0) < self.config.min_duration_s
        # Queue and date filters are applied by the match list endpoint, so a match
        # skipped for those reasons and listed now passes the current ones.
        return seen.reason == "not found" and seen.age < NOT_FOUND_RETRY

    def _may_expand(self, depth: int) -> bool:
        return self.config.max_depth is None or depth < self.config.max_depth

    def _scheduling_done(self) -> bool:
        return self.stats.collected + len(self._in_flight) >= self.config.max_matches

    async def run(self) -> CrawlStats:
        self.store.reset_unfinished()
        queue: asyncio.Queue[QueueItem] = asyncio.Queue(maxsize=self.config.concurrency * 2)
        workers = [asyncio.create_task(self._worker(queue)) for _ in range(self.config.concurrency)]
        progress = asyncio.create_task(self._progress_loop())
        try:
            await self._produce(queue)
            await queue.join()
        finally:
            for task in (*workers, progress):
                task.cancel()
            await asyncio.gather(*workers, progress, return_exceptions=True)
        if self._fatal is not None:
            raise self._fatal
        self._log_progress()
        return self.stats

    async def _produce(self, queue: asyncio.Queue[QueueItem]) -> None:
        while not self._stop.is_set() and self.stats.collected < self.config.max_matches:
            if self._scheduling_done():
                # Enough matches are in flight; some may still be skipped and free a slot.
                await asyncio.sleep(0.1)
                continue
            nxt = self.store.next_player(self.config.platform, self.config.max_depth)
            if nxt is None:
                if queue.empty() and self._busy == 0:
                    log.info("No more players to crawl.")
                    return
                # Workers may still add players from the matches they are processing.
                await asyncio.sleep(0.2)
                continue
            puuid, depth = nxt
            try:
                match_ids = await self._match_ids(puuid)
            except AuthenticationError:
                raise
            except RiotApiError as exc:
                log.warning("Match list of %s... failed, retrying next run: %s", puuid[:12], exc)
                self.store.set_player_status(puuid, "retry")
                continue
            self.store.set_player_status(puuid, "scheduled")
            progress = self._players.setdefault(puuid, _PlayerProgress())
            seen = self.store.processed(match_ids)
            known = {m for m, outcome in seen.items() if self._settled(outcome)}
            if self._may_expand(depth):
                # An earlier run with a depth limit stored these without queueing the players.
                stored = [m for m, outcome in seen.items() if outcome.collected]
                self.store.add_players(
                    self.store.players_in(stored), depth + 1, self.config.platform
                )
            for match_id in match_ids:
                if match_id in self._failed:
                    progress.failed = True
                    continue
                if self._stop.is_set() or self._scheduling_done():
                    # Picked up again once a slot frees up, or on the next run.
                    self.store.set_player_status(puuid, "pending")
                    break
                # Matches stored while this loop waited on the queue are in _processed.
                if match_id in known or match_id in self._processed or match_id in self._in_flight:
                    continue
                self._in_flight.add(match_id)
                progress.outstanding += 1
                await queue.put((match_id, depth, puuid))
            else:
                progress.complete = True
                self._settle(puuid)

    def _settle(self, puuid: str) -> None:
        """Mark a player done once every queued match of its history has been processed."""
        progress = self._players.get(puuid)
        if progress is None or not progress.complete or progress.outstanding:
            return
        del self._players[puuid]
        self.store.set_player_status(puuid, "retry" if progress.failed else "done")
        if not progress.failed:
            self.stats.players += 1

    async def _match_ids(self, puuid: str) -> list[str]:
        """A player's match IDs, filtered by the API. Several queues mean one list per queue."""
        queues: list[int | None] = [*sorted(self.config.queues)] if self.config.queues else [None]
        ids: list[str] = []
        for queue in queues:
            ids += [m for m in await self._match_ids_for_queue(puuid, queue) if m not in ids]
        return ids

    async def _match_ids_for_queue(self, puuid: str, queue: int | None) -> list[str]:
        region = match_region(self.config.platform)
        ids: list[str] = []
        while len(ids) < self.config.matches_per_player:
            count = min(PAGE_SIZE, self.config.matches_per_player - len(ids))
            page = await self.client.match_ids(
                region,
                puuid,
                queue=queue,
                start_time=self.config.start_time_s,
                end_time=self.config.end_time_s,
                start=len(ids),
                count=count,
            )
            ids += page
            if len(page) < count:
                break
        return ids

    async def _worker(self, queue: asyncio.Queue[QueueItem]) -> None:
        while True:
            match_id, depth, puuid = await queue.get()
            self._busy += 1
            processed = failed = False
            try:
                if not self._stop.is_set():
                    await self._process(match_id, depth)
                    processed = True
            except AuthenticationError as exc:
                self._fatal = exc
                self._stop.set()
            except RiotApiError as exc:
                self.stats.failed += 1
                processed = failed = True
                log.warning("Match %s failed: %s", match_id, exc)
            except Exception:
                self.stats.failed += 1
                processed = failed = True
                log.exception("Unexpected error while processing %s", match_id)
            finally:
                self._in_flight.discard(match_id)
                if failed:
                    self._failed.add(match_id)
                try:
                    self._update_player(puuid, processed, failed)
                except sqlite3.Error as exc:
                    # Without this the worker would die here and the run would never end.
                    self._fatal = self._fatal or exc
                    self._stop.set()
                finally:
                    self._busy -= 1
                    queue.task_done()

    def _update_player(self, puuid: str, processed: bool, failed: bool) -> None:
        progress = self._players.get(puuid)
        if processed and progress is not None:
            progress.outstanding -= 1
            progress.failed |= failed
            self._settle(puuid)
        elif not processed:
            # Dropped while stopping: crawl this player again on the next run.
            self.store.set_player_status(puuid, "pending")

    # --------------------------------------------------------------- match

    async def _process(self, match_id: str, depth: int) -> None:
        region = match_region(platform_from_match_id(match_id))
        try:
            match = await self.client.match(region, match_id)
        except ForbiddenError:
            # Riot withholds some modes from match-v5, e.g. ARAM: Mayhem.
            self._save_skipped({"metadata": {"matchId": match_id}}, "forbidden")
            return
        if match is None:
            self._save_skipped({"metadata": {"matchId": match_id}}, "not found")
            return
        reason = skip_reason(match, self._filter)
        if reason:
            self._save_skipped(match, reason)
            return

        timeline = await self.client.timeline(region, match_id) if self.config.timeline else None
        static = await self._static_for(match)
        participants = participant_rows(match, timeline, static)
        teams = team_rows(match, timeline, static)

        host = platform_host(match["info"].get("platformId") or self.config.platform)
        if self.config.rank or self.config.mastery:
            await asyncio.gather(*(self._enrich(row, host) for row in participants))

        self.store.save_match(
            match_row(match, "collected", None, utc_now()),
            participants,
            teams,
            minute_rows(match, timeline),
            raw=(match, timeline) if self.config.keep_raw else None,
        )
        self._processed.add(match_id)
        self.stats.collected += 1

        if self._may_expand(depth):
            puuids = [r["puuid"] for r in participants if r["puuid"] and r["puuid"] != "BOT"]
            self.store.add_players(puuids, depth + 1, self.config.platform)

    def _save_skipped(self, match: dict[str, Any], reason: str) -> None:
        self.store.save_match(match_row(match, "skipped", reason, utc_now()))
        self._processed.add(match["metadata"]["matchId"])
        self.stats.skipped += 1
        log.debug("Skipped %s: %s", match["metadata"]["matchId"], reason)

    async def _static_for(self, match: dict[str, Any]) -> StaticData:
        if self._static is None:
            return StaticData()
        data = await self._static.for_patch(patch_of(match["info"].get("gameVersion")))
        if data.version and data.version not in self._static_versions_saved:
            self.store.save_items(data.items.values())
            self.store.save_champions(data.champions)
            if data.complete:  # else the download is retried later
                self._static_versions_saved.add(data.version)
        return data

    # ---------------------------------------------------------- enrichment

    async def _enrich(self, row: Row, host: str) -> None:
        puuid = row.get("puuid")
        if not puuid or puuid == "BOT":
            return
        try:
            if self.config.rank:
                row.update(await self._rank(puuid, host))
            if self.config.mastery and row.get("champion_id") is not None:
                row.update(await self._mastery(puuid, int(row["champion_id"]), host))
        except AuthenticationError:
            raise
        except RiotApiError as exc:
            log.debug("Enrichment failed for %s...: %s", puuid[:12], exc)

    async def _rank(self, puuid: str, host: str) -> Row:
        # Share one lookup between matches processed concurrently for the same player;
        # later lookups are answered by the SQLite cache.
        key = (puuid, host)
        task = self._rank_tasks.get(key)
        if task is None:
            task = asyncio.ensure_future(self._fetch_rank(puuid, host))
            self._rank_tasks[key] = task
            task.add_done_callback(lambda _: self._rank_tasks.pop(key, None))
        return dict(await task)

    async def _fetch_rank(self, puuid: str, host: str) -> Row:
        cached = self.store.cached_rank(puuid, self.config.rank_max_age)
        if cached is not None:
            entries, fetched_at = cached
            return rank_columns(entries, fetched_at)
        entries = await self.client.league_entries(host, puuid)
        fetched_at = utc_now()
        if host == platform_host(self.config.platform):
            # A player who moved is unranked on the old platform; do not remember that.
            self.store.save_rank(puuid, entries, fetched_at)
        return rank_columns(entries, fetched_at)

    async def _mastery(self, puuid: str, champion_id: int, host: str) -> Row:
        key = (puuid, champion_id, host)
        task = self._mastery_tasks.get(key)
        if task is None:
            task = asyncio.ensure_future(self._fetch_mastery(puuid, champion_id, host))
            self._mastery_tasks[key] = task
            task.add_done_callback(lambda _: self._mastery_tasks.pop(key, None))
        return dict(await task)

    async def _fetch_mastery(self, puuid: str, champion_id: int, host: str) -> Row:
        cached = self.store.cached_mastery(puuid, champion_id, self.config.rank_max_age)
        if cached is not None:
            mastery, _ = cached
            return mastery_columns(mastery)
        mastery = await self.client.champion_mastery(host, puuid, champion_id)
        fetched_at = utc_now()
        if host == platform_host(self.config.platform):  # as for ranks above
            self.store.save_mastery(puuid, champion_id, mastery, fetched_at)
        return mastery_columns(mastery)

    # ------------------------------------------------------------ progress

    async def _progress_loop(self) -> None:
        while True:
            await asyncio.sleep(self._progress_interval_s)
            self._log_progress()

    def _log_progress(self) -> None:
        minutes = max(self.stats.elapsed_s / 60, 1e-9)
        requests = sum(self.client.requests.values())
        throttled = sum(self.client.rate_limited.values())
        log.info(
            "%d/%d matches collected (%.1f/min) | %d skipped | %d failed | %d players crawled, "
            "%d queued | %d requests, %d rate-limited",
            self.stats.collected,
            self.config.max_matches,
            self.stats.collected / minutes,
            self.stats.skipped,
            self.stats.failed,
            self.stats.players,
            self.pending_players(),
            requests,
            throttled,
        )


RANK_AND_MASTERY = (*rank_columns([], ""), *mastery_columns(None))


async def rebuild(store: Store, static: StaticDataProvider | None = None) -> tuple[int, int]:
    """Derive all rows again from the raw JSON kept by ``--keep-raw``, without the Riot API.

    Fills columns and tables added after the data was collected. Rank and mastery are not
    part of the match payload, so their stored values are carried over. Returns the number
    of rebuilt matches and of matches that have no raw JSON.
    """
    saved_versions: set[str] = set()
    match_ids = store.raw_match_ids()
    for match_id in match_ids:
        match, timeline = store.raw_match(match_id)
        data = StaticData()
        if static is not None:
            data = await static.for_patch(patch_of(match["info"].get("gameVersion")))
            if not data.complete:
                raise StaticDataError(
                    "Data Dragon is unavailable, so item and rune names would be lost. Try again "
                    "later, or pass --no-static to rebuild with IDs only."
                )
            if data.version and data.version not in saved_versions:
                store.save_items(data.items.values())
                store.save_champions(data.champions)
                saved_versions.add(data.version)
        participants = participant_rows(match, timeline, data)
        kept = store.stored_values(match_id, RANK_AND_MASTERY)
        for row in participants:
            row.update(kept.get(row["participant_id"], {}))
        status = store.match_status(match_id)
        store.save_match(
            match_row(match, "collected", None, status[1] if status else utc_now()),
            participants,
            team_rows(match, timeline, data),
            minute_rows(match, timeline),
        )
    return len(match_ids), int(store.summary()["matches_collected"]) - len(match_ids)
