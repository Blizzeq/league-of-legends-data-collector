# Changelog

## 2.1.0 - 2026-12-30

### Added

- Interactive HTML report, now the default of `report`. `--format xlsx` builds the workbook.
- Win chance by minute and gold lead, and a cross-validated model of the state at 15:00. The
  workbook has a new Leads sheet.
- `minutes` table with gold, CS, XP, kills, turrets and monsters at every full minute.
- `demo` command that simulates matches, to try everything without an API key.
- `rebuild` command that derives all rows again from the JSON stored by `--keep-raw`.
- Columns for the role quest item, Arena subteam and placement, surrenders, role preferences
  and damage to epic monsters.
- `--patch` accepts the announced number (26.24) as well as the one in the data (16.24).

### Changed

- Players are queued per platform, so one database can hold crawls of several servers.
- Arena shares are computed within the subteam, and Arena games have no side or team rows.
- Ban rates use only matches with a ban phase. Objective win rates use only Summoner's Rift.
- PH2 and TH2 are rejected with a pointer to SG2, which replaced them.

### Fixed

- `report` failed with `ArrowNotImplementedError` when pyarrow was installed.
- One match that Riot withholds (HTTP 403) was taken for a dead key and ended the crawl.
- A match that kept failing could make `collect` loop forever, and a database error could
  make it hang.
- Matches skipped by one run's filters were never reconsidered by a run with wider filters,
  and a deeper `--max-depth` did not continue from stored matches.
- Rate limits were exceeded right after a restart, because usage reported by Riot was ignored.
- An incomplete Data Dragon download left the item table empty after a later retry succeeded.
- Mastery of a player who changed servers could be read from the old server.
- Aborted games were stored as normal ones, and null timeline fields broke the transform.
- `.env` values in quotes followed by a comment were read with the quotes.
- An interrupted export could leave a truncated file in place of a good one.
- Player names that look like formulas were written to Excel as formulas.

## 2.0.0 - 2026-10-12

Rewrite of the 2025 scripts as an installable package with a command-line interface.

### Added

- `lol-collector` command with `collect`, `export`, `report` and `info` subcommands.
- Seeding by Riot ID (`Name#TAG`) through account-v1, and random seeding from a
  ranked tier (`--seed-ladder`).
- Queue presets and date filters passed to the match list endpoint, one request per
  queue.
- SQLite storage with a persistent crawl frontier: a stopped, failed or interrupted
  run resumes without losing queued matches.
- Team table with objectives (including Void Grubs and Atakhan), first-objective
  flags, dragon soul, gold difference at 15:00 and bans.
- Laning-phase columns from the timeline: gold, CS and XP at 10:00 and 15:00 and the
  differences to the lane opponent.
- Damage and gold shares, kill participation, per-minute rates, runes, summoner
  spells and item names from Data Dragon, cached per patch.
- Excel report with an overview dashboard, champion, matchup, role, objective and item
  sheets, an optional player profile, the raw data and a glossary.
- CSV and Parquet export, a generated data dictionary, a test suite against a local
  fake Riot API, and CI.

### Changed

- Rate limits are read from `X-App-Rate-Limit` and `X-Method-Rate-Limit` and enforced
  per routing value, instead of fixed local limits.
- Ranked data comes from `league-v4/entries/by-puuid` and is cached for 24 hours;
  champion mastery is fetched on the player's own platform.
- Riot ID replaces the retired summoner name. Missing values are stored as empty
  instead of `0` or `N/A`; empty item slots remain `0`.
- Data is committed per match instead of rewriting a growing CSV every 50 rows.

### Fixed

- `riot_api_client.py` referenced an undefined `puuid` variable when fetching ranks.
- `solo_duo_data_s15.py` created a new rate limiter on every rank and mastery call,
  so those requests were not rate limited.
- Champion mastery was always requested from the EUN1 host regardless of the
  player's platform.
- An expired or invalid key (401/403) no longer leaves the crawler running; it stops
  with an explanation.

### Removed

- `riot_api_client.py` and `solo_duo_data_s15.py`, including the API keys that were
  hard-coded in the latter.
