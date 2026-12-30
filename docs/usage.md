# Command reference

Every command accepts `--db` (default `data/lol.sqlite3`, for `demo` `data/demo.sqlite3`).
`--log-level DEBUG|INFO|WARNING|ERROR` goes before the command name.

## `collect`

```text
lol-collector collect -p PLATFORM [seeds] [filters] [options]
```

| Option | Default | Description |
|---|---|---|
| `-p, --platform` | required | Platform to crawl: `EUW1`, `EUN1`, `NA1`, `KR`, `BR1`, ... |
| `-s, --seed` | | Starting player as `Name#TAG` or PUUID. Repeatable. |
| `--seed-ladder` | | Random players from a ranked tier: `CHALLENGER`, `GRANDMASTER`, `MASTER`, or `TIER[:DIVISION]` such as `DIAMOND:II`. Repeatable. |
| `--ladder-size` | 25 | Players taken from each `--seed-ladder` tier. |
| `-q, --queue` | `ranked-solo` | `ranked-solo`, `ranked-flex`, `draft`, `swiftplay`, `aram`, `arena` (queue 1700), `clash`, a numeric queue ID, or `any`. Repeatable. |
| `--since`, `--until` | | Only games started in this UTC date range (`YYYY-MM-DD`). |
| `-n, --max-matches` | 1000 | Stop after this many new matches. |
| `--matches-per-player` | 20 | Match history depth requested per player (per queue when several are selected). |
| `--max-depth` | unlimited | `0` collects only the seeds' own games. |
| `--min-duration` | 300 | Skip games shorter than this many seconds. Remakes are always skipped. |
| `--concurrency` | 8 | Matches processed in parallel. |
| `--no-timeline` | | Skip timelines: one request less per match, but no laning-phase, final-stat, `dragon_soul` and team `gold_diff_at_15` columns, an empty `minutes` table and no win chance model. |
| `--no-rank`, `--no-mastery` | | Skip ranked and mastery lookups (the most request-hungry part). |
| `--no-static` | | Do not download Data Dragon files. Item, rune and spell names become placeholders such as `Item 3031`, and the Items sheet is left empty; champion and queue names still come from the match data. |
| `--keep-raw` | | Also store compressed raw match and timeline JSON, which `rebuild` can use later. |
| `--db` | `data/lol.sqlite3` | Database file. Accepted by every command. |

Examples:

```bash
# Your own last 100 games in every queue, nobody else's
lol-collector collect -p EUN1 -s "YourName#EUNE" -q any --max-depth 0 --matches-per-player 100

# A high-elo dataset for one month, seeded from the ladder
lol-collector collect -p EUW1 --seed-ladder CHALLENGER --seed-ladder GRANDMASTER \
    --since 2026-09-01 --until 2026-10-01 -n 5000

# No rank or mastery lookups: about ten times fewer requests per match
lol-collector collect -p NA1 --seed-ladder EMERALD:I --no-rank --no-mastery -n 2000

# Continue the crawl stored in the database
lol-collector collect -p EUW1
```

Rerunning `collect` with seeds re-queues those players and fetches their newest
games, which makes it suitable for tracking one account over time.

## `report`

```bash
lol-collector report [--player "Name#TAG"] [--patch 26.24] [--queue ranked-solo] [--min-games 10] [-o report.html]
```

Writes `reports/lol-report-<date>.html`. `--format xlsx`, or an output name that ends in
`.xlsx`, builds the workbook instead. `--patch` takes the number Riot announces (26.24) or
the one in the data (16.24). Champions and matchups with fewer than `--min-games` games are
left out, since a 70% win rate over five games says very little.

The HTML report is one file that works offline. The workbook has these sheets:

| Sheet | Contents |
|---|---|
| Overview | Matches, players, game length, blue side win rate, games per patch, players by tier. |
| Player | With `--player`: averages, rolling win rate, champion pool, last 20 games. |
| Champions | Games, pick, ban and win rate with a 95% Wilson interval, KDA, CS, gold, damage, vision, gold difference at 15:00. |
| Matchups | Champion against the enemy in the same role. |
| Roles | Averages per assigned role. |
| Objectives | Win rate of the team that took each first objective, more Void Grubs or dragons, a dragon soul, or a gold lead at 15:00. |
| Leads | Win rate by minute and size of the gold lead, and the 15:00 model. |
| Items | Completed items in final inventories. Needs Data Dragon item data. Arena games are left out. |
| Data | The latest participant rows (`--max-data-rows`, default 20,000; `0` leaves it out). |
| Glossary | Every column with its type and meaning. |

XlsxWriter keeps the workbook in memory. With 100,000 participant rows and the default cap,
version 2.0 took about 25 seconds and 1 GB. Use `export` for the complete data.

## `export`

```bash
lol-collector export --format csv|parquet [--tables participants teams minutes matches] [-o data/export]
```

Exports `participants` and `teams` unless `--tables` says otherwise. Parquet needs
`pip install -e ".[parquet]"`.

## `demo`

```bash
lol-collector demo [-n 2000]
```

Simulates matches and stores them the way collected ones are stored. The same number of
matches always gives the same data. It never writes into an existing database.

## `rebuild`

```bash
lol-collector rebuild
```

Derives all rows again from the JSON kept by `--keep-raw`, which fills columns and tables
added by a newer version without another download.

## `info`

Prints collected and skipped matches, players crawled and queued, dates, patches and queues.

## Throughput

Riot enforces limits per API key and per routing value, so match data
(`europe`, `americas`, ...) and player lookups (`euw1`, `na1`, ...) have separate
budgets. A development key allows 20 requests per second and 100 per two minutes
on each routing value.

Each match costs one match and one timeline request on the regional routing value,
plus up to ten rank and ten mastery lookups on the platform. Each crawled player
costs one more regional request for the match list (one per queue).

| Mode | Bottleneck | Approximate speed with a development key |
|---|---|---|
| Default | up to 20 platform requests per match | 2-3 matches per minute |
| `--no-rank --no-mastery` | 2 regional requests per match plus match lists | 15-20 matches per minute |
| `--no-rank --no-mastery --no-timeline` | 1 regional request per match plus match lists | 25-35 matches per minute |

The figures are estimates from these request counts and the 50 requests per minute
a development key allows on each routing value; match-list overhead depends on how
many of a player's games are already stored. Ranked lookups are cached for 24 hours, so throughput improves as the
crawl revisits players. Larger datasets call for a personal or production key,
which the collector picks up from the response headers.

## Migrating from the 2025 scripts

`riot_api_client.py` and `solo_duo_data_s15.py` were replaced by the
`lol-collector` command. The Season 15 Solo/Duo script corresponds to:

```bash
lol-collector collect -p EUN1 -s "Name#TAG" -q ranked-solo --since 2025-01-09 -n 20000
lol-collector export --format csv
```

Notable column changes: `summoner_name` is now `riot_id`; `start_utc` is
`game_start_utc`; `duration` is `game_duration_s`; `solo_rank` and `flex_rank` are
`solo_division` and `flex_division`; `kda_ratio` is `kda`; `damage_to_champ` is
`damage_to_champions`; item columns hold item IDs, with names in `items`; missing
values are empty instead of `0` or `N/A` (empty item slots stay `0`).
