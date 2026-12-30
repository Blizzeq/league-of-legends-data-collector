# League of Legends Data Collector

[![CI](https://github.com/Blizzeq/league-of-legends-data-collector/actions/workflows/ci.yml/badge.svg)](https://github.com/Blizzeq/league-of-legends-data-collector/actions/workflows/ci.yml)

Give it a player name and a Riot API key. It crawls match histories into SQLite, then builds
an interactive report that answers questions such as how safe a 2,000 gold lead is at minute 15.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/win-chance-dark.png">
  <img alt="Report page with a chart of blue side's chance to win by game minute and gold lead" src="docs/images/win-chance-light.png">
</picture>

*All screenshots show simulated matches from `lol-collector demo`, not real statistics.*

## Try it without an API key

```bash
git clone https://github.com/Blizzeq/league-of-legends-data-collector.git
cd league-of-legends-data-collector
python3 -m venv .venv && source .venv/bin/activate
pip install -e .

lol-collector demo
lol-collector report --db data/demo.sqlite3 --player "Demo Player#DEMO"
```

This simulates 2,000 matches in a few seconds and writes an HTML file to `reports/`. Python
3.11 or newer is required.

## Use it on real games

Get a key from the [Riot Developer Portal](https://developer.riotgames.com/) and put it in
`.env` (copy `.env.example`). Development keys expire after 24 hours.

```bash
# 500 Ranked Solo/Duo games on EUW, starting from one player
lol-collector collect --platform EUW1 --seed "YourName#EUW" --max-matches 500

# The report, with a section about that player
lol-collector report --player "YourName#EUW"

# Tables for pandas, R or Power BI
lol-collector export --format csv
```

Stop the crawl whenever you like. The next `collect` without a seed continues where it
stopped. All options are in the [command reference](docs/usage.md).

## The report

**Win chance.** A logistic model fitted to every minute of every game turns the clock and
the gold difference into a probability. Next to it are the plain counts, so you can see
where the model and the data disagree, and a second model of the state at 15:00 that
separates the effect of gold from turrets, dragons, Void Grubs and kills. It is scored on
matches it has not seen.

![Calibration chart and model scores](docs/images/model.png)

**Champions and matchups.** Tables sort and filter in the browser. Each win rate carries a
95% interval, and the default order uses its lower end, so a champion with six lucky games
does not lead the list.

![Champion table with confidence intervals](docs/images/champions.png)

**One player.** Form over the last ten games, champion pool compared with everyone else in
the data, and recent games with the gold difference against the lane opponent.

![Player section](docs/images/player.png)

The page is a single file with no external requests. `--format xlsx` builds an Excel workbook
with the same analyses, native charts and the raw rows.

## How it works

```mermaid
flowchart LR
    seeds[Seed players] --> queue[(Player queue)]
    queue --> ids[Match list]
    ids --> match[Match and timeline]
    match --> rows[Flat rows]
    rows --> db[(SQLite)]
    match -- everyone in the game --> queue
    db --> html[HTML report]
    db --> xlsx[Excel]
    db --> export[CSV, Parquet]
```

- The crawl is breadth-first and its queue lives in the database. A match is written in one
  transaction, and a player counts as done only when all of their matches are stored.
- Rate limits come from Riot's response headers, per routing value, including the usage Riot
  reports. Any key type works without configuration.
- Riot answers 403 for a dead key and also for matches it withholds. The client repeats its
  last successful request to tell them apart, so one hidden match does not end a crawl.
- The logistic regression is about 25 lines of NumPy, tested against known coefficients.
- The tests run against a fake Riot API on localhost and need no key or network.

## The data

| Table | One row per | Columns |
|---|---|---|
| `participants` | player and game | 113 |
| `teams` | team and game | 34 |
| `minutes` | game and minute | 20 |
| `matches` | processed match, including skipped ones and why | 9 |

The [data dictionary](docs/data-dictionary.md) describes every column. Things to know before
drawing conclusions:

- The sample is not random. A crawl stays close to the rank of its seeds. Seeding from
  several tiers (`--seed-ladder EMERALD --seed-ladder GOLD`) helps.
- Rank and mastery are read when the match is collected, not when it was played.
- Objective and item win rates are correlations. Teams that are ahead take more of both.
- The model's intervals treat matches as independent, although the same players appear in
  many of them. Read them as a lower bound on the uncertainty.
- PUUIDs are encrypted per Riot application. A key from another application needs a new
  database.

## Riot API status

Checked against the public documentation in December 2026:

- Riot announces patches as 26.x while `gameVersion` still says 16.x. `--patch` accepts both.
- Since patch 26.1 a bot laner's boots sit in a separate role quest slot
  (`roleBoundItem`). They are part of the item statistics.
- ARAM: Mayhem matches are [not available](https://github.com/RiotGames/developer-relations/issues/1204)
  through match-v5. They are recorded as skipped with the reason `forbidden`.
- Arena is stored by subteam with placements. Its items are left out of the win rates because
  [Riot's policy](https://developer.riotgames.com/docs/lol) does not allow publishing them.
- PH2 and TH2 were merged into SG2.
- Riot has [announced](https://developer.riotgames.com/devrel-update-december-2026.html)
  endpoint changes for development and personal keys in 2027.

## Development

```bash
pip install -e ".[dev]"
pytest
ruff check src tests && black --check src tests && mypy src
```

Release notes are in the [changelog](CHANGELOG.md).

## Legal

Released under the [MIT License](LICENSE). The report embeds the Barlow typeface under the
[SIL Open Font License](src/lol_collector/report/assets/Barlow-OFL.txt).

League of Legends Data Collector isn't endorsed by Riot Games and doesn't reflect the
views or opinions of Riot Games or anyone officially involved in producing or
managing Riot Games properties. Riot Games, and all associated properties are
trademarks or registered trademarks of Riot Games, Inc.
