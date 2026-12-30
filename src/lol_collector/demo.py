"""Synthetic matches for trying the exports and reports without an API key.

The generator writes match-v5 shaped payloads and sends them through the same
transformation and storage code as real matches. Games follow a simple model: a lead that
drifts with champion strength and snowballs a little, with objectives and kills going more
often to the side that is ahead. The numbers look plausible but say nothing about the
real game, so every match carries the platform ``DEMO``.
"""

from __future__ import annotations

import math
import random
from datetime import UTC, datetime
from typing import Any

from .static_data import Item, StaticData
from .storage import Store, utc_now
from .transform import (
    Json,
    mastery_columns,
    match_row,
    minute_rows,
    participant_rows,
    rank_columns,
    team_rows,
)

PLATFORM = "DEMO"
DEMO_PLAYER = "Demo Player#DEMO"
FIRST_GAME = datetime(2026, 11, 10, tzinfo=UTC)
PATCHES = (("16.22", 14), ("16.23", 28), ("16.24", 45))  # patch, last day after FIRST_GAME
ROLES = ("TOP", "JUNGLE", "MIDDLE", "BOTTOM", "UTILITY")

# champion ID, name, damage type
CHAMPIONS: dict[str, tuple[tuple[int, str, str], ...]] = {
    "TOP": (
        (266, "Aatrox", "ad"), (799, "Ambessa", "ad"), (122, "Darius", "ad"),
        (114, "Fiora", "ad"), (86, "Garen", "ad"), (24, "Jax", "ad"), (897, "K'Sante", "tank"),
        (54, "Malphite", "tank"), (82, "Mordekaiser", "ap"), (516, "Ornn", "tank"),
        (58, "Renekton", "ad"), (98, "Shen", "tank"),
    ),
    "JUNGLE": (
        (245, "Ekko", "ap"), (120, "Hecarim", "ad"), (59, "Jarvan IV", "ad"),
        (121, "Kha'Zix", "ad"), (64, "Lee Sin", "ad"), (876, "Lillia", "ap"),
        (56, "Nocturne", "ad"), (113, "Sejuani", "tank"), (254, "Vi", "ad"),
        (234, "Viego", "ad"), (5, "Xin Zhao", "ad"), (154, "Zac", "tank"),
    ),
    "MIDDLE": (
        (103, "Ahri", "ap"), (84, "Akali", "ap"), (893, "Aurora", "ap"), (268, "Azir", "ap"),
        (910, "Hwei", "ap"), (7, "LeBlanc", "ap"), (61, "Orianna", "ap"), (517, "Sylas", "ap"),
        (134, "Syndra", "ap"), (112, "Viktor", "ap"), (157, "Yasuo", "ad"), (238, "Zed", "ad"),
    ),
    "BOTTOM": (
        (523, "Aphelios", "crit"), (22, "Ashe", "crit"), (51, "Caitlyn", "crit"),
        (81, "Ezreal", "ad"), (202, "Jhin", "crit"), (222, "Jinx", "crit"),
        (145, "Kai'Sa", "crit"), (236, "Lucian", "crit"), (21, "Miss Fortune", "crit"),
        (110, "Varus", "ad"), (67, "Vayne", "crit"), (498, "Xayah", "crit"),
    ),
    "UTILITY": (
        (12, "Alistar", "sup"), (432, "Bard", "sup"), (201, "Braum", "sup"),
        (43, "Karma", "sup"), (89, "Leona", "sup"), (117, "Lulu", "sup"), (902, "Milio", "sup"),
        (267, "Nami", "sup"), (111, "Nautilus", "sup"), (497, "Rakan", "sup"),
        (526, "Rell", "sup"), (412, "Thresh", "sup"),
    ),
}  # fmt: skip
ITEMS: dict[str, tuple[tuple[int, str, int], ...]] = {
    "ad": ((3071, "Black Cleaver", 3000), (3053, "Sterak's Gage", 3200),
           (6333, "Death's Dance", 3300), (6610, "Sundered Sky", 3100),
           (3078, "Trinity Force", 3333), (6694, "Serylda's Grudge", 3000)),
    "ap": ((3089, "Rabadon's Deathcap", 3500), (3157, "Zhonya's Hourglass", 3250),
           (4645, "Shadowflame", 3200), (3135, "Void Staff", 3000),
           (6655, "Luden's Echo", 2750), (3040, "Seraph's Embrace", 2900)),
    "crit": ((3031, "Infinity Edge", 3500), (6676, "The Collector", 3000),
             (3036, "Lord Dominik's Regards", 3300), (3072, "Bloodthirster", 3400),
             (3094, "Rapid Firecannon", 2650), (6672, "Kraken Slayer", 3000)),
    "tank": ((3068, "Sunfire Aegis", 2800), (3075, "Thornmail", 2450),
             (6665, "Jak'Sho, The Protean", 3200), (3065, "Spirit Visage", 2700),
             (2502, "Unending Despair", 2800), (3084, "Heartsteel", 3000)),
    "sup": ((3190, "Locket of the Iron Solari", 2200), (3107, "Redemption", 2300),
            (3109, "Knight's Vow", 2300), (3222, "Mikael's Blessing", 2300),
            (3504, "Ardent Censer", 2200), (2065, "Shurelya's Battlesong", 2200)),
}  # fmt: skip
BOOTS = {
    "ad": (3047, "Plated Steelcaps", 1200),
    "ap": (3020, "Sorcerer's Shoes", 1100),
    "crit": (3006, "Berserker's Greaves", 1100),
    "tank": (3111, "Mercury's Treads", 1250),
    "sup": (3158, "Ionian Boots of Lucidity", 900),
}
RUNES = {
    "ad": (8010, "Conqueror", 8000, 8400),
    "ap": (8112, "Electrocute", 8100, 8200),
    "crit": (8008, "Lethal Tempo", 8000, 8100),
    "tank": (8437, "Grasp of the Undying", 8400, 8000),
    "sup": (8465, "Guardian", 8400, 8300),
}
STYLES = {
    8000: "Precision", 8100: "Domination", 8200: "Sorcery", 8300: "Inspiration", 8400: "Resolve",
}  # fmt: skip
SPELLS = {4: "Flash", 7: "Heal", 11: "Smite", 12: "Teleport", 14: "Ignite", 3: "Exhaust"}
SECOND_SPELL = {"TOP": 12, "JUNGLE": 11, "MIDDLE": 14, "BOTTOM": 7, "UTILITY": 3}

# Shares of the team total, by role in ROLES order.
GOLD_SHARE = (0.215, 0.205, 0.215, 0.225, 0.14)
XP_SHARE = (0.225, 0.2, 0.225, 0.19, 0.16)
KILL_SHARE = (0.2, 0.22, 0.24, 0.27, 0.07)
DEATH_SHARE = (0.21, 0.19, 0.19, 0.18, 0.23)
DAMAGE_SHARE = (0.22, 0.17, 0.25, 0.27, 0.09)
CS_PER_MINUTE = (7.1, 5.9, 7.3, 7.9, 1.1)
VISION_PER_MINUTE = (0.8, 1.1, 0.8, 0.7, 2.3)

TIERS = (
    ("SILVER", 8), ("GOLD", 18), ("PLATINUM", 26), ("EMERALD", 28), ("DIAMOND", 15), ("MASTER", 5),
)  # fmt: skip


def static_data() -> StaticData:
    items = {
        item_id: Item(item_id, name, gold, completed=True)
        for item_id, name, gold in [i for pool in ITEMS.values() for i in pool] + [*BOOTS.values()]
    }
    return StaticData(
        version="16.24.1",
        champions={cid: name for pool in CHAMPIONS.values() for cid, name, _ in pool},
        items=items,
        summoner_spells=dict(SPELLS),
        runes={**STYLES, **{rune: name for rune, name, _, _ in RUNES.values()}},
    )


class _Game:
    """One simulated match, minute by minute. Leads are blue minus red."""

    def __init__(self, rng: random.Random, edge: float) -> None:
        self.rng = rng
        self.edge = edge
        self.frames: list[tuple[float, float]] = [(0.0, 0.0)]  # gold lead, experience lead
        self.events: list[list[Json]] = [[]]
        self.kills = {100: 0, 200: 0}
        self.towers = {100: 0, 200: 0}
        self.dragons = {100: 0, 200: 0}
        self.other = {
            (m, t): 0 for m in ("BARON_NASHOR", "RIFTHERALD", "HORDE") for t in (100, 200)
        }
        self.first: dict[str, int] = {}
        self.soul: int | None = None
        self.winner = self._play()

    def _side(self, lead: float, sharpness: float) -> int:
        """The side that takes the next objective; more often the one ahead."""
        return 100 if self.rng.random() < 1 / (1 + math.exp(-lead * sharpness)) else 200

    def _add(self, event: Json, minute: int) -> None:
        self.events[-1].append(
            {**event, "timestamp": minute * 60_000 - self.rng.randint(1, 59_000)}
        )

    def _monster(self, kind: str, side: int, minute: int) -> None:
        self.first.setdefault(kind, side)
        self._add({"type": "ELITE_MONSTER_KILL", "monsterType": kind, "killerTeamId": side}, minute)

    def _play(self) -> int:
        rng = self.rng
        gold = xp = 0.0
        minute = 0
        while True:
            minute += 1
            self.events.append([])
            gold += rng.gauss(self.edge * 45 + gold * 0.012, 210 + minute * 11)
            xp = xp * 0.93 + gold * 0.065 + rng.gauss(0, 130)
            for _ in range(_poisson(rng, 1.1 if minute < 14 else 2.2)):
                side = self._side(gold, 0.00022)
                self.first.setdefault("kill", side)
                self.kills[side] += 1
                gold += 160 if side == 100 else -160
                killer = rng.choices(range(1, 6), KILL_SHARE)[0] + (0 if side == 100 else 5)
                self._add({"type": "CHAMPION_KILL", "killerId": killer}, minute)
            if minute > 8 and rng.random() < 0.2 + minute * 0.014:
                side = self._side(gold, 0.0004)
                if self.towers[side] < 11:
                    self.first.setdefault("tower", side)
                    self.towers[side] += 1
                    gold += 250 if side == 100 else -250
                    self._add({"type": "BUILDING_KILL", "buildingType": "TOWER_BUILDING",
                               "teamId": 300 - side}, minute)  # fmt: skip
            if minute >= 6 and minute % 5 == 1 and self.soul is None:
                side = self._side(gold, 0.0002)
                self.dragons[side] += 1
                self._monster("DRAGON", side, minute)
                if self.dragons[side] == 4:
                    self.soul = side
                    self._add({"type": "DRAGON_SOUL_GIVEN", "teamId": side,
                               "name": rng.choice(["Infernal", "Ocean", "Mountain", "Cloud",
                                                   "Hextech", "Chemtech"])}, minute)  # fmt: skip
            if minute == 9:
                for _ in range(3):
                    side = self._side(gold, 0.0002)
                    self.other["HORDE", side] += 1
                    self._monster("HORDE", side, minute)
            if minute == 16:
                side = self._side(gold, 0.0002)
                self.other["RIFTHERALD", side] += 1
                self._monster("RIFTHERALD", side, minute)
            if minute in (23, 30, 37):
                side = self._side(gold, 0.0003)
                self.other["BARON_NASHOR", side] += 1
                gold += 1_200 if side == 100 else -1_200
                self._monster("BARON_NASHOR", side, minute)
            self.frames.append((gold, xp))
            decided = max(0.0, minute - 19) * 0.011 + (abs(gold) / 90_000 if minute > 17 else 0)
            if rng.random() < decided or minute == 50:
                return self._side(gold, 0.00038)


def _poisson(rng: random.Random, mean: float) -> int:
    limit, product, count = math.exp(-mean), rng.random(), 0
    while product > limit:
        product *= rng.random()
        count += 1
    return count


def _split(rng: random.Random, total: float, shares: tuple[float, ...], spread: float) -> list[int]:
    """Divide ``total`` between five players around the usual shares of their roles."""
    weights = [s * max(rng.gauss(1, spread), 0.2) for s in shares]
    return [round(total * w / sum(weights)) for w in weights]


def _deal(rng: random.Random, count: int, shares: tuple[float, ...]) -> list[int]:
    dealt = [0] * 5
    for index in rng.choices(range(5), shares, k=count):
        dealt[index] += 1
    return dealt


class DemoWorld:
    """Players and champions with fixed strengths, and the matches they play."""

    def __init__(self, seed: int = 26, players: int = 600) -> None:
        self.rng = rng = random.Random(seed)
        self.strength = {
            cid: rng.gauss(0, 0.32) for pool in CHAMPIONS.values() for cid, _, _ in pool
        }
        self.popularity = {
            cid: rng.lognormvariate(0, 0.6) for pool in CHAMPIONS.values() for cid, _, _ in pool
        }
        self.players = []
        for number in range(1, players + 1):
            tier = rng.choices([t for t, _ in TIERS], [w for _, w in TIERS])[0]
            wins = rng.randint(20, 180)
            self.players.append(
                {
                    "puuid": f"demo-{number:04d}".ljust(78, "0"),
                    "name": f"Summoner {number}",
                    "level": rng.randint(40, 700),
                    "rank": {
                        "queueType": "RANKED_SOLO_5x5", "tier": tier,
                        "rank": rng.choice(["I", "II", "III", "IV"]),
                        "leaguePoints": rng.randint(0, 99), "wins": wins,
                        "losses": max(10, round(wins * rng.uniform(0.85, 1.15))),
                    },
                }
            )  # fmt: skip
        self.players[0]["name"] = DEMO_PLAYER.partition("#")[0]

    def _pick(self, role: str, taken: set[int]) -> tuple[int, str, str]:
        pool = [c for c in CHAMPIONS[role] if c[0] not in taken]
        return self.rng.choices(pool, [self.popularity[c[0]] for c in pool])[0]

    def match(self, number: int, total: int) -> tuple[Json, Json, list[dict[str, Any]]]:
        """A match, its timeline and the ten players in slot order."""
        rng = self.rng
        day = (number + rng.random()) / total * PATCHES[-1][1]
        patch = next(p for p, last in PATCHES if day <= last)
        start_ms = int((FIRST_GAME.timestamp() + day * 86_400) * 1000)

        members = rng.sample(self.players[1:], 10)
        featured = number % 12 == 0
        if featured:
            members[2 if rng.random() < 0.5 else 7] = self.players[0]
        taken: set[int] = set()
        picks = []
        for slot in range(10):
            pick = self._pick(ROLES[slot % 5], taken)
            if members[slot] is self.players[0] and rng.random() < 0.7:
                favourites = [c for c in CHAMPIONS["MIDDLE"] if c[1] in ("Ahri", "Viktor", "Hwei")]
                pick = rng.choice([c for c in favourites if c[0] not in taken] or [pick])
            taken.add(pick[0])
            picks.append(pick)
        edge = 0.12 + sum(self.strength[c[0]] * (1 if i < 5 else -1) for i, c in enumerate(picks))
        for slot, member in enumerate(members):
            if member is self.players[0]:
                edge += 0.5 if slot < 5 else -0.5
        game = _Game(rng, edge)
        duration = (len(game.frames) - 1) * 60 + rng.randint(4, 55)
        match_id = f"{PLATFORM}_{number + 1:06d}"
        match = self._match_payload(match_id, patch, start_ms, duration, game, picks, members)
        return match, self._timeline_payload(match_id, duration, game, match), members

    def _match_payload(
        self, match_id: str, patch: str, start_ms: int, duration: int, game: _Game,
        picks: list[tuple[int, str, str]], members: list[dict[str, Any]],
    ) -> Json:  # fmt: skip
        rng = self.rng
        length = duration / 60
        gold_lead = game.frames[-1][0]
        surrender = rng.random() < 0.22
        participants: list[Json] = []
        teams: list[Json] = []
        # The side that opens the base first nearly always wins; long games can turn around.
        turned = duration > 30 * 60 and rng.random() < 0.25
        first_inhibitor = 300 - game.winner if turned else game.winner
        for side in (100, 200):
            offset = 0 if side == 100 else 5
            lead = gold_lead if side == 100 else -gold_lead
            gold = _split(rng, 1_900 * length + 2_500 + lead / 2, GOLD_SHARE, 0.09)
            damage = _split(rng, (620 * length + lead * 0.25) * 5, DAMAGE_SHARE, 0.2)
            deaths = _deal(rng, game.kills[300 - side], DEATH_SHARE)
            kills = [0] * 5
            for minute_events in game.events:
                for event in minute_events:
                    slot = event.get("killerId", 0) - 1 - offset
                    if event["type"] == "CHAMPION_KILL" and 0 <= slot < 5:
                        kills[slot] += 1
            win = game.winner == side
            for i, role in enumerate(ROLES):
                cid, name, kind = picks[offset + i]
                member = members[offset + i]
                cs = round(CS_PER_MINUTE[i] * length * rng.gauss(1, 0.12))
                help_rate = 0.62 if role == "UTILITY" else 0.42
                assists = sum(rng.random() < help_rate for _ in range(game.kills[side] - kills[i]))
                count = min(5, max(1, int((gold[i] - 1_500) / 3_000)))
                build = [BOOTS[kind][0], *[x[0] for x in rng.sample(ITEMS[kind], count)]]
                # Bot laners keep their boots in the role quest slot once the quest is done.
                quest_slot = build.pop(0) if role == "BOTTOM" and length > 18 else 0
                build += [0] * (6 - len(build))
                rune, _, primary, secondary = RUNES[kind]
                magic = 0.85 if kind in ("ap", "sup") else 0.12
                participants.append(
                    {
                        "participantId": offset + i + 1,
                        "puuid": member["puuid"],
                        "riotIdGameName": member["name"],
                        "riotIdTagline": "DEMO",
                        "summonerLevel": member["level"],
                        "teamId": side,
                        "win": win,
                        "gameEndedInSurrender": surrender,
                        "teamPosition": role,
                        "championId": cid,
                        "championName": name,
                        "champLevel": min(20 if role == "TOP" else 18, round(5 + length * 0.4)),
                        "kills": kills[i],
                        "deaths": deaths[i],
                        "assists": assists,
                        "largestMultiKill": min(kills[i], rng.choice([1, 1, 2, 2, 3])),
                        "pentaKills": 0,
                        "firstBloodKill": False,
                        "totalTimeSpentDead": deaths[i] * rng.randint(18, 34),
                        "totalMinionsKilled": 0 if role == "JUNGLE" else cs,
                        "neutralMinionsKilled": cs if role == "JUNGLE" else 0,
                        "goldEarned": gold[i],
                        "totalDamageDealtToChampions": damage[i],
                        "physicalDamageDealtToChampions": round(damage[i] * (0.95 - magic)),
                        "magicDamageDealtToChampions": round(damage[i] * magic),
                        "trueDamageDealtToChampions": round(damage[i] * 0.05),
                        "totalDamageTaken": round(length * rng.uniform(550, 1_100)),
                        "damageSelfMitigated": round(length * rng.uniform(400, 1_400)),
                        "damageDealtToBuildings": round(rng.uniform(0, 900) * game.towers[side]),
                        "damageDealtToObjectives": round(rng.uniform(100, 900) * length),
                        "damageDealtToEpicMonsters": round(rng.uniform(20, 500) * length),
                        "visionScore": round(VISION_PER_MINUTE[i] * length * rng.gauss(1, 0.2)),
                        "wardsPlaced": round(length * (1 if role == "UTILITY" else 0.35)),
                        "wardsKilled": round(length * rng.uniform(0.05, 0.3)),
                        "visionWardsBoughtInGame": rng.randint(0, 5),
                        "turretTakedowns": rng.randint(0, game.towers[side]),
                        "summoner1Id": 4,
                        "summoner2Id": SECOND_SPELL[role],
                        "perks": {
                            "styles": [
                                {"description": "primaryStyle", "style": primary,
                                 "selections": [{"perk": rune}]},
                                {"description": "subStyle", "style": secondary, "selections": []},
                            ]
                        },
                        **{f"item{n}": item for n, item in enumerate([*build, 3340])},
                        "roleBoundItem": quest_slot,
                        "challenges": {"soloKills": min(kills[i], rng.choice([0, 0, 1, 1, 2]))},
                    }
                )  # fmt: skip

            def objective(key: str, kills: int, side: int = side) -> Json:
                return {"first": game.first.get(key) == side, "kills": kills}

            teams.append(
                {
                    "teamId": side,
                    "win": win,
                    "bans": self._bans({c[0] for c in picks}, offset),
                    "objectives": {
                        "champion": objective("kill", game.kills[side]),
                        "tower": objective("tower", game.towers[side]),
                        "inhibitor": {
                            "first": side == first_inhibitor,
                            "kills": max(int(side == first_inhibitor), game.towers[side] - 7),
                        },
                        "dragon": objective("DRAGON", game.dragons[side]),
                        "baron": objective("BARON_NASHOR", game.other["BARON_NASHOR", side]),
                        "riftHerald": objective("RIFTHERALD", game.other["RIFTHERALD", side]),
                        "horde": objective("HORDE", game.other["HORDE", side]),
                    },
                }
            )
        return {
            "metadata": {"matchId": match_id},
            "info": {
                "gameStartTimestamp": start_ms, "gameEndTimestamp": start_ms + duration * 1000,
                "gameDuration": duration, "gameVersion": f"{patch}.1.1", "mapId": 11,
                "platformId": PLATFORM, "queueId": 420, "participants": participants,
                "teams": teams,
            },
        }  # fmt: skip

    def _bans(self, picked: set[int], offset: int) -> list[Json]:
        ids = [cid for cid in self.popularity if cid not in picked]
        weights = [self.popularity[c] * math.exp(self.strength[c] * 2) for c in ids]
        return [
            {"championId": cid, "pickTurn": offset + turn}
            for turn, cid in enumerate(self.rng.choices(ids, weights, k=5), start=1)
        ]

    def _timeline_payload(self, match_id: str, duration: int, game: _Game, match: Json) -> Json:
        rng = self.rng
        players = match["info"]["participants"]
        team_gold = {
            s: sum(p["goldEarned"] for p in players if p["teamId"] == s) for s in (100, 200)
        }
        lane = {role: rng.gauss(0, 1) for role in ROLES}  # who wins which lane
        frames: list[Json] = []
        total = len(game.frames)
        for minute, (gold_lead, xp_lead) in enumerate(game.frames):
            pframes = {}
            for index, p in enumerate(players):
                side, role = p["teamId"], ROLES[index % 5]
                sign = 1 if side == 100 else -1
                base_gold = 2_500 + 1_900 * minute + sign * gold_lead / 2
                share = p["goldEarned"] / team_gold[side]
                swing = sign * lane[role] * min(minute, 18) * 14
                cs = p["totalMinionsKilled"] + p["neutralMinionsKilled"]
                farmed = round(cs * max(0, minute - 1) / max(1, total - 2))
                pframes[str(index + 1)] = {
                    "totalGold": round(base_gold * share + swing),
                    "xp": round(
                        (2_000 * minute + sign * xp_lead / 2) * XP_SHARE[index % 5] + swing
                    ),
                    "minionsKilled": 0 if role == "JUNGLE" else farmed,
                    "jungleMinionsKilled": farmed if role == "JUNGLE" else 0,
                }
            frames.append(
                {
                    "timestamp": minute * 60_000 + min(minute, 30),
                    "participantFrames": pframes,
                    "events": game.events[minute],
                }
            )
        frames.append({**frames[-1], "timestamp": duration * 1000, "events": []})
        return {"metadata": {"matchId": match_id}, "info": {"frames": frames}}


def fill(store: Store, matches: int, seed: int = 26) -> None:
    """Simulate ``matches`` games and store them like collected ones."""
    world = DemoWorld(seed)
    static = static_data()
    store.save_champions(static.champions)
    store.save_items(static.items.values())
    now = utc_now()
    for number in range(matches):
        match, timeline, members = world.match(number, matches)
        participants = participant_rows(match, timeline, static)
        for row, member in zip(participants, members, strict=True):
            row.update(rank_columns([member["rank"]], now))
            row.update(mastery_columns(None))
        store.save_match(
            match_row(match, "collected", None, now),
            participants,
            team_rows(match, timeline, static),
            minute_rows(match, timeline),
        )
