"""Interactive HTML report: one self-contained file that opens offline.

The page is ``assets/report.html`` with the fonts and a JSON payload filled in. All
numbers are computed here; the script in the page only draws and sorts.
"""

from __future__ import annotations

import base64
import json
import logging
from dataclasses import asdict
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from typing import Any

import pandas as pd

from .. import __version__
from ..demo import PLATFORM as DEMO_PLATFORM
from ..storage import Store
from . import analytics as an
from . import winprob
from .common import RIOT_DISCLAIMER, ReportOptions, replacing, select_data
from .excel import frame_rows

log = logging.getLogger(__name__)

FONTS = ("barlow-400", "barlow-600", "barlow-semicondensed-600")


def build_html_report(store: Store, out: Path, options: ReportOptions) -> Path:
    data = select_data(store, options)
    page = render(payload(data, options))
    with replacing(out) as partial:
        partial.write_text(page, encoding="utf-8")
    return out


def render(content: dict[str, Any]) -> str:
    assets = files(__package__) / "assets"
    page = (assets / "report.html").read_text(encoding="utf-8")
    for font in FONTS:
        encoded = base64.b64encode((assets / f"{font}.woff2").read_bytes()).decode()
        page = page.replace(f"{{{{{font}}}}}", encoded)
    text = json.dumps(content, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    # Player names are external text: keep them from closing the script element.
    return page.replace("{{data}}", text.replace("<", "\\u003c"))


def records(frame: pd.DataFrame) -> list[dict[str, Any]]:
    """Rows as JSON-ready dictionaries: ``None`` for missing, rounded floats, ISO dates."""

    def clean(value: Any) -> Any:
        if isinstance(value, float):
            return round(value, 5) if value == value else None
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%dT%H:%M:%SZ")
        return value

    names = list(frame.columns)
    return [dict(zip(names, map(clean, row), strict=True)) for row in frame_rows(frame)]


def payload(data: an.Dataset, options: ReportOptions) -> dict[str, Any]:
    facts = an.overview(data)
    platforms = facts["Platforms"].split(", ")
    surface = winprob.win_surface(data.minutes)
    model = winprob.win_model(data.minutes)
    return {
        "meta": {
            "version": __version__,
            "generated": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
            "synthetic": DEMO_PLATFORM in platforms,
            "disclaimer": RIOT_DISCLAIMER,
            "min_games": options.min_games,
            "min_matches": winprob.MIN_MATCHES,
        },
        "facts": records(pd.DataFrame([facts]))[0],
        "surface": asdict(surface) if surface else None,
        "leads": records(winprob.lead_conversion(data.minutes)) if len(data.minutes) else [],
        "model": _model(model) if model else None,
        "champions": records(an.champion_stats(data, options.min_games)),
        "matchups": records(an.matchups(data, options.min_games)),
        "roles": records(an.position_stats(data)),
        "objectives": records(an.objective_impact(data)),
        "items": records(an.item_stats(data, options.min_games)),
        "patches": records(an.games_per_patch(data)),
        "lengths": records(an.duration_histogram(data)),
        "tiers": records(an.tier_distribution(data)),
        "player": _player(data, options.player) if options.player else None,
    }


def _model(model: winprob.WinModel) -> dict[str, Any]:
    return {
        "minute": model.minute,
        "matches": model.matches,
        "effects": records(model.effects),
        "scores": records(model.scores),
        "calibration": records(model.calibration),
    }


def _player(data: an.Dataset, player: str) -> dict[str, Any] | None:
    profile = an.player_profile(data, player)
    if profile is None:
        log.warning("Player %s not found in the data; skipping the player section.", player)
        return None
    return {
        "riot_id": profile.riot_id,
        "summary": records(pd.DataFrame([profile.summary]))[0],
        "champions": records(profile.champions),
        "recent": records(profile.recent),
        "form": records(profile.form),
    }
