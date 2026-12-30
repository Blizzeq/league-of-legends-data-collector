"""What the HTML and Excel reports share: options, loading and filtering the data."""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from ..export import read_frame
from ..storage import Store
from . import analytics as an

RIOT_DISCLAIMER = (
    "lol-data-collector isn't endorsed by Riot Games and doesn't reflect the views or opinions "
    "of Riot Games or anyone officially involved in producing or managing Riot Games properties. "
    "Riot Games, and all associated properties are trademarks or registered trademarks of "
    "Riot Games, Inc."
)


class ReportError(RuntimeError):
    """The report cannot be built from the selected data."""


@dataclass(frozen=True)
class ReportOptions:
    player: str | None = None
    patches: Sequence[str] = field(default_factory=tuple)
    queues: Sequence[int] = field(default_factory=tuple)
    min_games: int = 10
    max_data_rows: int = 20_000


def load_dataset(store: Store) -> an.Dataset:
    conn = store.connection()
    items = pd.read_sql_query("SELECT item_id, name, gold_total, completed FROM items", conn)
    champions = pd.read_sql_query("SELECT champion_id, name FROM champions", conn)
    data = an.Dataset(
        read_frame(store, "participants"),
        read_frame(store, "teams"),
        items,
        champions,
        read_frame(store, "minutes"),
    )
    return an.with_canonical_names(data)


def select_data(store: Store, options: ReportOptions) -> an.Dataset:
    """The matches that pass the report filters; raises :class:`ReportError` when none do."""
    full = load_dataset(store)
    if full.participants.empty:
        raise ReportError("The database has no collected matches yet. Run 'lol-collector collect'.")
    data = an.filter_dataset(full, list(options.patches), list(options.queues))
    if data.participants.empty:
        raise ReportError("No collected matches match the report filters.")
    return data


@contextmanager
def replacing(out: Path) -> Iterator[Path]:
    """A temporary path next to ``out``, moved into place when the block succeeds.

    An interrupted run therefore never leaves a partial report or overwrites a good one.
    """
    out.parent.mkdir(parents=True, exist_ok=True)
    partial = out.with_name(f".{out.name}.partial")
    try:
        yield partial
        os.replace(partial, out)
    except BaseException:
        partial.unlink(missing_ok=True)
        raise
