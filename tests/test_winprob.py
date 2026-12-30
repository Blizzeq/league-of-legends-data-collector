import numpy as np
import pandas as pd
import pytest

from lol_collector.report import winprob as wp


def _minutes(games: int, seed: int = 0) -> pd.DataFrame:
    """Games in which 1,000 gold at any minute multiplies the odds by e."""
    rng = np.random.default_rng(seed)
    lead = rng.normal(0, 1.5, games)
    win = rng.random(games) < 1 / (1 + np.exp(-lead))
    rows = [
        {
            "match_id": f"m{i}", "minute": minute, "gold_diff": round(lead[i] * 1000),
            "blue_win": bool(win[i]),
            **{f"{side}_{name}": 0 for side in ("blue", "red") for name in wp.FEATURES},
        }
        for i in range(games)
        for minute in range(3, 26)
    ]  # fmt: skip
    return pd.DataFrame(rows)


def test_fit_logistic_recovers_known_coefficients() -> None:
    rng = np.random.default_rng(1)
    x = rng.normal(size=(20_000, 2))
    y = (rng.random(20_000) < 1 / (1 + np.exp(-(0.3 + 1.2 * x[:, 0] - 0.7 * x[:, 1])))).astype(
        float
    )

    beta, _ = wp.fit_logistic(x, y)

    assert beta == pytest.approx([0.3, 1.2, -0.7], abs=0.06)


def test_fit_logistic_stays_finite_when_classes_are_separable() -> None:
    beta, _ = wp.fit_logistic(np.array([[-1.0], [-2.0], [1.0], [2.0]]), np.array([0.0, 0, 1, 1]))
    assert np.isfinite(beta).all()


def test_auc_counts_ties_as_half() -> None:
    assert wp.auc(np.array([1.0, 0.0]), np.array([0.5, 0.5])) == 0.5
    assert wp.auc(np.array([1.0, 0.0, 1.0]), np.array([0.9, 0.1, 0.8])) == 1.0


def test_lead_conversion_scores_the_side_that_is_ahead() -> None:
    minutes = pd.DataFrame(
        {"minute": [15, 15, 15, 15], "gold_diff": [1500, -1500, -1200, 0],
         "blue_win": [True, False, True, True]}
    )  # fmt: skip

    table = wp.lead_conversion(minutes)

    row = table[(table["minute"] == 15) & (table["lead"] == "1-2k")].iloc[0]
    assert (row["games"], row["wins"]) == (3, 2)
    assert table.loc[table["minute"] == 15, "games"].sum() == 3  # an even game has no leader


def test_win_model_finds_the_effect_of_gold_and_drops_constant_columns() -> None:
    model = wp.win_model(_minutes(3_000))

    assert model is not None
    assert list(model.effects["feature"]) == ["+1,000 gold"]
    effect = model.effects.iloc[0]
    assert effect["low"] < np.e < effect["high"]
    scores = model.scores.set_index("model")
    assert scores.loc["Gold only", "log_loss"] < scores.loc["Base rate", "log_loss"]
    assert model.calibration["games"].sum() == model.matches == 3_000


def test_win_surface_gives_even_odds_at_even_gold() -> None:
    surface = wp.win_surface(_minutes(1_000))

    assert surface is not None
    a0, _, b0, *_ = surface.coefficients
    assert a0 == pytest.approx(0, abs=0.2)
    assert b0 == pytest.approx(1, abs=0.2)
    assert len(surface.limits) == len(surface.minutes) and min(surface.limits) > 0


def test_models_need_enough_matches() -> None:
    few = _minutes(wp.MIN_MATCHES - 1)
    assert wp.win_model(few) is None
    assert wp.win_surface(few) is None
    assert wp.win_model(few.iloc[:0]) is None
