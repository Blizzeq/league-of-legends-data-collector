"""How much is a lead worth? Win probability from the state of the game at a given minute.

Everything here works on the ``minutes`` table, one row per match and minute, so each
match contributes a single row to a model and folds never share a match.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import numpy as np
import numpy.typing as npt
import pandas as pd

from .analytics import wilson_interval

Array = npt.NDArray[Any]

LEAD_MINUTES = (10, 15, 20, 25)
LEAD_BUCKETS = ((0, 1_000), (1_000, 2_000), (2_000, 3_000), (3_000, 5_000), (5_000, None))
MODEL_MINUTE = 15
MIN_MATCHES = 100
FOLDS = 5
# Column in the model -> (label, unit the coefficient refers to).
FEATURES = {
    "gold": "+1,000 gold",
    "towers": "+1 turret",
    "dragons": "+1 dragon",
    "void_grubs": "+1 Void Grub",
    "kills": "+1 kill",
}


def lead_conversion(minutes: pd.DataFrame) -> pd.DataFrame:
    """Win rate of the side that is ahead in gold, by minute and size of the lead."""
    columns = ["minute", "lead", "games", "wins", "win_rate", "win_rate_low", "win_rate_high"]
    rows = []
    for minute in LEAD_MINUTES:
        state = minutes[(minutes["minute"] == minute) & (minutes["gold_diff"] != 0)]
        lead = state["gold_diff"].abs().astype(float)
        leader_won = (state["gold_diff"] > 0) == state["blue_win"].astype(bool)
        for low, high in LEAD_BUCKETS:
            mask = (lead >= low) & (lead < (high or math.inf))
            games, wins = int(mask.sum()), int(leader_won[mask].sum())
            label = f"{low // 1000}-{high // 1000}k" if high else f"{low // 1000}k+"
            interval = wilson_interval(wins, games)
            rate = wins / games if games else math.nan
            rows.append((minute, label, games, wins, rate, *interval))
    return pd.DataFrame(rows, columns=columns)


def design_matrix(minutes: pd.DataFrame, minute: int) -> tuple[Array, Array]:
    """Blue-minus-red differences at ``minute`` and whether blue won."""
    state = minutes[minutes["minute"] == minute]
    columns = [state["gold_diff"].astype(float) / 1_000]
    columns += [
        (state[f"blue_{name}"] - state[f"red_{name}"]).astype(float)
        for name in FEATURES
        if name != "gold"
    ]
    x = np.column_stack([c.to_numpy(dtype=float) for c in columns])
    return x, state["blue_win"].astype(float).to_numpy(dtype=float)


def _sigmoid(z: Array) -> Array:
    return np.asarray(1 / (1 + np.exp(-np.clip(z, -30, 30))), dtype=np.float64)


def _with_intercept(x: Array) -> Array:
    return np.column_stack([np.ones(len(x)), x])


def fit_logistic(x: Array, y: Array, ridge: float = 1e-3) -> tuple[Array, Array]:
    """Logistic regression by Newton's method: coefficients (intercept first) and covariance.

    The small ridge penalty only keeps the solution finite when a feature separates the
    classes perfectly, which happens in small samples.
    """
    design = _with_intercept(x)
    penalty = np.eye(design.shape[1]) * ridge
    penalty[0, 0] = 0
    beta = np.zeros(design.shape[1])
    hessian = penalty
    for _ in range(50):
        p = _sigmoid(design @ beta)
        gradient = design.T @ (y - p) - penalty @ beta
        hessian = (design.T * np.maximum(p * (1 - p), 1e-9)) @ design + penalty
        step = np.linalg.lstsq(hessian, gradient, rcond=None)[0]
        beta += step
        if np.abs(step).max() < 1e-8:
            break
    return beta, np.asarray(np.linalg.pinv(hessian), dtype=np.float64)


def predict(beta: Array, x: Array) -> Array:
    return _sigmoid(_with_intercept(x) @ beta)


def cross_validated(x: Array, y: Array, folds: int = FOLDS, seed: int = 0) -> Array:
    """Out-of-fold probabilities: every match is scored by a model that never saw it."""
    fold = np.random.default_rng(seed).permutation(len(y)) % folds
    scores = np.zeros(len(y))
    for k in range(folds):
        beta, _ = fit_logistic(x[fold != k], y[fold != k])
        scores[fold == k] = predict(beta, x[fold == k])
    return scores


def brier(y: Array, p: Array) -> float:
    return float(np.mean((p - y) ** 2))


def log_loss(y: Array, p: Array) -> float:
    p = np.clip(p, 1e-12, 1 - 1e-12)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))


def auc(y: Array, p: Array) -> float:
    """Chance that a won game is scored above a lost one (ties count half)."""
    ranks = pd.Series(p).rank().to_numpy()
    wins = int(y.sum())
    losses = len(y) - wins
    if not wins or not losses:
        return math.nan
    return float((ranks[y == 1].sum() - wins * (wins + 1) / 2) / (wins * losses))


@dataclass
class WinModel:
    minute: int
    matches: int
    effects: pd.DataFrame  # feature, odds_ratio, low, high
    scores: pd.DataFrame  # model, log_loss, brier, auc
    calibration: pd.DataFrame  # predicted, observed, games


def win_model(minutes: pd.DataFrame, minute: int = MODEL_MINUTE) -> WinModel | None:
    """Fit and score the model, or ``None`` when there are too few games to be useful."""
    if minutes.empty:
        return None
    x, y = design_matrix(minutes, minute)
    if len(y) < MIN_MATCHES or not 0 < y.sum() < len(y):
        return None

    beta, covariance = fit_logistic(x, y)
    error = np.sqrt(np.diag(covariance))
    effects = pd.DataFrame(
        {
            "feature": list(FEATURES.values()),
            "odds_ratio": np.exp(beta[1:]),
            "low": np.exp(beta[1:] - 1.96 * error[1:]),
            "high": np.exp(beta[1:] + 1.96 * error[1:]),
        }
    )
    # A column that never varies (Void Grubs in ARAM, say) has no effect to report.
    effects = effects[x.std(axis=0) > 0].reset_index(drop=True)

    full = cross_validated(x, y)
    gold_only = cross_validated(x[:, :1], y)
    base_rate = cross_validated(x[:, :0], y)
    scores = pd.DataFrame(
        [
            (name, log_loss(y, p), brier(y, p), auc(y, p) if name != "Base rate" else 0.5)
            for name, p in (
                ("Gold and objectives", full),
                ("Gold only", gold_only),
                ("Base rate", base_rate),
            )
        ],
        columns=["model", "log_loss", "brier", "auc"],
    )

    bins = np.minimum((full * 10).astype(int), 9)
    calibration = (
        pd.DataFrame({"bin": bins, "predicted": full, "observed": y})
        .groupby("bin")
        .agg(predicted=("predicted", "mean"), observed=("observed", "mean"), games=("bin", "size"))
        .reset_index(drop=True)
    )

    return WinModel(minute, len(y), effects, scores, calibration)


@dataclass
class WinSurface:
    """P(blue wins) as a smooth function of the minute and the gold lead.

    ``logit p = a0 + a1*t + (b0 + b1*t + b2*t^2) * lead`` with ``t = (minute - 20) / 10`` and
    the lead in thousands of gold. ``limits`` holds the largest usual lead per minute (98th
    percentile, smoothed over five minutes), beyond which the model would only extrapolate.
    """

    matches: int
    coefficients: list[float]
    minutes: list[int]
    limits: list[float]


def win_surface(minutes: pd.DataFrame) -> WinSurface | None:
    if minutes.empty:
        return None
    counts = minutes.groupby("minute").size()
    enough = sorted(int(str(m)) for m, n in counts.items() if n >= MIN_MATCHES and int(str(m)) >= 3)
    if len(enough) < 10:
        return None
    state = minutes[minutes["minute"].isin(enough)]
    y = state["blue_win"].astype(float).to_numpy(dtype=float)
    if not 0 < y.sum() < len(y):
        return None
    t = (state["minute"].astype(float).to_numpy(dtype=float) - 20) / 10
    lead = state["gold_diff"].astype(float).to_numpy(dtype=float) / 1_000
    beta, _ = fit_logistic(np.column_stack([t, lead, lead * t, lead * t**2]), y)
    limits = state["gold_diff"].abs().astype(float).groupby(state["minute"]).quantile(0.98)
    limits = limits.rolling(5, center=True, min_periods=3).mean()
    return WinSurface(
        matches=int(state["match_id"].nunique()),
        coefficients=[float(b) for b in beta],
        minutes=enough,
        limits=[float(limits[m]) for m in enough],
    )
