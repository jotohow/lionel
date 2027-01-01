import json
import random

import numpy as np
import pandas as pd
import pytest

from lionel.selector.fpl.xi_first_selector import XIFirstSelector
from lionel.selector.fpl.xi_selector import XISelector
from lionel.selector.fpl.xv_selector import XVSelector
from lionel.utils import setup_logger

logger = setup_logger(__name__)


@pytest.fixture
def candidates_xv_df():
    with open("tests/data/candidates_xv.json", "r") as f:
        data = json.load(f)
    return pd.DataFrame(data)


@pytest.fixture
def candidates_xi_df():
    with open("tests/data/candidates_xi.json", "r") as f:
        data = json.load(f)
    return pd.DataFrame(data)


def test_xv_selector(candidates_xv_df, candidates_xi_df):
    """Make sure that it makes consistent selections"""

    random.seed(35)
    xv = XVSelector(candidates_xv_df)
    xv.select()
    xv_df = xv.candidate_df
    selections = xv_df[xv_df["xv"] == 1].player.tolist()
    assert sorted(selections) == [
        "player_1",
        "player_19",
        "player_24",
        "player_28",
        "player_30",
        "player_45",
        "player_46",
        "player_50",
        "player_53",
        "player_67",
        "player_68",
        "player_73",
        "player_79",
        "player_91",
        "player_98",
    ]

    assert sorted(candidates_xi_df.player.tolist()) == [
        "player_1",
        "player_19",
        "player_24",
        "player_28",
        "player_30",
        "player_45",
        "player_46",
        "player_50",
        "player_53",
        "player_67",
        "player_68",
        "player_73",
        "player_79",
        "player_91",
        "player_98",
    ]


def test_xi_selector(candidates_xi_df):
    random.seed(random.seed(4))
    np.random.seed(4)
    xi = XISelector(candidates_xi_df)
    xi.select()
    xi_df = xi.candidate_df
    selections = xi_df[xi_df["xi"] == 1].player.tolist()
    assert sorted(selections) == [
        "player_1",
        "player_19",
        "player_24",
        "player_28",
        "player_45",
        "player_46",
        "player_50",
        "player_53",
        "player_68",
        "player_73",
        "player_79",
    ]


def test_xv_then_xi(candidates_xv_df):
    random.seed(35)
    xv = XVSelector(candidates_xv_df)
    xv.select()
    xv_df = xv.candidate_df

    candidates_xi_df = xv_df[xv_df["xv"] == 1]

    selections = candidates_xi_df.player.tolist()
    assert sorted(selections) == [
        "player_1",
        "player_19",
        "player_24",
        "player_28",
        "player_30",
        "player_45",
        "player_46",
        "player_50",
        "player_53",
        "player_67",
        "player_68",
        "player_73",
        "player_79",
        "player_91",
        "player_98",
    ]

    random.seed(4)
    np.random.seed(4)
    xi = XISelector(candidates_xi_df)
    xi.select()

    xi_df = xi.candidate_df
    selections = xi_df[xi_df["xi"] == 1].player.tolist()
    assert sorted(selections) == [
        "player_1",
        "player_19",
        "player_24",
        "player_28",
        "player_45",
        "player_46",
        "player_50",
        "player_53",
        "player_68",
        "player_73",
        "player_79",
    ]


def test_xi_first_selector_constraints_and_optimality(candidates_xv_df):
    budget = 1000.0
    selector = XIFirstSelector(candidates_xv_df.copy(), budget=budget)
    result = selector.select()

    xv_df = result[result["xv"] == 1]
    xi_df = result[result["xi"] == 1]
    capt_df = result[result["captain"] == 1]

    assert len(xv_df) == 15
    assert len(xi_df) == 11
    assert len(capt_df) == 1
    assert set(xi_df.index).issubset(set(xv_df.index))
    assert set(capt_df.index).issubset(set(xi_df.index))
    assert xv_df["price"].sum() <= budget

    for pos, required in XVSelector.POS_CONSTRAINTS.items():
        assert (xv_df["position"] == pos).sum() == required
    for pos, (min_pos, max_pos) in XISelector.POS_CONSTRAINTS.items():
        count = (xi_df["position"] == pos).sum()
        assert min_pos <= count <= max_pos
    assert xv_df.groupby("team").size().max() <= XVSelector.MAX_PER_TEAM

    # Compare starting XI + captain objective against XV-then-XI
    xv_then_xi_input = candidates_xv_df.copy()
    xv_df_baseline = XVSelector(xv_then_xi_input, budget=budget).select()
    xi_baseline = XISelector(xv_df_baseline[xv_df_baseline["xv"] == 1].copy()).select()
    baseline_xi = xi_baseline[xi_baseline["xi"] == 1]
    baseline_score = baseline_xi["predicted_points"].sum() + baseline_xi["predicted_points"].max()

    xi_first_score = xi_df["predicted_points"].sum() + capt_df["predicted_points"].iloc[0]
    assert xi_first_score >= baseline_score - 1e-9


def test_xi_first_prioritizes_starting_xi_over_bench():
    """With tight budget, XI-first keeps a star starter and fills a cheap legal bench."""
    rows = [
        # 2 GKs
        {"player": "gk_star", "team": "t1", "position": "GK", "price": 50, "predicted_points": 80},
        {"player": "gk_bench", "team": "t2", "position": "GK", "price": 10, "predicted_points": 2},
        # 5 DEFs
        {"player": "def_1", "team": "t3", "position": "DEF", "price": 10, "predicted_points": 20},
        {"player": "def_2", "team": "t4", "position": "DEF", "price": 10, "predicted_points": 20},
        {"player": "def_3", "team": "t5", "position": "DEF", "price": 10, "predicted_points": 20},
        {"player": "def_4", "team": "t6", "position": "DEF", "price": 10, "predicted_points": 20},
        {"player": "def_bench", "team": "t7", "position": "DEF", "price": 10, "predicted_points": 2},
        # 5 MIDs (upgraded bench MID option costs 50 and scores 40)
        {"player": "mid_1", "team": "t8", "position": "MID", "price": 10, "predicted_points": 20},
        {"player": "mid_2", "team": "t9", "position": "MID", "price": 10, "predicted_points": 20},
        {"player": "mid_3", "team": "t10", "position": "MID", "price": 10, "predicted_points": 20},
        {"player": "mid_4", "team": "t11", "position": "MID", "price": 10, "predicted_points": 20},
        {"player": "mid_bench_cheap", "team": "t12", "position": "MID", "price": 10, "predicted_points": 2},
        {"player": "mid_bench_mid", "team": "t12", "position": "MID", "price": 50, "predicted_points": 40},
        # 3 FWDs
        {"player": "fwd_1", "team": "t13", "position": "FWD", "price": 10, "predicted_points": 20},
        {"player": "fwd_2", "team": "t14", "position": "FWD", "price": 10, "predicted_points": 20},
        {"player": "fwd_bench", "team": "t15", "position": "FWD", "price": 10, "predicted_points": 2},
        # Extra cheap GK that lets XV-first spend budget elsewhere
        {"player": "gk_cheap_alt", "team": "t16", "position": "GK", "price": 10, "predicted_points": 45},
    ]
    df = pd.DataFrame(rows)
    # Budget 190: cannot afford both gk_star (50) and mid_bench_mid (50)
    # XI-first picks gk_star (80 * 2 = 160 contribution with captaincy) + cheap bench.
    result = XIFirstSelector(df.copy(), budget=190).select()
    assert result.loc[result["player"] == "gk_star", "xi"].iloc[0] == 1
    assert result.loc[result["player"] == "gk_star", "captain"].iloc[0] == 1
    assert result.loc[result["player"] == "mid_bench_cheap", "xv"].iloc[0] == 1
    assert result.loc[result["xv"] == 1, "price"].sum() <= 190


def test_xi_first_validation_and_infeasible_budget(candidates_xv_df):
    for col in ("predicted_points", "price", "team", "position"):
        with pytest.raises(ValueError):
            XIFirstSelector(candidates_xv_df.drop(columns=[col]))

    with pytest.raises(ValueError, match="No feasible XI-first squad"):
        XIFirstSelector(candidates_xv_df.copy(), budget=1.0).select()
