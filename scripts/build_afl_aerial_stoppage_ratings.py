#!/usr/bin/env python3
"""Production builder for AFL Aerial Contests (xMark + Key-Defender Stoppers)
and Ruck/Stoppage Ownership (xHTA + Pure Stoppage Rovers) ratings.

Reads strictly <= end_season (default 2021-2026; 2027 frozen holdout untouched)
from torpdata/data/ and exports two clean SNAPPY-compressed parquets ready for
Cloudflare R2 & inthegame.blog:
  - afl-aerial-ratings.parquet
  - afl-stoppage-ratings.parquet

Both parquets are tidy by (window, player_id) with windows:
  - "2021-2026" (full multi-season sample)
  - "2025-2026" (active 2-season window)

Usage:
  python scripts/build_afl_aerial_stoppage_ratings.py \
      --data-dir data --out-dir blog --start-season 2021 --end-season 2026
"""

from __future__ import annotations

import argparse
import gc
import os
import sys
import time
import warnings
from pathlib import Path

warnings.filterwarnings("ignore")

import lightgbm as lgb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.stats import pearsonr, t as student_t
from sklearn.metrics import brier_score_loss, mean_squared_error, roc_auc_score
from sklearn.model_selection import GroupKFold

# ---------------------------------------------------------------------------
# Constants (mirroring verified Part A & Part B specifications)
# ---------------------------------------------------------------------------

INFLIGHT = {
    "Contest Target", "Kick Inside 50 Result", "Kick Into F50",
    "Shot At Goal", "Inside 50", "Rebound 50",
    "Kick In Ineffective", "Kickin long", "Kickin short", "Kickin play on",
    "Clearance (Operator)",
}
MARK_OUTS = {"Contested Mark", "Pack Mark (P)", "Pack Mark (O)"}
SPOIL_OUTS = {"Spoil", "Spoil gaining possession", "Spoil ineffective"}
FUMBLE_OUTS = {"Mark Fumbled", "Mark Dropped", "Dropped Mark"}
STRICT_DUEL_OUTS = MARK_OUTS | SPOIL_OUTS | FUMBLE_OUTS

WEATHER_COLS = [
    "match_id", "eff_precip", "eff_wind", "eff_is_rain",
    "temp_avg", "humidity_avg", "is_roof",
]

GEO_FEATS = [
    "kick_x", "kick_y", "abs_kick_y", "out_x", "out_y", "abs_out_y",
    "kick_len", "fwd_gain", "goal_dist", "kick_angle", "inside50", "zone_id",
    "is_ground_kick", "is_kickin_chain", "period", "period_seconds",
    "points_diff", "exp_pts", "eff_precip", "eff_wind", "eff_is_rain",
    "temp_avg", "humidity_avg", "is_roof", "venue_length", "venue_width",
]

SKILL_FEATS = [
    "kicker_att_mark_prior", "kicker_def_mark_prior", "kicker_def_win_prior",
    "kicker_att_mark_prior_n", "kicker_height_cm",
    "target_att_mark_prior", "target_def_mark_prior", "target_spoil_prior",
    "target_att_mark_prior_n", "target_height_cm", "target_weight_kg",
    "kick_team_att_mark_prior", "kick_team_def_mark_prior",
    "opp_team_def_mark_prior", "opp_team_def_win_prior", "opp_team_spoil_prior",
    "kick_lineup_top3_cm", "kick_lineup_sum_cm", "kick_lineup_top3_ht",
    "opp_lineup_top3_sp", "opp_lineup_sum_sp", "opp_lineup_top3_cm", "opp_lineup_top3_ht",
]
FULL_FEATS = GEO_FEATS + SKILL_FEATS

RUCK_CTX_FEATS = [
    "opp_ruck_ho_prior", "opp_ruck_hta_prior", "opp_ruck_height", "opp_ruck_max_ht",
    "cb_share", "ti_share", "n_tot_stop", "rc_share", "is_primary_ruck", "is_home",
    "eff_precip", "eff_wind", "eff_is_rain", "temp_avg", "is_roof", "season",
]
RUCK_FULL_FEATS = RUCK_CTX_FEATS + [
    "own_ho_prior", "own_hta_prior", "own_hta_given_ho_prior", "own_prior_rc",
    "height_cm", "weight_kg",
]

STOP_GEO_FEATS = [
    "stop_type", "start_x", "start_y", "abs_start_y", "goal_dist", "zone_id",
    "period", "period_seconds", "fp_pts_diff", "is_home_chain",
    "eff_precip", "eff_wind", "eff_is_rain", "temp_avg", "is_roof", "venue_length",
]
STOP_FULL_FEATS = STOP_GEO_FEATS + [
    "fp_type", "is_gfh_fp", "rover_clr_prior", "rover_ep_prior",
]

LGB_MULTI = dict(
    objective="multiclass", num_class=3, learning_rate=0.04, num_leaves=31,
    min_child_samples=80, subsample=0.8, colsample_bytree=0.8, reg_lambda=5.0,
    n_estimators=400, random_state=42, n_jobs=-1, verbose=-1,
)
LGB_BIN = dict(
    objective="binary", learning_rate=0.04, num_leaves=31,
    min_child_samples=80, subsample=0.8, colsample_bytree=0.8, reg_lambda=5.0,
    n_estimators=400, random_state=42, n_jobs=-1, verbose=-1,
)
LGB_STOP_C = dict(
    objective="binary", learning_rate=0.04, num_leaves=31, min_child_samples=80,
    subsample=0.8, colsample_bytree=0.8, reg_lambda=5.0, n_estimators=300,
    random_state=42, n_jobs=-1, verbose=-1,
)
LGB_STOP_R = dict(
    objective="regression", learning_rate=0.04, num_leaves=31, min_child_samples=80,
    subsample=0.8, colsample_bytree=0.8, reg_lambda=5.0, n_estimators=300,
    random_state=42, n_jobs=-1, verbose=-1,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def sb_rel(r: float) -> float:
    if np.isnan(r) or r <= -0.99:
        return np.nan
    return 2.0 * r / (1.0 + r)


def match_bootstrap_ci(
    match_ids: np.ndarray, diff_arr: np.ndarray, n_boot: int = 1000, seed: int = 42
) -> tuple[float, float, float]:
    df = pd.DataFrame({"m": match_ids, "d": diff_arr})
    g = df.groupby("m")["d"].agg(["sum", "count"])
    s = g["sum"].values
    c = g["count"].values
    n = len(s)
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, n, size=(n_boot, n))
    boots = s[idx].sum(axis=1) / c[idx].sum(axis=1)
    est = s.sum() / c.sum()
    return float(est), float(np.quantile(boots, 0.025)), float(np.quantile(boots, 0.975))


def ols_fit(y: np.ndarray, X_df: pd.DataFrame) -> dict:
    X = np.column_stack([np.ones(len(y)), X_df.values])
    cols = ["const"] + list(X_df.columns)
    beta, _, _, _ = np.linalg.lstsq(X, y, rcond=None)
    resid = y - X @ beta
    dof = len(y) - X.shape[1]
    s2 = np.sum(resid ** 2) / dof
    cov = s2 * np.linalg.inv(X.T @ X)
    se = np.sqrt(np.diag(cov))
    tvals = beta / se
    pvals = 2.0 * student_t.sf(np.abs(tvals), dof)
    return {
        "params": dict(zip(cols, beta)),
        "tvalues": dict(zip(cols, tvals)),
        "pvalues": dict(zip(cols, pvals)),
        "r2": float(1.0 - np.var(resid) / np.var(y)),
    }


def add_causal_eb_prior(
    df: pd.DataFrame, group_col: str, y_col: str, prior_mean: float, prior_m: float, out_col: str
) -> None:
    """Strictly causal (< match_date) EB-shrunk prior; same-day matches never leak."""
    valid = df[group_col].notna()
    sub = df.loc[valid, [group_col, "match_date", y_col]].copy()
    daily = sub.groupby([group_col, "match_date"], sort=True)[y_col].agg(["sum", "count"]).reset_index()
    daily["cum_sum"] = daily.groupby(group_col)["sum"].cumsum() - daily["sum"]
    daily["cum_cnt"] = daily.groupby(group_col)["count"].cumsum() - daily["count"]
    daily[out_col] = (daily["cum_sum"] + prior_m * prior_mean) / (daily["cum_cnt"] + prior_m)
    daily[out_col + "_n"] = daily["cum_cnt"]
    merged = df[[group_col, "match_date"]].merge(
        daily[[group_col, "match_date", out_col, out_col + "_n"]],
        on=[group_col, "match_date"], how="left",
    )
    df[out_col] = merged[out_col].fillna(prior_mean).values
    df[out_col + "_n"] = merged[out_col + "_n"].fillna(0.0).values


def topk_mean(s: pd.Series, k: int = 3) -> float:
    vals = s.values
    if len(vals) == 0:
        return np.nan
    return float(np.mean(np.sort(vals)[-k:]) if len(vals) >= k else np.mean(vals))


def fit_weighted_binom_lgb(
    df_tr: pd.DataFrame, df_va: pd.DataFrame, feats: list[str], succ_col: str, tot_col: str
) -> np.ndarray:
    X_tr = pd.concat([df_tr[feats], df_tr[feats]], ignore_index=True)
    y_tr = np.concatenate([np.ones(len(df_tr)), np.zeros(len(df_tr))])
    w_tr = np.concatenate([
        df_tr[succ_col].values,
        np.maximum(0.0, df_tr[tot_col].values - df_tr[succ_col].values),
    ])
    keep = w_tr > 0
    m = lgb.LGBMClassifier(
        objective="binary", learning_rate=0.03, num_leaves=15, min_child_samples=80,
        subsample=0.8, colsample_bytree=0.8, reg_lambda=5.0, n_estimators=150,
        random_state=42, n_jobs=-1, verbose=-1,
    )
    m.fit(X_tr.iloc[keep], y_tr[keep], sample_weight=w_tr[keep])
    return m.predict_proba(df_va[feats])[:, 1]


def binom_ll_per_trial(succ: np.ndarray, tot: np.ndarray, p: np.ndarray) -> np.ndarray:
    eps = 1e-12
    p_c = np.clip(p, eps, 1.0 - eps)
    return -(succ * np.log(p_c) + np.maximum(0.0, tot - succ) * np.log(1.0 - p_c))


def split_half_report(
    df: pd.DataFrame, pid_col: str, val_col: str, wt_col: str | None = None,
    min_each: int = 25, label: str = "", include_pg: bool = False
) -> dict:
    agg_spec = {"s": (val_col, "sum"), "n": (wt_col, "sum") if wt_col else (val_col, "size")}
    if include_pg:
        agg_spec["g"] = ("match_id", "nunique")
    g0 = df[df["match_parity"] == 0].groupby(pid_col).agg(**agg_spec)
    g1 = df[df["match_parity"] == 1].groupby(pid_col).agg(**agg_spec)
    m = g0.join(g1, lsuffix="_0", rsuffix="_1", how="inner")
    m = m[(m["n_0"] >= min_each) & (m["n_1"] >= min_each)]
    if len(m) < 8:
        print(f"  {label}: too few players (n={len(m)})")
        return {"n": len(m), "r_rate": np.nan, "sb_rate": np.nan, "r_tot": np.nan, "sb_tot": np.nan}
    r_tot = float(pearsonr(m["s_0"], m["s_1"])[0])
    r_rate = float(pearsonr(m["s_0"] / m["n_0"], m["s_1"] / m["n_1"])[0])
    msg = (
        f"  {label:42s} | n={len(m):3d} | Rate r={r_rate:.3f} (SB={sb_rel(r_rate):.3f}) | "
        f"Tot r={r_tot:.3f} (SB={sb_rel(r_tot):.3f})"
    )
    res = {"n": len(m), "r_rate": r_rate, "sb_rate": sb_rel(r_rate), "r_tot": r_tot, "sb_tot": sb_rel(r_tot)}
    if include_pg:
        r_pg = float(pearsonr(m["s_0"] / m["g_0"], m["s_1"] / m["g_1"])[0])
        msg += f" | Per-Gm r={r_pg:.3f} (SB={sb_rel(r_pg):.3f})"
        res["r_pg"] = r_pg
        res["sb_pg"] = sb_rel(r_pg)
    print(msg)
    return res


def write_snappy_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, str(path), compression="snappy")


# ---------------------------------------------------------------------------
# Single-Pass Data Loader (Memory-Efficient: Frees Each Season Immediately)
# ---------------------------------------------------------------------------

def load_all_inputs(data_dir: Path, start_season: int, end_season: int):
    print(f"=== LOADING {start_season}-{end_season} TORPDATA (STRICTLY <= {end_season}) ===")
    weather = pd.read_parquet(data_dir / "weather_data.parquet")
    weather = weather[weather["season"] <= end_season].drop_duplicates("match_id").copy()
    weather["is_roof"] = weather["is_roof"].fillna(False).astype(int)
    weather["is_rain"] = weather["is_rain"].fillna(False).astype(int)
    weather["eff_precip"] = np.where(weather["is_roof"] == 1, 0.0, weather["precipitation_total"].fillna(0.0))
    weather["eff_wind"] = np.where(weather["is_roof"] == 1, 0.0, weather["wind_avg"].fillna(12.0))
    weather["eff_is_rain"] = np.where(weather["is_roof"] == 1, 0, weather["is_rain"])

    pd_list, pg_list, ps_list = [], [], []
    duel_dfs, stop_dfs = [], []

    for yr in range(start_season, end_season + 1):
        pd_list.append(pd.read_parquet(
            data_dir / f"player_details_{yr}.parquet",
            columns=["player_id", "player_name", "position", "height_cm", "weight_kg", "team", "season"],
        ))
        pg_list.append(pd.read_parquet(
            data_dir / f"player_game_{yr}.parquet",
            columns=[
                "match_id", "player_id", "player_name", "team", "opponent", "team_id",
                "season", "round", "utc_start_time", "position_group", "lineup_position",
                "time_on_ground_percentage", "contested_marks", "spoils",
                "ruck_contests", "hitouts", "hitouts_to_advantage", "clearances",
                "contested_possessions", "ground_ball_gets", "epv", "epv_hitout",
            ],
        ))
        ps_list.append(pd.read_parquet(
            data_dir / f"player_stats_{yr}.parquet",
            columns=[
                "match_id", "player_id", "player_name", "season", "round_number",
                "team_status", "home_team_name", "away_team_name", "utc_start_time",
                "position", "time_on_ground_percentage", "contested_marks", "intercept_marks",
                "spoils", "contest_def_one_on_ones", "contest_def_losses",
                "contest_off_one_on_ones", "contest_off_wins", "inside50s",
            ],
        ))

        ch = pd.read_parquet(
            data_dir / f"chains_data_{yr}_all.parquet",
            columns=[
                "match_id", "display_order", "chain_number", "initial_state", "final_state",
                "description", "player_id", "team_id", "chain_team_id", "x", "y",
                "period", "period_seconds", "shot_at_goal", "venue_length", "venue_width",
                "utc_start_time", "round_number", "venue_name", "home_team_id", "away_team_id",
            ],
        )
        pbp = pd.read_parquet(
            data_dir / f"pbp_data_{yr}_all.parquet",
            columns=["match_id", "display_order", "exp_pts", "delta_epv", "points_diff"],
        )

        # --- Extract Part A strict aerial duels ---
        ch_ord = ch.sort_values(["match_id", "display_order"]).reset_index(drop=True)
        mid = ch_ord["match_id"].values
        desc = ch_ord["description"].values
        pid = ch_ord["player_id"].values
        tid = ch_ord["team_id"].values
        xv = ch_ord["x"].values
        yv = ch_ord["y"].values
        n = len(ch_ord)

        b1_same = np.zeros(n, dtype=bool)
        b1_same[1:] = (mid[1:] == mid[:-1])
        b1_desc = np.where(b1_same, np.roll(desc, 1), None)

        is_kick = np.isin(desc, ["Kick", "Ground Kick"]) & pd.notna(pid) & pd.notna(tid)
        is_shot = (ch_ord["shot_at_goal"].fillna(False).values == True)
        is_ruck_prev = pd.Series(b1_desc).fillna("").str.contains("Ruck|Centre Bounce").values
        kick_idx = np.where(is_kick & (~is_shot) & (~is_ruck_prev))[0]

        m_k = len(kick_idx)
        olag = np.zeros(m_k, dtype=np.int8)
        out_desc = np.full(m_k, None, dtype=object)
        out_pid = np.full(m_k, None, dtype=object)
        out_tid = np.full(m_k, None, dtype=object)
        out_x = np.full(m_k, np.nan)
        out_y = np.full(m_k, np.nan)
        out_idx = np.full(m_k, -1, dtype=np.int64)
        target_pid = np.full(m_k, None, dtype=object)
        has_ct = np.zeros(m_k, dtype=bool)
        has_i50 = np.zeros(m_k, dtype=bool)

        for k in range(1, 7):
            idx_k = kick_idx + k
            inb = idx_k < n
            valid = np.zeros(m_k, dtype=bool)
            valid[inb] = (mid[idx_k[inb]] == mid[kick_idx[inb]])
            need = valid & (olag == 0)
            if not np.any(need):
                break
            d_k = np.full(m_k, None, dtype=object)
            d_k[need] = desc[idx_k[need]]

            is_inf = np.zeros(m_k, dtype=bool)
            is_inf[need] = np.isin(d_k[need], list(INFLIGHT))

            ct_hit = need & (d_k == "Contest Target")
            has_ct |= ct_hit
            i50_hit = need & (d_k == "Kick Inside 50 Result")
            has_i50 |= i50_hit
            t_hit = (ct_hit | i50_hit) & pd.isna(target_pid)
            if np.any(t_hit):
                t_cand = pid[idx_k[t_hit]]
                t_ok = pd.notna(t_cand)
                t_idx_sub = np.where(t_hit)[0][t_ok]
                target_pid[t_idx_sub] = t_cand[t_ok]

            res = need & (~is_inf)
            if np.any(res):
                olag[res] = k
                out_idx[res] = idx_k[res]
                out_desc[res] = d_k[res]
                out_pid[res] = pid[idx_k[res]]
                out_tid[res] = tid[idx_k[res]]
                out_x[res] = xv[idx_k[res]]
                out_y[res] = yv[idx_k[res]]

        next1_tid = np.full(m_k, None, dtype=object)
        next1_desc = np.full(m_k, None, dtype=object)
        valid_n1 = (out_idx >= 0) & (out_idx + 1 < n)
        if np.any(valid_n1):
            v_pos = np.where(valid_n1)[0]
            same_m = (mid[out_idx[v_pos] + 1] == mid[kick_idx[v_pos]])
            v_pos = v_pos[same_m]
            next1_tid[v_pos] = tid[out_idx[v_pos] + 1]
            next1_desc[v_pos] = desc[out_idx[v_pos] + 1]

        kdf = pd.DataFrame({
            "season": yr,
            "match_id": mid[kick_idx],
            "round_number": ch_ord["round_number"].values[kick_idx],
            "match_date": pd.to_datetime(ch_ord["utc_start_time"].values[kick_idx]).date,
            "display_order": ch_ord["display_order"].values[kick_idx],
            "venue_name": ch_ord["venue_name"].values[kick_idx],
            "venue_length": ch_ord["venue_length"].values[kick_idx],
            "venue_width": ch_ord["venue_width"].values[kick_idx],
            "home_team_id": ch_ord["home_team_id"].values[kick_idx],
            "away_team_id": ch_ord["away_team_id"].values[kick_idx],
            "initial_state": ch_ord["initial_state"].values[kick_idx],
            "period": ch_ord["period"].values[kick_idx],
            "period_seconds": ch_ord["period_seconds"].values[kick_idx],
            "kick_desc": desc[kick_idx],
            "kick_pid": pid[kick_idx],
            "kick_tid": tid[kick_idx],
            "kick_x": xv[kick_idx],
            "kick_y": yv[kick_idx],
            "out_desc": out_desc,
            "out_pid": out_pid,
            "out_tid": out_tid,
            "out_x": out_x,
            "out_y": out_y,
            "target_pid": target_pid,
            "has_ct": has_ct,
            "has_i50": has_i50,
            "next1_tid": next1_tid,
            "next1_desc": next1_desc,
        })
        kdf["opp_tid"] = np.where(
            kdf["kick_tid"] == kdf["home_team_id"], kdf["away_team_id"], kdf["home_team_id"]
        )
        kdf["def_win"] = kdf["out_tid"].notna() & (kdf["out_tid"] != kdf["kick_tid"])
        bad_t = kdf["target_pid"].notna() & kdf["def_win"] & (kdf["target_pid"] == kdf["out_pid"])
        kdf.loc[bad_t, "target_pid"] = None
        kdf = kdf[~(kdf["out_desc"].fillna("").str.startswith("Spoil") & (~kdf["def_win"]))].copy()
        kdf = kdf.merge(pbp, on=["match_id", "display_order"], how="left")

        half = kdf["venue_length"].fillna(160.0) / 2.0
        kdf["half"] = half
        kdf["abs_kick_y"] = kdf["kick_y"].abs()
        kdf["abs_out_y"] = kdf["out_y"].abs()
        kdf["kick_len"] = np.hypot(kdf["out_x"] - kdf["kick_x"], kdf["out_y"] - kdf["kick_y"])
        kdf["fwd_gain"] = kdf["out_x"] - kdf["kick_x"]
        kdf["goal_dist"] = np.hypot(np.maximum(0.0, half - kdf["out_x"]), kdf["abs_out_y"])
        kdf["kick_angle"] = np.arctan2(kdf["abs_out_y"], np.maximum(1.0, half - kdf["out_x"]))
        kdf["inside50"] = (kdf["out_x"] > (half - 50.0)).astype(int)
        kdf["zone_id"] = np.select(
            [kdf["out_x"] > half - 50.0, kdf["out_x"] > 0.0, kdf["out_x"] > -(half - 50.0)],
            [3, 2, 1], default=0,
        )
        kdf["is_ground_kick"] = (kdf["kick_desc"] == "Ground Kick").astype(int)
        kdf["is_kickin_chain"] = (kdf["initial_state"] == "kickIn").astype(int)

        dsub = kdf[
            kdf["out_desc"].isin(STRICT_DUEL_OUTS) & kdf["out_pid"].notna() & kdf["out_tid"].notna()
        ].copy()
        duel_dfs.append(dsub)

        # --- Extract Part B stoppage chains ---
        sc = ch[ch["initial_state"].isin(["centreBounce", "ballUp", "throwIn"])].copy()
        sc = sc.sort_values(["match_id", "chain_number", "display_order"]).reset_index(drop=True)
        sc = sc.merge(pbp, on=["match_id", "display_order"], how="left")

        sc["is_disp"] = sc["description"].isin(["Kick", "Handball", "Ground Kick"])
        sc["is_kick"] = sc["description"].isin(["Kick", "Ground Kick"])
        sc["is_gfh"] = sc["description"] == "Gather From Hitout"
        sc["is_rhbg"] = sc["description"] == "Ruck Hard Ball Get"
        sc["has_pid"] = sc["player_id"].notna()

        fp = sc[sc["has_pid"]].groupby(["match_id", "chain_number"], sort=False).first().reset_index()
        fp = fp[[
            "match_id", "chain_number", "player_id", "team_id", "description",
            "exp_pts", "delta_epv", "points_diff",
        ]].rename(columns={
            "player_id": "fp_pid", "team_id": "fp_tid", "description": "fp_desc",
            "exp_pts": "fp_ep", "delta_epv": "fp_depv", "points_diff": "fp_pts_diff",
        })

        fd = sc[sc["is_disp"] & sc["has_pid"]].groupby(
            ["match_id", "chain_number"], sort=False
        ).first().reset_index()
        fd = fd[[
            "match_id", "chain_number", "player_id", "description", "x", "y", "exp_pts", "delta_epv",
        ]].rename(columns={
            "player_id": "disp_pid", "description": "disp_desc", "x": "disp_x", "y": "disp_y",
            "exp_pts": "disp_ep", "delta_epv": "disp_depv",
        })

        cagg = sc.groupby(["match_id", "chain_number"], sort=False).agg(
            round_number=("round_number", "first"),
            utc_start_time=("utc_start_time", "first"),
            initial_state=("initial_state", "first"),
            final_state=("final_state", "first"),
            chain_team_id=("chain_team_id", "first"),
            home_team_id=("home_team_id", "first"),
            away_team_id=("away_team_id", "first"),
            venue_length=("venue_length", "first"),
            venue_width=("venue_width", "first"),
            period=("period", "first"),
            period_seconds=("period_seconds", "first"),
            start_x=("x", "first"),
            start_y=("y", "first"),
            end_x=("x", "last"),
            end_y=("y", "last"),
            n_rows=("display_order", "size"),
            has_disp=("is_disp", "any"),
            has_kick=("is_kick", "any"),
            has_gfh=("is_gfh", "any"),
            has_rhbg=("is_rhbg", "any"),
            first_ep=("exp_pts", "first"),
            last_ep=("exp_pts", "last"),
            max_ep=("exp_pts", "max"),
            sum_depv=("delta_epv", "sum"),
        ).reset_index()
        cagg["season"] = yr
        cagg = cagg.merge(fp, on=["match_id", "chain_number"], how="left")
        cagg = cagg.merge(fd, on=["match_id", "chain_number"], how="left")
        stop_dfs.append(cagg)

        del ch, ch_ord, pbp, kdf, sc, fp, fd, cagg
        gc.collect()

    pdet = pd.concat(pd_list, ignore_index=True)
    pg = pd.concat(pg_list, ignore_index=True)
    ps = pd.concat(ps_list, ignore_index=True)
    duels = pd.concat(duel_dfs, ignore_index=True)
    stops = pd.concat(stop_dfs, ignore_index=True)

    pg["match_date"] = pd.to_datetime(pg["utc_start_time"]).dt.date
    duels = duels.merge(weather[WEATHER_COLS], on="match_id", how="left")
    stops = stops.merge(weather[WEATHER_COLS], on="match_id", how="left")

    return weather, pdet, pg, ps, duels, stops


def build_player_registry(pdet: pd.DataFrame, pg: pd.DataFrame, active_start: int):
    p_bio = pdet.sort_values("season").groupby("player_id").last().reset_index()
    bio_map = p_bio.set_index("player_id")[
        ["player_name", "height_cm", "weight_kg", "position", "team", "season"]
    ].to_dict("index")

    pg_meta = pg.sort_values(["season", "round"]).groupby("player_id").agg(
        latest_name=("player_name", "last"),
        latest_team=("team", "last"),
        latest_pos=("position_group", "last"),
        last_season=("season", "max"),
        games_all=("match_id", "nunique"),
        games_active=("season", lambda x: int((x >= active_start).sum())),
    ).to_dict("index")

    def get_name(pid: str) -> str:
        if pid in pg_meta and pd.notna(pg_meta[pid]["latest_name"]):
            return str(pg_meta[pid]["latest_name"])
        if pid in bio_map and pd.notna(bio_map[pid]["player_name"]):
            return str(bio_map[pid]["player_name"])
        return str(pid)

    def get_team(pid: str) -> str:
        if pid in pg_meta and pd.notna(pg_meta[pid]["latest_team"]):
            return str(pg_meta[pid]["latest_team"])
        if pid in bio_map and pd.notna(bio_map[pid]["team"]):
            return str(bio_map[pid]["team"])
        return "Unknown"

    def get_pos(pid: str) -> str:
        if pid in pg_meta and pd.notna(pg_meta[pid]["latest_pos"]):
            return str(pg_meta[pid]["latest_pos"])
        if pid in bio_map and pd.notna(bio_map[pid]["position"]):
            return str(bio_map[pid]["position"])
        return "UNKNOWN"

    def get_last_season(pid: str) -> int:
        if pid in pg_meta and pd.notna(pg_meta[pid]["last_season"]):
            return int(pg_meta[pid]["last_season"])
        if pid in bio_map and pd.notna(bio_map[pid]["season"]):
            return int(bio_map[pid]["season"])
        return 0

    def is_active(pid: str) -> bool:
        return bool(pid in pg_meta and pg_meta[pid]["games_active"] > 0)

    return p_bio, pg_meta, get_name, get_team, get_pos, get_last_season, is_active


# ---------------------------------------------------------------------------
# Part A: AFL Aerial Contests (xMark + Key-Defender Aerial Stoppers)
# ---------------------------------------------------------------------------

def build_part_a_aerial(
    duels: pd.DataFrame,
    weather: pd.DataFrame,
    p_bio: pd.DataFrame,
    pg: pd.DataFrame,
    ps: pd.DataFrame,
    registry: tuple,
    start_season: int,
    end_season: int,
    active_start: int,
    run_expanding_oos: bool = True,
) -> pd.DataFrame:
    _, _, get_name, get_team, get_pos, get_last_season, is_active_fn = registry

    duels = duels.copy()
    duels["is_mark_att"] = (duels["out_desc"].isin(MARK_OUTS) & (~duels["def_win"])).astype(int)
    duels["is_mark_def"] = (duels["out_desc"].isin(MARK_OUTS) & (duels["def_win"])).astype(int)
    duels["is_cmark_any"] = duels["out_desc"].isin(MARK_OUTS).astype(int)
    duels["is_spoil"] = (duels["out_desc"].isin(SPOIL_OUTS) & (duels["def_win"])).astype(int)
    duels["is_def_win"] = (duels["is_mark_def"] | duels["is_spoil"]).astype(int)
    duels["y_out3"] = np.where(duels["is_mark_att"] == 1, 0, np.where(duels["is_mark_def"] == 1, 1, 2))

    print(f"\n=== PART A: AERIAL CONTESTS ({start_season}-{end_season}) ===")
    print(f"Strict Aerial Duels: {len(duels):,} across {duels['match_id'].nunique()} matches")
    print(
        f"  mark_att={duels['is_mark_att'].mean()*100:.2f}% | "
        f"mark_def={duels['is_mark_def'].mean()*100:.2f}% | "
        f"spoil={duels['is_spoil'].mean()*100:.2f}% | "
        f"any_cmark={duels['is_cmark_any'].mean()*100:.2f}%"
    )

    # Strictly causal (< match_date) priors for Track B validation
    duels["match_date"] = pd.to_datetime(duels["match_date"])
    duels = duels.sort_values(["match_date", "match_id", "display_order"]).reset_index(drop=True)

    p_att_base = float(duels["is_mark_att"].mean())
    p_def_base = float(duels["is_mark_def"].mean())
    p_dw_base = float(duels["is_def_win"].mean())
    p_sp_base = float(duels["is_spoil"].mean())

    add_causal_eb_prior(duels, "kick_pid", "is_mark_att", p_att_base, 25.0, "kicker_att_mark_prior")
    add_causal_eb_prior(duels, "kick_pid", "is_mark_def", p_def_base, 25.0, "kicker_def_mark_prior")
    add_causal_eb_prior(duels, "kick_pid", "is_def_win", p_dw_base, 25.0, "kicker_def_win_prior")

    add_causal_eb_prior(duels, "target_pid", "is_mark_att", p_att_base, 20.0, "target_att_mark_prior")
    add_causal_eb_prior(duels, "target_pid", "is_mark_def", p_def_base, 20.0, "target_def_mark_prior")
    add_causal_eb_prior(duels, "target_pid", "is_spoil", p_sp_base, 20.0, "target_spoil_prior")

    h_map = p_bio.set_index("player_id")["height_cm"].to_dict()
    w_map = p_bio.set_index("player_id")["weight_kg"].to_dict()
    duels["target_height_cm"] = duels["target_pid"].map(h_map)
    duels["target_weight_kg"] = duels["target_pid"].map(w_map)
    duels["kicker_height_cm"] = duels["kick_pid"].map(h_map)

    add_causal_eb_prior(duels, "kick_tid", "is_mark_att", p_att_base, 80.0, "kick_team_att_mark_prior")
    add_causal_eb_prior(duels, "kick_tid", "is_mark_def", p_def_base, 80.0, "kick_team_def_mark_prior")
    add_causal_eb_prior(duels, "opp_tid", "is_mark_def", p_def_base, 80.0, "opp_team_def_mark_prior")
    add_causal_eb_prior(duels, "opp_tid", "is_def_win", p_dw_base, 80.0, "opp_team_def_win_prior")
    add_causal_eb_prior(duels, "opp_tid", "is_spoil", p_sp_base, 80.0, "opp_team_spoil_prior")

    pg_dates = duels[["match_id", "match_date"]].drop_duplicates("match_id")
    pg_m = pg[["match_id", "player_id", "spoils", "contested_marks"]].merge(pg_dates, on="match_id", how="inner")
    pg_m = pg_m.merge(p_bio[["player_id", "height_cm"]], on="player_id", how="left")
    pg_daily = pg_m.groupby(["player_id", "match_date"], sort=True).agg(
        sp=("spoils", "sum"), cm=("contested_marks", "sum"), g=("match_id", "count")
    ).reset_index()
    for c, pm, p0 in [("sp", 10.0, 1.4), ("cm", 10.0, 0.45)]:
        cs = pg_daily.groupby("player_id")[c].cumsum() - pg_daily[c]
        cg = pg_daily.groupby("player_id")["g"].cumsum() - pg_daily["g"]
        pg_daily[f"prior_{c}_pg"] = (cs + pm * p0) / (cg + pm)
    pg_m = pg_m.merge(
        pg_daily[["player_id", "match_date", "prior_sp_pg", "prior_cm_pg"]],
        on=["player_id", "match_date"], how="left",
    )
    ch_pt = duels[["match_id", "kick_pid", "kick_tid"]].rename(
        columns={"kick_pid": "player_id", "kick_tid": "team_id"}
    ).drop_duplicates()
    pg_m = pg_m.merge(ch_pt, on=["match_id", "player_id"], how="inner")

    team_lineup_aerial = pg_m.groupby(["match_id", "team_id"]).agg(
        top3_spoil_pg=("prior_sp_pg", lambda s: topk_mean(s, 3)),
        top3_cmark_pg=("prior_cm_pg", lambda s: topk_mean(s, 3)),
        sum_spoil_pg=("prior_sp_pg", "sum"),
        sum_cmark_pg=("prior_cm_pg", "sum"),
        top3_height=("height_cm", lambda s: topk_mean(s.dropna(), 3) if s.notna().any() else np.nan),
    ).reset_index()

    duels = duels.merge(
        team_lineup_aerial.rename(columns={
            "team_id": "kick_tid", "top3_cmark_pg": "kick_lineup_top3_cm",
            "sum_cmark_pg": "kick_lineup_sum_cm", "top3_height": "kick_lineup_top3_ht",
            "top3_spoil_pg": "kick_lineup_top3_sp", "sum_spoil_pg": "kick_lineup_sum_sp",
        }), on=["match_id", "kick_tid"], how="left",
    )
    duels = duels.merge(
        team_lineup_aerial.rename(columns={
            "team_id": "opp_tid", "top3_cmark_pg": "opp_lineup_top3_cm",
            "sum_cmark_pg": "opp_lineup_sum_cm", "top3_height": "opp_lineup_top3_ht",
            "top3_spoil_pg": "opp_lineup_top3_sp", "sum_spoil_pg": "opp_lineup_sum_sp",
        }), on=["match_id", "opp_tid"], how="left",
    )

    # 5-fold match-grouped OOS (Track A player-blind for attribution + Track B validation)
    gkf = GroupKFold(n_splits=5)
    p3_geo_cv = np.zeros((len(duels), 3))
    pdw_geo_cv = np.zeros(len(duels))
    p3_full_cv = np.zeros((len(duels), 3)) if run_expanding_oos else None

    for _, (tr, va) in enumerate(gkf.split(duels, duels["y_out3"], groups=duels["match_id"])):
        m3 = lgb.LGBMClassifier(**LGB_MULTI)
        m3.fit(
            duels.iloc[tr][GEO_FEATS], duels.iloc[tr]["y_out3"],
            eval_set=[(duels.iloc[va][GEO_FEATS], duels.iloc[va]["y_out3"])],
            callbacks=[lgb.early_stopping(30, verbose=False)],
        )
        p3_geo_cv[va] = m3.predict_proba(duels.iloc[va][GEO_FEATS])

        mdw = lgb.LGBMClassifier(**LGB_BIN)
        mdw.fit(
            duels.iloc[tr][GEO_FEATS], duels.iloc[tr]["is_def_win"],
            eval_set=[(duels.iloc[va][GEO_FEATS], duels.iloc[va]["is_def_win"])],
            callbacks=[lgb.early_stopping(30, verbose=False)],
        )
        pdw_geo_cv[va] = mdw.predict_proba(duels.iloc[va][GEO_FEATS])[:, 1]

        if run_expanding_oos:
            m3f = lgb.LGBMClassifier(**LGB_MULTI)
            m3f.fit(
                duels.iloc[tr][FULL_FEATS], duels.iloc[tr]["y_out3"],
                eval_set=[(duels.iloc[va][FULL_FEATS], duels.iloc[va]["y_out3"])],
                callbacks=[lgb.early_stopping(30, verbose=False)],
            )
            p3_full_cv[va] = m3f.predict_proba(duels.iloc[va][FULL_FEATS])

    if run_expanding_oos and end_season >= active_start:
        eval_years = [yr for yr in range(active_start, end_season + 1) if yr - 2 >= start_season]
        if eval_years:
            p3_geo_exp = np.full((len(duels), 3), np.nan)
            p3_full_exp = np.full((len(duels), 3), np.nan)
            for test_yr in eval_years:
                tr = (duels["season"] < test_yr).values
                va = (duels["season"] == test_yr).values
                tr_sub = (duels["season"] < (test_yr - 1)).values
                es_sub = (duels["season"] == (test_yr - 1)).values
                for feats, arr3 in [(GEO_FEATS, p3_geo_exp), (FULL_FEATS, p3_full_exp)]:
                    m3 = lgb.LGBMClassifier(**LGB_MULTI)
                    m3.fit(
                        duels.loc[tr_sub, feats], duels.loc[tr_sub, "y_out3"],
                        eval_set=[(duels.loc[es_sub, feats], duels.loc[es_sub, "y_out3"])],
                        callbacks=[lgb.early_stopping(30, verbose=False)],
                    )
                    best_it = max(50, m3.best_iteration_)
                    m3_refit = lgb.LGBMClassifier(**{**LGB_MULTI, "n_estimators": best_it})
                    m3_refit.fit(duels.loc[tr, feats], duels.loc[tr, "y_out3"])
                    arr3[va] = m3_refit.predict_proba(duels.loc[va, feats])

            m_exp = duels["season"].isin(eval_years).values
            y3_e = duels.loc[m_exp, "y_out3"].values
            eps = 1e-12
            ll3_g = -np.log(np.clip(p3_geo_exp[m_exp][np.arange(len(y3_e)), y3_e], eps, 1.0))
            ll3_f = -np.log(np.clip(p3_full_exp[m_exp][np.arange(len(y3_e)), y3_e], eps, 1.0))
            d_ll3, lo3, hi3 = match_bootstrap_ci(duels.loc[m_exp, "match_id"].values, ll3_f - ll3_g)
            print(
                f"  Expanding OOS ({eval_years[0]}-{eval_years[-1]}, n={m_exp.sum():,}) 3-Class LL: "
                f"Geo={ll3_g.mean():.5f} | Full={ll3_f.mean():.5f} | Delta={d_ll3:+.5f} [{lo3:+.5f}, {hi3:+.5f}]"
            )

    duels["xM_att"] = p3_geo_cv[:, 0]
    duels["xM_def"] = p3_geo_cv[:, 1]
    duels["xM_any"] = p3_geo_cv[:, 0] + p3_geo_cv[:, 1]
    duels["xDefWin"] = pdw_geo_cv

    # Chronological match parity for split-half reliability audit
    m_order = (
        duels[["match_id", "match_date"]].drop_duplicates("match_id")
        .sort_values(["match_date", "match_id"]).reset_index(drop=True)
    )
    m_order["match_parity"] = np.arange(len(m_order)) % 2
    duels = duels.merge(m_order[["match_id", "match_parity"]], on="match_id", how="left")

    # 1. Attacking Target Contested Marks AE
    t_duels = duels[duels["target_pid"].notna()].copy()
    t_duels["att_m_ae"] = t_duels["is_mark_att"] - t_duels["xM_att"]

    # 2. Defensive Intercept Contested Marks AE (conditional on def_win)
    def_duels = duels[duels["def_win"] == True].copy()
    p_im_cond = np.zeros(len(def_duels))
    for _, (tr, va) in enumerate(gkf.split(def_duels, def_duels["is_mark_def"], groups=def_duels["match_id"])):
        m = lgb.LGBMClassifier(**LGB_BIN)
        m.fit(
            def_duels.iloc[tr][GEO_FEATS], def_duels.iloc[tr]["is_mark_def"],
            eval_set=[(def_duels.iloc[va][GEO_FEATS], def_duels.iloc[va]["is_mark_def"])],
            callbacks=[lgb.early_stopping(30, verbose=False)],
        )
        p_im_cond[va] = m.predict_proba(def_duels.iloc[va][GEO_FEATS])[:, 1]
    def_duels["xIM_cond"] = p_im_cond
    def_duels["im_ae"] = def_duels["is_mark_def"] - def_duels["xIM_cond"]
    def_duels["stop_val"] = (1.0 - def_duels["xDefWin"]) * np.where(def_duels["is_mark_def"] == 1, 1.8, 1.0)

    # 3. Spoil-to-Retention Quality AE
    spoils_df = duels[duels["is_spoil"] == 1].copy()
    spoils_df["spoil_ret"] = (
        (spoils_df["next1_tid"] == spoils_df["out_tid"])
        | spoils_df["next1_desc"].isin(["Out of Bounds", "Ball Up Call"])
    ).astype(int)
    p_sr = np.zeros(len(spoils_df))
    for _, (tr, va) in enumerate(gkf.split(spoils_df, spoils_df["spoil_ret"], groups=spoils_df["match_id"])):
        m = lgb.LGBMClassifier(**LGB_BIN)
        m.fit(
            spoils_df.iloc[tr][GEO_FEATS], spoils_df.iloc[tr]["spoil_ret"],
            eval_set=[(spoils_df.iloc[va][GEO_FEATS], spoils_df.iloc[va]["spoil_ret"])],
            callbacks=[lgb.early_stopping(30, verbose=False)],
        )
        p_sr[va] = m.predict_proba(spoils_df.iloc[va][GEO_FEATS])[:, 1]
    spoils_df["xSpoilRet"] = p_sr
    spoils_df["spoil_ret_ae"] = spoils_df["spoil_ret"] - spoils_df["xSpoilRet"]

    # 4. Combined Player Contested Marks AE (Att Target + Def Intercept)
    comb_m = pd.concat([
        t_duels[["season", "match_id", "match_parity", "target_pid", "is_mark_att", "xM_att", "att_m_ae"]].rename(
            columns={"target_pid": "player_id", "is_mark_att": "M", "xM_att": "xM", "att_m_ae": "M_ae"}
        ).assign(role_side="ATT"),
        def_duels[["season", "match_id", "match_parity", "out_pid", "is_mark_def", "xIM_cond", "im_ae"]].rename(
            columns={"out_pid": "player_id", "is_mark_def": "M", "xIM_cond": "xM", "im_ae": "M_ae"}
        ).assign(role_side="DEF"),
    ], ignore_index=True)

    # 5. Champion Data 1-on-1 Defensive Aerial Win/Halve AE
    ps_1v1 = ps[ps["contest_def_one_on_ones"] > 0].copy()
    ps_1v1 = ps_1v1.merge(m_order[["match_id", "match_parity"]], on="match_id", how="left")
    ps_1v1["match_parity"] = ps_1v1["match_parity"].fillna(
        ps_1v1["match_id"].astype("category").cat.codes % 2
    ).astype(int)
    ps_1v1["def_wins"] = ps_1v1["contest_def_one_on_ones"] - ps_1v1["contest_def_losses"]
    team_i50 = ps.groupby(["match_id", "team_status"])["inside50s"].sum().unstack()
    ps_1v1["opp_i50"] = np.where(
        ps_1v1["team_status"] == "home",
        ps_1v1["match_id"].map(team_i50["away"]),
        ps_1v1["match_id"].map(team_i50["home"]),
    )
    ps_1v1 = ps_1v1.merge(weather[WEATHER_COLS], on="match_id", how="left")
    ps_1v1["is_home"] = (ps_1v1["team_status"] == "home").astype(int)
    ps_1v1["pos_code"] = ps_1v1["position"].astype("category").cat.codes

    d1_feats = ["season", "opp_i50", "eff_precip", "eff_wind", "eff_is_rain", "is_roof", "is_home", "pos_code"]
    p_1v1_win = np.zeros(len(ps_1v1))
    for _, (tr, va) in enumerate(gkf.split(ps_1v1, groups=ps_1v1["match_id"])):
        tr_df = ps_1v1.iloc[tr]
        X_tr = pd.concat([tr_df[d1_feats], tr_df[d1_feats]], ignore_index=True)
        y_tr = np.concatenate([np.ones(len(tr_df)), np.zeros(len(tr_df))])
        w_tr = np.concatenate([tr_df["def_wins"].values, tr_df["contest_def_losses"].values])
        keep = w_tr > 0
        m = lgb.LGBMClassifier(
            objective="binary", learning_rate=0.03, num_leaves=15, min_child_samples=50,
            n_estimators=120, random_state=42, n_jobs=-1, verbose=-1,
        )
        m.fit(X_tr.iloc[keep], y_tr[keep], sample_weight=w_tr[keep])
        p_1v1_win[va] = m.predict_proba(ps_1v1.iloc[va][d1_feats])[:, 1]
    ps_1v1["xDef1v1WinRate"] = p_1v1_win
    ps_1v1["xDef1v1Wins"] = ps_1v1["contest_def_one_on_ones"] * ps_1v1["xDef1v1WinRate"]
    ps_1v1["def1v1_ae"] = ps_1v1["def_wins"] - ps_1v1["xDef1v1Wins"]

    print("\n--- Part A Odd-vs-Even Split-Half Reliability (2021-2026) ---")
    split_half_report(comb_m, "player_id", "M_ae", min_each=30, label="Combined CMarks AE (M - xM)")
    split_half_report(t_duels, "target_pid", "att_m_ae", min_each=25, label="Attacking Target CMarks AE")
    split_half_report(def_duels, "out_pid", "im_ae", min_each=30, label="Defensive Intercept CMarks AE")
    split_half_report(ps_1v1, "player_id", "def1v1_ae", wt_col="contest_def_one_on_ones", min_each=20, label="1-on-1 Def Aerial Win AE")
    split_half_report(def_duels, "out_pid", "stop_val", min_each=30, label="Chains Def Aerial Stop Value")

    # Aggregate player-level tables for BOTH windows
    window_specs = [
        (f"{start_season}-{end_season}", start_season, end_season, 80, 60, 50, 120, 60),
        (f"{active_start}-{end_season}", active_start, end_season, 40, 30, 25, 60, 30),
    ]
    out_frames = []
    for w_label, y0, y1, min_cm, min_att, min_1v1_comp, min_dd_comp, min_1v1_only in window_specs:
        pg_w = pg[(pg["season"] >= y0) & (pg["season"] <= y1)]
        games_map = pg_w.groupby("player_id")["match_id"].nunique().to_dict()

        cm_w = comb_m[(comb_m["season"] >= y0) & (comb_m["season"] <= y1)].groupby("player_id").agg(
            n_duels=("M", "size"),
            cmarks=("M", "sum"),
            xm=("xM", "sum"),
            m_ae=("M_ae", "sum"),
        ).reset_index()

        att_w = t_duels[(t_duels["season"] >= y0) & (t_duels["season"] <= y1)].groupby("target_pid").agg(
            att_duels=("is_mark_att", "size"),
            att_cmarks=("is_mark_att", "sum"),
            att_xm=("xM_att", "sum"),
            att_m_ae=("att_m_ae", "sum"),
        ).reset_index().rename(columns={"target_pid": "player_id"})

        def_w = def_duels[(def_duels["season"] >= y0) & (def_duels["season"] <= y1)].groupby("out_pid").agg(
            def_duels=("is_mark_def", "size"),
            int_cmarks=("is_mark_def", "sum"),
            def_xim=("xIM_cond", "sum"),
            im_ae=("im_ae", "sum"),
            spoils=("is_spoil", "sum"),
            stop_val=("stop_val", "sum"),
        ).reset_index().rename(columns={"out_pid": "player_id"})

        sr_w = spoils_df[(spoils_df["season"] >= y0) & (spoils_df["season"] <= y1)].groupby("out_pid").agg(
            spoil_ret_ae=("spoil_ret_ae", "sum"),
        ).reset_index().rename(columns={"out_pid": "player_id"})

        d1_w = ps_1v1[(ps_1v1["season"] >= y0) & (ps_1v1["season"] <= y1)].groupby("player_id").agg(
            games_1v1=("match_id", "nunique"),
            n_1v1=("contest_def_one_on_ones", "sum"),
            wins_1v1=("def_wins", "sum"),
            losses_1v1=("contest_def_losses", "sum"),
            xwins_1v1=("xDef1v1Wins", "sum"),
            def1v1_ae=("def1v1_ae", "sum"),
        ).reset_index()

        df = cm_w.merge(att_w, on="player_id", how="outer") \
                 .merge(def_w, on="player_id", how="outer") \
                 .merge(sr_w, on="player_id", how="left") \
                 .merge(d1_w, on="player_id", how="outer")

        int_cols = [
            "n_duels", "cmarks", "att_duels", "att_cmarks", "def_duels",
            "int_cmarks", "spoils", "games_1v1", "n_1v1", "wins_1v1", "losses_1v1",
        ]
        flt_cols = ["xm", "m_ae", "att_xm", "att_m_ae", "def_xim", "im_ae", "stop_val", "spoil_ret_ae", "xwins_1v1", "def1v1_ae"]
        for c in int_cols:
            df[c] = df[c].fillna(0).astype(np.int64)
        for c in flt_cols:
            df[c] = df[c].fillna(0.0).astype(np.float64)

        df["window"] = w_label
        df["player_id"] = df["player_id"].astype(str)
        df["player_name"] = df["player_id"].map(get_name)
        df["team"] = df["player_id"].map(get_team)
        df["pos"] = df["player_id"].map(get_pos)
        df["last_season"] = df["player_id"].map(get_last_season).astype(np.int64)
        df["is_active"] = df["player_id"].map(is_active_fn).astype(bool)
        df["games"] = df["player_id"].map(games_map).fillna(0).astype(np.int64)

        df["m_ae_pct"] = np.where(df["n_duels"] > 0, df["m_ae"] / df["n_duels"] * 100.0, 0.0)
        df["att_m_ae_pct"] = np.where(df["att_duels"] > 0, df["att_m_ae"] / df["att_duels"] * 100.0, 0.0)
        df["im_ae_pct"] = np.where(df["def_duels"] > 0, df["im_ae"] / df["def_duels"] * 100.0, 0.0)
        df["win_pct_1v1"] = np.where(df["n_1v1"] > 0, df["wins_1v1"] / df["n_1v1"] * 100.0, 0.0)
        df["xwin_pct_1v1"] = np.where(df["n_1v1"] > 0, df["xwins_1v1"] / df["n_1v1"] * 100.0, 0.0)

        df["qual_marker"] = (df["n_duels"] >= min_cm)
        df["qual_att_marker"] = (df["att_duels"] >= min_att)
        is_def_pos = df["pos"].isin(["KEY_DEFENDER", "MEDIUM_DEFENDER"])
        df["qual_stopper"] = is_def_pos & (df["n_1v1"] >= min_1v1_comp) & (df["def_duels"] >= min_dd_comp)
        df["qual_stopper_1v1"] = is_def_pos & (df["n_1v1"] >= min_1v1_only)

        # Compute composite z-scores relative to the qualifying defender cohort
        kd_sub = df[df["qual_stopper"]]
        has_def_act = (df["n_1v1"] > 0) | (df["def_duels"] > 0)
        for c in ["def1v1_ae", "im_ae", "stop_val"]:
            mu = float(kd_sub[c].mean()) if len(kd_sub) > 1 else 0.0
            sd = float(kd_sub[c].std(ddof=1)) if len(kd_sub) > 1 else 1.0
            sd = sd if sd > 1e-12 else 1.0
            df[f"z_{c}"] = np.where(has_def_act, (df[c] - mu) / sd, 0.0)
        df["stopper_z"] = np.where(
            has_def_act,
            0.45 * df["z_def1v1_ae"] + 0.35 * df["z_im_ae"] + 0.20 * df["z_stop_val"],
            0.0,
        )

        # Round floats cleanly for compact parquet + display
        for c in [
            "xm", "m_ae", "m_ae_pct", "att_xm", "att_m_ae", "att_m_ae_pct",
            "def_xim", "im_ae", "im_ae_pct", "xwins_1v1", "win_pct_1v1", "xwin_pct_1v1",
            "def1v1_ae", "spoil_ret_ae", "stop_val", "z_def1v1_ae", "z_im_ae", "z_stop_val", "stopper_z",
        ]:
            df[c] = df[c].round(4)

        col_order = [
            "window", "player_id", "player_name", "team", "pos", "is_active", "last_season", "games",
            "n_duels", "cmarks", "xm", "m_ae", "m_ae_pct", "qual_marker",
            "att_duels", "att_cmarks", "att_xm", "att_m_ae", "att_m_ae_pct", "qual_att_marker",
            "def_duels", "int_cmarks", "def_xim", "im_ae", "im_ae_pct",
            "games_1v1", "n_1v1", "wins_1v1", "losses_1v1", "xwins_1v1",
            "win_pct_1v1", "xwin_pct_1v1", "def1v1_ae",
            "spoils", "spoil_ret_ae", "stop_val",
            "z_def1v1_ae", "z_im_ae", "z_stop_val", "stopper_z", "qual_stopper", "qual_stopper_1v1",
        ]
        out_frames.append(df[col_order].sort_values(["m_ae", "stopper_z"], ascending=False).reset_index(drop=True))

    aerial_df = pd.concat(out_frames, ignore_index=True)
    return aerial_df


# ---------------------------------------------------------------------------
# Part B: AFL Ruck xHTA & Pure Stoppage Rover Ownership
# ---------------------------------------------------------------------------

def build_part_b_stoppage(
    stops: pd.DataFrame,
    weather: pd.DataFrame,
    p_bio: pd.DataFrame,
    pg: pd.DataFrame,
    registry: tuple,
    start_season: int,
    end_season: int,
    active_start: int,
    run_expanding_oos: bool = True,
) -> pd.DataFrame:
    _, _, get_name, get_team, get_pos, get_last_season, is_active_fn = registry
    h_map = p_bio.set_index("player_id")["height_cm"].to_dict()
    w_map = p_bio.set_index("player_id")["weight_kg"].to_dict()

    m_order = (
        pg[["match_id", "match_date"]].drop_duplicates("match_id")
        .sort_values(["match_date", "match_id"]).reset_index(drop=True)
    )
    m_order["match_parity"] = np.arange(len(m_order)) % 2
    parity_map = m_order.set_index("match_id")["match_parity"].to_dict()

    stops = stops.copy()
    stops["match_date"] = pd.to_datetime(stops["utc_start_time"]).dt.date
    stops["match_parity"] = stops["match_id"].map(parity_map).fillna(0).astype(int)

    half = stops["venue_length"].fillna(160.0) / 2.0
    stops["half"] = half
    stops["abs_start_y"] = stops["start_y"].abs()
    stops["goal_dist"] = np.hypot(np.maximum(0.0, half - stops["start_x"]), stops["abs_start_y"])
    stops["fwd_gain"] = stops["end_x"] - stops["start_x"]
    stops["stop_type"] = stops["initial_state"].map({"centreBounce": 0, "ballUp": 1, "throwIn": 2})
    stops["zone_id"] = np.select(
        [stops["start_x"] > half - 50.0, stops["start_x"] > 0.0, stops["start_x"] > -(half - 50.0)],
        [3, 2, 1], default=0,
    )
    stops["is_home_chain"] = (stops["chain_team_id"] == stops["home_team_id"]).astype(int)
    stops["is_cleared"] = (
        (stops["has_disp"] & (~stops["final_state"].isin(["ballUpCall"]))) | (stops["fwd_gain"] >= 15.0)
    ).astype(int)
    stops["post_clear_ep"] = np.where(
        stops["disp_ep"].notna() & stops["disp_depv"].notna(),
        stops["disp_ep"] + stops["disp_depv"],
        stops["fp_ep"].fillna(stops["last_ep"]).fillna(0.0),
    )

    print(f"\n=== PART B: RUCK xHTA & STOPPAGE OWNERSHIP ({start_season}-{end_season}) ===")
    print(f"Total Stoppage Chains: {len(stops):,} across {stops['match_id'].nunique()} matches")

    # Match-level OLS for empirical marginal EPV value of HTA vs non-HTA hitouts
    tm_ruck = pg.groupby(["match_id", "team_id", "season"]).agg(
        rc=("ruck_contests", "sum"),
        ho=("hitouts", "sum"),
        hta=("hitouts_to_advantage", "sum"),
        clr=("clearances", "sum"),
    ).reset_index()
    tm_ruck["non_hta_ho"] = tm_ruck["ho"] - tm_ruck["hta"]

    tm_stop = stops[stops["fp_pid"].notna()].groupby(["match_id", "chain_team_id"]).agg(
        stop_ep_sum=("post_clear_ep", "sum"),
    ).reset_index().rename(columns={"chain_team_id": "team_id"})

    hm_map = stops[["match_id", "home_team_id", "away_team_id"]].drop_duplicates("match_id")
    tm = tm_ruck.merge(tm_stop, on=["match_id", "team_id"], how="inner").merge(hm_map, on="match_id", how="inner")
    th = tm[tm["team_id"] == tm["home_team_id"]].set_index("match_id")
    ta = tm[tm["team_id"] == tm["away_team_id"]].set_index("match_id")
    common_m = th.index.intersection(ta.index)
    md = pd.DataFrame(index=common_m)
    for c in ["hta", "non_hta_ho", "stop_ep_sum"]:
        md[f"d_{c}"] = th.loc[common_m, c] - ta.loc[common_m, c]

    m_epv = ols_fit(md["d_stop_ep_sum"].values, md[["d_hta", "d_non_hta_ho"]])
    b_hta_epv = max(0.0, float(m_epv["params"]["d_hta"]))
    b_non_epv = max(0.0, float(m_epv["params"]["d_non_hta_ho"]))
    print(
        f"  Match OLS d_StoppageEPV ~ d_HTA + d_nonHTA_HO (n={len(md)}): "
        f"beta_HTA={b_hta_epv:+.4f} (t={m_epv['tvalues']['d_hta']:+.2f}), "
        f"beta_nonHTA={b_non_epv:+.4f} (t={m_epv['tvalues']['d_non_hta_ho']:+.2f})"
    )

    # Track B1: Ruckman xHTA & xHO
    rk = pg[pg["ruck_contests"] > 0].copy()
    rk["match_date"] = pd.to_datetime(rk["match_date"])
    rk = rk.sort_values(["match_date", "match_id", "player_id"]).reset_index(drop=True)
    rk["match_parity"] = rk["match_id"].map(parity_map).fillna(0).astype(int)
    rk["height_cm"] = rk["player_id"].map(h_map)
    rk["weight_kg"] = rk["player_id"].map(w_map)
    rk = rk.merge(weather[WEATHER_COLS], on="match_id", how="left")

    m_mix = stops.groupby("match_id").agg(
        n_cb=("stop_type", lambda s: (s == 0).sum()),
        n_bu=("stop_type", lambda s: (s == 1).sum()),
        n_ti=("stop_type", lambda s: (s == 2).sum()),
    ).reset_index()
    m_mix["n_tot_stop"] = m_mix["n_cb"] + m_mix["n_bu"] + m_mix["n_ti"]
    m_mix["cb_share"] = m_mix["n_cb"] / m_mix["n_tot_stop"].clip(1)
    m_mix["ti_share"] = m_mix["n_ti"] / m_mix["n_tot_stop"].clip(1)
    rk = rk.merge(m_mix[["match_id", "cb_share", "ti_share", "n_tot_stop"]], on="match_id", how="left")

    base_ho_rate = float(rk["hitouts"].sum() / rk["ruck_contests"].sum())
    base_hta_rate = float(rk["hitouts_to_advantage"].sum() / rk["ruck_contests"].sum())
    base_hta_per_ho = float(rk["hitouts_to_advantage"].sum() / rk["hitouts"].sum())
    print(
        f"  Ruck contests: {int(rk['ruck_contests'].sum()):,} across {len(rk):,} player-matches | "
        f"HO/RC={base_ho_rate*100:.2f}% | HTA/RC={base_hta_rate*100:.2f}%"
    )

    rk_daily = rk.groupby(["player_id", "match_date"], sort=True).agg(
        rc=("ruck_contests", "sum"), ho=("hitouts", "sum"), hta=("hitouts_to_advantage", "sum")
    ).reset_index()
    for num, den, pm, p0, cname in [
        ("ho", "rc", 80.0, base_ho_rate, "own_ho_prior"),
        ("hta", "rc", 80.0, base_hta_rate, "own_hta_prior"),
        ("hta", "ho", 40.0, base_hta_per_ho, "own_hta_given_ho_prior"),
    ]:
        cn = rk_daily.groupby("player_id")[num].cumsum() - rk_daily[num]
        cd = rk_daily.groupby("player_id")[den].cumsum() - rk_daily[den]
        rk_daily[cname] = (cn + pm * p0) / (cd + pm)
        if cname == "own_ho_prior":
            rk_daily["own_prior_rc"] = cd

    rk = rk.merge(
        rk_daily[["player_id", "match_date", "own_ho_prior", "own_hta_prior", "own_hta_given_ho_prior", "own_prior_rc"]],
        on=["player_id", "match_date"], how="left",
    )
    tm_rc_sum = rk.groupby(["match_id", "team_id"])["ruck_contests"].transform("sum")
    rk["rc_share"] = rk["ruck_contests"] / tm_rc_sum.clip(1)
    rk["is_primary_ruck"] = (rk["rc_share"] >= 0.5).astype(int)

    opp_ruck_agg = rk.groupby(["match_id", "team_id"]).apply(
        lambda g: pd.Series({
            "opp_ruck_ho_prior": np.average(g["own_ho_prior"], weights=g["ruck_contests"]),
            "opp_ruck_hta_prior": np.average(g["own_hta_prior"], weights=g["ruck_contests"]),
            "opp_ruck_height": np.average(g["height_cm"].fillna(200.0), weights=g["ruck_contests"]),
            "opp_ruck_max_ht": g["height_cm"].max(),
        })
    ).reset_index()

    rk = rk.merge(hm_map, on="match_id", how="left")
    rk["opp_tid"] = np.where(rk["team_id"] == rk["home_team_id"], rk["away_team_id"], rk["home_team_id"])
    rk["is_home"] = (rk["team_id"] == rk["home_team_id"]).astype(int)
    rk = rk.merge(opp_ruck_agg.rename(columns={"team_id": "opp_tid"}), on=["match_id", "opp_tid"], how="left")

    gkf = GroupKFold(n_splits=5)
    p_hta_ctx = np.zeros(len(rk))
    p_ho_ctx = np.zeros(len(rk))
    p_hta_full = np.zeros(len(rk)) if run_expanding_oos else None

    for _, (tr, va) in enumerate(gkf.split(rk, groups=rk["match_id"])):
        p_hta_ctx[va] = fit_weighted_binom_lgb(rk.iloc[tr], rk.iloc[va], RUCK_CTX_FEATS, "hitouts_to_advantage", "ruck_contests")
        p_ho_ctx[va] = fit_weighted_binom_lgb(rk.iloc[tr], rk.iloc[va], RUCK_CTX_FEATS, "hitouts", "ruck_contests")
        if run_expanding_oos:
            p_hta_full[va] = fit_weighted_binom_lgb(rk.iloc[tr], rk.iloc[va], RUCK_FULL_FEATS, "hitouts_to_advantage", "ruck_contests")

    if run_expanding_oos:
        tot_rc = rk["ruck_contests"].sum()
        ll_ctx = binom_ll_per_trial(rk["hitouts_to_advantage"].values, rk["ruck_contests"].values, p_hta_ctx)
        ll_full = binom_ll_per_trial(rk["hitouts_to_advantage"].values, rk["ruck_contests"].values, p_hta_full)
        print(
            f"  5-Fold OOS HTA/RC LL: Ctx={ll_ctx.sum()/tot_rc:.5f} | Full={ll_full.sum()/tot_rc:.5f} | "
            f"Delta={(ll_full.sum()-ll_ctx.sum())/tot_rc:+.5f}"
        )

    rk["xHTA"] = rk["ruck_contests"] * p_hta_ctx
    rk["HTA_ae"] = rk["hitouts_to_advantage"] - rk["xHTA"]
    rk["xHO"] = rk["ruck_contests"] * p_ho_ctx
    rk["HO_ae"] = rk["hitouts"] - rk["xHO"]
    rk["ruck_epv_ae"] = rk["HTA_ae"] * b_hta_epv + (rk["HO_ae"] - rk["HTA_ae"]) * b_non_epv

    # Track B2: Stoppage-to-Clearance & Rover Ownership
    st_fp = stops[stops["fp_pid"].notna()].copy().reset_index(drop=True)
    st_fp["fp_type"] = np.select(
        [
            st_fp["fp_desc"] == "Gather From Hitout",
            st_fp["fp_desc"] == "Ruck Hard Ball Get",
            st_fp["fp_desc"].isin(["Hard Ball Get", "Hard Ball Get Crumb"]),
            st_fp["fp_desc"].isin(["Loose Ball Get", "Loose Ball Get Crumb"]),
            st_fp["fp_desc"].str.startswith("Free", na=False),
        ],
        [0, 1, 2, 3, 4], default=5,
    )
    st_fp["is_gfh_fp"] = (st_fp["fp_desc"] == "Gather From Hitout").astype(int)
    st_fp["is_unassisted"] = (st_fp["is_gfh_fp"] == 0).astype(int)
    st_fp["match_date"] = pd.to_datetime(st_fp["match_date"])
    st_fp = st_fp.sort_values(["match_date", "match_id", "chain_number"]).reset_index(drop=True)

    base_clr = float(st_fp["is_cleared"].mean())
    base_epv = float(st_fp["post_clear_ep"].mean())
    fp_daily = st_fp.groupby(["fp_pid", "match_date"], sort=True).agg(
        n=("is_cleared", "size"), clr=("is_cleared", "sum"), ep=("post_clear_ep", "sum")
    ).reset_index()
    cn = fp_daily.groupby("fp_pid")["n"].cumsum() - fp_daily["n"]
    cc = fp_daily.groupby("fp_pid")["clr"].cumsum() - fp_daily["clr"]
    ce = fp_daily.groupby("fp_pid")["ep"].cumsum() - fp_daily["ep"]
    fp_daily["rover_clr_prior"] = (cc + 25.0 * base_clr) / (cn + 25.0)
    fp_daily["rover_ep_prior"] = (ce + 25.0 * base_epv) / (cn + 25.0)
    st_fp = st_fp.merge(
        fp_daily[["fp_pid", "match_date", "rover_clr_prior", "rover_ep_prior"]],
        on=["fp_pid", "match_date"], how="left",
    )

    p_clr_geo = np.zeros(len(st_fp))
    ep_geo = np.zeros(len(st_fp))
    for _, (tr, va) in enumerate(gkf.split(st_fp, st_fp["is_cleared"], groups=st_fp["match_id"])):
        mc = lgb.LGBMClassifier(**LGB_STOP_C)
        mc.fit(
            st_fp.iloc[tr][STOP_GEO_FEATS], st_fp.iloc[tr]["is_cleared"],
            eval_set=[(st_fp.iloc[va][STOP_GEO_FEATS], st_fp.iloc[va]["is_cleared"])],
            callbacks=[lgb.early_stopping(30, verbose=False)],
        )
        p_clr_geo[va] = mc.predict_proba(st_fp.iloc[va][STOP_GEO_FEATS])[:, 1]

        mr = lgb.LGBMRegressor(**LGB_STOP_R)
        mr.fit(
            st_fp.iloc[tr][STOP_GEO_FEATS], st_fp.iloc[tr]["post_clear_ep"],
            eval_set=[(st_fp.iloc[va][STOP_GEO_FEATS], st_fp.iloc[va]["post_clear_ep"])],
            callbacks=[lgb.early_stopping(30, verbose=False)],
        )
        ep_geo[va] = mr.predict(st_fp.iloc[va][STOP_GEO_FEATS])

    st_fp["xClear"] = p_clr_geo
    st_fp["clear_ae"] = st_fp["is_cleared"] - st_fp["xClear"]
    st_fp["xStopEP"] = ep_geo
    st_fp["stop_ep_ae"] = st_fp["post_clear_ep"] - st_fp["xStopEP"]

    z_ep = st_fp.groupby(["stop_type", "zone_id"])["post_clear_ep"].mean()
    st_fp["opp_zone"] = 3 - st_fp["zone_id"]
    st_fp["V_win_loc"] = [z_ep.get((st, z), 0.7) for st, z in zip(st_fp["stop_type"], st_fp["zone_id"])]
    st_fp["V_opp_loc"] = [z_ep.get((st, oz), 0.7) for st, oz in zip(st_fp["stop_type"], st_fp["opp_zone"])]
    st_fp["V_neutral"] = 0.5 * (st_fp["V_win_loc"] - st_fp["V_opp_loc"])
    st_fp["stop_win_epv"] = st_fp["post_clear_ep"] - st_fp["V_neutral"]
    st_fp["rover_own_epv"] = np.where(
        st_fp["is_gfh_fp"] == 1, st_fp["stop_win_epv"] * 0.65, st_fp["stop_win_epv"]
    )
    st_fp["unassisted_epv"] = np.where(st_fp["is_unassisted"] == 1, st_fp["stop_win_epv"], 0.0)

    print("\n--- Part B Odd-vs-Even Split-Half Reliability (2021-2026) ---")
    split_half_report(rk, "player_id", "HTA_ae", wt_col="ruck_contests", min_each=150, label="Ruck HTA - xHTA (min 150 RC/half)", include_pg=True)
    split_half_report(rk, "player_id", "HO_ae", wt_col="ruck_contests", min_each=150, label="Ruck HO - xHO (min 150 RC/half)", include_pg=True)
    split_half_report(st_fp, "fp_pid", "rover_own_epv", min_each=40, label="Rover Stoppage Ownership EPV", include_pg=True)
    split_half_report(st_fp, "fp_pid", "clear_ae", min_each=40, label="Rover Clear - xClear", include_pg=True)

    window_specs = [
        (f"{start_season}-{end_season}", start_season, end_season, 1000, 160, 30),
        (f"{active_start}-{end_season}", active_start, end_season, 500, 80, 15),
    ]
    out_frames = []
    for w_label, y0, y1, min_rc, min_fp, min_gm_rov in window_specs:
        pg_w = pg[(pg["season"] >= y0) & (pg["season"] <= y1)]
        games_map = pg_w.groupby("player_id")["match_id"].nunique().to_dict()

        rk_w = rk[(rk["season"] >= y0) & (rk["season"] <= y1)].groupby("player_id").agg(
            ruck_games=("match_id", "nunique"),
            ruck_contests=("ruck_contests", "sum"),
            hitouts=("hitouts", "sum"),
            xho=("xHO", "sum"),
            ho_ae=("HO_ae", "sum"),
            hta=("hitouts_to_advantage", "sum"),
            xhta=("xHTA", "sum"),
            hta_ae=("HTA_ae", "sum"),
            ruck_epv_ae=("ruck_epv_ae", "sum"),
        ).reset_index()

        rv_w = st_fp[(st_fp["season"] >= y0) & (st_fp["season"] <= y1)].groupby("fp_pid").agg(
            fp_games=("match_id", "nunique"),
            n_fp=("chain_number", "size"),
            unassisted_fp=("is_unassisted", "sum"),
            gfh_fp=("is_gfh_fp", "sum"),
            clears=("is_cleared", "sum"),
            xclears=("xClear", "sum"),
            clear_ae=("clear_ae", "sum"),
            rover_own_epv=("rover_own_epv", "sum"),
            unassisted_epv=("unassisted_epv", "sum"),
            stop_ep_ae=("stop_ep_ae", "sum"),
        ).reset_index().rename(columns={"fp_pid": "player_id"})

        df = rk_w.merge(rv_w, on="player_id", how="outer")

        int_cols = [
            "ruck_games", "ruck_contests", "hitouts", "hta",
            "fp_games", "n_fp", "unassisted_fp", "gfh_fp", "clears",
        ]
        flt_cols = ["xho", "ho_ae", "xhta", "hta_ae", "ruck_epv_ae", "xclears", "clear_ae", "rover_own_epv", "unassisted_epv", "stop_ep_ae"]
        for c in int_cols:
            df[c] = df[c].fillna(0).astype(np.int64)
        for c in flt_cols:
            df[c] = df[c].fillna(0.0).astype(np.float64)

        df["window"] = w_label
        df["player_id"] = df["player_id"].astype(str)
        df["player_name"] = df["player_id"].map(get_name)
        df["team"] = df["player_id"].map(get_team)
        df["pos"] = df["player_id"].map(get_pos)
        df["last_season"] = df["player_id"].map(get_last_season).astype(np.int64)
        df["is_active"] = df["player_id"].map(is_active_fn).astype(bool)
        df["games"] = np.maximum(
            df["player_id"].map(games_map).fillna(0).astype(np.int64),
            np.maximum(df["ruck_games"], df["fp_games"]),
        )

        df["hta_pct"] = np.where(df["ruck_contests"] > 0, df["hta"] / df["ruck_contests"] * 100.0, 0.0)
        df["xhta_pct"] = np.where(df["ruck_contests"] > 0, df["xhta"] / df["ruck_contests"] * 100.0, 0.0)
        df["hta_ae_pct"] = np.where(df["ruck_contests"] > 0, df["hta_ae"] / df["ruck_contests"] * 100.0, 0.0)
        df["ruck_epv_ae_pg"] = np.where(df["ruck_games"] > 0, df["ruck_epv_ae"] / df["ruck_games"], 0.0)

        df["unassisted_pct"] = np.where(df["n_fp"] > 0, df["unassisted_fp"] / df["n_fp"] * 100.0, 0.0)
        df["clear_pct"] = np.where(df["n_fp"] > 0, df["clears"] / df["n_fp"] * 100.0, 0.0)
        df["rover_own_epv_pg"] = np.where(df["games"] > 0, df["rover_own_epv"] / df["games"], 0.0)
        df["stop_ep_ae_pg"] = np.where(df["games"] > 0, df["stop_ep_ae"] / df["games"], 0.0)

        df["qual_ruck"] = df["ruck_contests"] >= min_rc
        df["qual_rover"] = (df["n_fp"] >= min_fp) & (df["games"] >= min_gm_rov)

        for c in [
            "xho", "ho_ae", "xhta", "hta_ae", "hta_pct", "xhta_pct", "hta_ae_pct",
            "ruck_epv_ae", "ruck_epv_ae_pg", "xclears", "clear_ae", "clear_pct",
            "unassisted_pct", "rover_own_epv", "rover_own_epv_pg", "unassisted_epv",
            "stop_ep_ae", "stop_ep_ae_pg",
        ]:
            df[c] = df[c].round(4)

        col_order = [
            "window", "player_id", "player_name", "team", "pos", "is_active", "last_season", "games",
            "ruck_games", "ruck_contests", "hitouts", "xho", "ho_ae",
            "hta", "xhta", "hta_ae", "hta_pct", "xhta_pct", "hta_ae_pct",
            "ruck_epv_ae", "ruck_epv_ae_pg", "qual_ruck",
            "n_fp", "unassisted_fp", "gfh_fp", "unassisted_pct",
            "clears", "xclears", "clear_ae", "clear_pct",
            "rover_own_epv", "rover_own_epv_pg", "unassisted_epv",
            "stop_ep_ae", "stop_ep_ae_pg", "qual_rover",
        ]
        out_frames.append(df[col_order].sort_values(["rover_own_epv", "hta_ae"], ascending=False).reset_index(drop=True))

    stoppage_df = pd.concat(out_frames, ignore_index=True)
    return stoppage_df


# ---------------------------------------------------------------------------
# Verification & Sanity Reporting
# ---------------------------------------------------------------------------

def verify_and_print_sanity(aerial_path: Path, stoppage_path: Path, active_label: str) -> None:
    print("\n=== VERIFICATION & TOP 5 SANITY CHECKS ===")
    for label, p in [("afl-aerial-ratings.parquet", aerial_path), ("afl-stoppage-ratings.parquet", stoppage_path)]:
        pf = pq.ParquetFile(str(p))
        comp = pf.metadata.row_group(0).column(0).compression
        df = pd.read_parquet(p)
        n_nans = int(df.isna().sum().sum())
        dups = int(df.duplicated(subset=["window", "player_id"]).sum())
        print(
            f"  {label}: rows={len(df):,} | cols={len(df.columns)} | "
            f"compression={comp} | total_NaNs={n_nans} | dup_(window,pid)={dups} | "
            f"size={p.stat().st_size / 1024:.1f} KB"
        )
        assert comp == "SNAPPY", f"Expected SNAPPY compression on {label}, got {comp}"
        assert n_nans == 0, f"Found {n_nans} NaNs in {label}"
        assert dups == 0, f"Found {dups} duplicate (window, player_id) rows in {label}"

    ae = pd.read_parquet(aerial_path)
    st = pd.read_parquet(stoppage_path)
    ae_act = ae[ae["window"] == active_label]
    st_act = st[st["window"] == active_label]

    print(f"\nTop 5 Contested Markers ({active_label}, M - xM, qual_marker):")
    print(
        ae_act[ae_act["qual_marker"]].sort_values("m_ae", ascending=False).head(5)[
            ["player_name", "team", "pos", "n_duels", "cmarks", "xm", "m_ae", "m_ae_pct"]
        ].to_string(index=False)
    )

    print(f"\nTop 5 Key-Defender Aerial Stoppers ({active_label}, composite stopper_z, qual_stopper):")
    print(
        ae_act[ae_act["qual_stopper"]].sort_values("stopper_z", ascending=False).head(5)[
            ["player_name", "team", "pos", "n_1v1", "win_pct_1v1", "def1v1_ae", "int_cmarks", "im_ae", "spoils", "stop_val", "stopper_z"]
        ].to_string(index=False)
    )

    print(f"\nTop 5 Ruckmen ({active_label}, HTA - xHTA, qual_ruck):")
    print(
        st_act[st_act["qual_ruck"]].sort_values("hta_ae", ascending=False).head(5)[
            ["player_name", "team", "ruck_games", "ruck_contests", "hta", "xhta", "hta_ae", "ho_ae", "ruck_epv_ae_pg"]
        ].to_string(index=False)
    )

    print(f"\nTop 5 Pure Stoppage Rovers ({active_label}, Ownership EPV, qual_rover):")
    print(
        st_act[st_act["qual_rover"]].sort_values("rover_own_epv", ascending=False).head(5)[
            ["player_name", "team", "pos", "games", "n_fp", "unassisted_pct", "rover_own_epv", "rover_own_epv_pg", "stop_ep_ae"]
        ].to_string(index=False)
    )


def parse_args(argv: list[str]) -> argparse.Namespace:
    repo_root = Path(__file__).resolve().parents[1]
    ap = argparse.ArgumentParser(description="Build AFL aerial & stoppage ratings SNAPPY parquets.")
    ap.add_argument("--data-dir", type=Path, default=repo_root / "data", help="torpdata local data/ directory")
    ap.add_argument("--out-dir", type=Path, default=repo_root / "blog", help="Output directory for SNAPPY parquets")
    ap.add_argument("--start-season", type=int, default=2021)
    ap.add_argument("--end-season", type=int, default=2026)
    ap.add_argument("--active-start", type=int, default=2025)
    ap.add_argument("--skip-expanding-oos", action="store_true", help="Skip expanding-window OOS validation log")
    ap.add_argument("--allow-post-2026", action="store_true", help="Explicitly unlock >2026 seasons (2027 holdout guard)")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    t0 = time.time()
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.end_season > 2026 and not args.allow_post_2026:
        raise ValueError("2027 holdout guard: end_season > 2026 requires --allow-post-2026")

    weather, pdet, pg, ps, duels, stops = load_all_inputs(args.data_dir, args.start_season, args.end_season)
    registry = build_player_registry(pdet, pg, args.active_start)
    p_bio = registry[0]

    aerial_df = build_part_a_aerial(
        duels=duels, weather=weather, p_bio=p_bio, pg=pg, ps=ps, registry=registry,
        start_season=args.start_season, end_season=args.end_season,
        active_start=args.active_start, run_expanding_oos=not args.skip_expanding_oos,
    )
    del duels, ps
    gc.collect()

    stoppage_df = build_part_b_stoppage(
        stops=stops, weather=weather, p_bio=p_bio, pg=pg, registry=registry,
        start_season=args.start_season, end_season=args.end_season,
        active_start=args.active_start, run_expanding_oos=not args.skip_expanding_oos,
    )

    aerial_path = args.out_dir / "afl-aerial-ratings.parquet"
    stoppage_path = args.out_dir / "afl-stoppage-ratings.parquet"
    write_snappy_parquet(aerial_df, aerial_path)
    write_snappy_parquet(stoppage_df, stoppage_path)

    verify_and_print_sanity(aerial_path, stoppage_path, f"{args.active_start}-{args.end_season}")
    print(f"\nDone in {time.time() - t0:.1f}s.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
