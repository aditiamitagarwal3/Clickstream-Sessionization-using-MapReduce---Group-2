"""
baseline_sessionize.py
──────────────────────
Runs Pandas sessionization on a sample of raw clicks.
Saves pandas_output.csv for use in compare.py.

Usage:
    python3 baseline_sessionize.py --clicks clicks.dat --nrows 50000
"""

import argparse
import pandas as pd

parser = argparse.ArgumentParser()
parser.add_argument("--clicks", default="clicks_sample.csv")
parser.add_argument("--nrows",  type=int, default=50000)
args = parser.parse_args()

GAP_MINUTES = 30

print(f"[1/3] Loading {args.nrows} rows from {args.clicks} ...")
df = pd.read_csv(
    args.clicks,
    nrows=args.nrows,
    header=None,
    names=["session_id", "timestamp", "item_id", "category"],
)

df["session_id"] = df["session_id"].astype(str).str.strip()
df["timestamp"]  = pd.to_datetime(df["timestamp"], format="%Y-%m-%dT%H:%M:%S.%fZ",
                                   errors="coerce")
df = df.dropna(subset=["timestamp"])

print(f"    Rows loaded        : {len(df):,}")
print(f"    Unique session_ids : {df['session_id'].nunique():,}")

print("[2/3] Sessionizing ...")
df = df.sort_values(["session_id", "timestamp"]).reset_index(drop=True)

df["prev_ts"]    = df.groupby("session_id")["timestamp"].shift(1)
df["gap_min"]    = (df["timestamp"] - df["prev_ts"]).dt.total_seconds() / 60.0
df["new_sub"]    = (df["gap_min"] > GAP_MINUTES) | df["gap_min"].isna()
df["sub_session"] = df.groupby("session_id")["new_sub"].cumsum().astype(int)

result = (
    df.groupby(["session_id", "sub_session"])
    .agg(
        start_ts =("timestamp", "min"),
        end_ts   =("timestamp", "max"),
        n_events =("timestamp", "count"),
    )
    .reset_index()
)

result["duration"] = (result["end_ts"] - result["start_ts"]).dt.total_seconds()

print(f"    Sub-sessions found : {len(result):,}")

print("[3/3] Saving pandas_output.csv ...")
result.to_csv("pandas_output.csv", index=False)
print("    Done.")
print(f"\nSample output:")
print(result.head(10).to_string(index=False))