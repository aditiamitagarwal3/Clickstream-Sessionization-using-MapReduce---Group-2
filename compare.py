"""
compare.py
──────────
Compares Pandas baseline sessionization vs Hadoop MapReduce output.

THE KEY FIX:
    Instead of taking head-N of both files (which gives different session IDs),
    we filter the Hadoop output to only the session_ids that appear in the
    Pandas sample. This ensures we are comparing the exact same population.

Usage:
    python3 compare.py \
        --pandas  pandas_output.csv \
        --hadoop  part-00000 \
        --nrows   50000 \
        --clicks  clicks.dat
"""

import argparse
import pandas as pd

parser = argparse.ArgumentParser()
parser.add_argument("--pandas",  default="pandas_output.csv",
                    help="Output of baseline_sessionize.py")
parser.add_argument("--hadoop",  default="hadoop_output.csv",
                    help="Full Hadoop part file (NOT pre-sampled with head)")
parser.add_argument("--nrows",   type=int, default=50000,
                    help="Same nrows used in baseline_sessionize.py")
parser.add_argument("--clicks",  default="clicks_sample.csv",
                    help="Raw clicks file (to know which session_ids are in sample)")
args = parser.parse_args()

GAP_TOLERANCE = pd.Timedelta(seconds=1)   # allow ±1s rounding difference


# ── 1. Load Pandas baseline ───────────────────────────────────────────────────

print("[1/6] Loading Pandas baseline ...")
pdf = pd.read_csv(args.pandas)
pdf["session_id"]  = pdf["session_id"].astype(str).str.strip()
pdf["start_ts"]    = pd.to_datetime(pdf["start_ts"], format="mixed").dt.tz_localize(None)
pdf["end_ts"]      = pd.to_datetime(pdf["end_ts"],   format="mixed").dt.tz_localize(None)
pdf["sub_session"] = pdf["sub_session"].astype(int)

sampled_ids = set(pdf["session_id"].unique())
print(f"    Pandas sub-sessions : {len(pdf):,}")
print(f"    Unique session_ids  : {len(sampled_ids):,}")


# ── 2. Load FULL Hadoop output and filter to sampled session_ids ──────────────
#
#    WHY: head -n 50000 on part-00000 gives a different population than the
#    pandas sample (Hadoop output is sorted differently).  We must filter
#    the hadoop file to exactly the session_ids present in the pandas sample.

print("[2/6] Loading full Hadoop output and filtering to sampled session_ids ...")
# hdf = pd.read_csv(
#     args.hadoop,
#     sep=",",
#     names=["session_id", "sub_session", "start_ts", "end_ts", "n_events", "duration"],
#     dtype={"session_id": str},
# )
hdf = pd.read_csv(args.hadoop)
hdf["session_id"]  = hdf["session_id"].astype(str).str.strip()
hdf["start_ts"]    = pd.to_datetime(hdf["start_ts"], format="mixed", errors="coerce")
hdf["end_ts"]      = pd.to_datetime(hdf["end_ts"],   format="mixed", errors="coerce")
hdf["sub_session"] = hdf["sub_session"].astype(int)
hdf = hdf.dropna(subset=["start_ts", "end_ts"])

# *** THE FIX: filter hadoop to only session_ids in the pandas sample ***
hdf = hdf[hdf["session_id"].isin(sampled_ids)].copy()
print(f"    Hadoop sub-sessions (filtered) : {len(hdf):,}")
print(f"    Hadoop session_ids  found      : {hdf['session_id'].nunique():,}")


# ── 3. Session-count match per session_id ────────────────────────────────────

print("[3/6] Comparing session counts per session_id ...")

p_counts = pdf.groupby("session_id")["sub_session"].max().rename("pandas_count")
h_counts = hdf.groupby("session_id")["sub_session"].max().rename("hadoop_count")

count_cmp = pd.concat([p_counts, h_counts], axis=1)
count_cmp["pandas_count"] = count_cmp["pandas_count"].fillna(0).astype(int)
count_cmp["hadoop_count"] = count_cmp["hadoop_count"].fillna(0).astype(int)
count_cmp["match"] = count_cmp["pandas_count"] == count_cmp["hadoop_count"]

total_users    = len(count_cmp)
matching_users = count_cmp["match"].sum()
match_pct      = matching_users / total_users * 100


# ── 4. Timestamp & event-count alignment ────────────────────────────────────

print("[4/6] Comparing timestamps and event counts per sub-session ...")

merged = pd.merge(
    pdf,
    hdf,
    on=["session_id", "sub_session"],
    suffixes=("_p", "_h"),
)

if len(merged) > 0:
    start_match  = ((merged["start_ts_p"] - merged["start_ts_h"]).abs() <= GAP_TOLERANCE).mean() * 100
    end_match    = ((merged["end_ts_p"]   - merged["end_ts_h"]).abs()   <= GAP_TOLERANCE).mean() * 100
    events_match = (merged["n_events_p"]  == merged["n_events_h"]).mean() * 100
else:
    start_match = end_match = events_match = 0.0


# ── 5. Per-event mismatch rate (on sample) ───────────────────────────────────

print("[5/6] Computing per-event mismatch rate ...")

# Re-sessionize a small slice (5000 rows) of clicks for the sampled session_ids
raw = pd.read_csv(
    args.clicks,
    nrows=args.nrows,
    header=None,
    names=["session_id", "timestamp", "item_id", "category"],
    dtype={"session_id": str},
)
raw["session_id"] = raw["session_id"].astype(str).str.strip()
raw["timestamp"]  = pd.to_datetime(raw["timestamp"], format="%Y-%m-%dT%H:%M:%S.%fZ",
                                    errors="coerce")
raw = raw.dropna(subset=["timestamp"])
raw = raw[raw["session_id"].isin(sampled_ids)].sort_values(["session_id","timestamp"])

raw["prev_ts"]    = raw.groupby("session_id")["timestamp"].shift(1)
raw["gap_min"]    = (raw["timestamp"] - raw["prev_ts"]).dt.total_seconds() / 60.0
raw["new_sub"]    = (raw["gap_min"] > 30) | raw["gap_min"].isna()
raw["base_sub"]   = raw.groupby("session_id")["new_sub"].cumsum().astype(int)

# Match each event to its Hadoop sub-session via interval lookup
hdf_iv = hdf[["session_id","sub_session","start_ts","end_ts"]].copy()

def find_hadoop_sub(row):
    cands = hdf_iv[
        (hdf_iv["session_id"] == row["session_id"]) &
        (hdf_iv["start_ts"]   <= row["timestamp"]) &
        (hdf_iv["end_ts"]     >= row["timestamp"])
    ]
    return int(cands.iloc[0]["sub_session"]) if len(cands) == 1 else None

# Only run on first 5000 events to keep it fast
sample_events = raw.head(50000).copy()
print("    Matching 5000 events to Hadoop sub-sessions (may take ~20s) ...")
sample_events["hadoop_sub"] = sample_events.apply(find_hadoop_sub, axis=1)
sample_events = sample_events.dropna(subset=["hadoop_sub"])
sample_events["hadoop_sub"] = sample_events["hadoop_sub"].astype(int)

mismatch_rate = (sample_events["base_sub"] != sample_events["hadoop_sub"]).mean() * 100


# ── 6. Print report ──────────────────────────────────────────────────────────

print("\n")
print("=" * 52)
print("         CORRECTNESS REPORT")
print("=" * 52)
print(f"  Sample size (events)           : {args.nrows:,}")
print(f"  Unique session_ids in sample   : {len(sampled_ids):,}")
print()
print(f"  SESSION COUNT MATCH")
print(f"    Total session_ids compared   : {total_users:,}")
print(f"    Matching session_ids         : {matching_users:,}")
print(f"    Mismatching session_ids      : {total_users - matching_users:,}")
print(f"    Match rate                   : {match_pct:.2f}%")
print()
print(f"  TIMESTAMP / EVENT ALIGNMENT  (matched sub-sessions)")
print(f"    start_ts match rate          : {start_match:.2f}%")
print(f"    end_ts match rate            : {end_match:.2f}%")
print(f"    n_events match rate          : {events_match:.2f}%")
print()
print(f"  PER-EVENT MISMATCH RATE")
print(f"    Events checked               : {len(sample_events):,}")
print(f"    Mismatch rate                : {mismatch_rate:.4f}%")
print("=" * 52)

if total_users - matching_users > 0:
    print("\nSample mismatches (first 10):")
    print(count_cmp[~count_cmp["match"]].head(10).to_string())