import pandas as pd

# Load Hadoop output
df = pd.read_csv("hadoop_full.txt", sep="\t", header=None)

df.columns = [
    "session_id", "sub_session", "start_ts",
    "end_ts", "n_events", "duration"
]

# ✅ FIX: handle mixed timestamp formats
df["start_ts"] = pd.to_datetime(df["start_ts"], format="mixed", errors="coerce")
df["end_ts"] = pd.to_datetime(df["end_ts"], format="mixed", errors="coerce")

# Drop bad rows if any
df = df.dropna(subset=["start_ts", "end_ts"])

# Save clean file
df.to_csv("hadoop_output.csv", index=False)

print("Hadoop output cleaned successfully!")