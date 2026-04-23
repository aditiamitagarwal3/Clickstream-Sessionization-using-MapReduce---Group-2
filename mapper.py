import sys

# YooChoose clicks.dat schema:
# session_id (proxy for user), timestamp, item_id, category
# We treat session_id as user_id since YooChoose does not expose real user IDs.
# Goal: re-sessionize within each session_id by splitting on 30-min gaps.

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    row = line.split(",")

    if len(row) < 4:
        continue

    session_id = row[0].strip()
    timestamp  = row[1].strip()
    item_id    = row[2].strip()
    category   = row[3].strip()

    # Skip header row if present
    if session_id.lower() in ("session_id", "sessionid"):
        continue

    # Key = session_id (user proxy), Value = timestamp,item_id,category
    print(f"{session_id}\t{timestamp},{item_id},{category}")