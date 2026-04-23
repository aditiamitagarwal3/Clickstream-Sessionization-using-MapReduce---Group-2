import sys
from datetime import datetime

# Output schema (tab-separated):
# original_session_id | sub_session_num | start_ts | end_ts | n_events | duration_seconds

GAP_THRESHOLD_MINUTES = 30

# YooChoose timestamp format: 2014-04-07T10:51:09.277Z
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"

current_session = None
events = []  # list of (timestamp, item_id, category)


def process(session_id, events):
    if not events:
        return

    events.sort(key=lambda x: x[0])

    session_num = 1
    start_time  = events[0][0]
    prev_time   = events[0][0]
    count       = 1

    for i in range(1, len(events)):
        curr_time   = events[i][0]
        gap_minutes = (curr_time - prev_time).total_seconds() / 60.0

        if gap_minutes > GAP_THRESHOLD_MINUTES:
            # Close current sub-session
            duration = (prev_time - start_time).total_seconds()
            print(f"{session_id}\t{session_num}\t{start_time}\t{prev_time}\t{count}\t{duration:.3f}")

            # Open new sub-session
            session_num += 1
            start_time  = curr_time
            prev_time   = curr_time   # *** critical fix: reset prev_time ***
            count       = 1

        else:
            count    += 1
            prev_time = curr_time

    # Emit final sub-session
    duration = (prev_time - start_time).total_seconds()
    print(f"{session_id}\t{session_num}\t{start_time}\t{prev_time}\t{count}\t{duration:.3f}")


for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    parts = line.split("\t")
    if len(parts) != 2:
        continue

    session_id, value = parts

    # Value from mapper: timestamp,item_id,category
    value_parts = value.split(",")
    if len(value_parts) < 3:
        continue

    timestamp_str = value_parts[0]
    item_id       = value_parts[1]
    category      = value_parts[2]

    try:
        timestamp = datetime.strptime(timestamp_str, TIME_FORMAT)
    except ValueError:
        continue

    if current_session == session_id:
        events.append((timestamp, item_id, category))
    else:
        if current_session is not None:
            process(current_session, events)
        current_session = session_id
        events = [(timestamp, item_id, category)]

# Flush last group
if current_session is not None:
    process(current_session, events)