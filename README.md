# Clickstream Sessionization using Hadoop MapReduce on AWS EMR - Group 2
Distributed clickstream sessionization on AWS EMR using Hadoop MapReduce and Python Streaming. Processes 33M events with 100% correctness validated against a Pandas baseline.

**Course:** DTSC 303 — Big Data Computing  
**Group:** Group 2 — Aditi Agarwal and Yug Khanna  
**Dataset:** YooChoose / RecSys Challenge 2015  
**Infrastructure:** Amazon EMR (Hadoop 3.4.1), Amazon S3, Python Streaming API

---

## Overview

This project implements large-scale clickstream sessionization using the Hadoop MapReduce framework deployed on Amazon EMR. The dataset is the YooChoose e-commerce clickstream dataset containing approximately 33 million click events (1.42 GB). The goal is to group raw click events into user sessions using a 30-minute inactivity threshold: if the time gap between two consecutive clicks from the same user exceeds 30 minutes, a new session begins.

The distributed implementation is validated against a single-machine Pandas baseline, achieving 100% match across all correctness metrics.

---

## Repository Structure

```
project/
├── mapper.py                  # Hadoop Streaming mapper — emits session_id as key
├── reducer.py                 # Hadoop Streaming reducer — applies 30-min gap logic
├── baseline.py                # Pandas baseline sessionization (ground truth)
├── clean_hadoop_output.py     # Cleans raw Hadoop output into typed CSV
├── compare.py                 # Compares Hadoop output vs Pandas baseline
└── README.md
```

**Files produced at runtime (not committed):**

| File | Where Created | Description |
|---|---|---|
| `clicks_sample.csv` | EMR (head of S3 dataset) | 50,000-row sample of raw clicks |
| `hadoop_full.txt` | EMR (cat of 3 part files) | Combined Hadoop output from sample run |
| `pandas_output.csv` | Local (baseline.py) | Ground truth sessions from Pandas |
| `hadoop_output.csv` | Local (clean_hadoop_output.py) | Cleaned Hadoop sessions for comparison |

---

## Prerequisites

### S3 Bucket Setup

Before running the project, the S3 bucket **must contain exactly these three files** in the `Group2/` prefix and nothing else. Any other files from previous runs should be removed first to avoid conflicts with output directories.

```
s3://my-flame-emr-bucket/Group2/
    mapper.py
    reducer.py
    yoochoose-clicks.dat
```

### Local Requirements

- Python 3.x with pandas installed (`pip install pandas`)
- AWS CLI configured (for S3 operations if needed)
- EC2 key pair file: `EMR-EC2-KeyPair.pem`
- SSH access to the EMR primary node

---

## End-to-End Execution Steps

### STEP 0 — SSH into EMR Primary Node with new hadoop cluster id

```bash
ssh -i EMR-EC2-KeyPair.pem hadoop@ec2-43-204-98-34.ap-south-1.compute.amazonaws.com
```

### STEP 1 — Verify S3 Contents

```bash
hadoop fs -ls s3://my-flame-emr-bucket/Group2/
```

Expected output — exactly three objects:
```
mapper.py
reducer.py
yoochoose-clicks.dat
```

If previous output directories (`output_full`, `output_sample`) exist, remove them before running:
```bash
hadoop fs -rm -r s3://my-flame-emr-bucket/Group2/output_full
hadoop fs -rm -r s3://my-flame-emr-bucket/Group2/output_sample
```

### STEP 2 — Run Hadoop on the Full Dataset

```bash
hadoop jar /usr/lib/hadoop/hadoop-streaming.jar \
  -files mapper.py,reducer.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input s3://my-flame-emr-bucket/Group2/yoochoose-clicks.dat \
  -output s3://my-flame-emr-bucket/Group2/output_full
```

This job processes all 33,003,944 records. Expected runtime: approximately 5 minutes 12 seconds on a 1 primary + 2 core node cluster. 

### STEP 3 — Verify Full Dataset Output

```bash
hadoop fs -ls s3://my-flame-emr-bucket/Group2/output_full
```

Expected output — four objects:
```
_SUCCESS          (empty marker file — confirms job completed without errors)
part-00000        (~222 MB — output from reducer 0)
part-00001        (~222 MB — output from reducer 1)
part-00002        (~222 MB — output from reducer 2)
```

Each part file contains a subset of sessions. There is no meaningful ordering across files. The `_SUCCESS` file carries no data.

### STEP 4 — Create the 50,000-Row Sample Dataset

```bash
hadoop fs -cat s3://my-flame-emr-bucket/Group2/yoochoose-clicks.dat | head -n 50000 > clicks_sample.csv
```

This streams the full dataset from S3 and takes the first 50,000 rows. The sample is used for both the Hadoop validation run and the Pandas baseline.

### STEP 5 — Upload Sample to S3

```bash
hadoop fs -put -f clicks_sample.csv s3://my-flame-emr-bucket/Group2/clicks_sample.csv
```

### STEP 6 — Run Hadoop on the Sample Dataset

```bash
hadoop jar /usr/lib/hadoop/hadoop-streaming.jar \
  -files mapper.py,reducer.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input s3://my-flame-emr-bucket/Group2/clicks_sample.csv \
  -output s3://my-flame-emr-bucket/Group2/output_sample
```

Expected runtime: approximately 27 seconds. This run produces Hadoop-formatted session output on a known, inspectable dataset for validation.

### STEP 7 — Download Sample Output Part Files to EMR Node

```bash
hadoop fs -copyToLocal s3://my-flame-emr-bucket/Group2/output_sample/part-00000 .
hadoop fs -copyToLocal s3://my-flame-emr-bucket/Group2/output_sample/part-00001 .
hadoop fs -copyToLocal s3://my-flame-emr-bucket/Group2/output_sample/part-00002 .
```

### STEP 8 — Merge All Part Files into One

```bash
cat part-00000 part-00001 part-00002 > hadoop_full.txt
```

This creates a single file containing all sessions from the sample run across all three reducers. Merging is required because the downstream validation scripts expect a single file. Comparing against only one part file would miss sessions assigned to the other two reducers by the hash partitioner, producing a false low match rate.

### STEP 9 — Exit EMR

```bash
exit
```

### STEP 10 — Download Files to Local Machine

From your local machine (not inside the EMR SSH session):

```bash
scp -i EMR-EC2-KeyPair.pem \
  hadoop@ec2-43-204-98-34.ap-south-1.compute.amazonaws.com:/home/hadoop/clicks_sample.csv \
  ~/Downloads/

scp -i EMR-EC2-KeyPair.pem \
  hadoop@ec2-43-204-98-34.ap-south-1.compute.amazonaws.com:/home/hadoop/hadoop_full.txt \
  ~/Downloads/
```

### STEP 11 — Move to Working Directory 

```bash
cd ~/Downloads
```

IMPORTANT: Ensure `baseline.py`, `clean_hadoop_output.py`, and `compare.py` are also in this directory alongside the downloaded files.
You should have clicks_sample.csv and hadoop_full.txt in the same folder along with the above 3 python files mentioned

### STEP 12 — Run Pandas Baseline

```bash
python3 baseline.py
```

Reads `clicks_sample.csv`, applies the same 30-minute gap rule using Pandas, and writes `pandas_output.csv`. This file is the ground truth against which the Hadoop output is compared.

### STEP 13 — Clean Hadoop Output

```bash
python3 clean_hadoop_output.py
```

Reads `hadoop_full.txt` (tab-separated, no header), adds column names, parses timestamps into proper datetime format, and writes `hadoop_output.csv`. This standardisation is necessary so that the comparison script can match fields between the two outputs without timestamp format mismatches causing false negatives.

### STEP 14 — Compare Results

```bash
python3 compare.py
```

Loads both `pandas_output.csv` and `hadoop_output.csv`, filters the Hadoop output to only the session IDs present in the Pandas sample, and compares across four metrics: session count per user, start timestamp, end timestamp, and event count. Also runs a per-event spot check on 5,000 events. Prints a correctness report.

---

## Expected Correctness Results

```
Sample size (events)          : 50,000
Unique session IDs in sample  : 12,509
Pandas sub-sessions           : 12,832
Hadoop sub-sessions           : 12,832
Session count match rate      : 100.00%
start_ts match rate           : 100.00%
end_ts match rate             : 100.00%
n_events match rate           : 100.00%
Per-event mismatch rate       : 0.0000%
```

---

## Output Schema

Each line in the Hadoop output (and in `hadoop_output.csv`) represents one sub-session:

```
session_id    sub_session_num    start_ts    end_ts    n_events    duration_seconds
```

All fields are tab-separated in the raw output and comma-separated after cleaning. `sub_session_num` starts at 1 for each `session_id`. Sessions that had no gap greater than 30 minutes produce a single record (`sub_session_num = 1`). Sessions with one or more gaps produce multiple records.

---

## Runtime Summary

| Metric | Full Dataset | Sample (50k events) |
|---|---|---|
| Input size | 1,486,965,305 bytes (1.42 GB) | 2,174,229 bytes (2.1 MB) |
| Wall-clock runtime | ~5 min 12 sec | ~27 sec |
| Map tasks | 24 | 8 |
| Reduce tasks | 3 | 3 |
| Map CPU time | 366,687 ms | 74,625 ms |
| Reduce CPU time | 484,328 ms | 18,510 ms |
| Shuffle data transferred | 596,278,573 bytes | 872,844 bytes |
| Sessions produced | 9,507,709 | varies |

Runtime does not scale linearly with input size. The full dataset is 681 times larger than the sample but only 11.6 times slower, because Hadoop's fixed overhead (job setup, scheduling, shuffle phase) dominates runtime on small inputs. For large datasets, parallelism across 24 map tasks compensates significantly.

---

## Common Issues and Fixes

**Output directory already exists error**  
Hadoop refuses to write to an existing S3 prefix. Remove the old output directory before re-running:
```bash
hadoop fs -rm -r s3://my-flame-emr-bucket/Group2/output_full
```

**Low match rate (~33%) in compare.py**  
This indicates only one part file was used rather than all three. Hadoop assigns sessions to reducers by hash, so each part file contains a different subset of session IDs. Always merge all three part files with `cat` before running the comparison. The correct command is in Step 8 above.

**SCP fails with permission denied**  
Ensure the key file has restricted permissions: `chmod 400 EMR-EC2-KeyPair.pem`

---

## Key Design Decisions

**Why session_id as the mapper key**  
Hadoop's shuffle phase guarantees that all values sharing the same key are routed to the same reducer. Making session_id the key ensures all click events for one user arrive at one reducer together, which is the only way distributed sessionization is possible.

**Why three output files**  
Three reducer tasks run in parallel, each writing to its own part file. Concurrent writes to a single shared file would cause data corruption. The hash partitioner assigns each session_id to a reducer deterministically: `hash(session_id) % 3`.

**Why a Pandas baseline**  
Running without errors does not mean the distributed logic is correct. A simple, sequential, single-machine implementation of the same algorithm on a small sample provides a verifiable ground truth. If Hadoop matches it exactly, the distributed code is correct.

**Why the full dataset and sample are both run**  
The sample run enables correctness validation against the Pandas baseline. The full dataset run demonstrates the system's scalability and produces the complete sessionized output.

---

## References

- Cooley, R., Mobasher, B., & Srivastava, J. (1999). Data preparation for mining World Wide Web browsing patterns.
- Dean, J., & Ghemawat, S. (2004). MapReduce: Simplified data processing on large clusters. OSDI '04.
- Lin, J., & Dyer, C. (2010). Data-Intensive Text Processing with MapReduce. Morgan & Claypool Publishers.
- Zaharia, M. et al. (2010). Spark: Cluster computing with working sets. HotCloud '10.
- YooChoose Dataset: https://www.kaggle.com/datasets/chadgostopp/recsys-challenge-2015

