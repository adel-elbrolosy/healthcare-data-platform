import pandas as pd
import time
import json
import os

# ── Config ────────────────────────────────────────────────────────────────
# Path where the dashboard will read live data from
LIVE_DATA_PATH = "live_vitals.json"   # same directory as dashboard.py
SOURCE_CSV     = "VITL_new.csv"
INTERVAL_SEC   = 3                   # seconds between batches (matches dashboard refresh)

# ── Load & sort ───────────────────────────────────────────────────────────
df = pd.read_csv(SOURCE_CSV)
print(f"Loaded: {df.shape[0]} rows | {df['REFR_NO'].nunique()} patients")

df["row_rank"] = df.groupby("REFR_NO").cumcount()
df = df.sort_values("row_rank").reset_index(drop=True)

total_batches = int(df["row_rank"].max()) + 1
print(f"Total batches: {total_batches} | Rows per batch ≈ {df['REFR_NO'].nunique()}")
print("=" * 50)

# Keep a running accumulator so the dashboard always has history
accumulated: dict[int, list] = {}   # REFR_NO → list of row dicts

for rank in range(total_batches):
    batch_df = df[df["row_rank"] == rank]

    for _, row in batch_df.iterrows():
        refr = int(row["REFR_NO"])
        record = {
            "VTL_ID":  int(row["VTL_ID"]),
            "REFR_NO": refr,
            "PAT_ID":  int(row["PAT_ID"]),
            "BED_ID":  int(row["BED_ID"]),
            "REC_AT":  str(row["REC_AT"]),
            "HR_BPM":  int(row["HR_BPM"]),
            "BP_SYS":  int(row["BP_SYS"]),
            "BP_DIA":  int(row["BP_DIA"]),
            "SPO2":    int(row["SPO2"]),
            "TEMP_C":  float(row["TEMP_C"]),
            "RESP_RT": int(row["RESP_RT"]),
            "ETCO2":   int(row["ETCO2"]),
            "NEWS2":   int(row["NEWS2"]),
            "ALARM":   int(row["ALARM"]),
        }
        accumulated.setdefault(refr, []).append(record)

    # Write snapshot to JSON (atomic-ish replace)
    tmp_path = LIVE_DATA_PATH + ".tmp"
    with open(tmp_path, "w") as f:
        json.dump(accumulated, f)
    os.replace(tmp_path, LIVE_DATA_PATH)

    sent = sum(len(v) for v in accumulated.values())
    print(f"Batch {rank + 1:>3}/{total_batches} | cumulative rows written: {sent}")

    if rank < total_batches - 1:
        time.sleep(INTERVAL_SEC)

print("\nDone! All batches pushed to", LIVE_DATA_PATH)
