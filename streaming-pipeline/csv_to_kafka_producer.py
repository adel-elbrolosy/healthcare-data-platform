#pip install kafka-python
#pip install psycopg2-binary

import pandas as pd
import json
import time
from kafka import KafkaProducer
import random


HOSPITALS = ["cairo", "giza", "alex", "aswan"]

producer = KafkaProducer(
    bootstrap_servers='kafka1:19092'
)
df = pd.read_csv("file:///home/jupyter/notebook/BDST_shuffled.csv")
for _, row in df.iterrows():
    event = {
        "bsts_id": int(row["BSTS_ID"]),
        "bed_id": int(row["BED_ID"]),
        "pat_id": None if pd.isna(row["PAT_ID"]) else int(row["PAT_ID"]),
        "status": row["STATUS"],
        "upd_at": row["UPD_AT"],
        "upd_by": int(row["UPD_BY"]),
        "resv_exp": None if pd.isna(row["RESV_EXP"]) else str(row["RESV_EXP"]),
        "kfk_off": int(row["KFK_OFF"]),
        "hospital_name": random.choice(HOSPITALS)
    }
    producer.send(
        "bed_status_topic",
        key=str(event["bed_id"]).encode(),
        value=json.dumps(event).encode("utf-8")
    )
    producer.flush()
    print(event)
    time.sleep(3)
    
