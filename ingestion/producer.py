import csv, json, os, time, uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC     = os.getenv("KAFKA_TOPIC", "telco-events")
CSV_PATH  = os.getenv("CSV_PATH", "/data/WA_Fn-UseC_-Telco-Customer-Churn.csv")
RATE      = float(os.getenv("EVENTS_PER_SEC", "5"))   # événements par seconde
MAX       = int(os.getenv("MAX_EVENTS", "0"))         # 0 = tout le fichier

producer = Producer({"bootstrap.servers": BOOTSTRAP})

def clean(row):
    row["SeniorCitizen"]  = int(row["SeniorCitizen"])
    row["tenure"]         = int(row["tenure"])
    row["MonthlyCharges"] = float(row["MonthlyCharges"])
    tc = row["TotalCharges"].strip()
    row["TotalCharges"]   = float(tc) if tc else None   # 11 valeurs vides dans le CSV
    row["event_id"]       = str(uuid.uuid4())
    row["event_time"]     = datetime.now(timezone.utc).isoformat()
    return row

def on_delivery(err, msg):
    if err:
        print(f"Erreur d'envoi : {err}")

sent = 0
with open(CSV_PATH, newline="", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        event = clean(row)
        producer.produce(TOPIC, key=event["customerID"],
                         value=json.dumps(event), callback=on_delivery)
        producer.poll(0)
        sent += 1
        if sent % 100 == 0:
            print(f"{sent} événements envoyés", flush=True)
        if MAX and sent >= MAX:
            break
        time.sleep(1 / RATE)

producer.flush()
print(f"Terminé : {sent} événements publiés dans '{TOPIC}'")