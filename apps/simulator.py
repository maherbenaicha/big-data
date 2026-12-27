"""SIMULATEUR : les 500 compteurs envoient leurs relevés dans Kafka.
10 secondes réelles = 30 minutes simulées. Le temps simulé commence
juste après la fin de l'historique (29/11/2026 à 00:00)."""
import csv, json, math, random, time
from datetime import datetime, timedelta
from pathlib import Path
from confluent_kafka import Producer

TOPIC = "readings"
TICK_SECONDS = 10
START = datetime(2026, 8, 1)          # même origine que l'historique
FIRST_STEP = 120 * 48                 # l'historique s'arrête au pas 5759
STATE = Path("/state/step.txt")       # pour reprendre où on s'est arrêté
BASE = {"residentiel": 0.4, "commerce": 1.5, "industrie": 6.0}

with open("/data/meters.csv", encoding="utf-8") as f:
    meters = list(csv.DictReader(f))

producer = Producer({
    "bootstrap.servers": "kafka:9092",
    "acks": "all",                    # Kafka confirme l'écriture
    "enable.idempotence": True,       # pas de doublon si le réseau coupe
    "linger.ms": 50,
})

step = int(STATE.read_text()) if STATE.exists() else FIRST_STEP
while True:
    begin = time.time()
    ts = START + timedelta(minutes=30 * step)
    hour = ts.hour + ts.minute / 60
    peak = 1 + 0.6 * math.exp(-((hour - 20) ** 2) / 8)
    random.shuffle(meters)            # les compteurs n'arrivent pas dans l'ordre
    for i, m in enumerate(meters):
        kwh = round(BASE[m["customer_type"]] * peak * random.uniform(0.7, 1.3), 3)
        r = random.random()
        if r < 0.005:   kwh = None
        elif r < 0.008: kwh = -kwh
        elif r < 0.010: kwh = round(kwh * 10, 3)
        event = {"reading_id": f"{m['meter_id']}-{step:05d}", "meter_id": m["meter_id"],
                 "reading_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
                 "kwh": kwh, "voltage": round(random.gauss(230, 3), 1)}
        # clé = meter_id : un compteur va toujours dans la même partition, donc dans l'ordre
        for _ in range(2 if random.random() < 0.01 else 1):      # 1 % de doublons
            producer.produce(TOPIC, key=m["meter_id"], value=json.dumps(event))
        producer.poll(0)
        if i % 50 == 49:              # étaler l'envoi sur ~8 secondes
            time.sleep(0.8)
    producer.flush()
    step += 1
    STATE.write_text(str(step))
    print(f"{ts} : {len(meters)} compteurs envoyés", flush=True)
    time.sleep(max(0, TICK_SECONDS - (time.time() - begin)))
