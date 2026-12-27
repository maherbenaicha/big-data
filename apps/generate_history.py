>Q/8import csv, math, random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)                      # mêmes données à chaque exécution
NB_METERS, NB_DAYS = 500, 120
START = datetime(2026, 8, 1)
OUT = Path("data")
OUT.mkdir(exist_ok=True)

CITIES = ["Tunis", "Sfax", "Sousse", "Bizerte", "Gabes", "Kairouan", "Nabeul", "Ariana"]
BASE = {"residentiel": 0.4, "commerce": 1.5, "industrie": 6.0}   # kWh par demi-heure

# 1) Référentiel des compteurs (ira dans PostgreSQL)
meters = []
for i in range(1, NB_METERS + 1):
    kind = random.choices(list(BASE), weights=[75, 20, 5])[0]
    meters.append((f"M{i:04d}", random.choice(CITIES), kind))
with open(OUT / "meters.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["meter_id", "city", "customer_type"])
    w.writerows(meters)

# 2) Historique des relevés (ira dans HDFS)
rows = 0
with open(OUT / "readings.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["reading_id", "meter_id", "reading_ts", "kwh", "voltage"])
    for step in range(NB_DAYS * 48):
        ts = START + timedelta(minutes=30 * step)
        hour = ts.hour + ts.minute / 60
        peak = 1 + 0.6 * math.exp(-((hour - 20) ** 2) / 8)       # pic vers 20h
        ts_txt = ts.strftime("%Y-%m-%d %H:%M:%S")
        for meter_id, _, kind in meters:
            kwh = round(BASE[kind] * peak * random.uniform(0.7, 1.3), 3)
            voltage = round(random.gauss(230, 3), 1)
            r = random.random()
            if r < 0.005:   kwh = ""                 # valeur manquante
            elif r < 0.008: kwh = -kwh               # valeur impossible
            elif r < 0.010: kwh = round(kwh * 10, 3) # anomalie : surconsommation
            row = [f"{meter_id}-{step:05d}", meter_id, ts_txt, kwh, voltage]
            w.writerow(row)
            rows += 1
            if random.random() < 0.01:               # doublon
                w.writerow(row)
                rows += 1

size = (OUT / "readings.csv").stat().st_size / 1024 / 1024
print(f"{len(meters)} compteurs, {rows} relevés, {size:.0f} Mo")
