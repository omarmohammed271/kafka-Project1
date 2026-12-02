"""Fake vendor API (bedside monitors). You don't write this one — it's the "outside world".

Run:  uvicorn fake_api:app --port 8000
Try:  http://localhost:8000/readings?after=0&limit=5
"""
import random
import threading
import time
from datetime import datetime, timezone

from fastapi import FastAPI
from fastapi.responses import JSONResponse

app = FastAPI()
READINGS = []
LOCK = threading.Lock()
PATIENTS = [f"P{i:03d}" for i in range(1, 11)]
next_id = int(time.time() * 1000)  # ids keep growing, even after a restart


def generate_forever():
    """Every second: one reading per patient."""
    global next_id
    while True:
        with LOCK:
            for patient in PATIENTS:
                next_id += 1
                reading = {
                    "id": next_id,
                    "patient_id": patient,
                    "heart_rate": random.randint(55, 140),
                    "spo2": random.randint(85, 100),
                    "measured_at": datetime.now(timezone.utc).isoformat(),
                }
                if random.random() < 0.03:  # 3% garbage, like real devices
                    if random.random() < 0.5:
                        reading["spo2"] = 140
                    else:
                        reading.pop("patient_id")
                READINGS.append(reading)
            del READINGS[:-5000]  # the vendor keeps only the last 5000 readings
        time.sleep(1)


threading.Thread(target=generate_forever, daemon=True).start()


@app.get("/readings")
def get_readings(after: int = 0, limit: int = 200):
    if random.random() < 0.10:  # 10% of calls fail, like real APIs
        return JSONResponse(status_code=503, content={"error": "temporarily unavailable"})
    with LOCK:
        items = [r for r in READINGS if r["id"] > after][:limit]
    return {"items": items, "next_cursor": items[-1]["id"] if items else after}
