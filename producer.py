import json
import logging
import os
import time
import uuid 
import requests

from confluent_kafka import Producer
import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s producer: %(message)s")
log = logging.getLogger()


CURSOR_FILE = os.getenv("CURSOR_FILE", "cursor.txt")




producer = Producer({
    "bootstrap.servers": config.KAFKA_BOOTSTRAP,
    "acks": "all",
    'enable.idempotence': True,
    'linger.ms': 20,
    'compression.type': 'lz4',
})

failed = []


def on_delivery(err,msg):
    if err:
        log.error(f"Delivery failed for record {msg.key()}: {err}")
        failed.append(msg.key())
    else:
        log.info(f"Record {msg.key()} successfully produced to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")



def load_cursor():
    try:
        with open(CURSOR_FILE, "r") as f:
            return int(f.read().strip())
    except FileNotFoundError:
        return 0        

def save_cursor(cursor):
    with open(CURSOR_FILE, "w") as f:
        f.write(str(cursor))



def fetch_page(cursor):

    delay = 1
    while True:
        try :
            resp = requests.get(f"{config.API_URL}/readings", params={"after": cursor, "limit": 200}, timeout=5)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code < 500 and resp.status_code != 429:
                raise RuntimeError(f"Unexpected status code {resp.status_code}: {resp.text}")
            log.warning(f"Received status code {resp.status_code}: {resp.text}. Retrying in {delay} seconds...")
        except requests.RequestException as e:
            log.error(f"Error fetching readings: {e}. Retrying in {delay} seconds...")
        time.sleep(delay)
        delay = min(delay * 2, 60)  # exponential backoff, max 60 seconds

def validate(r):
    if not r.get("patient_id"):
        return f"Missing patient_id in reading {r}"
    if not 20 <= r.get("heart_rate", 0) <= 200:
        return f"Invalid heart_rate {r.get('heart_rate')} in reading {r}"
    if not 0 <= r.get("spo2", 0) <= 100:
        return f"Invalid spo2 {r.get('spo2')} in reading {r}"
    return None  # valid


def main():
    cursor = load_cursor()
    log.info(f"Starting from cursor {cursor}")
    while True:
        page = fetch_page(cursor)
        items = page["items"]
        if not items:
            log.info("No new readings. Sleeping for 5 seconds...")
            time.sleep(5)
            continue
        bad = 0
        for r in page["items"]:
            error = validate(r)
            if error:
                bad += 1
                producer.produce(config.TOPIC_DLQ, key=str(r.get("patient_id")), value=json.dumps(r),
                                 headers={"error": error}, on_delivery=on_delivery)
                continue
            event = {
                # same reading → same event_id, ALWAYS. That's what makes re-sending harmless.
                "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"reading-{r['id']}")),
                "patient_id": r["patient_id"],
                "heart_rate": r["heart_rate"],
                "spo2": r["spo2"],
                "measured_at": r["measured_at"],
            }
            # key = patient_id → all readings of one patient go to the same partition, in order
            producer.produce(config.TOPIC_VITALS, key=r["patient_id"], value=json.dumps(event),
                             on_delivery=on_delivery)
            producer.poll(0)  # let Kafka run the callbacks

            producer.flush()  # block until Kafka confirmed EVERY message of this page
            if failed:
                # don't move the cursor → next start re-reads this page → nothing is lost
                raise RuntimeError(f"{len(failed)} message(s) failed: {failed[0]}")
            cursor = page["next_cursor"]
            save_cursor(cursor)  # only AFTER Kafka confirmed
            log.info("sent %d readings (%d to DLQ), cursor=%s", len(page["items"]), bad, cursor)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Shutting down...")

    finally:
        producer.flush()  # make sure all messages are sent before exiting
        log.info("Producer shut down.")
                