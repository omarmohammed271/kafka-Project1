# 🟦 المستوى 1 · API ← Kafka ← Postgres

> **في سطر:** أجهزة مونيتور بتطلّع قراءات (heart rate و SpO2) عن طريق API. هنسحبها ونكتبها في Kafka، وبعدين consumer يكتبها في Postgres.
> **والمهم:** لو أي حاجة وقعت (الـ API أو Kafka broker أو الـ DB أو الـ consumer نفسه)، **ولا قراءة تضيع، ولا قراءة تتكتب مرتين.**

| ⏱ الوقت | 📦 هتكتب | 🧠 هتتعلم |
|---|---|---|
| ~3 ساعات | `config.py` · `producer.py` · `consumer.py` · `verify.py` | الـ key والـ partitions · `acks=all` + idempotence · manual commit · DLQ · retry + backoff · idempotent sink |

---

## 🗺️ الخريطة

```mermaid
flowchart LR
    API["📟 fake_api.py<br/>(10% أعطال · 3% داتا بايظة)"] -->|"GET /readings?after=cursor"| P["📤 producer.py"]
    P -->|"key = patient_id"| T["🟧 vitals.v1<br/>6 partitions · RF=3"]
    P -->|"بايظ"| D["☠️ vitals.dlq.v1"]
    T --> C["📥 consumer.py<br/>group: vitals-to-postgres"]
    C -->|"INSERT … ON CONFLICT DO NOTHING"| DB[("🐘 Postgres<br/>vitals")]
    C -->|"بايظ"| D
    P -.->|"cursor.txt"| F["💾"]
```

## ✅ هتعرف إنك خلصت لما

| # | الاختبار | المتوقع |
|---|---|---|
| 1 | `python verify.py` بعد ما الـ consumer يلحق | `missing in Postgres : 0` و `✅ nothing lost, nothing duplicated` |
| 2 | تقفل الـ consumer في النص وتشغّله تاني | بيكمّل من مكانه، والـ verify لسه ✅ |
| 3 | توقّف Postgres 20 ثانية | الـ consumer بيعمل retry، وبعدين يكمّل، والـ verify لسه ✅ |
| 4 | تبعت رسالة بايظة بإيدك | تروح `vitals.dlq.v1` ومعاها السبب، والـ consumer مكمّل |

---

## 📏 قواعد الشغل

1. **اكتب الكود بإيدك.** ماتعملش copy-paste للملفات اللي جنبها ✍️. (الملفات اللي جنبها 📋 عادي تنسخها، دي infra مش موضوعنا).
2. **قبل أي تجربة 🔮، اكتب توقعك في سطر.** التوقع الغلط هو اللي بيعلّمك.
3. **لو وقفت أكتر من 15 دقيقة:** ابعتلي الـ error زي ما هو.
4. **الحل الكامل** موجود في نفس الفولدر. افتحه **بعد** ما تخلص الخطوة، وقارن.

---

## 🟦 الخطوة 0 · جهّز المكان (15 دقيقة)

🎯 **الهدف:** Kafka (3 brokers) و Kafka UI و Postgres شغالين.

📋 **انسخ** `docker-compose.yml` و `db/init.sql` و `requirements.txt` و `fake_api.py` لفولدر جديد اسمه `my-level-1`.

```powershell
cd my-level-1
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d
docker compose ps
```

✅ **المفروض تشوف:** `kafka-1` و `kafka-2` و `kafka-3` حالتهم `healthy`، و `kafka-ui` و `postgres` حالتهم `running`. افتح **http://localhost:8080**، هتلاقي 3 brokers.

🔍 **بص على `db/init.sql`:**

📄 **`db/init.sql`**

```sql
-- The sink table. event_id is the PRIMARY KEY → the same reading can never be stored twice.
CREATE TABLE vitals (
    event_id         TEXT PRIMARY KEY,
    patient_id       TEXT        NOT NULL,
    heart_rate       INT         NOT NULL,
    spo2             INT         NOT NULL,
    measured_at      TIMESTAMPTZ NOT NULL,
    kafka_partition  INT         NOT NULL,   -- lineage: where did this row come from?
    kafka_offset     BIGINT      NOT NULL,
    inserted_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

> 💡 **أهم سطر:** `event_id TEXT PRIMARY KEY`. ده اللي هيخلّي الـ DB **ترفض** نفس القراية لو جاتلها مرتين. خلّيه في دماغك، هنرجعله في الخطوة 5.

---

## 🟦 الخطوة 1 · اعمل الـ topics بإيدك (10 دقايق)

🧠 **الفكرة:** في الـ compose عاملين `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`. يعني أي topic لازم يتعمل **بقصد**، بإعدادات إنت اخترتها. في الشركات ده بيبقى في كود (topics-as-code)، مش حد كتب اسم غلط فاتعمل topic جديد.

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --create --topic vitals.v1 --partitions 6 --replication-factor 3 --config min.insync.replicas=2
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --create --topic vitals.dlq.v1 --partitions 1 --replication-factor 3 --config min.insync.replicas=2 --config retention.ms=2592000000
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic vitals.v1
```

| الإعداد | ليه |
|---|---|
| `--partitions 6` | أقصى عدد consumers يشتغلوا مع بعض = 6 |
| `--replication-factor 3` | كل رسالة على الـ 3 brokers |
| `min.insync.replicas=2` | مع `acks=all`: الكتابة بتنجح بس لو **2 على الأقل** استلموا، فلو broker وقع مفيش حاجة تضيع |
| DLQ: `--partitions 1` + `retention.ms=30 يوم` | قليل ومحتاج وقت لحد ما بني آدم يبص عليه |

🔮 **توقّع قبل ما تشغّل الـ describe:** الـ `Leader` هيبقى broker واحد لكل الـ partitions، ولا متوزع؟

---

## 🟦 الخطوة 2 · شغّل الـ API المزيّف (5 دقايق)

📋 `fake_api.py` مش شغلك. ده بيمثّل "العالم الخارجي" (الـ vendor):

```powershell
uvicorn fake_api:app --port 8000
```

افتح **http://localhost:8000/readings?after=0&limit=5** واعمل refresh كذا مرة.

✅ **هتلاحظ:** كل كام refresh بيطلع `503` (الـ API واقع مؤقتًا). وكل شوية هتلاقي قراية فيها `"spo2": 140` (حساس بايظ)، أو من غير `patient_id`. **ده بالظبط اللي بيحصل مع APIs حقيقية**، والكود بتاعك لازم يتعامل معاه.

---

## 🟦 الخطوة 3 · ✍️ `config.py` (5 دقايق)

📄 **`config.py`**

```python
"""All settings in one place. Every value can be overridden with an environment variable."""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092,localhost:39092,localhost:49092")
API_URL = os.getenv("API_URL", "http://localhost:8000")
DB_DSN = os.getenv("DB_DSN", "postgresql://hospital:hospital_pw@localhost:5433/hospital")

TOPIC_VITALS = "vitals.v1"
TOPIC_DLQ = "vitals.dlq.v1"
```

> 💡 **ليه `os.getenv`؟** عشان نفس الكود يشتغل على جهازك وفي Docker وفي production، من غير ما تعدّل سطر. القيم بتتغير من الـ environment.

---

## 🟦 الخطوة 4 · ✍️ `producer.py` (45 دقيقة)

🎯 **الهدف:** نسحب من الـ API، والسليم يروح `vitals.v1` والبايظ يروح DLQ، **من غير ما حاجة تضيع**.

```mermaid
sequenceDiagram
    participant API as 📟 API
    participant P as 📤 Producer
    participant K as 🟧 Kafka
    participant F as 💾 cursor.txt
    P->>F: اقرا آخر cursor
    loop كل page
        P->>API: GET ?after=cursor
        API-->>P: 200 قراية (أو 503 ← retry)
        P->>K: produce (key = patient_id)
        P->>K: flush() ← استنى التأكيد
        K-->>P: ✅ كله وصل
        P->>F: احفظ الـ cursor الجديد (بعد التأكيد بس!)
    end
```

📄 **`producer.py`**

```python
"""Level 1 · Producer: pulls readings from the API and writes them to Kafka.

Run:  python producer.py
"""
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

CURSOR_FILE = "cursor.txt"  # where we stopped reading the API

producer = Producer({
    "bootstrap.servers": config.KAFKA_BOOTSTRAP,
    "acks": "all",               # wait until ALL in-sync replicas have the message
    "enable.idempotence": True,  # a retry can never create a duplicate
    "linger.ms": 20,             # wait 20ms to send bigger batches
    "compression.type": "lz4",   # less network, less disk
})

failed = []  # delivery errors are collected here by on_delivery()


def on_delivery(err, msg):
    """Called by Kafka for EVERY message: success or failure."""
    if err is not None:
        failed.append(err)


def load_cursor():
    try:
        with open(CURSOR_FILE) as f:
            return int(f.read().strip())
    except FileNotFoundError:
        return 0


def save_cursor(cursor):
    with open(CURSOR_FILE, "w") as f:
        f.write(str(cursor))


def fetch_page(cursor):
    """GET the next page. Temporary errors → wait and retry (1s, 2s, 4s … max 30s)."""
    delay = 1
    while True:
        try:
            resp = requests.get(f"{config.API_URL}/readings", params={"after": cursor, "limit": 200}, timeout=5)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code < 500 and resp.status_code != 429:
                # 400 / 401 / 404: retrying will never fix it → stop loudly
                raise RuntimeError(f"API error {resp.status_code}: {resp.text}")
            log.warning("API returned %s, retrying in %ss", resp.status_code, delay)
        except requests.RequestException as e:
            log.warning("API unreachable (%s), retrying in %ss", e, delay)
        time.sleep(delay)
        delay = min(delay * 2, 30)


def validate(r):
    """Return an error message, or None if the reading is OK."""
    if not r.get("patient_id"):
        return "missing patient_id"
    if not 0 <= r.get("spo2", -1) <= 100:
        return f"spo2 out of range: {r.get('spo2')}"
    if not 20 <= r.get("heart_rate", -1) <= 250:
        return f"heart_rate out of range: {r.get('heart_rate')}"
    return None


def main():
    cursor = load_cursor()
    log.info("starting from cursor %s (pid %s)", cursor, os.getpid())
    while True:
        page = fetch_page(cursor)
        if not page["items"]:
            time.sleep(1)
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
        log.info("stopping…")
    finally:
        producer.flush(10)
```

🔍 **أهم 7 حاجات في الملف:**

| السطر | بيعمل إيه | ليه مهم |
|---|---|---|
| `"acks": "all"` | Kafka مايقولش "تمام" غير لما كل الـ in-sync replicas يستلموا | لو الـ leader وقع بعد ما قال تمام، الرسالة موجودة على broker تاني |
| `"enable.idempotence": True` | كل رسالة ليها رقم تسلسل، فالـ broker بيرفض التكرار | لو الـ network قطعت والـ producer عمل retry، مفيش نسخة مكررة |
| `key=r["patient_id"]` | نفس المريض ← نفس الـ partition | قراءات المريض الواحد بتوصل **بالترتيب** |
| `on_delivery` | Kafka بينادي الـ function دي لكل رسالة: نجحت ولا لأ | `produce()` بيحط الرسالة في buffer بس. التأكيد الحقيقي بييجي هنا |
| `producer.flush()` ثم `save_cursor()` | نحفظ مكاننا **بعد** ما Kafka يأكد بس | لو وقعنا قبل التأكيد، هنقرا نفس الـ page تاني، فمفيش ضياع |
| `uuid.uuid5(…, f"reading-{r['id']}")` | نفس القراية ← نفس الـ `event_id` **دايمًا** | لو بعتنا نفس القراية مرتين، الـ DB هتعرف إنها هي هي |
| `fetch_page`: 503 ← retry · 401 ← stop | بيفرّق بين المؤقت والدايم | الـ retry مش هيصلّح API key غلط |

▶️ **شغّل** (terminal جديد، والـ API لسه شغال):

```powershell
python producer.py
```

✅ **المفروض تشوف:**

```text
2026-11-19 18:30:01 INFO producer: starting from cursor 0 (pid 12345)
2026-11-19 18:30:02 INFO producer: sent 200 readings (6 to DLQ), cursor=1763571001200
2026-11-19 18:30:03 WARNING producer: API returned 503, retrying in 1s
2026-11-19 18:30:04 INFO producer: sent 10 readings (0 to DLQ), cursor=1763571001210
```

افتح Kafka UI ← Topics ← `vitals.v1` ← Messages. **دوّر على `P001`:** كل رسايله في **نفس الـ partition**.

🔮 **تجربة 4.1:** اقفل الـ producer بـ `Ctrl+C` وشغّله تاني. **توقّع:** هيبدأ من 0 ولا من مكانه؟ بص على أول سطر في الـ log، وافتح `cursor.txt`.

> 🧠 **الفخ المستخبي:** لو الـ producer وقع **بين** `flush()` و `save_cursor()`، هيبعت نفس الـ page تاني، فيبقى فيه **تكرار في Kafka**. ده مقبول، لأن الـ consumer هيتعامل معاه (الخطوة 5). ده اسمه **at-least-once**. وفي المستوى 3 هنقفل الفجوة دي خالص.

---

## 🟦 الخطوة 5 · ✍️ `consumer.py` (45 دقيقة)

🎯 **الهدف:** نقرا من Kafka ونكتب في Postgres، ونقول لـ Kafka "خلصت" **بعد** ما الـ DB تأكد.

```mermaid
flowchart TD
    A["consume(200)"] --> B{"parse"}
    B -- "✅" --> R["rows"]
    B -- "☠️ بايظة" --> D["DLQ"]
    D --> F["dlq.flush() ← استنى التأكيد"]
    R --> W["write_with_retry(rows)<br/>transaction واحدة"]
    F --> W
    W -- "DB واقعة" --> RT["retry: 2s، 4s، 8s، 16s، 32s<br/>وبعدين crash 💥"]
    W -- "✅" --> CM["consumer.commit()<br/>⚠️ آخر خطوة دايمًا"]
    CM --> A
```

📄 **`consumer.py`**

```python
"""Level 1 · Consumer: reads vitals from Kafka and writes them to Postgres.

Run:  python consumer.py
"""
import json
import logging
import os
import signal
import time

import psycopg
from confluent_kafka import Consumer, Producer

import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s consumer: %(message)s")
log = logging.getLogger()

consumer = Consumer({
    "bootstrap.servers": config.KAFKA_BOOTSTRAP,
    "group.id": "vitals-to-postgres",
    "enable.auto.commit": False,      # WE decide when a message is "done", not a timer
    "auto.offset.reset": "earliest",  # first run of this group: start from the beginning
})
dlq = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True})

# ON CONFLICT DO NOTHING: if Kafka gives us the same message twice, the second insert does nothing.
INSERT = """
    INSERT INTO vitals (event_id, patient_id, heart_rate, spo2, measured_at, kafka_partition, kafka_offset)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (event_id) DO NOTHING
"""

running = True


def stop(*_):
    """Ctrl+C / docker stop → finish the current batch, then exit cleanly."""
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def parse(msg):
    """Kafka message → DB row. Raises ValueError/KeyError/TypeError if the message is broken."""
    e = json.loads(msg.value())
    return (e["event_id"], e["patient_id"], int(e["heart_rate"]), int(e["spo2"]),
            e["measured_at"], msg.partition(), msg.offset())


def send_to_dlq(msg, error):
    dlq.produce(config.TOPIC_DLQ, key=msg.key(), value=msg.value(),
                headers={"error": str(error), "source": f"{msg.topic()}/{msg.partition()}/{msg.offset()}"})


def write_with_retry(rows):
    """Write the whole batch in ONE transaction. DB down → retry 5 times, then give up (crash)."""
    for attempt in range(1, 6):
        try:
            with psycopg.connect(config.DB_DSN) as conn:  # commits when the block ends without error
                conn.cursor().executemany(INSERT, rows)
            return
        except psycopg.OperationalError as e:
            wait = 2 ** attempt
            log.warning("DB unavailable (attempt %d/5): %s — retrying in %ss", attempt, e, wait)
            time.sleep(wait)
    # We did NOT commit the offsets → after a restart Kafka gives us this batch again. Nothing lost.
    raise RuntimeError("DB still down after 5 attempts")


def main():
    consumer.subscribe([config.TOPIC_VITALS])
    log.info("waiting for messages… (pid %s)", os.getpid())
    while running:
        msgs = consumer.consume(num_messages=200, timeout=1.0)
        if not msgs:
            continue

        rows, bad = [], 0
        for msg in msgs:
            if msg.error():
                log.error("kafka error: %s", msg.error())
                continue
            try:
                rows.append(parse(msg))
            except (ValueError, KeyError, TypeError) as e:
                bad += 1
                send_to_dlq(msg, e)
        dlq.flush()  # the DLQ must have it BEFORE we commit, or it's gone forever

        if rows:
            write_with_retry(rows)            # 1) write to the DB
        consumer.commit(asynchronous=False)   # 2) THEN tell Kafka "done"
        log.info("saved %d rows, %d to DLQ", len(rows), bad)

    consumer.close()  # leave the group cleanly → partitions move to others immediately
    log.info("stopped")


if __name__ == "__main__":
    main()
```

🔍 **أهم 6 حاجات:**

| السطر | ليه |
|---|---|
| `"enable.auto.commit": False` | لو سيبناها True، Kafka هيعمل commit كل 5 ثواني **حتى لو الـ DB فشلت**، والرسايل دي هتضيع |
| `"auto.offset.reset": "earliest"` | أول مرة الـ group يشتغل يبدأ من الأول. (بعد كده بيكمّل من آخر commit) |
| `ON CONFLICT (event_id) DO NOTHING` | نفس الرسالة جت مرتين؟ التانية مبتعملش حاجة. **ده سر "no duplicates"** |
| `write_with_retry` ثم `commit` | الترتيب ده **هو** الضمان. crash قبل الـ commit يعني نفس الـ batch هيرجع، والـ `ON CONFLICT` هيحمي |
| `dlq.flush()` قبل `commit()` | لو عملت commit والـ DLQ لسه ماوصلش، الرسالة البايظة راحت للأبد |
| `signal` + `consumer.close()` | `Ctrl+C` بيخلّص الـ batch الحالي، والـ consumer بيسيب الـ group بأدب، فالـ partitions بتتنقل فورًا |

▶️ **شغّل** (terminal تالت):

```powershell
python consumer.py
```

✅ **المفروض تشوف:** `saved 200 rows, 0 to DLQ` وبعدها `saved 10 rows…` كل ثانية. وفي الـ DB:

```powershell
docker exec -it postgres psql -U hospital -d hospital -c "SELECT patient_id, count(*), max(measured_at) FROM vitals GROUP BY 1 ORDER BY 1;"
```

🔮 **تجربة 5.1 · اقفل الـ consumer في النص:** `Ctrl+C`، استنى 20 ثانية، وبص على الـ lag:

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group vitals-to-postgres
```

**توقّع:** الـ `LAG` هيزيد في كل الـ 6 partitions، ولا في بعضهم بس؟ (فكّر: عندنا 10 مرضى و6 partitions.) وبعدين شغّله تاني وشوف الـ LAG بينزل لـ 0.

🔮 **تجربة 5.2 · الـ DB تقع:**

```powershell
docker stop postgres
```

استنى 15 ثانية، وبعدين `docker start postgres`. **توقّع:** إيه اللي هيظهر في الـ consumer log؟ هل فيه قراية هتضيع؟
✅ هتشوف `DB unavailable (attempt 1/5)… 2/5…` وبعدين يكمّل عادي. **ولو سيبتها أكتر من دقيقة:** الـ consumer هيقع بـ `DB still down after 5 attempts`. شغّل Postgres ثم الـ consumer، هيكمّل من آخر commit.

🔮 **تجربة 5.3 · Poison message:**

```powershell
docker exec -it kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:9092 --topic vitals.v1
```

اكتب `{"hello": "i am poison"}` واضغط Enter، وبعدين `Ctrl+C`.
**توقّع:** الـ consumer هيقف؟ ✅ هتلاقي `saved … rows, 1 to DLQ`. افتح `vitals.dlq.v1` في Kafka UI ← Headers: هتلاقي `error` و `source`.

---

## 🟦 الخطوة 6 · ✍️ `verify.py` (اثبت إنه شغال صح) (15 دقيقة)

🧠 **الفكرة:** "شغال عندي" مش دليل. الدليل إنك تقارن **كل** اللي في Kafka بـ **كل** اللي في الـ DB.

📄 **`verify.py`**

```python
"""Proof tool: does Postgres contain EVERY reading that is in Kafka — once?

Run (after the consumer caught up):  python verify.py
"""
import json
import uuid

import psycopg
from confluent_kafka import Consumer, KafkaError, TopicPartition

import config

c = Consumer({
    "bootstrap.servers": config.KAFKA_BOOTSTRAP,
    "group.id": f"verify-{uuid.uuid4()}",   # a brand-new group every time, never commits
    "enable.auto.commit": False,
    "enable.partition.eof": True,           # tell us when we reached the end of a partition
})
partitions = c.list_topics(config.TOPIC_VITALS, timeout=10).topics[config.TOPIC_VITALS].partitions
c.assign([TopicPartition(config.TOPIC_VITALS, p, 0) for p in partitions])

in_kafka, messages, done = set(), 0, set()
while len(done) < len(partitions):
    msg = c.poll(5.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            done.add(msg.partition())
        continue
    messages += 1
    in_kafka.add(json.loads(msg.value())["event_id"])
c.close()

with psycopg.connect(config.DB_DSN) as conn:
    in_db = {row[0] for row in conn.execute("SELECT event_id FROM vitals")}

print(f"messages in Kafka      : {messages}")
print(f"distinct readings      : {len(in_kafka)}   (messages - distinct = re-sent duplicates)")
print(f"rows in Postgres       : {len(in_db)}")
print(f"missing in Postgres    : {len(in_kafka - in_db)}")
print("RESULT:", "✅ nothing lost, nothing duplicated" if in_kafka == in_db else "❌ mismatch")
```

▶️ وقّف الـ producer (`Ctrl+C`)، استنى الـ consumer يلحق (LAG = 0)، وبعدين:

```powershell
python verify.py
```

✅ **المفروض تشوف:**

```text
messages in Kafka      : 4210
distinct readings      : 4200   (messages - distinct = re-sent duplicates)
rows in Postgres       : 4200
missing in Postgres    : 0
RESULT: ✅ nothing lost, nothing duplicated
```

> 💡 لو `messages` أكبر من `distinct`، يبقى الـ producer بعت حاجات مرتين (وقع بين الـ flush والـ save). **ومع ذلك** الـ DB فيها كل قراية مرة واحدة بالظبط. ده بالظبط معنى **at-least-once + idempotent sink = effectively-once**.

---

## 🟦 الخطوة 7 · 💥 اقتل broker (15 دقيقة)

شغّل الـ producer والـ consumer تاني، وبعدين:

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic vitals.v1
docker stop kafka-2
```

🔮 **توقّع:** الـ producer هيقف؟ هيطلع errors؟ هتضيع قرايات؟
✅ ممكن تشوف warnings ثواني، وبعدين الشغل يكمّل. اعمل describe تاني: الـ partitions اللي كان الـ leader بتاعها 2 اتنقلت، والـ `Isr` بقى فيه اتنين بس.

```powershell
docker start kafka-2
```

وبعدين وقّف الـ producer، واستنى الـ LAG يبقى 0، وشغّل `python verify.py`. **لازم يطلع ✅.**

🏆 **بونص:** `docker stop kafka-2 kafka-3` (broker واحد بس فاضل). **توقّع قبل ما تشغّل:** هتشوف `NOT_ENOUGH_REPLICAS`، لأن `min.insync.replicas=2`. Kafka **بيختار يوقف** بدل ما يخاطر بالداتا. رجّعهم بعد كده.

---

## 🎓 اختبار التخرج

اعمل الـ 4 اختبارات اللي في أول الصفحة ورا بعض، وصوّر النتيجة. لو الـ 4 ✅ يبقى خلصت المستوى 1.

## 🧩 تحدي (من غير حل)

> شغّل **نسختين** من `consumer.py` في نفس الوقت (terminal رابع).
> 1. اعمل `--describe` للـ group: كل نسخة واخدة كام partition؟
> 2. اقفل واحدة منهم: إيه اللي حصل للـ partitions بتاعتها؟ وفي كام ثانية؟
> 3. **السؤال الأصعب:** ليه 7 نسخ مش هتبقى أسرع من 6؟

## 🔗 قارن بالمشروع الكبير (ER Command Center)

| هنا | هناك | الفرق |
|---|---|---|
| `producer.py` + `cursor.txt` | `ingestor/ingestor.py` | هناك الـ cursor في Kafka جوه transaction، وده هتعمله في المستوى 3 |
| `consumer.py` | `sink/writer.py` | نفس الترتيب بالظبط (write ثم commit)، بس هناك فيه جداول أكتر |
| `validate()` | `contracts/vitals.py` | هناك بـ Pydantic + vendor shape منفصل |
| `verify.py` | `tools/topic_audit.py` | نفس الفكرة |

➡️ **الجاي:** المستوى 2: الداتا مش جاية من API، جاية من **Database** بالـ CDC.
