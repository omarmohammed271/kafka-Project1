import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092,localhost:39092,localhost:49092")

API_URL = os.getenv("API_URL", "http://localhost:8000")

DB_DSN = os.getenv("DB_DSN", "postgresql+psycopg2://hospital:hospital_pw@localhost:5432/hospital")

TOPIC_VITALS = 'vitals.v1'

TOPIC_DLQ = 'vitals.dlq.v1'


