create Table vitals(
    event_id        TEXT PRIMARY KEY,
    patient_id      TEXT NOT NULL,
    heart_rate      INT NOT NULL,
    spo2            INT NOT NULL,
    measured_at       TIMESTAMP NOT NULL,
    kafkad_partition  INT NOT NULL,
    kafkad_offset     INT NOT NULL,
    inserted_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP

)