-- Smart Health Streaming – M6 : schéma PostgreSQL (base health, compte health_app)

-- Table des mesures nettoyées (topic health.clean)
CREATE TABLE IF NOT EXISTS mesures (
    event_id       TEXT PRIMARY KEY,          -- clé unique : bloque les doublons (QoS 1)
    device_id      TEXT NOT NULL,
    seq            BIGINT,
    timestamp_utc  TIMESTAMPTZ NOT NULL,      -- heure de la mesure (ESP32)
    ingest_ts      TIMESTAMPTZ,               -- heure d'arrivée dans Kafka
    hr             REAL,                      -- heart_rate_bpm
    spo2           REAL,                      -- spo2_pct
    temp           REAL,                      -- temperature_c
    quality_flag   TEXT,
    etat_mesure    TEXT,
    moyenne_60s    JSONB,
    insere_le      TIMESTAMPTZ DEFAULT now()  -- fraîcheur des données
);

CREATE INDEX IF NOT EXISTS idx_mesures_device_temps
    ON mesures (device_id, timestamp_utc);

-- Table des alertes (topic health.alerts) : techniques (nettoyage) et anomalies (détecteur M5)
CREATE TABLE IF NOT EXISTS alertes (
    alert_id       TEXT PRIMARY KEY,          -- identifiant unique donné à chaque alerte
    kind           TEXT NOT NULL,             -- technical | anomaly
    methode        TEXT,                      -- zscore | isolation_forest (vide si technical)
    device_id      TEXT,
    event_id       TEXT,                      -- peut être vide (message inutilisable)
    timestamp_utc  TIMESTAMPTZ,
    alert_ts       TIMESTAMPTZ NOT NULL,
    score          REAL,
    message        TEXT,
    details        JSONB,                     -- message complet
    insere_le      TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_alertes_temps
    ON alertes (alert_ts);
