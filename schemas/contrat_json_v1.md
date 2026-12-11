# Contrat d'événement JSON v1.0

Topic MQTT : `health/devices/<device_id>/vitals` (QoS 1) – Kafka : `health.raw` (clé = `device_id`).

| Champ | Type | Rôle |
|---|---|---|
| schema_version | chaîne | "1.0" |
| event_id | UUID v4 | déduplication |
| device_id | chaîne pseudonyme | esp32-01, esp32-02 |
| timestamp_utc | ISO 8601 (ou null si pas d'heure NTP) | horodatage d'acquisition |
| heart_rate_bpm | nombre ou null | pulsations/min |
| spo2_pct | nombre ou null | pourcentage |
| temperature_c | nombre ou null | degré Celsius |
| source | chaîne | synthetic ou demo |
| quality_flag | chaîne | ok, missing, suspect |
| seq | entier (ajout) | compteur par dispositif : détection des pertes |
| label_anomaly | chaîne ou null (ajout) | anomalie injectée (vérité terrain pour M5) |

Exemple :
```json
{"schema_version":"1.0","event_id":"3b2dfc58-…","device_id":"esp32-01","timestamp_utc":"2026-12-11T16:38:55.180Z",
 "heart_rate_bpm":74.5,"spo2_pct":97.9,"temperature_c":36.80,"source":"synthetic","quality_flag":"ok","seq":15,"label_anomaly":null}
```
