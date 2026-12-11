# M3 – Transport Kafka (Raspberry Pi, Kafka 3.9.1 KRaft)

| Script | Rôle |
|---|---|
| `pont_mqtt_kafka.py` | MQTT `health/devices/+/vitals` → Kafka `health.raw` (clé = device_id). Session MQTT persistante + acquittement après confirmation Kafka = aucune perte |
| `nettoyage.py` | `health.raw` → `health.clean` (déduplication par `event_id`) ; données invalides → `health.alerts` |
| `verifier.py` | compte messages, doublons et pertes (trous dans `seq`) par dispositif |

```bash
export MQTT_BRIDGE_PASSWORD=...
~/venv/bin/python pont_mqtt_kafka.py
~/venv/bin/python nettoyage.py
~/venv/bin/python verifier.py health.raw
```
Installation du Pi : voir `infra/raspberry-pi/INSTALLATION.md`.
