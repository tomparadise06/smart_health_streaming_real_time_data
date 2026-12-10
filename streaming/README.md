# streaming

Traitement continu (M4) : `health.raw` -> `health.clean` + `health.alerts`.

| Fichier | Rôle |
|---|---|
| `validation.py` | Contrôle d'un message contre le contrat v1.0 (types, plages physiques, manquants) et recalcul de `quality_flag`. |
| `dedup.py` | Déduplication par `event_id` (mémoire bornée, LRU). |
| `window.py` | Fenêtre glissante de 60 s par appareil, selon l'heure de l'événement. |
| `pipeline.py` | Enchaîne tout cela, plus contrôle de `seq` et de dérive d'horloge. Sans Kafka, donc testable. |
| `consumer.py` | Boucle Kafka autour du pipeline (offsets validés après écriture : au moins une fois). |
| `replay.py` | Rejoue le générateur dans `health.raw` (remplace le pont MQTT->Kafka pour les essais). |

## Alertes (`health.alerts`)

- `alert_type = "technical"` : `invalid_message`, `unparseable_message`, `seq_gap`, `clock_drift`.
- `alert_type = "anomaly"` : une mesure s'écarte de l'historique de l'appareil (z-score glissant). **Ce n'est pas un diagnostic médical.**

## Essai complet (Kafka démarré, depuis la racine du dépôt, venv actif)

```
python -m streaming.replay --duration 120 --speed 0 --seed 43
python -m streaming.consumer --exit-when-idle 10 --drift-threshold 1e9 --metrics-out /tmp/metrics.json
```

- Le générateur est déterministe : rejouer la **même graine** produit des `event_id` déjà vus, donc 100 % de doublons.
- `--speed 1` rejoue en temps réel ; hors temps réel l'écart événement/arrivée grandit, d'où `--drift-threshold`.
- Le fichier de métriques contient les compteurs utiles à M8 : reçus, doublons, pertes, désordre, dérive.

## Hypothèses à confirmer avec les autres équipes

- Le contrat JSON réel (tous les champs de la v1.0, dont `quality_flag` et `label_anomaly`).
- L'heure d'ingestion : on utilise l'horodatage du message Kafka (`ingest_time_of` dans `consumer.py`). Si le pont écrit un champ dédié, il faut l'adapter.
- Qui écrit en base : ce consommateur publie sur `health.clean` ; il n'écrit pas dans TimescaleDB.
