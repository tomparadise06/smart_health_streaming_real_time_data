# Smart Health Streaming

**Plateforme de surveillance physiologique en temps réel et détection d’anomalies** — Projet intégrateur M2 Data Management et IA (IoT–Streaming).

ESP32 · Raspberry Pi 4 · MQTT · Apache Kafka · Apache Airflow · Python

| Durée | Équipe | Niveau |
|---|---|---|
| 4 semaines | 2 à 4 étudiants | M2 Data Management et IA |

## 1. Contexte et problématique

Dans un établissement de santé fictif, des dispositifs connectés produisent en continu des mesures de fréquence cardiaque, de SpO2 et de température. L’objectif est de construire une chaîne de données robuste capable de collecter, historiser, contrôler et analyser ces événements avec un faible délai de traitement.

**Question centrale :** comment concevoir une plateforme IoT événementielle, observable et reproductible, détectant des anomalies de séries temporelles sans confondre une alerte algorithmique avec un diagnostic médical ?

> **Cadre éthique :** travail pédagogique uniquement, avec données synthétiques, publiques autorisées ou issues de capteurs de démonstration. Aucun usage clinique, aucune décision de soin, aucun identifiant nominatif, aucune alerte adressée à un vrai patient. Les seuils sont des paramètres expérimentaux, pas des recommandations médicales.

## 2. Objectifs d’apprentissage

1. Déployer un système de collecte IoT, des brokers MQTT et Kafka et leurs consommateurs.
2. Concevoir un schéma d’événements versionné et une stratégie de qualité et de traçabilité.
3. Réaliser un traitement événementiel quasi temps réel avec détection d’anomalies.
4. Orchestrer avec Airflow des tâches bornées de consolidation, contrôle qualité et réentraînement.
5. Mesurer latence, pertes, débit, taux de doublons et qualité des prédictions.
6. Documenter la sécurité, la reproductibilité et les limites des résultats.

## 3. Architecture cible

~~~text
ESP32 (capteurs de démonstration ou générateur synthétique)
   │  Wi-Fi / MQTT (JSON, QoS 1)
   ▼
Raspberry Pi 4 : broker MQTT Mosquitto + pont MQTT→Kafka
   ▼
Kafka (topic health.raw, clé device_id)
   ▼
Consommateur Python continu : validation → fenêtres temporelles → score d’anomalie
   ▼
Topics health.clean / health.alerts → base de données → tableau de bord

En parallèle : Airflow → DAG quotidien (qualité, agrégation, rapport, modèle)
~~~

**Placement des services :** le Raspberry Pi 4 héberge Mosquitto. Kafka en mode KRaft sur le Pi est un objectif si la RAM et l’architecture ARM le permettent ; sinon Kafka et Airflow tournent sur une machine Linux de laboratoire et le Pi reste broker MQTT / pont de collecte. Le rapport doit justifier et mesurer cette répartition. Un seul broker Kafka ne fournit pas de haute disponibilité.

**Important :** Airflow ne remplace pas un consommateur Kafka permanent ; il orchestre des traitements finis et planifiés.

## 4. Contrat de données

Chaque événement JSON contient au minimum :

| Champ | Type | Exemple / rôle |
|---|---|---|
| `schema_version` | chaîne | `1.0` |
| `event_id` | UUID | déduplication |
| `device_id` | chaîne pseudonyme | `esp32-01` |
| `timestamp_utc` | ISO 8601 | horodatage d’acquisition |
| `heart_rate_bpm` | nombre ou null | pulsations/min |
| `spo2_pct` | nombre ou null | pourcentage |
| `temperature_c` | nombre ou null | degré Celsius |
| `source` | chaîne | `synthetic` ou `demo` |
| `quality_flag` | chaîne | `ok`, `missing`, `suspect` |

À définir : règles de validation (types, plage physique plausible, valeurs manquantes, séquence, dérive d’horloge). Les doublons dus à MQTT QoS 1 sont éliminés par `event_id`. L’heure d’événement et l’heure d’ingestion sont conservées séparément.

## 5. Travaux obligatoires

- [ ] **M1 — Acquisition ESP32** : émission toutes les 2 à 5 s, reconnexion Wi-Fi/MQTT, horodatage UTC si disponible, simulateur intégré. Au moins 2 dispositifs logiques (un réel + un simulé accepté).
- [ ] **M2 — Broker Raspberry Pi 4** : Mosquitto, topics `health/devices/+/vitals`, accès par identifiants, redémarrage automatique documenté.
- [ ] **M3 — Transport Kafka** : broker KRaft (Pi si faisable, sinon hôte dédié), pont MQTT→Kafka, topics `health.raw` / `health.clean` / `health.alerts`, démonstration de reprise après interruption et de déduplication applicative.
- [ ] **M4 — Traitement continu** : consommateur Python (confluent-kafka ou équivalent) : validation, gestion des valeurs absentes, moyenne glissante 60 s par dispositif, publication d’événements nettoyés et d’alertes techniques.
- [ ] **M5 — Détection d’anomalies** : méthode simple (z-score glissant ou IQR) vs méthode IA (ex. Isolation Forest) sur anomalies synthétiques étiquetées ; précision, rappel, F1, faux positifs, limites.
- [ ] **M6 — Stockage et visualisation** : PostgreSQL, TimescaleDB ou SQLite (justifié) ; dashboard avec courbes temporelles, indicateurs de fraîcheur et liste d’anomalies.
- [ ] **M7 — Airflow** : DAG quotidien à tâches finies (extraction d’un intervalle achevé, contrôle qualité, agrégation, évaluation du modèle, rapport) ; test de reprise après échec et d’idempotence.
- [ ] **M8 — Validation expérimentale** : essais de charge et de panne sur au moins 20 min ; débit, latence événement→alerte (médiane et p95), pertes apparentes, doublons, comportement après reconnexion ; méthode de mesure présentée.
- [ ] **M9 — Sécurité et gouvernance** : segmentation réseau, secrets hors Git, comptes de service, minimisation des données, conservation limitée, modèle de menace simplifié. Aucune donnée personnelle réelle.
- [ ] **M10 — Reproductibilité** : dépôt Git structuré, README, configs d’exemple, scripts d’initialisation, tests automatiques, captures de preuve ; distinguer dépendances Pi ARM64 et x86_64.

## 6. Extensions optionnelles (bonus jusqu’à +2 pts)

- [ ] **O1** — Vrai capteur de démonstration MAX30102 (FC/SpO2 exploratoire) ou capteur de température, avec qualification de la mesure (aucune affirmation d’exactitude clinique).
- [ ] **O2** — Troisième modèle IA (autoencodeur léger, One-Class SVM ou détection de dérive) + ablation des variables.
- [ ] **O3** — API FastAPI authentifiée pour consulter données pseudonymisées et alertes.
- [ ] **O4** — TLS sur MQTT, contrôle d’accès Kafka, rotation des secrets démontrée.
- [ ] **O5** — Monitoring Prometheus/Grafana et alertes d’infrastructure.
- [ ] **O6** — Comparaison Kafka sur Pi vs sur serveur (RAM, CPU, énergie, latence).
- [ ] **O7** — Politique de rétention Kafka et rejeu contrôlé du flux historique avec vérification d’idempotence.

## 7. Planning (4 semaines)

| Semaine | Objectif | Activités et critères | Jalon |
|---|---|---|---|
| S1 | Acquisition et transport | ESP32/simulateur, Wi-Fi/MQTT, Mosquitto sur Pi, contrat JSON, pont Kafka, essais de bout en bout | Démo événement brut dans Kafka ; schéma v1 |
| S2 | Traitement temps réel | Consommateur continu, validation, déduplication, fenêtres 60 s, topics clean/alerts, stockage, premières courbes | Démo live + tests unitaires |
| S3 | IA et orchestration | Anomalies étiquetées, deux détecteurs, métriques, DAG Airflow quotidien, rapport qualité, tests de reprise | Comparaison des modèles + DAG opérationnel |
| S4 | Robustesse et soutenance | Tests de charge et de coupure, latence, sécurité, nettoyage du dépôt, rapport final, démo | Livraison complète et soutenance |

## 8. Livrables

- **L1** : code ESP32/simulateur, pont MQTT–Kafka, consommateurs, modèles, DAG Airflow.
- **L2** : scripts d’installation (ou Compose par profil de machine), `.env.example`, config MQTT/Kafka, schéma JSON, dataset synthétique versionné.
- **L3** : rapport technique (15–25 pages hors annexes) : architecture, choix, données, pipeline, métriques, sécurité, limites, partage des rôles.
- **L4** : dashboard, tableau des tests, matrices de confusion, démo de 10 min et soutenance de 10 min.

**Seuils pédagogiques visés (à mesurer, non garantis) :** au moins 2 flux logiques ; émission régulière pendant 20 min ; rapport de détection sur jeu étiqueté ; latence p95 < 5 s en charge nominale simulée (à discuter si le matériel ne le permet pas). Tout écart doit être expliqué.

## 9. Barème (/20)

| Critère | Points |
|---|---|
| Acquisition ESP32, MQTT et déploiement Raspberry Pi | 3 |
| Kafka, contrat de données et résilience du flux | 4 |
| Traitement continu, stockage et visualisation | 3 |
| Détection d’anomalies, protocole et évaluation IA | 4 |
| Airflow et qualité des données | 2 |
| Tests, sécurité, documentation et soutenance | 4 |
| **Total obligatoire** | **20** |

Les options apportent jusqu’à +2 points de bonus, plafonnés à 20/20, après validation complète des tâches obligatoires.

## 10. Arborescence

~~~text
smart-health-streaming/
  esp32/            # firmware ou générateur
  mqtt-bridge/      # abonnements MQTT et producteur Kafka
  streaming/        # consommateur, fenêtres, alertes
  ml/               # entraînement, évaluation, jeux synthétiques
  airflow/dags/     # DAG bornés
  dashboard/        # interface
  infra/            # configuration Pi et Kafka
  schemas/          # contrat JSON
  tests/            # tests unitaires et intégration
  docs/             # rapport, mesures, schéma architecture
  README.md
~~~

## 11. Références officielles

- [Apache Kafka — quickstart](https://kafka.apache.org/quickstart/)
- [Apache Airflow — documentation](https://airflow.apache.org/docs/apache-airflow/stable/)
- [Espressif — client MQTT ESP32](https://docs.espressif.com/projects/esp-mqtt/en/stable/esp32/)
- [Eclipse Mosquitto](https://mosquitto.org/documentation/)
