# M5 – Détection d'anomalies (Soulaima)

Données **simulées** (ESP32 esp32-01), aucun usage clinique : une alerte algorithmique n'est pas un diagnostic.

## Démarche (conforme à l'énoncé M5)

1. **Données normales** : ESP32 avec `ANOMALY_PROB = 0.0` (sketch `esp32/esp32_smart_health`, collecte accélérée à 0,1 s) → 9 257 mesures.
2. **Anomalies synthétiques étiquetées** : sketch `esp32/esp32_collecte_anomalies` (`ANOMALY_PROB = 1.0`, champ `label_anomaly`) → 2 352 mesures, 125 épisodes (tachycardie, désaturation, fièvre).
3. **Flux réaliste** : les épisodes sont insérés au hasard dans le flux normal (≥ 30 mesures normales entre deux).
4. **Découpage 70 / 30** fait AVANT l'insertion : normal dans l'ordre du temps, épisodes stratifiés par type → aucun épisode à la fois en entraînement et en test.
5. **12 variables** par mesure (valeur, écart et z-score par rapport aux 30 mesures précédentes, variation) — `label` n'est jamais une entrée.
6. **Méthode simple** : z-score glissant (|z| > 3). **Méthode IA** : Isolation Forest (non supervisé, `contamination = 0.2`).

## Résultats (jeu de test : 3 535 mesures, 38 épisodes)

| Méthode | Précision | Rappel | F1 | Fausses alertes / 1000 normales |
|---|---|---|---|---|
| z-score glissant | 0,82 | 0,33 | 0,47 | 20 |
| Isolation Forest | 0,88 | 0,90 | 0,89 | 35 |

Rappel par type — z-score : tachycardie 0,39, désaturation 0,25, fièvre 0,42 · Isolation Forest : 0,85 / 0,88 / 0,96.

![Matrices de confusion](matrices_confusion.png)
![Comparaison par type](comparaison_par_type.png)

## Limites

1. Données simulées : formes régulières, pas d'artefacts de vrais capteurs.
2. `contamination = 0.2` = vrai taux d'anomalies de nos données (inconnu en réalité) ; avec 0,1 le rappel tombe à 0,50, avec `auto` à 0,42.
3. ~20 % d'anomalies dans le test (pour avoir assez d'épisodes) : en réalité plus rares, la précision serait plus faible → voir aussi les fausses alertes / 1000.
4. Début et fin d'épisode presque normaux mais étiquetés anomalie : difficiles à détecter.
5. Le z-score « s'habitue » aux fièvres longues (la moyenne glissante monte) — observé aussi en direct.
6. Collecte accélérée (0,1 s) : fenêtres exprimées en nombre de mesures (30), pas en secondes.
7. Jeu de test réduit (38 épisodes, un appareil, une graine).

## Fichiers

| Fichier | Rôle |
|---|---|
| `M5_detection_anomalies.ipynb` | notebook complet (lit `health_clean_v2.jsonl`, export de `health.clean`, non versionné : 6 Mo) |
| `dataset_m5_etiquete_v1.csv` | jeu étiqueté versionné (entraînement + test, colonne `jeu`) — livrable L2 |
| `modele_isolation_forest.joblib` | modèle entraîné (scikit-learn **1.10.0**) |
| `config_detecteur.json` | variables, fenêtre, min_std, seuil : pour recalculer les variables à l'identique |
| `detecteur_anomalies.py` | détection **en temps réel** sur le Pi : `health.clean` → `health.alerts` (`kind = anomaly`) |
| `resultats_m5.csv`, `*.png` | résultats |

## Détection en temps réel (Raspberry Pi)

```
~/venv/bin/pip install "scikit-learn==1.10.0" joblib numpy
cd ml/m5_soulaima && ~/venv/bin/python detecteur_anomalies.py
```

Vérifié : rejoué message par message, le détecteur calcule les mêmes variables que le notebook et donne 100 % des mêmes prédictions. En direct (ESP32 `esp32_demo_m5`, 1 mesure / 2 s) : désaturations et fièvres détectées, latence mesure → alerte ≈ 1 à 1,5 s.
