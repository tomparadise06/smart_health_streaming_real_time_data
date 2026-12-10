# ml

Jeu synthétique étiqueté, détecteurs d'anomalies et leur évaluation (M5).

| Fichier | Rôle |
|---|---|
| `generator.py` | Génère le flux synthétique (contrat v1.0) : anomalies étiquetées, valeurs manquantes, doublons, pertes, désordre. Déterministe (graine). |
| `detectors.py` | z-score glissant (par tableau) et Isolation Forest. N'utilise jamais `label_anomaly`. |
| `online.py` | Le même z-score, message par message, pour le consommateur Kafka. |
| `evaluate.py` | Découpage temporel 70/30, précision, rappel, F1, faux positifs, rappel par type. |
| `report.py` | Produit `results/resultats.md` et `results/matrices_confusion.png`. |
| `data/synthetic_v1.jsonl` | Jeu de référence versionné (graine 42, 3 appareils, 1 h). |

## Commandes (depuis la racine du dépôt, venv actif)

```
python -m ml.generator --seed 42 --duration 3600     # régénère le jeu de référence
python -m ml.evaluate                                # tableau comparatif
python -m ml.report                                  # tableaux + matrices de confusion
```

## Ce qu'il faut savoir

- Les étiquettes ne servent qu'à **évaluer**, jamais à détecter (des tests le vérifient).
- Les données sont **synthétiques** : aucun résultat n'a de valeur clinique.
- Les résultats et leurs limites sont dans `results/resultats.md` (généré, à ne pas éditer à la main).
- Pour régénérer l'image : `pip install -r requirements.txt` (matplotlib).
