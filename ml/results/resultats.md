# Résultats M5 — détection d'anomalies

Fichier généré par `python -m ml.report` (ne pas éditer à la main).

## Protocole

- Données : flux synthétique étiqueté, 3 appareils, 3600 s à 1 Hz, graine 42.
- Découpage temporel : 70 % des premiers instants pour entraîner l'Isolation Forest, 30 % pour comparer.
- Les étiquettes (`label_anomaly`) ne servent qu'à calculer les métriques.
- Évalué sur les messages `quality_flag = ok` ; valeurs manquantes et invraisemblables sont traitées par la validation.
- Jeu de test : 3199 messages dont 112 anomalies.

## Résultats (graine 42)

| Méthode | Précision | Rappel | F1 | VP | FP | FN | VN |
|---|---|---|---|---|---|---|---|
| z-score glissant (\|z\|>3) | 0.58 | 0.62 | 0.60 | 70 | 50 | 42 | 3037 |
| Isolation Forest | 0.83 | 1.00 | 0.91 | 112 | 23 | 0 | 3064 |

![Matrices de confusion](matrices_confusion.png)

Rappel par type d'anomalie :

- z-score glissant : desaturation 0.71, fever 0.36, tachycardia_spike 0.76
- Isolation Forest : desaturation 1.00, fever 1.00, tachycardia_spike 1.00

## Stabilité sur 5 graines (moyenne ± écart-type)

| Méthode | Précision | Rappel | F1 | Faux positifs |
|---|---|---|---|---|
| z-score glissant | 0.71 ± 0.09 | 0.69 ± 0.06 | 0.69 ± 0.05 | 42 ± 5 |
| Isolation Forest | 0.88 ± 0.17 | 0.94 ± 0.09 | 0.89 ± 0.10 | 19 ± 28 |

## Effet du seuil du z-score

Tableau indicatif : il est calculé sur le jeu de test. Pour choisir un seuil il faudrait le fixer sur la partie entraînement, sinon le test n'est plus indépendant.

| Seuil \|z\| | Précision | Rappel | F1 | Faux positifs |
|---|---|---|---|---|
| 2 | 0.16 | 0.86 | 0.28 | 490 |
| 2.5 | 0.34 | 0.74 | 0.46 | 163 |
| 3 | 0.58 | 0.62 | 0.60 | 50 |
| 3.5 | 0.90 | 0.54 | 0.67 | 7 |
| 4 | 0.98 | 0.48 | 0.65 | 1 |
| 5 | 1.00 | 0.33 | 0.50 | 0 |

## Limites (à reprendre dans le rapport)

- **Le z-score détecte mal les épisodes longs** : le type le moins bien détecté est `fever` (rappel 0.36). Explication probable, non testée isolément : un épisode qui dure plusieurs échantillons entre dans la fenêtre de référence, déplace la moyenne et gonfle l'écart-type, ce qui rend les mesures suivantes moins « anormales ».
- **Le seuil est un compromis** : le tableau ci-dessus montre qu'abaisser le seuil augmente le rappel mais ajoute des faux positifs. Le seuil de 3 est conventionnel, pas optimisé.
- **Isolation Forest : rappel de 1.00 sur la graine retenue, 0.94 en moyenne sur 5 graines**, avec une variabilité nettement plus forte que le z-score. Les anomalies sont des valeurs franches sur un signal régulier : c'est une situation facile, et ce résultat ne prouve rien sur de vrais capteurs (mouvement, mauvais contact, dérive).
- **`contamination` est un a priori** (0,05) choisi par le concepteur, proche du taux injecté par le générateur. Il fixe le seuil de l'Isolation Forest ; sans connaître le vrai taux, il serait à régler.
- **Jeu de test réduit** (une heure, trois appareils simulés) : les écarts entre graines montrent l'incertitude, il faut rapporter l'écart-type et non un seul chiffre.
- **Données synthétiques uniquement.** Aucune conclusion clinique : une alerte algorithmique n'est pas un diagnostic.
