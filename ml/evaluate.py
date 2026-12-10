"""Évaluation comparée (tâche M5) : z-score glissant vs Isolation Forest.

Protocole :
- données : flux synthétique étiqueté (ml/generator.py) ;
- découpage TEMPOREL : les 70 % premiers instants servent à entraîner
  l'Isolation Forest, les 30 % derniers à comparer les deux méthodes ;
- les étiquettes ne servent qu'à calculer les métriques ;
- évaluation sur les messages `quality_flag == "ok"` (les messages manquants ou
  invraisemblables sont déjà traités par la validation).

Usage, depuis la racine du dépôt :
    python -m ml.evaluate                       # génère un flux (graine 42)
    python -m ml.evaluate --input ml/data/synthetic_v1.jsonl
"""
from __future__ import annotations

import argparse
import json

import pandas as pd

from ml.detectors import isolation_forest_detector, to_frame, zscore_detector
from ml.generator import generate


def split_by_time(frame: pd.DataFrame, train_fraction: float = 0.7) -> pd.Series:
    """Masque `train` : les messages antérieurs au quantile temporel demandé."""
    if not 0 < train_fraction < 1:
        raise ValueError("train_fraction doit être entre 0 et 1 (exclus)")
    cutoff = frame["timestamp"].quantile(train_fraction)
    return frame["timestamp"] <= cutoff


def metrics(truth: pd.Series, predicted: pd.Series) -> dict:
    truth = truth.astype(bool)
    predicted = predicted.astype(bool)
    tp = int((truth & predicted).sum())
    fp = int((~truth & predicted).sum())
    fn = int((truth & ~predicted).sum())
    tn = int((~truth & ~predicted).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": precision, "recall": recall, "f1": f1,
        "false_positive_rate": fp / (fp + tn) if fp + tn else 0.0,
    }


def recall_by_type(frame: pd.DataFrame, predicted: pd.Series) -> dict:
    result = {}
    for kind, group in frame[frame["is_anomaly"]].groupby("label_anomaly"):
        result[kind] = float(predicted[group.index].mean())
    return result


def evaluate(
    messages: list[dict],
    train_fraction: float = 0.7,
    z_threshold: float = 3.0,
    contamination: float = 0.05,
    seed: int = 42,
) -> dict:
    frame = to_frame(messages)
    train = split_by_time(frame, train_fraction)

    z = zscore_detector(frame, threshold=z_threshold)
    forest = isolation_forest_detector(frame, train, contamination=contamination, seed=seed)

    test = ~train & (frame["quality_flag"] == "ok")
    test_frame = frame[test]
    report = {"n_test": int(test.sum()), "n_anomalies_test": int(test_frame["is_anomaly"].sum())}
    for name, result in (("zscore", z), ("isolation_forest", forest)):
        predicted = result["flag"][test]
        report[name] = {
            **metrics(test_frame["is_anomaly"], predicted),
            "recall_by_type": recall_by_type(test_frame, predicted),
        }
    return report


def format_report(report: dict) -> str:
    lines = [
        f"Jeu de test : {report['n_test']} messages dont {report['n_anomalies_test']} anomalies",
        "",
        "| Méthode | Précision | Rappel | F1 | Faux positifs | Faux négatifs |",
        "|---|---|---|---|---|---|",
    ]
    names = {"zscore": "z-score glissant (|z|>3)", "isolation_forest": "Isolation Forest"}
    for key, label in names.items():
        m = report[key]
        lines.append(
            f"| {label} | {m['precision']:.2f} | {m['recall']:.2f} | {m['f1']:.2f} "
            f"| {m['fp']} | {m['fn']} |"
        )
    lines += ["", "Rappel par type d'anomalie :"]
    for key, label in names.items():
        detail = ", ".join(f"{k} {v:.2f}" for k, v in sorted(report[key]["recall_by_type"].items()))
        lines.append(f"- {label} : {detail}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compare z-score glissant et Isolation Forest.")
    parser.add_argument("--input", help="fichier JSONL (sinon : génère un flux)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--duration", type=float, default=3600)
    parser.add_argument("--z-threshold", type=float, default=3.0)
    parser.add_argument("--contamination", type=float, default=0.05)
    args = parser.parse_args(argv)

    if args.input:
        with open(args.input, encoding="utf-8") as handle:
            messages = [json.loads(line) for line in handle if line.strip()]
    else:
        messages = generate(seed=args.seed, duration_s=args.duration)

    report = evaluate(
        messages, z_threshold=args.z_threshold, contamination=args.contamination, seed=args.seed
    )
    print(format_report(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
