"""Produit les résultats M5 pour le rapport : tableaux, matrices de confusion, limites.

Écrit dans ml/results/ :
- resultats.md             (tableaux et texte, régénérables)
- matrices_confusion.png   (une matrice par méthode)

Usage, depuis la racine du dépôt (matplotlib requis pour l'image) :
    python -m ml.report
"""
from __future__ import annotations

import argparse
import statistics
from pathlib import Path

import pandas as pd

from ml.detectors import isolation_forest_detector, to_frame, zscore_detector
from ml.evaluate import evaluate, metrics, split_by_time
from ml.generator import generate

RESULTS_DIR = Path("ml/results")
NAMES = {"zscore": "z-score glissant", "isolation_forest": "Isolation Forest"}


def confusion_figure(report: dict, path: Path) -> Path:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(9, 4))
    for ax, (key, label) in zip(axes, NAMES.items()):
        m = report[key]
        grid = [[m["tn"], m["fp"]], [m["fn"], m["tp"]]]
        # Couleur = part de chaque classe RÉELLE (sinon les anomalies, rares, restent blanches).
        shares = [[v / max(sum(row), 1) for v in row] for row in grid]
        ax.imshow(shares, cmap="Blues", vmin=0, vmax=1)
        for i in range(2):
            for j in range(2):
                ax.text(j, i, f"{grid[i][j]}\n({shares[i][j]:.0%})", ha="center", va="center",
                        fontsize=13, color="white" if shares[i][j] > 0.5 else "black")
        ax.set_xticks([0, 1], ["Normal", "Anomalie"])
        ax.set_yticks([0, 1], ["Normal", "Anomalie"])
        ax.set_xlabel("Prédit")
        ax.set_ylabel("Réel")
        ax.set_title(f"{label}\nP={m['precision']:.2f}  R={m['recall']:.2f}  F1={m['f1']:.2f}")
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def multi_seed(seeds: list[int], duration_s: float) -> dict:
    """Moyenne et écart-type des métriques sur plusieurs graines (flux différents)."""
    runs = [evaluate(generate(seed=s, duration_s=duration_s), seed=s) for s in seeds]
    summary = {}
    for key in NAMES:
        summary[key] = {}
        for metric in ("precision", "recall", "f1", "fp", "fn"):
            values = [run[key][metric] for run in runs]
            summary[key][metric] = (statistics.mean(values), statistics.pstdev(values))
    return summary


def threshold_sweep(messages: list[dict], thresholds: list[float]) -> list[dict]:
    """Compromis précision/rappel du z-score selon le seuil |z| (jeu de test uniquement)."""
    frame = to_frame(messages)
    train = split_by_time(frame)
    test = ~train & (frame["quality_flag"] == "ok")
    rows = []
    for threshold in thresholds:
        flag = zscore_detector(frame, threshold=threshold)["flag"]
        rows.append({"threshold": threshold, **metrics(frame.loc[test, "is_anomaly"], flag[test])})
    return rows


def render_markdown(report, seeds_summary, sweep, seeds, duration_s, image_name) -> str:
    z, f = report["zscore"], report["isolation_forest"]
    weakest = min(z["recall_by_type"], key=z["recall_by_type"].get)
    lines = [
        "# Résultats M5 — détection d'anomalies",
        "",
        "Fichier généré par `python -m ml.report` (ne pas éditer à la main).",
        "",
        "## Protocole",
        "",
        f"- Données : flux synthétique étiqueté, 3 appareils, {duration_s:g} s à 1 Hz, graine {seeds[0]}.",
        "- Découpage temporel : 70 % des premiers instants pour entraîner l'Isolation Forest, 30 % pour comparer.",
        "- Les étiquettes (`label_anomaly`) ne servent qu'à calculer les métriques.",
        "- Évalué sur les messages `quality_flag = ok` ; valeurs manquantes et invraisemblables sont traitées par la validation.",
        f"- Jeu de test : {report['n_test']} messages dont {report['n_anomalies_test']} anomalies.",
        "",
        "## Résultats (graine " + str(seeds[0]) + ")",
        "",
        "| Méthode | Précision | Rappel | F1 | VP | FP | FN | VN |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for key, label in NAMES.items():
        m = report[key]
        lines.append(f"| {label} (\\|z\\|>3)" if key == "zscore" else f"| {label}")
        lines[-1] += (f" | {m['precision']:.2f} | {m['recall']:.2f} | {m['f1']:.2f} "
                      f"| {m['tp']} | {m['fp']} | {m['fn']} | {m['tn']} |")
    lines += ["", f"![Matrices de confusion]({image_name})", "", "Rappel par type d'anomalie :", ""]
    for key, label in NAMES.items():
        detail = ", ".join(f"{k} {v:.2f}" for k, v in sorted(report[key]["recall_by_type"].items()))
        lines.append(f"- {label} : {detail}")

    lines += [
        "", f"## Stabilité sur {len(seeds)} graines (moyenne ± écart-type)", "",
        "| Méthode | Précision | Rappel | F1 | Faux positifs |", "|---|---|---|---|---|",
    ]
    for key, label in NAMES.items():
        s = seeds_summary[key]
        lines.append(
            f"| {label} | {s['precision'][0]:.2f} ± {s['precision'][1]:.2f} "
            f"| {s['recall'][0]:.2f} ± {s['recall'][1]:.2f} "
            f"| {s['f1'][0]:.2f} ± {s['f1'][1]:.2f} "
            f"| {s['fp'][0]:.0f} ± {s['fp'][1]:.0f} |"
        )

    lines += [
        "", "## Effet du seuil du z-score", "",
        "Tableau indicatif : il est calculé sur le jeu de test. Pour choisir un seuil il faudrait le fixer "
        "sur la partie entraînement, sinon le test n'est plus indépendant.", "",
        "| Seuil \\|z\\| | Précision | Rappel | F1 | Faux positifs |", "|---|---|---|---|---|",
    ]
    for row in sweep:
        lines.append(f"| {row['threshold']:g} | {row['precision']:.2f} | {row['recall']:.2f} "
                     f"| {row['f1']:.2f} | {row['fp']} |")

    lines += [
        "", "## Limites (à reprendre dans le rapport)", "",
        f"- **Le z-score détecte mal les épisodes longs** : le type le moins bien détecté est `{weakest}` "
        f"(rappel {z['recall_by_type'][weakest]:.2f}). Explication probable, non testée isolément : un épisode "
        "qui dure plusieurs échantillons entre dans la fenêtre de référence, déplace la moyenne et gonfle "
        "l'écart-type, ce qui rend les mesures suivantes moins « anormales ».",
        "- **Le seuil est un compromis** : le tableau ci-dessus montre qu'abaisser le seuil augmente le rappel "
        "mais ajoute des faux positifs. Le seuil de 3 est conventionnel, pas optimisé.",
        f"- **Isolation Forest : rappel de {f['recall']:.2f} sur la graine retenue, "
        f"{seeds_summary['isolation_forest']['recall'][0]:.2f} en moyenne sur {len(seeds)} graines**, avec une "
        "variabilité nettement plus forte que le z-score. Les anomalies sont des valeurs franches sur un signal "
        "régulier : c'est une situation facile, et ce résultat ne prouve rien sur de vrais capteurs "
        "(mouvement, mauvais contact, dérive).",
        "- **`contamination` est un a priori** (0,05) choisi par le concepteur, proche du taux injecté par le "
        "générateur. Il fixe le seuil de l'Isolation Forest ; sans connaître le vrai taux, il serait à régler.",
        "- **Jeu de test réduit** (une heure, trois appareils simulés) : les écarts entre graines montrent "
        "l'incertitude, il faut rapporter l'écart-type et non un seul chiffre.",
        "- **Données synthétiques uniquement.** Aucune conclusion clinique : une alerte algorithmique n'est pas "
        "un diagnostic.",
        "",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Génère les résultats M5 (tableaux et matrices).")
    parser.add_argument("--duration", type=float, default=3600)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--n-seeds", type=int, default=5)
    parser.add_argument("--out", default=str(RESULTS_DIR))
    args = parser.parse_args(argv)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    seeds = [args.seed + i for i in range(args.n_seeds)]
    messages = generate(seed=args.seed, duration_s=args.duration)
    report = evaluate(messages, seed=args.seed)

    image = confusion_figure(report, out / "matrices_confusion.png")
    text = render_markdown(
        report,
        multi_seed(seeds, args.duration),
        threshold_sweep(messages, [2.0, 2.5, 3.0, 3.5, 4.0, 5.0]),
        seeds, args.duration, image.name,
    )
    (out / "resultats.md").write_text(text, encoding="utf-8")
    print(f"écrit : {out / 'resultats.md'} et {image}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
