"""Tests de ml/report.py et du jeu étiqueté versionné."""
import json
from pathlib import Path

import pytest

from ml.evaluate import evaluate
from ml.generator import generate
from ml.report import NAMES, main, multi_seed, render_markdown, threshold_sweep

DATASET = Path("ml/data/synthetic_v1.jsonl")


@pytest.fixture(scope="module")
def messages():
    return generate(seed=42, duration_s=900)


def test_multi_seed_forme_et_bornes():
    summary = multi_seed([1, 2], duration_s=600)
    for key in NAMES:
        for metric in ("precision", "recall", "f1", "fp", "fn"):
            mean, std = summary[key][metric]
            assert std >= 0
        assert 0 <= summary[key]["f1"][0] <= 1


def test_seuil_plus_haut_moins_de_faux_positifs(messages):
    rows = threshold_sweep(messages, [2.0, 3.0, 5.0])
    fps = [r["fp"] for r in rows]
    assert fps == sorted(fps, reverse=True)
    assert rows[-1]["recall"] <= rows[0]["recall"]


def test_markdown_contient_les_sections(messages):
    report = evaluate(messages)
    text = render_markdown(report, multi_seed([1, 2], 600), threshold_sweep(messages, [3.0]),
                           [1, 2], 900, "m.png")
    for section in ("## Protocole", "## Résultats", "## Stabilité", "## Effet du seuil", "## Limites"):
        assert section in text
    assert "m.png" in text
    assert "\\|z\\|" in text         # la barre verticale est échappée dans le tableau


def test_markdown_ne_pretend_pas_a_un_rappel_parfait_si_ce_n_est_pas_le_cas(messages):
    report = evaluate(messages)
    summary = multi_seed([1, 2], 600)
    text = render_markdown(report, summary, threshold_sweep(messages, [3.0]), [1, 2], 900, "m.png")
    assert f"{summary['isolation_forest']['recall'][0]:.2f} en moyenne" in text


def test_main_ecrit_markdown_et_image(tmp_path):
    pytest.importorskip("matplotlib")
    assert main(["--duration", "600", "--n-seeds", "2", "--out", str(tmp_path)]) == 0
    assert (tmp_path / "resultats.md").read_text(encoding="utf-8").startswith("# Résultats M5")
    assert (tmp_path / "matrices_confusion.png").stat().st_size > 1000


@pytest.mark.skipif(not DATASET.exists(), reason="jeu étiqueté non présent")
def test_jeu_versionne_est_reproductible():
    with DATASET.open(encoding="utf-8") as handle:
        stored = [json.loads(line) for line in handle]
    assert stored == generate(seed=42, duration_s=3600)


@pytest.mark.skipif(not DATASET.exists(), reason="jeu étiqueté non présent")
def test_jeu_versionne_contient_les_trois_types():
    with DATASET.open(encoding="utf-8") as handle:
        labels = {json.loads(line)["label_anomaly"] for line in handle} - {None}
    assert labels == {"tachycardia_spike", "desaturation", "fever"}
