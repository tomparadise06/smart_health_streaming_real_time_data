"""Tests de streaming/window.py."""
from datetime import datetime, timedelta, timezone

import pytest

from streaming.window import SlidingWindow

T0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)


def at(seconds):
    return T0 + timedelta(seconds=seconds)


def m(hr=72.0, spo2=98.0, temp=36.5):
    return {"heart_rate_bpm": hr, "spo2_pct": spo2, "temperature_c": temp}


def test_un_seul_message():
    stats = SlidingWindow().add("esp32-01", at(0), m(hr=80, spo2=97, temp=36.8))
    assert stats.n_messages == 1
    assert stats.window_end == at(0)
    assert stats.heart_rate_bpm.mean == 80
    assert stats.heart_rate_bpm.min == stats.heart_rate_bpm.max == 80
    assert stats.spo2_pct.mean == 97
    assert stats.temperature_c.mean == pytest.approx(36.8)


def test_moyenne_min_max_sur_la_fenetre():
    w = SlidingWindow()
    w.add("esp32-01", at(0), m(hr=60))
    w.add("esp32-01", at(10), m(hr=90))
    stats = w.add("esp32-01", at(20), m(hr=120))
    assert stats.n_messages == 3
    assert stats.heart_rate_bpm.mean == 90
    assert stats.heart_rate_bpm.min == 60
    assert stats.heart_rate_bpm.max == 120
    assert stats.heart_rate_bpm.count == 3


def test_les_vieilles_mesures_sortent():
    w = SlidingWindow()
    w.add("esp32-01", at(0), m(hr=60))
    w.add("esp32-01", at(30), m(hr=100))
    stats = w.add("esp32-01", at(61), m(hr=140))
    assert stats.n_messages == 2          # la mesure de t=0 est sortie
    assert stats.heart_rate_bpm.mean == 120


def test_borne_exactement_60_secondes_est_sortie():
    w = SlidingWindow()
    w.add("esp32-01", at(0), m(hr=60))
    stats = w.add("esp32-01", at(60), m(hr=100))
    assert stats.n_messages == 1
    assert stats.heart_rate_bpm.mean == 100


def test_59_secondes_encore_dedans():
    w = SlidingWindow()
    w.add("esp32-01", at(0), m(hr=60))
    stats = w.add("esp32-01", at(59), m(hr=100))
    assert stats.n_messages == 2


def test_appareils_independants():
    w = SlidingWindow()
    w.add("esp32-01", at(0), m(hr=60))
    stats = w.add("esp32-02", at(1), m(hr=100))
    assert stats.device_id == "esp32-02"
    assert stats.n_messages == 1
    assert stats.heart_rate_bpm.mean == 100


def test_valeurs_nulles_ignorees():
    w = SlidingWindow()
    w.add("esp32-01", at(0), m(hr=60))
    stats = w.add("esp32-01", at(5), m(hr=None))
    assert stats.n_messages == 2
    assert stats.heart_rate_bpm.count == 1
    assert stats.heart_rate_bpm.mean == 60
    assert stats.spo2_pct.count == 2


def test_toutes_valeurs_nulles():
    stats = SlidingWindow().add("esp32-01", at(0), m(hr=None, spo2=None, temp=None))
    assert stats.n_messages == 1
    assert stats.heart_rate_bpm.mean is None
    assert stats.heart_rate_bpm.count == 0


def test_cle_absente_vaut_none():
    stats = SlidingWindow().add("esp32-01", at(0), {"heart_rate_bpm": 70})
    assert stats.spo2_pct.count == 0


def test_message_en_retard_mais_dans_la_fenetre_est_compte():
    w = SlidingWindow()
    w.add("esp32-01", at(0), m(hr=60))
    w.add("esp32-01", at(50), m(hr=100))
    stats = w.add("esp32-01", at(20), m(hr=80))   # arrivé dans le désordre
    assert stats.n_messages == 3
    assert stats.window_end == at(50)
    assert stats.heart_rate_bpm.mean == 80


def test_message_trop_vieux_est_ignore():
    w = SlidingWindow()
    w.add("esp32-01", at(100), m(hr=100))
    assert w.add("esp32-01", at(30), m(hr=999)) is None
    assert w.late_dropped == 1
    # la fenêtre n'a pas bougé
    stats = w.add("esp32-01", at(101), m(hr=110))
    assert stats.n_messages == 2
    assert stats.heart_rate_bpm.max == 110


def test_fuseau_horaire_different_accepte():
    paris = timezone(timedelta(hours=1))
    w = SlidingWindow()
    w.add("esp32-01", T0, m(hr=60))
    stats = w.add("esp32-01", (T0 + timedelta(seconds=10)).astimezone(paris), m(hr=80))
    assert stats.n_messages == 2


def test_horodatage_sans_fuseau_refuse():
    with pytest.raises(ValueError):
        SlidingWindow().add("esp32-01", datetime(2026, 12, 10, 12, 0, 0), m())


@pytest.mark.parametrize("seconds", [0, -1])
def test_duree_invalide(seconds):
    with pytest.raises(ValueError):
        SlidingWindow(window_seconds=seconds)


def test_fenetre_personnalisee():
    w = SlidingWindow(window_seconds=10)
    w.add("esp32-01", at(0), m(hr=60))
    stats = w.add("esp32-01", at(11), m(hr=100))
    assert stats.n_messages == 1
