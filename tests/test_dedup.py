"""Tests de streaming/dedup.py."""
import pytest

from streaming.dedup import Deduplicator


def test_premier_passage_pas_doublon():
    assert Deduplicator().is_duplicate("a") is False


def test_deuxieme_passage_doublon():
    d = Deduplicator()
    d.is_duplicate("a")
    assert d.is_duplicate("a") is True


def test_identifiants_differents_independants():
    d = Deduplicator()
    assert d.is_duplicate("a") is False
    assert d.is_duplicate("b") is False
    assert d.is_duplicate("a") is True
    assert d.is_duplicate("b") is True


def test_compteurs_et_taux():
    d = Deduplicator()
    for event_id in ["a", "b", "a", "c", "a"]:
        d.is_duplicate(event_id)
    assert d.unique_count == 3
    assert d.duplicate_count == 2
    assert d.duplicate_rate == pytest.approx(2 / 5)


def test_taux_vide():
    assert Deduplicator().duplicate_rate == 0.0


def test_memoire_bornee_oublie_le_plus_ancien():
    d = Deduplicator(max_size=2)
    for event_id in ["a", "b", "c"]:  # "a" est oublié
        d.is_duplicate(event_id)
    assert d.is_duplicate("a") is False  # redevient « nouveau » (limite documentée)


def test_un_doublon_rafraichit_l_identifiant():
    d = Deduplicator(max_size=2)
    d.is_duplicate("a")
    d.is_duplicate("b")
    d.is_duplicate("a")      # "a" redevient récent
    d.is_duplicate("c")      # c'est "b" qui est oublié
    assert d.is_duplicate("a") is True
    assert d.is_duplicate("b") is False


@pytest.mark.parametrize("size", [0, -5])
def test_taille_invalide(size):
    with pytest.raises(ValueError):
        Deduplicator(max_size=size)
