"""Tests for the address generator. No Spark: it is plain Python."""

from collections import Counter, defaultdict
from datetime import timedelta

from berka_dbt.addresses import FIRST_DAY, LAST_DAY, fake_address_changes

CLIENTS = range(1, 1001)


def test_the_same_seed_gives_the_same_changes() -> None:
    assert fake_address_changes(CLIENTS, 7) == fake_address_changes(CLIENTS, 7)


def test_another_seed_gives_other_changes() -> None:
    assert fake_address_changes(CLIENTS, 7) != fake_address_changes(CLIENTS, 8)


def test_every_client_starts_with_one_address_on_the_first_day() -> None:
    changes = fake_address_changes(CLIENTS, 7)
    first = sorted(c.client_id for c in changes if c.valid_from == FIRST_DAY)
    assert first == list(CLIENTS)


def test_moves_happen_in_berkas_years_and_are_recorded_after() -> None:
    changes = fake_address_changes(CLIENTS, 7)
    assert all(FIRST_DAY <= c.valid_from <= LAST_DAY for c in changes)
    assert all(c.recorded_at.date() >= c.valid_from for c in changes)


def test_some_clients_move_and_some_never_do() -> None:
    changes = fake_address_changes(CLIENTS, 7)
    moved = {c.client_id for c in changes if c.valid_from > FIRST_DAY}
    assert 300 < len(moved) < 700


def test_some_moves_are_recorded_late() -> None:
    changes = fake_address_changes(CLIENTS, 7)
    late = [c for c in changes if c.recorded_at.date() - c.valid_from > timedelta(60)]
    assert len(late) > 0


def test_some_changes_are_sent_twice() -> None:
    sent = Counter(
        (c.client_id, c.valid_from) for c in fake_address_changes(CLIENTS, 7)
    )
    assert any(n > 1 for n in sent.values())


def test_a_change_sent_twice_is_the_same_address() -> None:
    addresses = defaultdict(set)
    for c in fake_address_changes(CLIENTS, 7):
        addresses[c.client_id, c.valid_from].add((c.street, c.city, c.postcode))
    assert all(len(found) == 1 for found in addresses.values())


def test_every_change_is_marked_synthetic() -> None:
    assert all(c.is_synthetic for c in fake_address_changes(CLIENTS, 7))
