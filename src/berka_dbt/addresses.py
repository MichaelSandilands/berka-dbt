"""Invented addresses for Berka's clients, and their moves. Berka itself has no addresses.

Every change is marked synthetic. The same seed always gives the same changes, as long as
the locked version of Faker is the same.
"""

import random
from collections.abc import Iterable
from dataclasses import replace
from datetime import date, datetime, time, timedelta

from faker import Faker

from berka_dbt.history import AddressChange

FIRST_DAY = date(1993, 1, 1)
LAST_DAY = date(1998, 12, 31)


def fake_address_changes(client_ids: Iterable[int], seed: int) -> list[AddressChange]:
    """Each client's first address, from FIRST_DAY, then up to three moves.

    Half the clients never move. Most moves are recorded within 30 days of happening; one in
    twenty is recorded late, 90 to 400 days after. One move in twenty-five is sent again,
    unchanged, up to 60 days later.
    """
    fake = Faker("cs_CZ")
    fake.seed_instance(seed)
    rng = random.Random(seed)
    days = (LAST_DAY - FIRST_DAY).days
    changes = []
    for client_id in sorted(client_ids):
        changes.append(
            AddressChange(
                client_id,
                fake.street_address(),
                fake.city(),
                fake.postcode(),
                FIRST_DAY,
                datetime.combine(FIRST_DAY, time(9)),
            )
        )
        moves = rng.choices([0, 1, 2, 3], weights=[50, 30, 15, 5])[0]
        offsets = sorted(rng.sample(range(1, days + 1), moves))
        for offset in offsets:
            valid_from = FIRST_DAY + timedelta(days=offset)
            late = rng.random() < 0.05
            lag = rng.randint(90, 400) if late else rng.randint(0, 30)
            recorded_at = datetime.combine(
                valid_from + timedelta(days=lag),
                time(rng.randint(8, 17), rng.randint(0, 59)),
            )
            move = AddressChange(
                client_id,
                fake.street_address(),
                fake.city(),
                fake.postcode(),
                valid_from,
                recorded_at,
            )
            changes.append(move)
            if rng.random() < 0.04:
                sent_again = recorded_at + timedelta(days=rng.randint(1, 60))
                changes.append(replace(move, recorded_at=sent_again))
    return changes
