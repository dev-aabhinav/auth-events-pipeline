"""Fake identities for the simulator: names, usernames, emails and IP addresses.

Nothing here describes a real person:
- names are random pairs drawn from two short lists of common given names and
  surnames, so a pair is not anybody in particular;
- emails use `hostel.example`, a domain reserved by RFC 2606 that can never
  receive mail;
- IP addresses come only from the three blocks RFC 5737 reserves for
  documentation (192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24), which are
  never assigned to real machines.
"""

from __future__ import annotations

import random
from dataclasses import dataclass

FIRST_NAMES = (
    "Aarav", "Meera", "Kabir", "Ananya", "Rohan", "Isha", "Vikram", "Diya",
    "Arjun", "Sara", "Neel", "Tara", "Kiran", "Zoya", "Dev", "Riya",
    "Omar", "Leela", "Sameer", "Nisha", "Farhan", "Pooja", "Aditya", "Mira",
)  # fmt: skip
LAST_NAMES = (
    "Sharma", "Iyer", "Khan", "Das", "Patel", "Reddy", "Singh", "Gupta",
    "Nair", "Bose", "Mehta", "Joshi", "Kulkarni", "Menon", "Verma", "Rao",
)  # fmt: skip

EMAIL_DOMAIN = "hostel.example"

# Hosts 1-249 of TEST-NET-2 and TEST-NET-3 are "home" addresses; TEST-NET-1 is
# the "mobile network". 203.0.113.250-254 are kept back for attackers so that
# brute-force traffic is easy to recognise in the data.
HOME_PREFIXES = ("198.51.100.", "203.0.113.")
MOBILE_PREFIX = "192.0.2."
ATTACKER_IPS = tuple(f"203.0.113.{host}" for host in range(250, 255))
STAFF_OFFICE_IP = "192.0.2.10"


@dataclass(frozen=True)
class Resident:
    """One fake hostel resident (a Keycloak user created by the simulator)."""

    username: str
    first_name: str
    last_name: str
    home_ip: str
    mobile_ip: str

    @property
    def email(self) -> str:
        return f"{self.username}@{EMAIL_DOMAIN}"


def make_residents(count: int, seed: int, taken: set[str] | None = None) -> list[Resident]:
    """Return `count` fake residents with unique usernames, the same for the same seed.

    `taken` holds usernames that must not be reused (e.g. residents that already
    exist when the admin scenario creates new ones).
    """
    rng = random.Random(seed)  # own generator: never disturbs other random users
    used = set(taken or ())
    residents: list[Resident] = []
    while len(residents) < count:
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        # A number makes the username unique even when a name pair repeats.
        username = f"{first}.{last}{rng.randint(1, 99)}".lower()
        if username in used:
            continue
        used.add(username)
        residents.append(
            Resident(
                username=username,
                first_name=first,
                last_name=last,
                home_ip=rng.choice(HOME_PREFIXES) + str(rng.randint(1, 249)),
                mobile_ip=MOBILE_PREFIX + str(rng.randint(11, 254)),
            )
        )
    return residents
