"""Pseudonymisation of personal identifiers before they reach the warehouse (ADR 0020).

Two values in Keycloak events identify people beyond the pseudonymous user id:

- the client IP address;
- the username someone *typed* when that username does not exist
  (`user_not_found`). People sometimes type their password into the username
  box, so this value must never be stored in clear.

Both are replaced by a keyed hash: HMAC-SHA256 with a secret key
(`IP_HASH_KEY`). A plain SHA-256 would not be enough for IPs: there are only
about 4 billion IPv4 addresses, so anyone could hash all of them and reverse
the table in minutes. With a secret key that is impossible without the key,
while the same input still always gives the same output, so counting
"failures per IP" and joining across days still works.
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress

# 16 bytes (32 hex characters) of the 32-byte HMAC. Plenty to avoid collisions
# among the IPs and names of one deployment, and shorter in every row and index.
HASH_HEX_CHARS = 32


def normalise_ip(value: object) -> str | None:
    """Return the canonical text form of an IP address, or None if it is not one.

    Canonical form matters: `2001:DB8::1` and `2001:db8:0:0:0:0:0:1` are the
    same address and must hash the same. IPv4-mapped IPv6 addresses
    (`::ffff:192.0.2.1`) are reduced to their IPv4 form for the same reason.
    """
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        address = ipaddress.ip_address(value.strip())
    except ValueError:
        return None
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return str(address)


def keyed_hash(key: str, purpose: str, value: str) -> str:
    """HMAC-SHA256 of `value`, with the purpose mixed in, truncated to 32 hex chars.

    `purpose` ("ip", "username") separates the domains: an IP and a username
    that happen to be the same string get different hashes, so values can never
    be matched across columns.
    """
    message = f"{purpose}\x00{value}".encode()
    digest = hmac.new(key.encode(), message, hashlib.sha256).hexdigest()
    return digest[:HASH_HEX_CHARS]


def hash_ip(key: str, value: object) -> str | None:
    """Keyed hash of a valid IP address; None for missing or invalid input."""
    ip = normalise_ip(value)
    return None if ip is None else keyed_hash(key, "ip", ip)


def hash_username(key: str, value: object) -> str | None:
    """Keyed hash of a typed username, case-insensitive and trimmed.

    Keycloak treats usernames case-insensitively, so `Rohan` and `rohan` are
    the same attempt and must count together in brute-force detection.
    """
    if not isinstance(value, str) or not value.strip():
        return None
    return keyed_hash(key, "username", value.strip().casefold())
