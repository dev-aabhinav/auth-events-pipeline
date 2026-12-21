"""Keyed hashing of IPs and typed usernames (pipeline/privacy.py, ADR 0020)."""

from __future__ import annotations

import pytest

from pipeline.privacy import HASH_HEX_CHARS, hash_ip, hash_username, keyed_hash, normalise_ip

KEY = "test-key-not-a-secret"


def test_same_input_and_key_give_the_same_hash() -> None:
    assert hash_ip(KEY, "203.0.113.7") == hash_ip(KEY, "203.0.113.7")


def test_hash_is_hex_of_fixed_length() -> None:
    value = hash_ip(KEY, "203.0.113.7")
    assert value is not None
    assert len(value) == HASH_HEX_CHARS
    int(value, 16)  # raises if not hexadecimal


def test_a_different_key_gives_a_different_hash() -> None:
    # Without the key, nobody can rebuild the table of all IPv4 hashes.
    assert hash_ip(KEY, "203.0.113.7") != hash_ip("another-key", "203.0.113.7")


def test_the_raw_ip_does_not_appear_in_the_hash() -> None:
    value = hash_ip(KEY, "203.0.113.7")
    assert value is not None and "203" not in value


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("2001:DB8::1", "2001:db8:0:0:0:0:0:1"),  # IPv6 written two ways
        ("::ffff:192.0.2.1", "192.0.2.1"),  # IPv4-mapped IPv6
        (" 192.0.2.1 ", "192.0.2.1"),  # surrounding spaces
    ],
)
def test_equivalent_ip_spellings_hash_the_same(a: str, b: str) -> None:
    assert hash_ip(KEY, a) == hash_ip(KEY, b)


@pytest.mark.parametrize("value", [None, "", "  ", "not-an-ip", "999.1.1.1", 42])
def test_invalid_or_missing_ips_give_none(value: object) -> None:
    assert normalise_ip(value) is None
    assert hash_ip(KEY, value) is None


def test_usernames_are_case_insensitive_and_trimmed() -> None:
    assert hash_username(KEY, " Rohan.Menon ") == hash_username(KEY, "rohan.menon")


def test_purpose_separates_ip_and_username_hashes() -> None:
    # The same text hashed as an IP and as a username must not match.
    assert keyed_hash(KEY, "ip", "192.0.2.1") != keyed_hash(KEY, "username", "192.0.2.1")
    assert hash_ip(KEY, "192.0.2.1") != hash_username(KEY, "192.0.2.1")


@pytest.mark.parametrize("value", [None, "", "   ", 7])
def test_missing_usernames_give_none(value: object) -> None:
    assert hash_username(KEY, value) is None
