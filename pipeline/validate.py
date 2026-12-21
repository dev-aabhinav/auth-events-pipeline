"""Validation: split staged events into valid rows and quarantined rows (ADR 0006, ADR 0021).

Hostel analogy: before a line goes into the master register, the clerk
checks it. A line with no time, an unknown kind of visit or a gate number
that doesn't exist goes into the "check later" tray with a note saying what
is wrong. Nothing is thrown away, and nothing doubtful enters the register.

Each rule is one entry in RULES: an id (stored in quarantine and counted in
metrics), the stream it applies to, a one-line description (copied into
docs/DATA_QUALITY.md) and a function that returns True for every row that
FAILS. A row that fails any rule is quarantined with all the rule ids it
failed, so one look at the row tells you everything that is wrong with it.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

import pandas as pd

from pipeline.privacy import normalise_ip
from pipeline.window import ExtractWindow

# The user event types the demo realm records (deploy/keycloak/demo-realm.json,
# enabledEventTypes). An event type outside this list means the realm config
# and the pipeline disagree: quarantine it until someone decides how to treat it.
KNOWN_USER_EVENT_TYPES = frozenset(
    {
        "LOGIN",
        "LOGIN_ERROR",
        "REFRESH_TOKEN",
        "REFRESH_TOKEN_ERROR",
        "LOGOUT",
        "LOGOUT_ERROR",
        "CODE_TO_TOKEN",
        "CODE_TO_TOKEN_ERROR",
        "CLIENT_LOGIN",
        "CLIENT_LOGIN_ERROR",
    }
)
# Keycloak's admin OperationType enum (fixed, small).
KNOWN_ADMIN_OPERATIONS = frozenset({"CREATE", "UPDATE", "DELETE", "ACTION"})
# Keycloak's ResourceType enum has dozens of values and grows between versions,
# so we only check the shape (UPPER_SNAKE_CASE), not membership.
_RESOURCE_TYPE = re.compile(r"^[A-Z][A-Z_]*$")
# Keycloak's default user ids are UUIDs. (A realm with LDAP federation can have
# other ids; this rule would then need relaxing; ADR 0021.)
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

# Successful user events always carry the user and the session (measured on
# landed data, ADR 0021). CLIENT_LOGIN is a service account: a user, no session.
TYPES_REQUIRING_USER = frozenset(
    {"LOGIN", "REFRESH_TOKEN", "LOGOUT", "CODE_TO_TOKEN", "CLIENT_LOGIN"}
)
TYPES_REQUIRING_SESSION = frozenset({"LOGIN", "REFRESH_TOKEN", "LOGOUT", "CODE_TO_TOKEN"})

# How far after the fetch an event time may lie before we call it "in the
# future": allows for small clock differences between Keycloak's nodes.
DEFAULT_FUTURE_SKEW = timedelta(minutes=5)


@dataclass(frozen=True)
class ValidationContext:
    """What a rule may need besides the rows themselves."""

    window: ExtractWindow  # the extract window the rows were read for
    as_of: datetime  # when the data was fetched (latest page fetched_at)
    future_skew: timedelta = DEFAULT_FUTURE_SKEW


Check = Callable[[pd.DataFrame, ValidationContext], "pd.Series[bool]"]


@dataclass(frozen=True)
class Rule:
    rule_id: str
    streams: frozenset[str]
    description: str
    failing: Check


BOTH = frozenset({"user", "admin"})
USER = frozenset({"user"})
ADMIN = frozenset({"admin"})


def _isin(series: pd.Series, values: frozenset[str]) -> pd.Series:
    """Membership test that treats NA as "not in", returning plain booleans."""
    return series.isin(values).fillna(False).astype(bool)


def _realm_id_inconsistent(df: pd.DataFrame, _: ValidationContext) -> pd.Series:
    # The pipeline reads one realm's endpoint, so every event must carry that
    # realm's id. The pipeline's service account cannot read the realm itself
    # (it would need view-realm; ADR 0021), so we take the id that a strict
    # majority of the run's events carry as the expected one, and flag the
    # rest. Without a strict majority there is no trustworthy expected value,
    # and every row with a realm id is flagged.
    present = df["realm_id"].dropna()
    if present.empty:
        return pd.Series(False, index=df.index)
    counts = present.value_counts()
    if counts.iloc[0] * 2 > len(present):
        expected = str(counts.index[0])
        return (df["realm_id"].notna() & (df["realm_id"] != expected)).astype(bool)
    return df["realm_id"].notna().astype(bool)


RULES: tuple[Rule, ...] = (
    Rule("missing_time", BOTH, "`time` is missing or not an integer (epoch ms)",
         lambda df, _: df["time_ms"].isna()),
    Rule("missing_event_type", BOTH,
         "user: `type` missing; admin: `operationType` or `resourceType` missing",
         lambda df, _: df["event_type"].isna()),
    Rule("unknown_event_type", USER, "`type` is not one of the realm's enabled event types",
         lambda df, _: df["event_type"].notna() & ~_isin(df["event_type"],
                                                         KNOWN_USER_EVENT_TYPES)),
    Rule("unknown_admin_operation", ADMIN,
         "`operationType` not CREATE/UPDATE/DELETE/ACTION, or `resourceType` not UPPER_SNAKE",
         lambda df, _: df["event_type"].notna() & (
             ~_isin(df["operation_type"], KNOWN_ADMIN_OPERATIONS)
             | ~df["resource_type"].fillna("").str.fullmatch(_RESOURCE_TYPE).astype(bool))),
    Rule("time_outside_window", BOTH, "event time is outside the run's extract window",
         lambda df, ctx: df["event_time"].notna() & (
             (df["event_time"] < ctx.window.start) | (df["event_time"] >= ctx.window.end))),
    Rule("time_in_future", BOTH, "event time is more than 5 minutes after it was fetched",
         lambda df, ctx: (df["event_time"] > ctx.as_of + ctx.future_skew).fillna(False)),
    Rule("missing_realm_id", BOTH, "`realmId` is missing",
         lambda df, _: df["realm_id"].isna()),
    Rule("realm_id_inconsistent", BOTH,
         "`realmId` differs from the id carried by most events of the run",
         _realm_id_inconsistent),
    Rule("invalid_ip", BOTH, "IP address missing or not a valid IPv4/IPv6 address",
         lambda df, _: df["ip_address"].map(normalise_ip, na_action="ignore").isna()),
    Rule("missing_user_id", USER, "successful login/token/logout event without `userId`",
         lambda df, _: _isin(df["event_type"], TYPES_REQUIRING_USER) & df["user_id"].isna()),
    Rule("invalid_user_id", BOTH, "user id present but not a UUID",
         lambda df, _: df["user_id"].notna()
         & ~df["user_id"].fillna("").str.fullmatch(_UUID).astype(bool)),
    Rule("missing_session_id", USER, "successful login/token/logout event without `sessionId`",
         lambda df, _: _isin(df["event_type"], TYPES_REQUIRING_SESSION)
         & df["session_id"].isna()),
    Rule("error_without_code", USER, "`*_ERROR` event without an `error` code",
         lambda df, _: df["event_type"].fillna("").str.endswith("_ERROR").astype(bool)
         & df["error"].isna()),
    Rule("missing_client_id", USER, "`clientId` is missing",
         lambda df, _: df["client_id"].isna()),
    Rule("missing_actor", ADMIN, "admin event without `authDetails.userId` (who did it)",
         lambda df, _: df["user_id"].isna()),
    Rule("duplicate_event_key", BOTH, "a second row with an event key already in the batch",
         lambda df, _: df["event_key"].duplicated(keep="first")),
)  # fmt: skip


@dataclass(frozen=True)
class ValidationResult:
    valid: pd.DataFrame
    # Same columns as the staged frame plus `rule_ids` (list of failed rule ids).
    quarantined: pd.DataFrame

    def rule_counts(self) -> dict[str, int]:
        """How many quarantined rows failed each rule (a row can count for several)."""
        counts: dict[str, int] = {}
        for rule_ids in self.quarantined["rule_ids"]:
            for rule_id in rule_ids:
                counts[rule_id] = counts.get(rule_id, 0) + 1
        return dict(sorted(counts.items()))


def validate(staged: pd.DataFrame, ctx: ValidationContext) -> ValidationResult:
    """Apply every rule for the frame's stream; split rows into valid and quarantined."""
    streams = set(staged["stream"].dropna().unique())
    if len(streams) > 1:
        raise ValueError(f"validate one stream at a time, got {sorted(streams)}")
    stream = streams.pop() if streams else "user"
    failures = pd.DataFrame(index=staged.index)
    for rule in RULES:
        if stream in rule.streams:
            failures[rule.rule_id] = rule.failing(staged, ctx).astype(bool).to_numpy()
    bad = failures.any(axis=1)
    quarantined = staged[bad].copy()
    rule_ids = [
        [str(rule_id) for rule_id, failed in row.items() if failed]
        for _, row in failures[bad].iterrows()
    ]
    quarantined["rule_ids"] = pd.Series(rule_ids, index=quarantined.index, dtype=object)
    return ValidationResult(valid=staged[~bad].copy(), quarantined=quarantined)
