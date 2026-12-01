"""Choosing which uid a brokered operation should run as.

The :class:`~tiled.broker.adapter.BrokeredAdapter` reads the current credentials
from a ContextVar to stamp each ticket. The server does not currently populate
that ContextVar from the authenticated principal; request wiring is a follow-up.

When credentials are absent, the broker implementation uses its default
identity (the current OS user for the subprocess broker).
"""

from __future__ import annotations

import dataclasses
import os
from contextvars import ContextVar
from typing import Any


@dataclasses.dataclass(frozen=True)
class TargetCredentials:
    """The identity a brokered operation should run as.

    ``uid`` is the numeric user id. When a deployment prefers usernames (e.g.
    for ``sudo -u``), ``username`` is set; otherwise it is resolved from the
    uid by the elevator.
    """

    uid: int
    username: str | None = None

    @classmethod
    def from_uid(cls, uid: int) -> TargetCredentials:
        return cls(uid=int(uid))


#: The credentials the current request's brokered operations should run as.
current_target_credentials: ContextVar[TargetCredentials | None] = ContextVar(
    "tiled_current_target_credentials", default=None
)


def _as_uid(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _uid_from_principal(principal: Any) -> int | None:
    """Extract a numeric uid from a principal, tolerating its absence.

    A uid may appear as ``principal.uid`` or ``principal.user_uid``, or in a
    mapping with either key. Anything unrecognized is treated as "no uid".
    """
    if principal is None:
        return None
    for attribute in ("uid", "user_uid"):
        uid = _as_uid(getattr(principal, attribute, None))
        if uid is not None:
            return uid
    # Mapping-style principals (e.g. raw claims dicts).
    if isinstance(principal, dict):
        for key in ("uid", "user_uid"):
            uid = _as_uid(principal.get(key))
            if uid is not None:
                return uid
    return None


def resolve_target_credentials(principal: Any) -> TargetCredentials | None:
    """Decide which uid the current request's brokered operations should run as.

    Returns ``None`` unless ``TILED_ACCESS_BROKER=1`` and a numeric uid is
    present on the principal. The server does not currently call this helper
    when handling requests.
    """
    if os.getenv("TILED_ACCESS_BROKER", "0") != "1":
        # Explicit opt-in for resolving credentials from a principal.
        return None
    uid = _uid_from_principal(principal)
    if uid is None:
        return None
    return TargetCredentials.from_uid(uid)
