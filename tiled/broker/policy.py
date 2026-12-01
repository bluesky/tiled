"""Choosing *which* uid a read should run as.

The server resolves the target uid once per request (see
``tiled.server.dependencies.get_entry``) and stores it in a ContextVar. The
:class:`~tiled.broker.adapter.BrokeredAdapter` reads that ContextVar to stamp
each ticket.

The default policy is *identity*: no elevation is performed, and reads run
in-process exactly as they do today. Policies that run a read as the
authenticated user are opt-in; the authenticator is assumed to carry a numeric
uid, which is read here defensively.
"""

from __future__ import annotations

import dataclasses
import os
from contextvars import ContextVar
from typing import Any


@dataclasses.dataclass(frozen=True)
class TargetCredentials:
    """The identity a read should run as.

    ``uid`` is the numeric user id. When a deployment prefers usernames (e.g.
    for ``sudo -u``), ``username`` is set; otherwise it is resolved from the
    uid by the elevator.
    """

    uid: int
    username: str | None = None

    @classmethod
    def from_uid(cls, uid: int) -> TargetCredentials:
        return cls(uid=int(uid))


@dataclasses.dataclass(frozen=True)
class IdentityCredentials:
    """Sentinel meaning "run in-process, no elevation" (today's behavior)."""


#: The credentials the current request's reads should run as. ``None`` and
#: :class:`IdentityCredentials` both mean identity (in-process).
current_target_credentials: ContextVar[
    TargetCredentials | IdentityCredentials | None
] = ContextVar("tiled_current_target_credentials", default=None)


def _uid_from_principal(principal: Any) -> int | None:
    """Extract a numeric uid from a principal, tolerating its absence.

    The authenticator is responsible for surfacing the uid. It may appear as
    ``principal.uid`` (preferred), ``principal.id`` if that is an int, or in
    ``principal.identity``/``.extra`` style mappings. Anything unrecognized is
    treated as "no uid".
    """
    if principal is None:
        return None
    for attribute in ("uid", "user_uid"):
        value = getattr(principal, attribute, None)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if isinstance(value, str) and value.isdigit():
            return int(value)
    # Mapping-style principals (e.g. raw claims dicts).
    if isinstance(principal, dict):
        for key in ("uid", "user_uid"):
            value = principal.get(key)
            if isinstance(value, int) and not isinstance(value, bool):
                return value
            if isinstance(value, str) and value.isdigit():
                return int(value)
    return None


def resolve_target_credentials(principal: Any) -> TargetCredentials | None:
    """Decide which uid the current request's reads should run as.

    Returns ``None`` (identity, in-process) unless a numeric uid is present on
    the principal. This keeps the feature inert until the authenticator is set
    up to carry a uid.
    """
    if os.getenv("TILED_ACCESS_BROKER", "0") != "1":
        # Global off-switch: catalog wiring also checks this, but be defensive.
        return None
    uid = _uid_from_principal(principal)
    if uid is None:
        return None
    return TargetCredentials.from_uid(uid)
