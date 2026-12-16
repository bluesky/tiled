"""Per-request context passed to a broker.

The interface deliberately does not say what credentials *are*. A broker may
need no credentials at all (in-process), an OS identity (the subprocess broker,
which uses a uid), or something else entirely. This module therefore holds only
the mechanism -- a ``ContextVar`` carrying an opaque value.

:class:`~tiled.broker.adapter.BrokeredAdapter` stamps each ticket with whatever
the ContextVar currently holds. The server populates it from authenticated
session state for the lifetime of the request.
"""

from __future__ import annotations

from contextvars import ContextVar
from typing import Any

#: The credentials the current request's brokered operations should run as.
#:
#: Typed as ``Any`` deliberately: the value's shape is the configured
#: implementation's business, not the interface's. The subprocess broker stores
#: :class:`~tiled.broker.user_subprocess_broker.TargetCredentials` here.
current_credentials: ContextVar[Any] = ContextVar(
    "tiled_broker_current_credentials", default=None
)


class BrokerRequestContextMiddleware:
    """Keep broker credentials isolated to one complete ASGI request."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return
        token = current_credentials.set(None)
        try:
            await self.app(scope, receive, send)
        finally:
            current_credentials.reset(token)
