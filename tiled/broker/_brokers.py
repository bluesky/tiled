"""The broker interface.

A broker is the object a :class:`~tiled.broker.adapter.BrokeredAdapter` talks
to instead of touching storage directly: it takes a
:class:`~tiled.broker.types.Ticket` and returns the resulting value, or
raises the exception the server already knows how to turn into an HTTP error.

A broker does **not** have to run in a subprocess (or anywhere else in
particular); that is an implementation choice. The interface only says *what*
a ticket is and *what* executing it returns. Concrete implementations live in
their own modules; :mod:`tiled.broker.user_subprocess_broker` is one, and this
module deliberately holds no subprocess or elevation code of its own.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from .types import Ticket


class BrokerError(RuntimeError):
    "A broker reported an error that has no more specific mapping."


class BrokerUnsupportedError(BrokerError):
    "A configured broker cannot securely perform the requested operation."


class BrokerPermissionError(PermissionError):
    "A brokered operation has no authorized identity or access to its data."


class BrokerNotFoundError(FileNotFoundError):
    "A brokered operation could not find the requested file or asset."


class AbstractBroker(ABC):
    """Interface for objects that execute a :class:`Ticket`.

    A broker only has to implement :meth:`execute`. It is used by
    :class:`~tiled.broker.adapter.BrokeredAdapter` in place of touching storage
    directly.
    """

    @abstractmethod
    async def execute(
        self,
        ticket: Ticket,
        credentials: Any = None,
        payload: Any = None,
    ) -> Any:
        """Perform the operation described by ``ticket`` and return its value.

        ``credentials`` names the identity the operation should run as, and is
        opaque to this interface: an implementation defines its own concrete
        type (the subprocess broker uses a uid) or ignores it entirely. ``None``
        means the implementation's default.

        ``payload`` is the in-memory value for write operations (a numpy
        array, DataFrame, ragged array, ...) and ``None`` for reads. The
        ``ticket`` itself is always transport-safe (no live objects), so an
        implementation that moves tickets across a process boundary can encode
        ``payload`` into its own wire format and may ignore this argument.
        """
