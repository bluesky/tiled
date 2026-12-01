"""The broker interface.

A broker is the object a :class:`~tiled.broker.adapter.BrokeredAdapter` talks
to instead of touching storage directly: it takes a
:class:`~tiled.broker.types.ReadTicket` and returns the resulting value, or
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

from .policy import TargetCredentials
from .types import ReadTicket


class BrokerError(RuntimeError):
    "A broker reported an error that has no more specific mapping."


class AbstractBroker(ABC):
    """Interface for objects that execute a :class:`ReadTicket`.

    A broker only has to implement :meth:`execute`. It is used by
    :class:`~tiled.broker.adapter.BrokeredAdapter` in place of touching storage
    directly.
    """

    @abstractmethod
    async def execute(
        self,
        ticket: ReadTicket,
        credentials: TargetCredentials | None = None,
        payload: Any = None,
    ) -> Any:
        """Perform the operation described by ``ticket`` and return its value.

        ``credentials`` names the identity the operation should run as;
        ``None`` means the implementation's default.

        ``payload`` is the in-memory value for write operations (a numpy
        array, DataFrame, ragged array, ...) and ``None`` for reads. The
        ``ticket`` itself is always transport-safe (no live objects), so an
        implementation that moves tickets across a process boundary can encode
        ``payload`` into its own wire format and may ignore this argument.
        """


class Broker(AbstractBroker):
    """Alias kept for readability; :class:`AbstractBroker` is the interface.

    Existing code may subclass or annotate with ``Broker``. New code should
    use :class:`AbstractBroker`.
    """

    async def execute(
        self,
        ticket: ReadTicket,
        credentials: TargetCredentials | None = None,
    ) -> Any:
        raise NotImplementedError
