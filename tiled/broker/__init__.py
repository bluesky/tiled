"""Serve file-backed reads in a subprocess running as a target user id.

The server process itself stays unprivileged. When a read touches local files,
it is described by a :class:`ReadTicket`, handed to a short-lived *worker*
process that has been elevated (via ``sudo``) to the target uid, and the result
comes back as a :class:`DataEnvelope`. POSIX file permissions on the elevated
process are what gate the read.

Public entry points:

- :class:`AbstractBroker` -- the interface for things that execute a ticket.
- :class:`Broker` -- an alias of the interface.
- :mod:`tiled.broker.user_subprocess_broker` -- the concrete implementation
  that runs each ticket in a (usually elevated) subprocess, plus
  :func:`~tiled.broker.user_subprocess_broker.resolve_broker`.
- :func:`wrap_if_brokered` -- the tree-adapter-agnostic seam: given a broker and
  a ``DataSource`` descriptor, return a brokered proxy or ``None``.
- :class:`BrokeredAdapter` -- an adapter that forwards storage-touching calls
  to a broker instead of doing I/O in-process.
- :data:`current_target_credentials` (a ContextVar) and
  :func:`resolve_target_credentials` -- how the uid for the current request is
  chosen.
"""

from ._brokers import AbstractBroker, Broker
from .policy import (
    TargetCredentials,
    current_target_credentials,
    resolve_target_credentials,
)
from .types import DataEnvelope, ErrorCode, Op, ReadTicket

__all__ = [
    "AbstractBroker",
    "Broker",
    "BrokeredAdapter",
    "supports_brokering",
    "wrap_if_brokered",
    "DataEnvelope",
    "ErrorCode",
    "Op",
    "ReadTicket",
    "TargetCredentials",
    "current_target_credentials",
    "resolve_target_credentials",
]


def __getattr__(name):
    # The adapter module pulls in numpy/pyarrow structures; import it lazily so
    # that the lightweight ticket types stay cheap to import.
    if name == "BrokeredAdapter":
        from .adapter import BrokeredAdapter

        return BrokeredAdapter
    if name == "wrap_if_brokered":
        from .adapter import wrap_if_brokered

        return wrap_if_brokered
    if name == "supports_brokering":
        from .adapter import supports_brokering

        return supports_brokering
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
