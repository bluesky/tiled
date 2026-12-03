"""Broker storage-touching reads and writes through an implementation.

The core interface is transport- and mechanism-agnostic. The included
subprocess broker runs the worker as a target uid, so POSIX file permissions
gate both reads and writes.

Public entry points:

- :class:`AbstractBroker` -- the interface for things that execute a ticket.
- :mod:`tiled.broker.user_subprocess_broker` -- the concrete implementation
  that runs each ticket in a (usually elevated) subprocess, plus
  :func:`~tiled.broker.user_subprocess_broker.resolve_broker`. It also owns the
  uid-specific ``TargetCredentials`` and credential-resolution helper, since
  those only mean something to an implementation that elevates to a uid.
- :func:`wrap_if_brokered` -- the tree-adapter-agnostic seam: given a broker and
  a ``DataSource`` descriptor, return a brokered proxy or ``None``.
- :class:`BrokeredAdapter` -- an adapter that forwards storage-touching calls
  to a broker instead of doing I/O in-process.
- :data:`current_credentials` (a ContextVar) -- where the request's credentials
  are stashed so ``BrokeredAdapter`` can stamp each ticket. Its value is opaque
  to this package; the server does not currently populate it, and that wiring
  is a follow-up.
"""

from ._brokers import AbstractBroker
from .adapter import BrokeredAdapter, supports_brokering, wrap_if_brokered
from .policy import current_credentials
from .types import DataEnvelope, ErrorCode, Op, Ticket

__all__ = [
    "AbstractBroker",
    "BrokeredAdapter",
    "supports_brokering",
    "wrap_if_brokered",
    "DataEnvelope",
    "ErrorCode",
    "Op",
    "Ticket",
    "current_credentials",
]
