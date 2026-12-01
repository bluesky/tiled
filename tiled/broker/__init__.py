"""Broker storage-touching reads and writes through an implementation.

The core interface is transport-agnostic. The included subprocess broker runs
the worker as a target uid, so POSIX file permissions gate both reads and
writes.

Public entry points:

- :class:`AbstractBroker` -- the interface for things that execute a ticket.
- :mod:`tiled.broker.user_subprocess_broker` -- the concrete implementation
  that runs each ticket in a (usually elevated) subprocess, plus
  :func:`~tiled.broker.user_subprocess_broker.resolve_broker`.
- :func:`wrap_if_brokered` -- the tree-adapter-agnostic seam: given a broker and
  a ``DataSource`` descriptor, return a brokered proxy or ``None``.
- :class:`BrokeredAdapter` -- an adapter that forwards storage-touching calls
  to a broker instead of doing I/O in-process.
- :data:`current_target_credentials` (a ContextVar) and
  :func:`resolve_target_credentials` -- helpers for choosing target
  credentials. The server does not currently populate this ContextVar from the
  authenticated principal; that wiring is a follow-up.
"""

from ._brokers import AbstractBroker
from .adapter import BrokeredAdapter, supports_brokering, wrap_if_brokered
from .policy import (
    TargetCredentials,
    current_target_credentials,
    resolve_target_credentials,
)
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
    "TargetCredentials",
    "current_target_credentials",
    "resolve_target_credentials",
]
