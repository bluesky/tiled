"""Run each operation in a subprocess, optionally elevated to the target uid.

This is the reference :class:`~tiled.broker._brokers.AbstractBroker`. When a
read or write touches local files, it is described by a ticket, handed to a
short-lived worker process (``tiled.broker.user_subprocess_broker.worker``) that
has usually been elevated (via ``sudo``) to the target uid, and the result is
returned across the process boundary. POSIX file permissions on the elevated
process gate the operation.

Everything this implementation requires -- the worker program, the elevation
backends, and the uid policy -- lives in this subpackage.
"""

from .broker import UserSubprocessBroker, resolve_broker
from .elevator import DirectElevator, Elevator, ElevatorError, SudoElevator
from .policy import TargetCredentials, credentials_from_session_scope

__all__ = [
    "DirectElevator",
    "Elevator",
    "ElevatorError",
    "SudoElevator",
    "TargetCredentials",
    "credentials_from_session_scope",
    "UserSubprocessBroker",
    "resolve_broker",
]
