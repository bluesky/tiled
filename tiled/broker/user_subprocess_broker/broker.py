"""The concrete subprocess broker and its configuration helper."""

from __future__ import annotations

import dataclasses
import os
import sys
from typing import Any

from .._brokers import AbstractBroker, BrokerError, BrokerPermissionError
from ..types import DataEnvelope, Ticket, decode_message, encode_message
from .elevator import DEFAULT_TIMEOUT_S, Elevator, ElevatorError
from .policy import TargetCredentials, credentials_from_session_scope
from .wire import decode_envelope, encode_value

#: The module that provides the subprocess worker.
WORKER_MODULE = "tiled.broker.user_subprocess_broker.worker"
#: The callable in ``WORKER_MODULE`` that a qualified entry point must name.
WORKER_CALLABLE = "main"


def _is_entry_point(value: str) -> bool:
    "Distinguish ``module:attr`` from an absolute path."
    return ":" in value and not value.startswith("/")


def _worker_command(worker: str, python: str | None) -> list[str]:
    """Resolve ``worker`` to the exact argv that runs it.

    - An absolute path is returned as a single-element command (the existing
      console-script form).
    - A qualified entry point ``module:attr`` becomes ``[python, "-I", "-m",
      module]``. Only the *worker* module's ``main`` is accepted: an arbitrary
      importable callable must not be runnable as the target user, because the
      sudoers rule (and therefore the server user) would then be able to pick
      the code that runs elevated.

    ``-I`` is mandatory for the ``-m`` form: it keeps the (caller-chosen)
    working directory off ``sys.path``, so a planted ``tiled`` package cannot
    shadow the real one inside the elevated process.
    """
    if not _is_entry_point(worker):
        if not worker or not os.path.isabs(worker):
            raise ValueError(
                "worker must be an absolute path to the worker executable or a "
                f"'module:attribute' entry point, got {worker!r}"
            )
        return [worker]
    module, _, attribute = worker.partition(":")
    if (module, attribute) != (WORKER_MODULE, WORKER_CALLABLE):
        raise ValueError(
            "the only supported qualified entry point is "
            f"{WORKER_MODULE}:{WORKER_CALLABLE}, got {worker!r}; run a different "
            "worker by passing an AbstractBroker instance instead"
        )
    interpreter = python or sys.executable
    if not os.path.isabs(interpreter):
        raise ValueError(f"python must be an absolute path, got {interpreter!r}")
    return [interpreter, "-I", "-m", module]


class UserSubprocessBroker(AbstractBroker):
    """Run each ticket in a subprocess, optionally elevated to the target uid.

    Parameters
    ----------
    worker : str | None
        What to run as the worker. Either an absolute path to the worker
        executable (``tiled-broker-worker``) or a qualified Python entry point
        of the form ``package.module:attribute`` (e.g.
        ``tiled.broker.user_subprocess_broker.worker:main``). A qualified entry
        point is run as ``<python> -I -m <module>``; the attribute must be the
        module's ``main``-style callable, so the entry point is validated at
        construction to be the worker module's ``main``. When ``elevator`` is a
        :class:`~.elevator.SudoElevator` this is required and its resolved argv
        must match the sudoers rule. A :class:`~.elevator.DirectElevator` can be
        used for testing or when the requested identity is the current process
        user; it refuses other identities.
    python : str | None
        Interpreter used for a qualified entry point. Defaults to
        ``sys.executable``. Pin it to the real path the sudoers rule names: any
        environment manager works (venv, system Python, conda, pixi, uv), but the
        value must be that environment's interpreter, not a wrapper
        (``conda run`` / ``pixi run`` / ``uv run``), and it must be absolute.
    elevator : Elevator | None
        How to start the worker. Defaults to a ``SudoElevator`` when ``worker``
        is given (falling back to ``DirectElevator`` when it is not).
    timeout_s : float
        Upper bound on a single worker invocation.
    command : list[str] | None
        Exact argv sudo should run (see :class:`~.elevator.SudoElevator`).
        Mutually exclusive with ``worker``.
    """

    def __init__(
        self,
        *,
        worker: str | None = None,
        python: str | None = None,
        elevator: Elevator | None = None,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        command: list[str] | None = None,
    ) -> None:
        worker_command = _worker_command(worker, python) if worker is not None else None
        if command is not None and worker is not None:
            raise ValueError("pass either 'worker' or 'command', not both")
        if elevator is None:
            from .elevator import DirectElevator, SudoElevator

            if worker_command is not None:
                elevator = SudoElevator(command=worker_command)
            else:
                elevator = DirectElevator()
        elif command is not None or worker is not None:
            raise ValueError(
                "pass 'worker' only when the elevator is built from it; "
                "provide a configured elevator instead"
            )
        self._elevator = elevator
        self._timeout_s = timeout_s

    @property
    def elevator(self) -> Elevator:
        return self._elevator

    async def execute(
        self,
        ticket: Ticket,
        credentials: Any = None,
        payload: Any = None,
    ) -> Any:
        """Run ``ticket`` in a worker and return its value.

        ``credentials`` is the request's session scope, or ``None``. This
        implementation interprets it as an explicitly mapped OS identity
        (:func:`credentials_from_session_scope`); an explicit
        :class:`TargetCredentials` is accepted as-is. When neither yields an
        identity, the request is denied; the worker never inherits the server
        process's identity as a fallback.

        A write ``payload`` is encoded into the ticket body here, so the ticket
        that crosses the process boundary is pure bytes.
        """
        if not isinstance(credentials, TargetCredentials):
            credentials = credentials_from_session_scope(credentials)
        if credentials is None or (
            credentials.uid is None and not credentials.username
        ):
            raise BrokerPermissionError(
                "No explicitly mapped OS identity is available for this brokered operation"
            )
        if payload is not None:
            body_kind, body_meta, body = encode_value(payload)
            ticket = dataclasses.replace(
                ticket, body_kind=body_kind, body_meta=body_meta, body=body
            )
        message = encode_message(ticket.to_json(), ticket.body)
        try:
            raw = await self._elevator.run(
                message, credentials, timeout_s=self._timeout_s
            )
        except ElevatorError as exc:
            raise BrokerError(str(exc)) from exc
        header, body = decode_message(raw)
        return decode_envelope(DataEnvelope.from_json(header, body))


def resolve_broker(broker: Any) -> AbstractBroker | None:
    """Turn the catalog's ``broker`` argument into a broker object.

    ``broker`` may be:

    - ``None`` (the default) -- no broker; reads and writes run in-process
      exactly as they did before this feature existed;
    - an absolute path to the worker executable (e.g.
      ``/usr/local/bin/tiled-broker-worker``), wrapped in a
      :class:`UserSubprocessBroker` (elevated via ``sudo``);
    - a qualified entry point ``tiled.broker.user_subprocess_broker.worker:main``,
      run as ``<python> -I -m tiled.broker.user_subprocess_broker.worker``;
    - an :class:`~tiled.broker._brokers.AbstractBroker` instance -- used as-is,
      so alternative broker implementations can be plugged in.

    Because ``None`` means "no broker", passing a broker path is all a
    deployment needs to opt in.
    """
    if broker is None:
        return None
    if isinstance(broker, str):
        return UserSubprocessBroker(worker=broker)
    if isinstance(broker, AbstractBroker):
        return broker
    raise TypeError(
        "broker must be None, an absolute worker path, a 'module:attribute' "
        f"entry point, or an AbstractBroker instance, got {type(broker).__name__}"
    )
