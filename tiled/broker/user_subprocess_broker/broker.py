"""The concrete subprocess broker and its configuration helper."""

from __future__ import annotations

import dataclasses
import os
from typing import Any

from .._brokers import AbstractBroker, BrokerError
from ..policy import TargetCredentials
from ..types import ReadTicket, decode_message, encode_message
from .elevator import DEFAULT_TIMEOUT_S, Elevator, ElevatorError
from .wire import decode_envelope, encode_write_body


def _current_uid() -> int:
    return os.getuid()


def _parse(raw: bytes):
    from ..types import DataEnvelope

    header, body = decode_message(raw)
    return DataEnvelope.from_json(header, body)


class UserSubprocessBroker(AbstractBroker):
    """Run each ticket in a subprocess, optionally elevated to the target uid.

    Parameters
    ----------
    worker : str | None
        Absolute path to the worker executable (``tiled-broker-worker``). When
        ``elevator`` is a :class:`~.elevator.SudoElevator` this is required and
        must match the sudoers rule. A :class:`~.elevator.DirectElevator` can be
        used instead (or a ``worker`` with ``elevator=None``) to run the worker
        as the current user.
    elevator : Elevator | None
        How to start the worker. Defaults to a ``SudoElevator`` when ``worker``
        is given (falling back to ``DirectElevator`` when it is not).
    timeout_s : float
        Upper bound on a single worker invocation.
    command : list[str] | None
        Exact argv sudo should run (see :class:`~.elevator.SudoElevator`).
    """

    def __init__(
        self,
        *,
        worker: str | None = None,
        elevator: Elevator | None = None,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        command: list[str] | None = None,
    ) -> None:
        if elevator is None:
            if worker:
                from .elevator import SudoElevator

                elevator = SudoElevator(worker=worker, command=command)
            else:
                from .elevator import DirectElevator

                elevator = DirectElevator()
        elif command is not None:
            raise ValueError(
                "pass 'command' only when the elevator is built from 'worker'; "
                "provide a configured elevator instead"
            )
        self._elevator = elevator
        self._timeout_s = timeout_s

    @property
    def elevator(self) -> Elevator:
        return self._elevator

    async def execute(
        self,
        ticket: ReadTicket,
        credentials: TargetCredentials | None = None,
        payload: Any = None,
    ) -> Any:
        """Run ``ticket`` in a worker and return its value.

        ``credentials`` of ``None`` means "run as the current user": the worker
        still runs in a subprocess, but without elevation.

        A write ``payload`` is encoded into the ticket body here, so the ticket
        that crosses the process boundary is pure bytes.
        """
        if credentials is None:
            credentials = TargetCredentials.from_uid(_current_uid())
        if payload is not None:
            body_kind, body_meta, body = encode_write_body(payload)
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
        return decode_envelope(_parse(raw))


def resolve_broker(broker: Any) -> AbstractBroker | None:
    """Turn the catalog's ``broker`` argument into a broker object.

    ``broker`` may be:

    - ``None`` (the default) -- no broker; reads and writes run in-process
      exactly as they did before this feature existed;
    - a string -- an absolute path to the worker executable, wrapped in a
      :class:`UserSubprocessBroker` (elevated via ``sudo``);
    - an :class:`~tiled.broker._brokers.AbstractBroker` instance -- used as-is,
      so alternative broker implementations can be plugged in.

    Because ``None`` means "no broker", passing a broker path is all a
    deployment needs to opt in.
    """
    if broker is None:
        return None
    if isinstance(broker, str):
        if not broker:
            raise ValueError("broker path must not be an empty string")
        if not os.path.isabs(broker):
            raise ValueError(
                "broker must be an absolute path to the worker executable, "
                f"got {broker!r}"
            )
        return UserSubprocessBroker(worker=broker)
    if isinstance(broker, AbstractBroker) or hasattr(broker, "execute"):
        return broker
    raise TypeError(
        "broker must be None, an absolute worker path, or an AbstractBroker "
        f"instance, got {type(broker).__name__}"
    )
