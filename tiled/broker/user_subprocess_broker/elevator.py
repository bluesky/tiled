"""Elevation backends: how the worker process gets the target uid.

Every elevator runs the *same* worker program (``tiled.broker.user_subprocess_broker.worker``) with the
same stdin/stdout protocol; they differ only in how the child is started:

- :class:`DirectElevator` runs the worker as the current user (used for the
  in-process identity fallback and for tests, no privilege change).
- :class:`SudoElevator` runs ``sudo -n -u <user> -- <worker>`` so the child has
  the target uid. It requires a pre-configured sudoers rule that allows the
  server user to run exactly that worker path as the target user without a
  password. The ticket is passed on stdin, never in argv.
"""

from __future__ import annotations

import asyncio
import os
import sys
from abc import ABC, abstractmethod

from ..policy import TargetCredentials

#: Upper bound on any single worker invocation.
DEFAULT_TIMEOUT_S = 30.0


class ElevatorError(RuntimeError):
    "Raised when an elevator fails to start or complete a worker."


class Elevator(ABC):
    """Runs a worker program and returns its raw stdout."""

    @abstractmethod
    async def run(
        self,
        payload: bytes,
        credentials: TargetCredentials,
        *,
        timeout_s: float = DEFAULT_TIMEOUT_S,
    ) -> bytes:
        """Run the worker with ``payload`` on stdin and return its stdout."""


async def _communicate(
    proc: asyncio.subprocess.Process, payload: bytes, timeout_s: float
):
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(payload), timeout_s)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        raise ElevatorError(f"Worker timed out after {timeout_s}s")
    except asyncio.CancelledError:
        # `wait_for` propagates cancellation of the inner task on timeout in some
        # Python versions; only treat it as a timeout if this coroutine was not
        # itself cancelled from outside.
        proc.kill()
        await proc.wait()
        raise ElevatorError(f"Worker cancelled or timed out after {timeout_s}s")
    returncode = await proc.wait()
    if returncode != 0:
        detail = stderr.decode(errors="replace").strip() if stderr else ""
        if detail:
            raise ElevatorError(f"Worker exited with status {returncode}: {detail}")
        raise ElevatorError(f"Worker exited with status {returncode}")
    if stderr:
        # Surface worker-side diagnostics without polluting stdout.
        sys.stderr.write(stderr.decode(errors="replace"))
    return stdout


class DirectElevator(Elevator):
    """Run the worker as the current user (no privilege change)."""

    def __init__(
        self,
        *,
        python: str | None = None,
        module: str = "tiled.broker.user_subprocess_broker.worker",
    ) -> None:
        self._python = python or sys.executable
        self._module = module

    async def run(self, payload, credentials, *, timeout_s=DEFAULT_TIMEOUT_S):
        proc = await asyncio.create_subprocess_exec(
            self._python,
            "-m",
            self._module,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        return await _communicate(proc, payload, timeout_s)


class SudoElevator(Elevator):
    """Run the worker as the target user via ``sudo``.

    Parameters
    ----------
    worker : str
        Absolute path to the worker executable (e.g. the ``tiled-broker-worker``
        console script). Used as the sole command when ``command`` is not given.
    command : list[str] | None
        The exact argv sudo should run, after ``sudo -n -u <user> --``. Defaults
        to ``[worker]``. Set it to ``[python, worker]`` if the sudoers rule names
        an interpreter plus the script (sudo matches argv exactly).
    sudo : str
        Path to the ``sudo`` binary.
    """

    def __init__(
        self,
        *,
        worker: str,
        command: list[str] | None = None,
        sudo: str = "/usr/bin/sudo",
    ) -> None:
        if not os.path.isabs(worker):
            raise ValueError(f"sudo worker path must be absolute, got {worker!r}")
        self._worker = worker
        self._command = list(command) if command else [worker]
        for part in self._command:
            if not os.path.isabs(part):
                raise ValueError(
                    f"sudo command entries must be absolute paths, got {part!r}"
                )
        self._sudo = sudo

    async def run(self, payload, credentials, *, timeout_s=DEFAULT_TIMEOUT_S):
        if credentials.username:
            target = credentials.username
            target_args = ["-u", target]
        else:
            # sudo accepts '#<uid>' to refer to a numeric uid.
            target_args = [f"-u#{credentials.uid}"]
        proc = await asyncio.create_subprocess_exec(
            self._sudo,
            "-n",  # non-interactive: fail instead of prompting
            *target_args,
            "--",
            *self._command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        return await _communicate(proc, payload, timeout_s)
