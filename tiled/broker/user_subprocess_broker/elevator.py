"""Elevation backends: how the worker process gets the target uid.

Every elevator runs the *same* worker program (``tiled.broker.user_subprocess_broker.worker``) with the
same stdin/stdout protocol; they differ only in how the child is started:

- :class:`DirectElevator` runs the worker as the current user, and only accepts
  credentials that resolve to that same user (for tests and no privilege change).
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

from .policy import TargetCredentials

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
        proc.kill()
        await proc.wait()
        raise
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
        if credentials is None:
            raise ElevatorError("DirectElevator requires an explicit target identity")
        target_uid = credentials.uid
        if credentials.username:
            try:
                import pwd

                username_uid = pwd.getpwnam(credentials.username).pw_uid
            except (ImportError, KeyError) as exc:
                raise ElevatorError(
                    f"Cannot resolve target user {credentials.username!r}"
                ) from exc
            if target_uid is not None and target_uid != username_uid:
                raise ElevatorError("Target username and uid do not match")
            target_uid = username_uid
        current_uid = getattr(os, "getuid", lambda: None)()
        if target_uid is None or target_uid != current_uid:
            raise ElevatorError(
                "DirectElevator cannot assume a different OS identity"
            )
        proc = await asyncio.create_subprocess_exec(
            self._python,
            # `-I` isolates the interpreter: with `-m`, `sys.path[0]` would
            # otherwise be the (caller-chosen) working directory, letting a
            # planted `tiled` package shadow the real one.
            "-I",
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
        to ``[worker]``. Set it to ``[python, "-I", "-m", module]`` when the
        sudoers rule names an interpreter plus a module (sudo matches argv
        exactly).
    sudo : str
        Path to the ``sudo`` binary.

    Notes
    -----
    The command is fixed at construction time and is never derived from the
    request, so a client cannot choose what runs as the target user. The
    sudoers rule should name this exact argv (interpreter and flags included);
    naming only the interpreter would let the server user run *any* code as the
    target.
    """

    def __init__(
        self,
        *,
        worker: str | None = None,
        command: list[str] | None = None,
        sudo: str = "/usr/bin/sudo",
    ) -> None:
        if command is not None:
            self._command = list(command)
        elif worker is not None:
            self._command = [worker]
        else:
            raise ValueError("SudoElevator needs either 'worker' or 'command'")
        if not self._command:
            raise ValueError("sudo command must not be empty")
        # The executable must be absolute; flags (like "-I") and the module name
        # that follow it need not be. A relative *executable* would be resolved
        # against sudo's cwd, which is not ours to trust.
        if not os.path.isabs(self._command[0]):
            raise ValueError(
                "sudo command executable must be an absolute path, got "
                f"{self._command[0]!r}"
            )
        self._sudo = sudo

    async def run(self, payload, credentials, *, timeout_s=DEFAULT_TIMEOUT_S):
        if credentials.username:
            target_args = ["-u", credentials.username]
        elif credentials.uid is not None:
            # sudo accepts '#<uid>' to refer to a numeric uid.
            target_args = [f"-u#{credentials.uid}"]
        else:
            raise ElevatorError(
                "credentials carry neither a username nor a uid; "
                "cannot choose a target user"
            )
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
