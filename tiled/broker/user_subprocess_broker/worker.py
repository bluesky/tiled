"""The elevated worker: the only code that runs with the target uid.

This is a *leaf* program. It is started (usually via ``sudo``) as the target
user, reads exactly one :class:`~tiled.broker.types.Ticket` from stdin,
performs the requested operation, and writes one
:class:`~tiled.broker.types.DataEnvelope` to stdout.

Security properties this file is responsible for:

- The ticket is produced by the **server**, not the client. It names the
  adapter class to import (``module:QualName``); anything the server can import,
  the worker can import. That is the same trust the worker already places in its
  own configuration, so the ticket's adapter choice is not treated as untrusted
  input. Assets are still filtered to a fixed set of allowed URI schemes
  (``file`` for v1).
- It only knows the stdin/stdout framing in :mod:`tiled.broker.types`; no
  pickles, no shell.
- It reports errors as structured codes instead of leaking tracebacks.

It is deliberately import-light: it must not touch the server's database, auth,
or storage pools.
"""

from __future__ import annotations

import ctypes
import errno
import mimetypes
import os
import resource
import stat
import sys
from pathlib import Path

from ...structures.core import StructureFamily
from ...utils import path_from_uri
from ..types import (
    BodyKind,
    DataEnvelope,
    ErrorCode,
    Op,
    Ticket,
    encode_message,
    structure_to_json,
)
from .wire import decode_value, encode_value

#: Asset URI schemes the worker is allowed to open.
_ALLOWED_SCHEMES = frozenset({"file"})

#: Resource limits applied before doing any I/O (best-effort).
_RLIMITS = {
    "RLIMIT_NOFILE": 256,
    "RLIMIT_CPU": 60,
    "RLIMIT_FSIZE": 8 * 1024**3,
}


class WorkerError(Exception):
    def __init__(self, code: ErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _apply_rlimits() -> None:
    for name, soft_limit in _RLIMITS.items():
        limit = getattr(resource, name, None)
        if limit is None:
            continue
        try:
            current = resource.getrlimit(limit)
            hard = current[1]
            if current[0] != resource.RLIM_INFINITY:
                soft_limit = min(soft_limit, current[0])
            if hard != resource.RLIM_INFINITY:
                hard = max(hard, soft_limit)
            resource.setrlimit(limit, (soft_limit, hard))
        except (ValueError, OSError):
            pass


_LANDLOCK_CREATE_RULESET_VERSION = 1
_LANDLOCK_RULE_PATH_BENEATH = 1
_LANDLOCK_ACCESS_FS_EXECUTE = 1 << 0
_LANDLOCK_ACCESS_FS_WRITE_FILE = 1 << 1
_LANDLOCK_ACCESS_FS_READ_FILE = 1 << 2
_LANDLOCK_ACCESS_FS_READ_DIR = 1 << 3
_LANDLOCK_ACCESS_FS_REMOVE_DIR = 1 << 4
_LANDLOCK_ACCESS_FS_REMOVE_FILE = 1 << 5
_LANDLOCK_ACCESS_FS_MAKE_CHAR = 1 << 6
_LANDLOCK_ACCESS_FS_MAKE_DIR = 1 << 7
_LANDLOCK_ACCESS_FS_MAKE_REG = 1 << 8
_LANDLOCK_ACCESS_FS_MAKE_SOCK = 1 << 9
_LANDLOCK_ACCESS_FS_MAKE_FIFO = 1 << 10
_LANDLOCK_ACCESS_FS_MAKE_BLOCK = 1 << 11
_LANDLOCK_ACCESS_FS_MAKE_SYM = 1 << 12
_LANDLOCK_ACCESS_FS_REFER = 1 << 13
_LANDLOCK_ACCESS_FS_TRUNCATE = 1 << 14
_LANDLOCK_READ_ACCESS = _LANDLOCK_ACCESS_FS_READ_FILE | _LANDLOCK_ACCESS_FS_READ_DIR
_LANDLOCK_RUNTIME_ACCESS = _LANDLOCK_READ_ACCESS | _LANDLOCK_ACCESS_FS_EXECUTE
_LANDLOCK_WRITE_ACCESS = (
    _LANDLOCK_ACCESS_FS_WRITE_FILE
    | _LANDLOCK_ACCESS_FS_REMOVE_DIR
    | _LANDLOCK_ACCESS_FS_REMOVE_FILE
    | _LANDLOCK_ACCESS_FS_MAKE_CHAR
    | _LANDLOCK_ACCESS_FS_MAKE_DIR
    | _LANDLOCK_ACCESS_FS_MAKE_REG
    | _LANDLOCK_ACCESS_FS_MAKE_SOCK
    | _LANDLOCK_ACCESS_FS_MAKE_FIFO
    | _LANDLOCK_ACCESS_FS_MAKE_BLOCK
    | _LANDLOCK_ACCESS_FS_MAKE_SYM
    | _LANDLOCK_ACCESS_FS_REFER
    | _LANDLOCK_ACCESS_FS_TRUNCATE
)


class _LandlockRulesetAttr(ctypes.Structure):
    _fields_ = [("handled_access_fs", ctypes.c_uint64)]


class _LandlockPathBeneathAttr(ctypes.Structure):
    _fields_ = [
        ("allowed_access", ctypes.c_uint64),
        ("parent_fd", ctypes.c_int),
        ("padding", ctypes.c_uint32),
    ]


def _landlock_call(libc, syscall_number, *args):
    result = libc.syscall(syscall_number, *args)
    if result < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return result


def _open_path_without_following_symlinks(path):
    """Open a resolved path component-by-component without following links."""
    path = Path(path).resolve(strict=True)
    flags = getattr(os, "O_PATH", 0) | os.O_CLOEXEC
    if not flags & getattr(os, "O_PATH", 0):
        raise WorkerError(ErrorCode.Unsupported, "O_PATH is unavailable")
    directory_fd = os.open("/", flags | os.O_DIRECTORY)
    parts = path.parts[1:]
    try:
        for index, part in enumerate(parts):
            component_flags = flags | os.O_NOFOLLOW
            if index < len(parts) - 1:
                component_flags |= os.O_DIRECTORY
            next_fd = os.open(part, component_flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        return directory_fd
    except BaseException:
        os.close(directory_fd)
        raise


def _ticket_file_paths(ticket):
    """Return the file paths named by the ticket's serialized data source."""
    paths = []
    for asset in ticket.data_source.get("assets") or ():
        uri = asset.get("data_uri") if isinstance(asset, dict) else None
        if not uri:
            raise WorkerError(ErrorCode.BadTicket, "Asset has no data_uri")
        if not uri.startswith("file:"):
            raise WorkerError(
                ErrorCode.Unsupported,
                f"The worker cannot open asset URI {uri!r}",
            )
        paths.append(path_from_uri(uri))
    return paths


def _validate_ticket_paths(ticket):
    """Validate named assets against roots before the kernel sandbox is set."""
    readable_roots = [Path(root).resolve(strict=True) for root in ticket.allowed_roots]
    writable_roots = [Path(root).resolve(strict=True) for root in ticket.writable_roots]
    if any(not root.is_dir() for root in (*readable_roots, *writable_roots)):
        raise WorkerError(
            ErrorCode.PermissionDenied, "Storage roots must be directories"
        )
    if not readable_roots and not (ticket.is_write and writable_roots):
        raise WorkerError(
            ErrorCode.PermissionDenied,
            "No readable file roots were supplied for this brokered operation",
        )
    if ticket.is_write and not writable_roots:
        raise WorkerError(
            ErrorCode.PermissionDenied,
            "No writable file roots were supplied for this brokered operation",
        )
    paths = _ticket_file_paths(ticket)
    for path in paths:
        resolved = Path(path).resolve(strict=True)
        readable_or_writable = readable_roots + (
            writable_roots if ticket.is_write else []
        )
        if not any(resolved.is_relative_to(root) for root in readable_or_writable):
            raise WorkerError(
                ErrorCode.PermissionDenied,
                f"Asset {path!s} is outside readable file roots",
            )
        if ticket.is_write and not any(
            resolved.is_relative_to(root) for root in writable_roots
        ):
            raise WorkerError(
                ErrorCode.PermissionDenied,
                f"Asset {path!s} is outside writable file roots",
            )


def _apply_filesystem_sandbox(ticket):
    """Confine actual worker filesystem access to storage and runtime files."""
    if sys.platform != "linux":
        raise WorkerError(
            ErrorCode.Unsupported,
            "Secure brokered file access requires Linux Landlock",
        )

    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    try:
        abi = _landlock_call(libc, 444, None, 0, _LANDLOCK_CREATE_RULESET_VERSION)
    except OSError as exc:
        raise WorkerError(
            ErrorCode.Unsupported,
            f"Cannot enforce filesystem restrictions: {exc}",
        ) from exc

    if ticket.is_write and abi < 3:
        raise WorkerError(
            ErrorCode.Unsupported,
            "Safe brokered writes require Landlock ABI 3 or newer",
        )

    _validate_ticket_paths(ticket)
    handled_access = _LANDLOCK_READ_ACCESS | (
        _LANDLOCK_WRITE_ACCESS
        & ~(_LANDLOCK_ACCESS_FS_REFER | _LANDLOCK_ACCESS_FS_TRUNCATE)
    )
    if abi >= 2:
        handled_access |= _LANDLOCK_ACCESS_FS_REFER
    if abi >= 3:
        handled_access |= _LANDLOCK_ACCESS_FS_TRUNCATE
    ruleset_attr = _LandlockRulesetAttr(handled_access_fs=handled_access)
    try:
        ruleset_fd = _landlock_call(
            libc,
            444,
            ctypes.cast(ctypes.byref(ruleset_attr), ctypes.c_void_p),
            ctypes.sizeof(ruleset_attr),
            0,
        )
    except OSError as exc:
        raise WorkerError(
            ErrorCode.Unsupported,
            f"Cannot create filesystem restrictions: {exc}",
        ) from exc

    path_fds = []
    try:
        roots = {
            Path(root).resolve(strict=True): _LANDLOCK_READ_ACCESS
            for root in ticket.allowed_roots
        }
        if ticket.is_write:
            for root in ticket.writable_roots:
                resolved = Path(root).resolve(strict=True)
                roots[resolved] = (
                    roots.get(resolved, 0)
                    | _LANDLOCK_READ_ACCESS
                    | (_LANDLOCK_WRITE_ACCESS)
                )
        runtime_paths = {
            Path(path).resolve(strict=True)
            for path in (
                sys.prefix,
                sys.base_prefix,
                sys.exec_prefix,
                sys.base_exec_prefix,
                "/usr/lib",
                "/lib",
                "/lib64",
                "/etc/ld.so.cache",
                "/proc/meminfo",
                *Path("/sys/devices/system/cpu/cpu0/cache").glob("index*/size"),
                *mimetypes.knownfiles,
                *(path for path in sys.path if path and Path(path).is_absolute()),
            )
            if path and Path(path).is_absolute() and Path(path).exists()
        }
        for path in runtime_paths:
            runtime_access = (
                _LANDLOCK_RUNTIME_ACCESS
                if path.is_dir()
                else (_LANDLOCK_ACCESS_FS_EXECUTE | _LANDLOCK_ACCESS_FS_READ_FILE)
            )
            roots[path] = roots.get(path, 0) | runtime_access

        for path, access in roots.items():
            path_fd = _open_path_without_following_symlinks(path)
            path_fds.append(path_fd)
            path_attr = _LandlockPathBeneathAttr(
                allowed_access=access & handled_access,
                parent_fd=path_fd,
                padding=0,
            )
            _landlock_call(
                libc,
                445,
                ruleset_fd,
                _LANDLOCK_RULE_PATH_BENEATH,
                ctypes.cast(ctypes.byref(path_attr), ctypes.c_void_p),
                0,
            )

        ctypes.set_errno(0)
        if libc.prctl(38, 1, 0, 0, 0) != 0:  # PR_SET_NO_NEW_PRIVS
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
        _landlock_call(libc, 446, ruleset_fd, 0)
    except OSError as exc:
        raise WorkerError(
            ErrorCode.Unsupported,
            f"Cannot enforce filesystem restrictions: {exc}",
        ) from exc
    finally:
        for path_fd in path_fds:
            os.close(path_fd)
        os.close(ruleset_fd)


# --------------------------------------------------------------------------- #
# Building an adapter from a ticket -- fixed map, no dynamic imports of names.
# --------------------------------------------------------------------------- #


def _adapter_class_for(ticket: Ticket, mimetype: str | None):
    """The adapter class to build: the ticket's choice, else the default map.

    The server sends the class it resolved from its own registry, which is how
    custom mimetypes reach the worker. When a ticket carries no class -- e.g. a
    tree adapter that does not supply one -- fall back to the built-in map.
    """
    if ticket.adapter:
        from ...utils import import_object

        if "<locals>" in ticket.adapter:
            raise WorkerError(
                ErrorCode.Unsupported,
                f"Adapter {ticket.adapter!r} is not importable "
                "(defined inside a function)",
            )
        try:
            return import_object(ticket.adapter)
        except Exception as exc:  # noqa: BLE001 - any import failure is "unsupported"
            raise WorkerError(
                ErrorCode.Unsupported,
                f"Cannot import adapter {ticket.adapter!r}: {exc}",
            ) from exc
    if not mimetype:
        raise WorkerError(ErrorCode.Unsupported, "Ticket has no mimetype")
    from ...mimetypes import DEFAULT_ADAPTERS_BY_MIMETYPE

    try:
        adapter_cls = DEFAULT_ADAPTERS_BY_MIMETYPE[mimetype]
    except KeyError:
        raise WorkerError(
            ErrorCode.Unsupported, f"No registered adapter for mimetype {mimetype!r}"
        )
    return adapter_cls


def _placeholder_node(ticket: Ticket, structure_family: StructureFamily):
    "A minimal stand-in for an ORM Node (only what from_catalog reads)."
    node_structure_family = structure_family

    class _Node:
        structure_family = node_structure_family
        metadata_ = ticket.metadata if ticket.metadata is not None else {}
        specs = ticket.specs_list()

    return _Node()


def _data_source(ticket: Ticket):
    "Rebuild a Tiled ``DataSource`` from the ticket using its own ``from_json``."
    from ...structures.core import STRUCTURE_TYPES
    from ...structures.data_source import DataSource

    data_source = DataSource.from_json(ticket.data_source)
    data_source.structure_family = StructureFamily(data_source.structure_family)
    # ``from_json`` leaves ``structure`` as a plain dict; adapters expect a
    # ``Structure`` object (they read e.g. ``structure.shape``).
    if isinstance(data_source.structure, dict):
        structure_cls = STRUCTURE_TYPES[data_source.structure_family]
        data_source.structure = structure_cls.from_json(data_source.structure)
    return data_source


def _check_assets(data_source) -> None:
    from urllib.parse import urlparse

    for asset in data_source.assets:
        scheme = urlparse(asset.data_uri).scheme
        if scheme not in _ALLOWED_SCHEMES:
            raise WorkerError(
                ErrorCode.Unsupported,
                f"Asset scheme {scheme!r} is not served by the worker",
            )


def _build_adapter(ticket: Ticket):
    data_source = _data_source(ticket)
    _check_assets(data_source)
    adapter_cls = _adapter_class_for(ticket, data_source.mimetype)

    if ticket.adapter_parameters:
        # The server sent the exact kwargs it would have built with; mirror it.
        params = dict(ticket.adapter_parameters)
    else:
        params = dict(data_source.parameters or {})
    if getattr(adapter_cls, "accepts_readable_directories", False):
        params.setdefault("readable_directories", _readable_directories(data_source))
    node = _placeholder_node(ticket, data_source.structure_family)
    # Mirror `CatalogNodeAdapter.get_adapter`: call the adapter's own
    # `from_catalog`, which handles format-specific construction (e.g. HDF5
    # opening a tree, Zarr, CSV sequences, ...).
    return adapter_cls.from_catalog(data_source, node, **params)


def _readable_directories(data_source) -> list[str]:
    """Directories the worker treats as safe parents of referenced files.

    A ticket's assets are already restricted to ``file://`` and come from the
    catalog's validated data sources, so each asset's own directory is used; an
    adapter following a reference to another file is then confined to it.
    """
    return sorted(
        {str(path_from_uri(asset.data_uri).parent) for asset in data_source.assets}
    )


def _json_envelope(value) -> DataEnvelope:
    return DataEnvelope(ok=True, body_kind=BodyKind.json, meta={"value": value})


def _child_adapter(parent, key):
    "The child adapter for a container key, or ``None`` if absent."
    try:
        return parent.get(key)
    except KeyError:
        return None


def _children_are_inline(parent) -> bool:
    """Whether ``parent``'s children are in-memory values, not file-backed.

    A ``MapAdapter`` (and the SPEC/NPT adapters, which return one) holds its
    children as already-built adapters over values; they share no file to
    rebuild from, and there is nothing to gate. File-backed containers (HDF5,
    Zarr, ...) address their children through the file.

    We infer this in the broker from the *public* attributes of the container,
    so no adapter needs to know about brokers: a container is file-backed if it
    exposes a path/asset convention -- a ``dataset`` path (HDF5) or ``uris``.
    A container with neither (a mapping) is in-memory. An adapter may also opt
    in explicitly with ``children_are_inline = True``.
    """
    if getattr(parent, "children_are_inline", False):
        return True
    return getattr(parent, "dataset", None) is None and (
        getattr(parent, "uris", None) is None
    )


def _inline_tree(adapter) -> dict:
    """Serialize a self-contained adapter subtree to a JSON-safe descriptor.

    A ``MapAdapter`` child may be an ``ArrayAdapter``, a ``TableAdapter``, or
    another ``MapAdapter``; the descriptor is driven by the child's own
    ``structure_family``. Any *data* family (array, table, ragged, awkward,
    sparse) is encoded with the same :func:`encode_value` codec the wire already
    uses, with the raw body carried as base64 -- so every generic adapter type
    round-trips through one path. Only in-memory children are inlined, so the
    values are the already-parsed data, never a fresh read of a file.
    """
    import base64

    import numpy

    from ..types import structure_to_json

    family = StructureFamily(adapter.structure_family)
    meta = {
        "inline": True,
        "structure_family": str(family),
        "structure": structure_to_json(adapter.structure()),
        "metadata": dict(adapter.metadata() or {}),
        "specs": [s.model_dump() for s in (adapter.specs or [])],
    }
    if family is StructureFamily.container:
        keys = list(adapter.keys())
        meta["keys"] = keys
        meta["children"] = {key: _inline_tree(adapter[key]) for key in keys}
        return meta
    if family is StructureFamily.bytes:
        raise WorkerError(
            ErrorCode.Unsupported,
            "Cannot inline a bytes node; it has no in-memory value to send",
        )
    value = adapter.read()
    # Sparse arrays are kept sparse: `encode_value` would densify them, so carry
    # COO coordinates/data/shape instead of a dense body.
    if family is StructureFamily.sparse:
        meta["coo"] = {
            "coords": numpy.asarray(value.coords).tolist(),
            "data": numpy.asarray(value.data).tolist(),
            "shape": list(value.shape),
            "dims": list(getattr(adapter.structure(), "dims", None) or []),
        }
        return meta
    # Every other data family round-trips through the shared wire codec.
    body_kind, body_meta, body = encode_value(value)
    meta["body_kind"] = str(body_kind)
    meta["body_meta"] = body_meta
    meta["body_b64"] = base64.b64encode(body).decode("ascii")
    return meta


def _child_envelope(parent, key) -> DataEnvelope:
    """Return a container child as a descriptor the server can re-broker.

    Tiled addresses container children by walking live adapters, so there is no
    pre-existing descriptor to send. This derives one from the child adapter's
    own structure and the parent's assets, which every file-backed container
    shares with its children (a child is the same file addressed differently).
    The server rebuilds the child from the parent's assets. The container
    describes *how*: ``child_adapter(key)`` gives the addressing parameters
    (e.g. an HDF5 ``dataset`` path) and, for a container whose children use a
    different adapter than the parent, that adapter's class and kwargs. Without
    them the server would rebuild the child with the parent's adapter -- e.g. a
    SPEC scan child would re-list the file, an NPT array child would become the
    parent map.
    """
    from ..types import structure_to_json

    child = _child_adapter(parent, key)
    if child is None:
        return DataEnvelope(ok=True, body_kind=BodyKind.none)
    # A container whose children are in-memory values (a MapAdapter, e.g. the
    # SPEC/NPT adapters' output) has no file to rebuild a child from. Send the
    # child inline; the server rebuilds a real in-process adapter. There is no
    # storage access to gate, so no broker is needed for it. If the child is
    # itself file-backed (a mapping of external files), keep it brokered.
    if _children_are_inline(parent) and _children_are_inline(child):
        return _json_envelope(_inline_tree(child))
    meta = {
        "structure_family": str(child.structure_family),
        "structure": structure_to_json(child.structure()),
        "metadata": dict(child.metadata() or {}),
        "specs": [s.model_dump() for s in (child.specs or [])],
    }
    describe = getattr(parent, "child_adapter", None)
    if callable(describe):
        description = describe(key) or {}
        meta["parameters"] = description.get("parameters") or {}
        # Only include an adapter override when the child truly differs; ``None``
        # means "worker resolves it from the default mimetype map".
        meta["adapter"] = description.get("adapter")
        meta["adapter_parameters"] = description.get("adapter_parameters")
    else:
        # No per-adapter hook (the adapters are unmodified). Derive addressing
        # from the parent's *own public convention*: a file-backed container
        # addresses a child by appending the key to the container's path. For
        # HDF5 the group carries that path as ``dataset`` and the child is the
        # dataset at ``<parent>/<key>``; the child's adapter class is whatever
        # ``type(child)`` already is. This uses only public attributes and the
        # adapter's constructor, so no adapter code needs to know about brokers.
        meta.update(_derive_child_addressing(parent, key, child))
    return _json_envelope(meta)


def _derive_child_addressing(parent, key, child) -> dict:
    """Addressing parameters for a container child, without an adapter hook.

    Returns ``{"parameters": {...}, "adapter": <"module:QualName"|None>,
    "adapter_parameters": {...}}``. Empty when the parent exposes no path
    convention (the child then inherits the parent adapter, as before).
    """
    parent_path = getattr(parent, "dataset", None)
    if parent_path is None:
        # A file-backed container addressed by assets but with no explicit
        # `dataset` (an HDF5 root opened from a URI) is the file's root; a
        # non-file container (a mapping) has neither `dataset` nor `uris`.
        if getattr(parent, "uris", None) is None:
            return {"parameters": {}, "adapter": None, "adapter_parameters": None}
        parent_path = "/"
    key = key.strip("/")
    child_path = (
        f"{parent_path.rstrip('/')}/{key}" if parent_path.rstrip("/") else f"/{key}"
    )
    child_class = type(child)
    adapter_reference = (
        f"{child_class.__module__}:{child_class.__qualname__}"
        if "<locals>" not in child_class.__qualname__
        else None
    )
    return {
        "parameters": {"dataset": child_path},
        "adapter": adapter_reference,
        # Rebuild the child with the parent's kwargs (swmr, libver, ...), plus
        # the child's own dataset path. The parent stores its kwargs.
        "adapter_parameters": {
            **(getattr(parent, "_kwargs", None) or {}),
            "dataset": child_path,
        },
    }


def _read_asset_envelope(descriptor, relative_path, allowed_roots) -> DataEnvelope:
    """Read an asset's bytes as the target uid (or one file within it).

    The descriptor carries only a ``file://`` URI and whether it is a directory.
    A directory asset is served by a ``relative_path`` that must resolve to a
    file *inside* it (mirroring the server's own containment check).
    """
    import json as _json
    from urllib.parse import urlparse

    if isinstance(descriptor, str):
        descriptor = _json.loads(descriptor)
    data_uri = descriptor.get("data_uri", "")
    if urlparse(data_uri).scheme not in _ALLOWED_SCHEMES:
        raise WorkerError(
            ErrorCode.Unsupported,
            f"Asset scheme {urlparse(data_uri).scheme!r} is not served by the worker",
        )
    base = path_from_uri(data_uri)
    try:
        resolved_base = base.resolve(strict=True)
    except OSError as exc:
        raise WorkerError(ErrorCode.PermissionDenied, str(exc)) from exc
    resolved_roots = []
    for allowed_root in allowed_roots:
        try:
            resolved_roots.append(Path(allowed_root).resolve(strict=True))
        except OSError:
            continue
    if not resolved_roots or not any(
        resolved_base.is_relative_to(root) for root in resolved_roots
    ):
        raise WorkerError(
            ErrorCode.PermissionDenied,
            "Asset is outside configured readable file storage",
        )
    if relative_path is not None:
        if Path(relative_path).is_absolute():
            raise WorkerError(
                ErrorCode.BadTicket, "relative_path must be relative, not absolute"
            )
        if not resolved_base.is_dir():
            raise WorkerError(ErrorCode.BadTicket, "Asset is not a directory")
        full_path = (resolved_base / relative_path).resolve(strict=True)
        if not full_path.is_relative_to(resolved_base):
            raise WorkerError(
                ErrorCode.PermissionDenied,
                "relative_path must name a file inside the asset's directory",
            )
    else:
        if descriptor.get("is_directory"):
            raise WorkerError(
                ErrorCode.BadTicket,
                "A directory asset must be served with a relative_path",
            )
        full_path = resolved_base
    if not any(full_path.is_relative_to(root) for root in resolved_roots):
        raise WorkerError(
            ErrorCode.PermissionDenied,
            "Asset file is outside configured readable file storage",
        )
    root = next(root for root in resolved_roots if full_path.is_relative_to(root))
    data = _read_regular_file_without_following_symlinks(full_path, root)
    return DataEnvelope(ok=True, body_kind=BodyKind.bytes, body=data)


def _read_regular_file_without_following_symlinks(
    path: Path, allowed_root: Path
) -> bytes:
    """Open a resolved file from its storage root, rejecting symlink swaps."""
    nofollow = getattr(os, "O_NOFOLLOW", None)
    directory = getattr(os, "O_DIRECTORY", None)
    if nofollow is None or directory is None:
        raise WorkerError(
            ErrorCode.Unsupported,
            "Race-safe asset downloads require O_NOFOLLOW and O_DIRECTORY",
        )
    resolved = path
    if not resolved.is_absolute():
        raise WorkerError(ErrorCode.BadTicket, "Asset path must be absolute")
    root = Path(allowed_root)
    try:
        relative = resolved.relative_to(root)
    except ValueError as exc:
        raise WorkerError(
            ErrorCode.PermissionDenied, "Asset is outside its configured storage root"
        ) from exc
    if not relative.parts:
        raise WorkerError(ErrorCode.BadTicket, "Asset path is not a regular file")
    directory_flags = os.O_RDONLY | directory | getattr(os, "O_CLOEXEC", 0)
    directory_fd = os.open(root, directory_flags | nofollow)
    try:
        for component in relative.parts[:-1]:
            next_fd = os.open(
                component,
                directory_flags | nofollow,
                dir_fd=directory_fd,
            )
            os.close(directory_fd)
            directory_fd = next_fd
        file_fd = os.open(
            relative.parts[-1],
            os.O_RDONLY | nofollow | getattr(os, "O_CLOEXEC", 0),
            dir_fd=directory_fd,
        )
        try:
            if not stat.S_ISREG(os.fstat(file_fd).st_mode):
                raise WorkerError(ErrorCode.Unsupported, "Asset is not a regular file")
            with os.fdopen(file_fd, "rb") as file:
                file_fd = -1
                return file.read()
        finally:
            if file_fd >= 0:
                os.close(file_fd)
    finally:
        os.close(directory_fd)


# --------------------------------------------------------------------------- #
# Performing an operation.
# --------------------------------------------------------------------------- #


def _perform(adapter, ticket: Ticket) -> DataEnvelope:
    op = ticket.op
    args = list(ticket.args)
    kwargs = dict(ticket.kwargs)
    if op in (Op.read, Op.read_block, Op.read_partition):
        result = getattr(adapter, op.value)(*args, **kwargs)
    elif op == Op.keys:
        # A container's child names. Metadata-only for a file-backed container
        # whose children are addressable by key.
        return _json_envelope(list(adapter.keys()))
    elif op == Op.read_asset:
        return _read_asset_envelope(
            args[0],
            args[1] if len(args) > 1 else None,
            ticket.allowed_roots,
        )
    elif op == Op.get:
        if StructureFamily(adapter.structure_family) is StructureFamily.container:
            # A container `get(key)` yields a child adapter; hand back a
            # descriptor the server re-wraps, keeping storage out of the server.
            return _child_envelope(adapter, args[0])
        # A table column / sparse entry: unwrap the adapter to plain values.
        got = adapter.get(*args, **kwargs)
        if got is None:
            return DataEnvelope(ok=True, body_kind=BodyKind.none)
        result = got.read()
    elif op in (
        Op.write,
        Op.write_block,
        Op.write_partition,
        Op.append_partition,
    ):
        if ticket.body_kind is None:
            raise WorkerError(ErrorCode.BadTicket, "write op without a body_kind")
        data = decode_value(ticket.body_kind, ticket.body_meta, ticket.body)
        if op in (Op.write_partition, Op.append_partition):
            getattr(adapter, op.value)(args[0], data, **kwargs)
        else:
            getattr(adapter, op.value)(data, *args, **kwargs)
        return DataEnvelope(ok=True, body_kind=BodyKind.none)
    elif op == Op.patch:
        if ticket.body_kind is None:
            raise WorkerError(ErrorCode.BadTicket, "write op without a body_kind")
        data = decode_value(ticket.body_kind, ticket.body_meta, ticket.body)
        new_structure = adapter.patch(data, *args, **kwargs)
        # `patch` may resize the array; the new shape/chunks must travel back so
        # the catalog can update its record. `None` means "structure unchanged".
        if new_structure is None:
            return DataEnvelope(ok=True, body_kind=BodyKind.none)
        return _json_envelope(structure_to_json(new_structure))
    else:
        raise WorkerError(ErrorCode.Unsupported, f"Unsupported op {op!r}")
    try:
        body_kind, meta, body = encode_value(result)
    except TypeError as exc:
        raise WorkerError(ErrorCode.Internal, str(exc)) from exc
    return DataEnvelope(ok=True, body_kind=body_kind, meta=meta, body=body)


# --------------------------------------------------------------------------- #
# Error mapping and top-level handling.
# --------------------------------------------------------------------------- #


def _map_exception(exc: BaseException) -> WorkerError:
    if isinstance(exc, WorkerError):
        return exc
    if isinstance(exc, PermissionError):
        return WorkerError(ErrorCode.PermissionDenied, str(exc))
    if isinstance(exc, FileNotFoundError):
        return WorkerError(ErrorCode.NotFound, str(exc))
    if isinstance(exc, IndexError):
        return WorkerError(ErrorCode.IndexOutOfBounds, str(exc))
    err = getattr(exc, "errno", None)
    if err in (errno.EACCES, errno.ELOOP):
        return WorkerError(ErrorCode.PermissionDenied, str(exc))
    if err == errno.ENOENT:
        return WorkerError(ErrorCode.NotFound, str(exc))
    if isinstance(exc, ValueError) and "shape" in str(exc).lower():
        return WorkerError(ErrorCode.ShapeMismatch, str(exc))
    return WorkerError(ErrorCode.Internal, f"{type(exc).__name__}: {exc}")


def _encode_envelope(envelope: DataEnvelope) -> bytes:
    return encode_message(envelope.to_json(), envelope.body)


def _encode_error(error: WorkerError) -> bytes:
    return encode_message(
        DataEnvelope(
            ok=False,
            body_kind=BodyKind.none,
            error_code=error.code,
            error_message=error.message,
        ).to_json()
    )


def handle(raw: bytes, *, sandbox: bool = False) -> bytes:
    "Process one raw request, returning one raw response."
    from ..types import decode_message

    try:
        header, body = decode_message(raw)
        ticket = Ticket.from_json(header, body)
    except Exception as exc:  # malformed input from the server
        return _encode_error(WorkerError(ErrorCode.BadTicket, str(exc)))
    try:
        _apply_rlimits()
        if sandbox:
            _apply_filesystem_sandbox(ticket)
        adapter = None if ticket.op == Op.read_asset else _build_adapter(ticket)
        envelope = _perform(adapter, ticket)
    except BaseException as exc:  # noqa: BLE001 - report everything as a code
        return _encode_error(_map_exception(exc))
    return _encode_envelope(envelope)


def main(argv: list[str] | None = None) -> int:
    payload = sys.stdin.buffer.read()
    sys.stdout.buffer.write(handle(payload, sandbox=True))
    sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
