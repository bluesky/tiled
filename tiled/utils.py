import base64
import builtins
import collections.abc
import contextlib
import dataclasses
import functools
import importlib
import importlib.util
import inspect
import logging
import operator
import os
import platform
import re
import sys
import threading
import warnings
from collections import namedtuple
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Generic, TypeVar
from urllib.parse import urlparse, urlunparse

import anyio
import yaml

logger = logging.getLogger(__name__)


def filter_known_kwargs(target: Any, data: collections.abc.Mapping) -> dict:
    """Return `data` restricted to keys that `target` accepts as kwargs.

    `target` may be a dataclass (fields are consulted directly) or any other
    callable (its signature is introspected). Keys dropped from `data` are
    logged at DEBUG so a client talking to a newer server can be diagnosed
    without failing.
    """
    if dataclasses.is_dataclass(target):
        known = {f.name for f in dataclasses.fields(target)}
    else:
        params = inspect.signature(target).parameters
        if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
            return dict(data)
        known = {
            name
            for name, p in params.items()
            if p.kind
            in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
        }
    filtered = {k: v for k, v in data.items() if k in known}
    if dropped := set(data) - set(filtered):
        name = getattr(target, "__name__", repr(target))
        logger.debug("Ignoring unknown key(s) %s for %s", sorted(dropped), name)
    return filtered


# helper for avoiding re-typing patch mimetypes
# namedtuple for the lack of StrEnum in py<3.11
patch_mimetypes = namedtuple(
    "patch_mimetypes",
    "JSON_PATCH MERGE_PATCH",
)(
    JSON_PATCH="application/json-patch+json",
    MERGE_PATCH="application/merge-patch+json",
)


T = TypeVar("T")
K = TypeVar("K")
V = TypeVar("V")


class ListView(collections.abc.Sequence[V], Generic[V]):
    "An immutable view of a list."

    def __init__(self, seq: collections.abc.Sequence[V]):
        self._internal_list = list(seq)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self._internal_list!r})"

    def _repr_pretty_(self, p, cycle):
        """
        Provide "pretty" display in IPython/Jupyter.

        See https://ipython.readthedocs.io/en/stable/config/integrating.html#rich-display
        """
        from pprint import pformat

        list_ = self._internal_list
        # pformat only works on literal list, so convert if we have
        # some other list-like
        if type(list_) is not list:
            list_ = list(self._internal_list)
        p.text(pformat(list_))

    def __getitem__(self, index: int) -> V:
        return self._internal_list[index]

    def __iter__(self) -> collections.abc.Iterator[V]:
        yield from self._internal_list

    def __len__(self) -> int:
        return len(self._internal_list)

    def __setitem__(self, index: int, value: V):
        raise TypeError("Setting values is not allowed.")

    def __delitem__(self, index: int):
        raise TypeError("Deleting values is not allowed.")

    def __add__(self, other: collections.abc.Sequence[K]) -> "ListView[V | K]":
        return type(self)(self._internal_list + other)

    def __eq__(self, other: Any) -> bool:
        return self._internal_list == other


class DictView(collections.abc.Mapping[K, V], Generic[K, V]):
    "An immutable view of a dict."

    def __init__(self, d: collections.abc.Mapping[K, V]):
        self._internal_dict = d

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self._internal_dict!r})"

    def _repr_pretty_(self, p, cycle):
        """
        Provide "pretty" display in IPython/Jupyter.

        See https://ipython.readthedocs.io/en/stable/config/integrating.html#rich-display
        """
        from pprint import pformat

        d = self._internal_dict
        # pformat only works on literal dict, so convert if we have
        # some other dict-like
        if type(d) is not dict:
            d = dict(self._internal_dict)
        p.text(pformat(d))

    def __getitem__(self, key: K) -> V:
        return self._internal_dict[key]

    def __iter__(self) -> collections.abc.Iterator[K]:
        yield from self._internal_dict

    def __len__(self) -> int:
        return len(self._internal_dict)

    def __setitem__(self, key: K, value: V):
        raise TypeError("Setting items is not allowed.")

    def __delitem__(self, key: K):
        raise TypeError("Deleting items is not allowed.")

    def __eq__(self, other: Any) -> bool:
        return self._internal_dict == other


# This object should never be directly instantiated by external code.
# It is defined at module scope because namedtupled need to be defined at
# module scope in order to be pickleable. It should only be used internally by
# OneShotCachedMap below.
_OneShotCachedMapWrapper = collections.namedtuple("_OneShotCachedMapWrapper", ("func",))


class OneShotCachedMap(collections.abc.Mapping[K, V], Generic[K, V]):
    __slots__ = ("__mapping", "__lock")

    def __init__(self, *args, **kwargs: Callable[[], V]):
        dictionary: dict[K, Callable[[], V] | V] = dict(*args, **kwargs)
        wrap = _OneShotCachedMapWrapper
        # TODO should be recursive lock?
        self.__lock = threading.Lock()
        # TODO type validation?
        self.__mapping = {k: wrap(v) for k, v in dictionary.items()}

    def __getitem__(self, key: K) -> V:
        # TODO per-key locking?
        with self.__lock:
            v = self.__mapping[key]
            if isinstance(v, _OneShotCachedMapWrapper):
                # TODO handle exceptions?
                v = self.__mapping[key] = v.func()
        return v

    def set(self, key: K, value_factory: Callable[[], V]):
        """
        Set key to a callable the returns value.
        """
        if not callable(value_factory):
            raise ValueError(
                "This requires a callable that return a value, not the value itself."
            )
        self.__mapping[key] = _OneShotCachedMapWrapper(value_factory)

    def discard(self, key: K):
        """
        Discard a key if it is present. This is idempotent.
        """
        self.__mapping.pop(key, None)
        self.evict(key)

    def remove(self, key: K):
        """
        Remove a key. Raises KeyError if key not present.
        """
        del self.__mapping[key]
        self.evict(key)

    def __len__(self) -> int:
        return len(self.__mapping)

    def __iter__(self) -> collections.abc.Iterator[K]:
        return iter(self.__mapping)

    def __contains__(self, k: K) -> bool:
        # make sure checking 'in' does not trigger evaluation
        return k in self.__mapping

    def __getstate__(self) -> collections.abc.Mapping[K, Callable[[], V] | V]:
        return self.__mapping

    def __setstate__(self, mapping: collections.abc.Mapping[K, Callable[[], V] | V]):
        self.__mapping = mapping
        self.__lock = threading.Lock()

    def __repr__(self) -> str:
        d = {}
        for k, v in self.__mapping.items():
            if isinstance(v, _OneShotCachedMapWrapper):
                d[k] = "<lazy>"
            else:
                d[k] = repr(v)
        return (
            f"<{type(self).__name__}"
            "({" + ", ".join(f"{k!r}: {v!s}" for k, v in d.items()) + "})>"
        )


class CachingMap(collections.abc.Mapping[K, V], Generic[K, V]):
    """
    Mapping that computes values on read and caches them in a configured cache.

    Parameters
    ----------
    mapping : dict-like
        Must map keys to callables that return values.
    cache : dict-like
        Will be used to cache values. May be ordinary dict, LRUCache, etc.
    """

    __slots__ = ("__mapping", "__cache")

    def __init__(
        self, mapping: collections.abc.Mapping[K, Callable[[], V]], cache: dict[K, V]
    ):
        self.__mapping = mapping
        self.__cache = cache

    def __getitem__(self, key: K) -> V:
        try:
            return self.__cache[key]
        except KeyError:
            value = self.__mapping[key]()
            self.__cache[key] = value
            return value

    def set(self, key: K, value_factory: Callable[[], V]):
        """
        Set key to a callable the returns value.
        """
        if not callable(value_factory):
            raise ValueError(
                "This requires a callable that return a value, not the value itself."
            )
        self.__mapping[key] = value_factory
        # This may be replacing (updating) an existing key. Clear any cached value.
        self.evict(key)

    def discard(self, key: K):
        """
        Discard a key if it is present. This is idempotent.
        """
        self.__mapping.pop(key, None)
        self.evict(key)

    def remove(self, key: K):
        """
        Remove a key. Raises KeyError if key not present.
        """
        del self.__mapping[key]
        self.evict(key)

    def evict(self, key: K):
        """
        Evict a key from the internal cache. This is idempotent.

        This does *not* remove the key from the mapping.
        If it is accessed, it will be recomputed and added back to the cache.
        """
        self.__cache.pop(key, None)

    def __len__(self) -> int:
        return len(self.__mapping)

    def __iter__(self) -> collections.abc.Iterator[K]:
        return iter(self.__mapping)

    def __contains__(self, key: K) -> bool:
        # Ensure checking 'in' does not trigger evaluation.
        return key in self.__mapping

    def __getstate__(
        self,
    ) -> tuple[collections.abc.Mapping[K, Callable[[], V]], dict[K, V]]:
        return self.__mapping, self.__cache

    def __setstate__(
        self, state: tuple[collections.abc.Mapping[K, Callable[[], V]], dict[K, V]]
    ):
        mapping, cache = state
        self.__mapping = mapping
        self.__cache = cache

    def __repr__(self) -> str:
        if self.__cache is None:
            d = {k: "<lazy>" for k in self.__mapping}
        else:
            d = {}
            for k in self.__mapping:
                try:
                    value = self.__cache[k]
                except KeyError:
                    d[k] = "<lazy>"
                else:
                    d[k] = repr(value)
        return (
            f"<{type(self).__name__}"
            "({" + ", ".join(f"{k!r}: {v!s}" for k, v in d.items()) + "})>"
        )


def _line(nodes, last):
    "Generate a single line for the tree utility"
    tee = "├"
    vertical = "│   "
    horizontal = "── "
    L = "└"
    blank = "    "
    indent = ""
    for item in last[:-1]:
        if item:
            indent += blank
        else:
            indent += vertical
    if last[-1]:
        return indent + L + horizontal + nodes[-1]
    else:
        return indent + tee + horizontal + nodes[-1]


def walk(tree, nodes=None):
    "Walk the entries in a (nested) Tree depth first."
    if nodes is None:
        for node in tree:
            yield from walk(tree, [node])
    else:
        value = tree[nodes[-1]]
        if hasattr(value, "items"):
            yield nodes
            for k, v in value.items():
                yield from walk(value, nodes + [k])
        else:
            yield nodes


def gen_tree(tree, nodes=None, last=None):
    "A generator of lines for the tree utility"

    # Normally, traversing a Tree will cause the structure clients to be
    # instantiated which in turn triggers import of the associated libraries like
    # numpy, pandas, and xarray. We want to avoid paying for that, especially
    # when this function is used in a CLI where import overhead can accumulate to
    # about 2 seconds, the bulk of the time. Therefore, we do something a bit
    # "clever" here to override the normal structure clients with dummy placeholders.
    from .client.container import Container

    def dummy_client(*args, **kwargs):
        return None

    structure_clients = collections.defaultdict(lambda: dummy_client)
    structure_clients["container"] = Container
    fast_tree = tree.new_variation(structure_clients=structure_clients)
    if nodes is None:
        last_index = len(fast_tree) - 1
        for index, node in enumerate(fast_tree):
            yield from gen_tree(fast_tree, [node], [index == last_index])
    else:
        value = fast_tree[nodes[-1]]
        if hasattr(value, "items"):
            yield _line(nodes, last)
            last_index = len(value) - 1
            for index, (k, v) in enumerate(value.items()):
                yield from gen_tree(value, nodes + [k], last + [index == last_index])
        else:
            yield _line(nodes, last)


def tree(tree, max_lines=20):
    """
    Print a visual sketch of Tree structure akin to UNIX `tree`.

    Parameters
    ----------
    tree : Tree
    max_lines: int or None, optional
        By default, output is truncated at 20 lines. ``None`` means "Do not
        truncate."

    Examples
    --------

    >>> tree(tree)
    ├── A
    │   ├── dog
    │   ├── cat
    │   └── monkey
    └── B
        ├── snake
        ├── bear
        └── wolf

    """
    if len(tree) == 0:
        print("<Empty>")
        return
    for counter, line in enumerate(gen_tree(tree), start=1):
        if (max_lines is not None) and (counter > max_lines):
            print(
                f"<Output truncated at {max_lines} lines. "
                "Adjust tree's max_lines parameter to see more.>"
            )
            break
        print(line)


class Sentinel:
    def __init__(self, name: str) -> None:
        self.name = name

    def __repr__(self) -> str:
        return f"<{self.name}>"

    def __copy__(self) -> "Sentinel":
        # The goal here is to make copy.copy(sentinel) == sentinel
        return self

    def __deepcopy__(self, memo: "Sentinel") -> "Sentinel":
        # The goal here is to make copy.deepcopy(sentinel) == sentinel
        return self


UNCHANGED = Sentinel("UNCHANGED")
UNSET = Sentinel("UNSET")
SingleUserPrincipal = Sentinel("SingleUserPrincipal")


def import_object(colon_separated_string, accept_live_object=True):
    if not isinstance(colon_separated_string, str):
        if not accept_live_object:
            raise ValueError(
                "accept_live_object is False, but live object has been passed"
            )

        # We have been handed the live object itself.
        # Nothing to import. Pass it through.
        return colon_separated_string
    MESSAGE = (
        "Expected string formatted like:\n\n"
        "    package_name.module_name:object_name\n\n"
        "Notice *dots* between modules and a "
        f"*colon* before the object name. Received:\n\n{colon_separated_string!r}"
    )
    import_path, _, obj_path = colon_separated_string.partition(":")
    for segment in import_path.split("."):
        if not segment.isidentifier():
            raise ValueError(MESSAGE)
    for attr in obj_path.split("."):
        if not attr.isidentifier():
            raise ValueError(MESSAGE)
    try:
        module = importlib.import_module(import_path)
    except ModuleNotFoundError:
        raise ValueError(
            f"Could not parse {colon_separated_string!r}: "
            f"No module {import_path!r} could be found"
        )
    try:
        return operator.attrgetter(obj_path)(module)
    except AttributeError:
        raise ValueError(
            f"Could not parse {colon_separated_string!r}: "
            f"No object {obj_path!r} found in module {module!r}"
        )


def modules_available(*module_names):
    for module_name in module_names:
        if not importlib.util.find_spec(module_name):
            break
    else:
        # All modules were found.
        return True
    return False


def parse(file: Path) -> dict[Any, Any]:
    """
    Given a config file, parse it.

    This wraps YAML parsing and environment variable expansion.
    """
    import yaml

    with open(file) as src:
        content = yaml.safe_load(src.read())
        return expand_environment_variables(content)


def expand_environment_variables(config: T) -> T:
    """Expand environment variables in a nested config dictionary

    VENDORED FROM dask.config.

    This function will recursively search through any nested dictionaries
    and/or lists.

    Parameters
    ----------
    config : dict, iterable, or str
        Input object to search for environment variables

    Returns
    -------
    config : same type as input

    Examples
    --------
    >>> expand_environment_variables({'x': [1, 2, '$USER']})  # doctest: +SKIP
    {'x': [1, 2, 'my-username']}
    """
    if isinstance(config, collections.abc.Mapping):
        # ignore type checks as type might change but it's still a mapping
        return {k: expand_environment_variables(v) for k, v in config.items()}  # type: ignore
    elif isinstance(config, str):
        return os.path.expandvars(config)
    elif isinstance(config, (list, tuple, builtins.set)):
        return type(config)([expand_environment_variables(v) for v in config])
    else:
        return config


@contextlib.contextmanager
def prepend_to_sys_path(*paths: str | Path) -> Iterator[None]:
    "Temporarily prepend items to sys.path."

    for item in reversed(paths):
        # Ensure item is str (not pathlib.Path).
        sys.path.insert(0, str(item))
    try:
        yield
    finally:
        for item in paths:
            sys.path.pop(0)


def safe_json_dump(content, *, auto_json_types=None):
    """
    Baes64-encode raw bytes, and provide a fallback if meteorjson numpy handling fails.

    auto_json_types: list of types, optional
        Additional types with a `to_json()` method to try to serialize automatically.
    """
    import meteorjson as orjson

    def default(content):
        if isinstance(content, bytes):
            content = f"data:application/octet-stream;base64,{base64.b64encode(content).decode('utf-8')}"
            return content
        if isinstance(content, Path):
            return str(content)
        if isinstance(auto_json_types, collections.abc.Sequence) and isinstance(
            content, auto_json_types
        ):
            return content.to_json()
        # No need to import numpy if it hasn't been used already.
        numpy = sys.modules.get("numpy", None)
        if numpy is not None:
            if isinstance(content, numpy.ndarray):
                # If we make it here, OPT_NUMPY_SERIALIZE failed because we have hit some edge case.
                # Give up on the numpy fast-path and convert to Python list.
                # If the items in this list aren't serializable (e.g. bytes) we'll recurse on each item.
                return content.tolist()
            elif isinstance(content, (bytes, numpy.bytes_)):
                return content.decode("utf-8")
        raise TypeError

    # Not all numpy dtypes are supported by meteorjson.
    # Fall back to converting to a (possibly nested) Python list.
    return orjson.dumps(content, option=orjson.OPT_SERIALIZE_NUMPY, default=default)


class MissingDependency(ModuleNotFoundError):
    pass


class UnrecognizedExtension(ValueError):
    pass


class SerializationError(Exception):
    pass


class UnsupportedShape(SerializationError):
    pass


class UnsupportedQueryType(TypeError):
    pass


class Conflicts(ValueError):
    """Prompts the server to send 409 Conflicts with message"""

    pass


class BrokenLink(Exception):
    "Prompts the server to send 410 Gone with message"

    pass


class UnsafeIdentifier(ValueError):
    pass


class UnsafePath(ValueError):
    "A path built from untrusted input would leave the directory it must stay in."

    pass


def contained_path(root: str | Path, untrusted: str | Path) -> Path:
    """
    Join an untrusted relative path onto a trusted root directory.

    Return the joined path with `..` components and symbolic links resolved.
    Raise UnsafePath unless that path is the root itself or inside it.

    An absolute `untrusted` path replaces the root when joined, so it is
    rejected by the same check unless it happens to point inside the root.
    """
    if "\x00" in str(untrusted):
        # Not every platform refuses a null byte when a path is resolved.
        raise UnsafePath(f"The path {str(untrusted)!r} cannot be resolved.")
    try:
        resolved_root = Path(root).resolve()
        candidate = (resolved_root / untrusted).resolve()
    except (OSError, RuntimeError, ValueError) as err:
        # For example a loop of symbolic links.
        raise UnsafePath(f"The path {str(untrusted)!r} cannot be resolved.") from err
    if not candidate.is_relative_to(resolved_root):
        raise UnsafePath(
            f"The path {str(untrusted)!r} is outside of the directory it is "
            "relative to."
        )
    return candidate


def resolve_directories(directories: Iterable[str | Path]) -> tuple[Path, ...]:
    """Resolve `..` and symbolic links in the directories.

    A directory that cannot be resolved is left out: nothing is in it.
    """
    resolved = []
    for directory in directories:
        try:
            resolved.append(Path(directory).resolve())
        except (OSError, RuntimeError):
            continue
    return tuple(resolved)


def in_directories(path: str | bytes | Path, directories: tuple[Path, ...]) -> bool:
    """Tell whether a path leads into one of the directories.

    `..` and symbolic links in the path are resolved. The directories are
    taken as they are: resolve them first, with `resolve_directories`.
    """
    try:
        resolved = Path(os.fsdecode(path)).resolve()
    except (OSError, RuntimeError, ValueError):
        # For example a loop of symbolic links, or a null byte.
        return False
    return any(resolved.is_relative_to(directory) for directory in directories)


# Checking whether a file is a symbolic link costs one `lstat` call. On a
# network filesystem that is a round trip to the server (a millisecond or
# more), whereas listing a directory returns the type of every entry in it
# for a few microseconds each. So for a data source with many files, it is
# much cheaper to list their directory once than to check them one by one.

# Minimum number of files in the same directory before we list that directory
# instead of checking each file individually. Below this, the individual
# checks are cheap enough and a listing is not worth it.
LISTING_MIN_FILES = 64

# Upper bound on how much of a directory we are willing to read, as a multiple
# of the number of files we are looking for. A directory may hold far more
# files than the ones in this data source (millions, in the worst case), so we
# stop listing after reading this many entries per requested file. Any files
# not found by then are checked individually.
LISTING_ENTRIES_PER_FILE = 50

# Files that could not be judged from a listing (too few in their directory,
# listing stopped early, file missing, etc.) are checked individually. If
# there are at least LSTAT_MIN_FILES of them in total, across all directories,
# the checks run in parallel in LSTAT_THREADS threads; otherwise sequentially.
LSTAT_MIN_FILES = 64
LSTAT_THREADS = 16


def _links_in_listing(directory, names):
    """Find the names in the listing of the directory.

    Returns the names that are symbolic links and the names that were found.
    A name that was not found is not known to be absent: the listing may have
    been abandoned, the type of the entry may not have been told, or the filesystem
    may match names more loosely than Python compares them (ignoring case, for example).
    """
    links, found = set(), set()
    limit = LISTING_ENTRIES_PER_FILE * len(names)
    try:
        with os.scandir(directory) as entries:
            for count, entry in enumerate(entries, start=1):
                if entry.name in names:
                    try:
                        # Where the listing does not give the type of the
                        # entries, this looks at the file, and may fail.
                        is_link = entry.is_symlink()
                    except OSError:
                        pass
                    else:
                        found.add(entry.name)
                        if is_link:
                            links.add(entry.name)
                        if len(found) == len(names):
                            break
                if count >= limit:
                    break
    except OSError:
        pass  # Not a directory that can be listed.
    return links, found


def _is_link(path):
    "Tell whether the path is a symbolic link; None if that cannot be told."
    try:
        return path.is_symlink()
    except (OSError, RuntimeError, ValueError):
        return None


def file_uris_outside_directories(data_uris, directories):
    """Return the `file://` URIs that do not lead into one of the directories.

    Paths are compared after resolving `..` and symbolic links, in the URIs
    and in the directories alike. This reads the filesystem.
    """
    directories = resolve_directories(directories)
    outside = set()  # positions in data_uris
    # The files of one data source tend to share a directory. It is resolved
    # once, and each file is then looked at only for a link.
    files_by_parent = {}
    for position, data_uri in enumerate(data_uris):
        if urlparse(data_uri).scheme != "file":
            continue  # not a path
        try:
            path = path_from_uri(data_uri)
            if path.name in ("", ".", ".."):
                if not in_directories(path, directories):
                    outside.add(position)
            else:
                files_by_parent.setdefault(path.parent, []).append(
                    (position, path.name)
                )
        except (OSError, RuntimeError, ValueError):
            # For example a loop of symbolic links, or a null byte.
            outside.add(position)
    resolved_parents = {}
    links = set()  # (parent, name)
    unseen = []  # (parent, name) of the files that no listing showed
    for parent, files in files_by_parent.items():
        try:
            resolved_parents[parent] = parent.resolve()
        except (OSError, RuntimeError, ValueError):
            outside.update(position for position, _ in files)
            continue
        names = {name for _, name in files}
        found = set()
        if len(names) >= LISTING_MIN_FILES:
            listed_links, found = _links_in_listing(resolved_parents[parent], names)
            links.update((parent, name) for name in listed_links)
        unseen.extend((parent, name) for name in names - found)
    # These are looked at one by one.
    paths = [resolved_parents[parent] / name for parent, name in unseen]
    if len(paths) >= LSTAT_MIN_FILES:
        with ThreadPoolExecutor(LSTAT_THREADS) as pool:
            answers = list(pool.map(_is_link, paths))
    else:
        answers = [_is_link(path) for path in paths]
    unknown = {file for file, answer in zip(unseen, answers) if answer is None}
    links.update(file for file, answer in zip(unseen, answers) if answer)
    for parent, resolved_parent in resolved_parents.items():
        for position, name in files_by_parent[parent]:
            if (parent, name) in unknown:
                outside.add(position)
                continue
            resolved = resolved_parent / name
            if (parent, name) in links:
                inside = in_directories(resolved, directories)  # Follows the link.
            else:
                inside = any(resolved.is_relative_to(d) for d in directories)
            if not inside:
                outside.add(position)
    return [
        data_uri for position, data_uri in enumerate(data_uris) if position in outside
    ]


def is_safe_path_segment(segment: str) -> bool:
    """
    Tell whether a string can be used as one segment of a path.

    A segment that is empty, is `.` or `..`, or contains a path separator
    or a null byte would address something other than a direct child.
    """
    # "/" separates segments in URLs on every platform.
    forbidden = {"/", "\x00", os.sep, os.altsep} - {None}
    return (
        isinstance(segment, str)
        and segment not in ("", ".", "..")
        and not any(character in segment for character in forbidden)
    )


def is_safe_key(key: str) -> bool:
    """
    Tell whether a string can be the key of a node.

    A key is one segment of a URL path, so it cannot be empty, `.` or `..`,
    or contain `/` or a null byte. Any other character is allowed: where a
    key becomes a directory name, it is URL-quoted first.
    """
    return (
        isinstance(key, str)
        and key not in ("", ".", "..")
        and "/" not in key
        and "\x00" not in key
    )


# Arrow obtained an official MIME type 2021-06-23.
# https://www.iana.org/assignments/media-types/application/vnd.apache.arrow.file
APACHE_ARROW_FILE_MIME_TYPE = "application/vnd.apache.arrow.file"
XLSX_MIME_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

"""Get the data files for this package."""


def get_share_tiled_path():
    """
    Walk up until we find share/tiled.

    Because it is outside the package, its location relative to us is up to the
    package manager. Rather than assuming that it is a specific number of
    directory levels above us, we walk upward until we find it. A file with
    long unique name helps us confirm that we have found the right directory.

    It's not clear whether being this flexible about the location of
    shared/tiled is really necessary, but JupyterHub uses a similar approach,
    so it seems possible that there is variation in the wild and that this is
    the right way to cope with that.
    """
    import sys
    from os.path import abspath, dirname, exists, join, split

    path = abspath(dirname(__file__))
    starting_points = [path]
    if not path.startswith(sys.prefix):
        starting_points.append(sys.prefix)
    for path in starting_points:
        # walk up, looking for prefix/share/tiled
        while path != "/":
            share_tiled = join(path, "share", "tiled")
            if exists(
                join(share_tiled, ".identifying_file_72628d5f953b4229b58c9f1f8f6a9a09")
            ):
                # We have the found the right directory,
                # or one that is trying very hard to pretend to be!
                return share_tiled
            path, _ = split(path)
    # Give up
    return ""


# Package managers can just override this with the appropriate constant
SHARE_TILED_PATH = get_share_tiled_path()


def node_repr(tree, sample) -> str:
    sample_reprs = list(map(repr, sample))
    out = f"<{type(tree).__name__} {{"
    # Always show at least one.
    if sample_reprs:
        out += sample_reprs[0]
    # And then show as many more as we can fit on one line.
    counter = 1
    for sample_repr in sample_reprs[1:]:
        if len(out) + len(sample_repr) > 60:  # character count
            break
        out += ", " + sample_repr
        counter += 1
    approx_len = operator.length_hint(tree)  # cheaper to compute than len(tree)
    # Are there more in the tree that what we displayed above?
    if approx_len > counter:
        out += f", ...}} ~{approx_len} entries>"
    else:
        out += "}>"
    return out


def bytesize_repr(num):
    # adapted from dask.utils
    for x in ["B", "KB", "MB", "GB", "TB"]:
        if num < 1024.0:
            if x == "B":
                s = f"{num:.0f} {x}"
            else:
                s = f"{num:.1f} {x}"
            return s
        num /= 1024.0


TIME_STRING_PATTERN = re.compile(r"(\d+)(s|m|h|d|y)")
TIME_STRING_UNITS = {
    "s": 1,
    "m": 60,
    "h": 60 * 60,
    "d": 60 * 60 * 24,
    "y": 60 * 60 * 24 * 365,
}


def parse_time_string(s):
    """
    Accept strings like '1y', '1d', '24h'; return int seconds.

    Accepted Units:
    'y' = year
    'd' = day
    'h' = hour
    'm' = minutes
    's' = seconds
    """
    matched = TIME_STRING_PATTERN.match(s)
    if matched is None:
        raise ValueError(f"Could not parse {s} as a number and a unit like '5m'")
    number, unit = matched.groups()
    return int(number) * TIME_STRING_UNITS[unit]


def is_coroutine_callable(call: Callable[..., Any]) -> bool:
    if inspect.isroutine(call):
        return inspect.iscoroutinefunction(call)
    if inspect.isclass(call):
        return False
    dunder_call = getattr(call, "__call__", None)
    return inspect.iscoroutinefunction(dunder_call)


async def ensure_awaitable(func, *args, **kwargs):
    if is_coroutine_callable(func):
        return await func(*args, **kwargs)
    else:
        # run_sync() does not apply **kwargs to func
        # https://github.com/agronholm/anyio/issues/414
        return await anyio.to_thread.run_sync(functools.partial(func, **kwargs), *args)


def path_from_uri(uri) -> Path:
    """
    Give a URI, return a Path.

    If the URI has a scheme other than 'file', raise ValueError.

    >>> path_from_uri('file://localhost/a/b/c')  # POSIX-style
    '/a/b/c'
    >>> path_from_uri('file://localhost/C:/a/b/c')  # Windows-style
    'C:/a/b/c'
    """
    parsed = urlparse(uri)
    if parsed.scheme == "file":
        if platform.system() == "Windows":
            # We slice because we need "C:/..." not "/C:/...".
            path = Path(parsed.path[1:])
        else:
            path = Path(parsed.path)
    elif parsed.scheme in {"sqlite", "duckdb"}:
        # The path begins after the third slash.
        path = Path(parsed.path[1:])
    else:
        raise ValueError(
            "Supported schemes are 'file', 'sqlite', and 'duckdb'. "
            f"Did not recognize scheme {parsed.scheme!r}"
        )
    return path


SCHEME_PATTERN = re.compile(r"^[a-z0-9+]+:\/\/.*$")


def ensure_uri(uri_or_path) -> str:
    "Accept a URI or file path (Windows- or POSIX-style) and return a URI."
    if not SCHEME_PATTERN.match(str(uri_or_path)):
        # Interpret this as a filepath.
        path = uri_or_path
        uri_str = urlunparse(
            ("file", "localhost", str(Path(path).absolute()), "", "", None)
        )
    else:
        # Interpret this as a URI.
        uri_str = uri_or_path
        parsed = urlparse(uri_str)
        if parsed.netloc == "":
            mutable = list(parsed)
            mutable[1] = "localhost"
            uri_str = urlunparse(mutable)
    return str(uri_str)


def sanitize_uri(uri: str) -> tuple[str, str | None, str | None]:
    "Remove the username and password from uri if they are present."
    parsed_uri = urlparse(uri)
    netloc = parsed_uri.netloc
    if "@" in netloc:
        auth, netloc = netloc.split("@")
        # Remove username and password from the netloc.
        if ":" in auth:
            username, password = auth.split(":", 1)
        else:
            username, password = auth, None
        # Create clean components with the updated netloc
        clean_components = (
            parsed_uri.scheme,
            netloc,
            parsed_uri.path,
            parsed_uri.params,
            parsed_uri.query,
            parsed_uri.fragment,
        )
        return urlunparse(clean_components), username, password

    return uri, None, None


SCHEME_TO_SCHEME_PLUS_DRIVER = {
    "postgresql": "postgresql+asyncpg",
    "sqlite": "sqlite+aiosqlite",
}


def ensure_specified_sql_driver(uri: str) -> str:
    """
    Given a URI without a driver in the scheme, add Tiled's preferred driver.

    If a driver is already specified, the specified one will be used; it
    will NOT be overridden by this function.

    'postgresql://...' -> 'postgresql+asynpg://...'
    'sqlite://...' -> 'sqlite+aiosqlite://...'
    'postgresql+asyncpg://...' -> 'postgresql+asynpg://...'
    'postgresql+my_custom_driver://...' -> 'postgresql+my_custom_driver://...'
    '/path/to/file.db' -> 'sqlite+aiosqlite:////path/to/file.db'
    """
    if not SCHEME_PATTERN.match(str(uri)):
        # Interpret URI as filepath.
        uri = f"sqlite+aiosqlite:///{Path(uri)}"
    scheme, rest = uri.split(":", 1)
    new_scheme = SCHEME_TO_SCHEME_PLUS_DRIVER.get(scheme, scheme)
    return ":".join([new_scheme, rest])


class catch_warning_msg(warnings.catch_warnings):
    """Backward compatible version of catch_warnings for python <3.11.

    Allows regex matching of warning message, as in filterwarnings().
    Note that this context manager is not thread-safe.
    https://docs.python.org/3.12/library/warnings.html#warnings.catch_warnings
    """

    def __init__(
        self,
        *,
        action="",
        message="",
        category=Warning,
        module="",
        lineno=0,
        append=False,
        record=False,
    ):
        super().__init__(record=record)
        self.apply_filter = functools.partial(
            warnings.filterwarnings,
            action,
            message=message,
            category=category,
            module=module,
            lineno=lineno,
            append=append,
        )

    def __enter__(self):
        super().__enter__()
        self.apply_filter()
        return self


def parse_mimetype(mimetype: str) -> tuple[str, dict]:
    """
    Parse 'text/csv;header=absent' -> ('text/csv', {'header': 'absent'})
    """
    base, *param_tokens = mimetype.split(";")
    params = {}
    for item in param_tokens:
        try:
            key, value = item.strip().split("=", 2)
        except Exception:
            raise ValueError(
                f"Could not parse {item} as 'key=value' mimetype parameter"
            )
        params[key] = value
    return base, params


class InterningLoader(yaml.loader.BaseLoader):
    pass


def interning_constructor(loader, node):
    value = loader.construct_scalar(node)
    return sys.intern(value)


InterningLoader.add_constructor("tag:yaml.org,2002:str", interning_constructor)

_MESSAGE = (
    "Instead of {name}_indexer[...] use {name}()[...]. "
    "The {name}_indexer accessor is deprecated."
)


class IndexersMixin:
    """
    Provides sliceable attributes keys_indexer, items_indexer, values_indexer.

    This is just for back-ward compatibility.
    """

    keys: Any
    values: Any
    items: Any
    fn: Any

    @property
    def keys_indexer(self) -> Any:
        warnings.warn(_MESSAGE.format(name="keys"), DeprecationWarning)
        return self.keys()

    @property
    def values_indexer(self) -> Any:
        warnings.warn(_MESSAGE.format(name="values"), DeprecationWarning)
        return self.values()

    @property
    def items_indexer(self) -> Any:
        warnings.warn(_MESSAGE.format(name="items"), DeprecationWarning)
        return self.items()
