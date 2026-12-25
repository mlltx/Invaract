# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Putting strict mode's hooks in place: Python's audit hook, and a wrapper around every reader, writer and ``connect``
that Python's own events do not cover.

``install`` is done once for the process. It adds the audit hook (``events``), wraps what the catalogue names in every
library already loaded, and adds an import hook that wraps a library as it loads. Nothing installed does anything while no
watcher is set (``_state.watcher``).

What is wrapped comes from invaract-lint's catalogue, so the scan and the watch share one list: ``plan`` turns a loaded
module into ``(owner, attribute, Watch)`` for each thing to wrap, and ``_apply`` wraps it. A function is replaced where it
lives and in every module that holds it under a name of its own; a class has its construction wrapped, in place where
Python lets a class be changed, else in a subclass that takes its place; a filesystem class is replaced by a subclass
whose reading and writing methods are watched.

To watch something the catalogue cannot describe (a function of the standard library): add its module to ``OTHERS``.
"""
import gc
import importlib.abc
import importlib.util
import inspect
import os
import sys
import threading
import types
import dataclasses
from dataclasses import dataclass
from typing import Callable, Optional

from ..errors import CheckNotRun, ContractViolation
from . import _state, events, judges, placing
from ._state import Seen

#: What the catalogue names that could not be wrapped, each with why.
UNWATCHED = {}

_installed = False
_installing = threading.Lock()
#: Each wrapped function that other modules may hold under a name of their own: ``id(original) -> (original, wrapper)``.
_replaced = {}
#: The wrappers' own references to their originals (their closure cells): never rebound.
_own = set()
#: Each module looked into for something to wrap, as it was then (``_size``).
_looked_at = {}
#: Each module searched for wrapped functions it holds (``_rebind_modules``), as it was then, and how many functions were
#: wrapped by then.
_searched, _searched_for = {}, 0
#: Every place something was wrapped, and what was there: ``(owner, attribute, original, call)``.
_places = []
#: What a finding calls each wrapper's function, by the wrapper's identity: a one-item list, so that a shorter name found
#: later (``pandas.read_csv`` after ``pandas.io.parsers.readers.read_csv``) takes the longer one's place.
_shown = {}
#: What each wrapper wraps, by the wrapper's identity. A wrapper does not lead to it by any attribute of its own
#: (``__wrapped__``): code that unwraps functions as a matter of course would otherwise step around the watch.
_originals = {}

#: The mark of a wrapper, and of a class whose construction or methods are watched.
WATCHED = "__invaract_watched__"


@dataclass(frozen=True)
class Watch:
    """How one function or class is watched: what a finding calls it, the catalogue's code and rule for it, and the judge
    of its calls (``judges``).

    ``method``: it is a method, so its first argument is the object and no part of what the judge reads. ``as_caller``: it
    looks at the code that calls it (DuckDB finds the frames its SQL names among its caller's variables), so it is called
    from a frame that has the caller's variables. ``after``: given what the call returned, it returns what the caller gets
    (whether or not a run is watching). ``direct``: it counts only when the job's own code called it
    (``_state.Seen.direct``)."""

    call: str
    code: str
    rule: str
    judge: Callable
    method: bool = False
    as_caller: bool = False
    after: Optional[Callable] = None
    direct: Optional[str] = None


def install(lint):
    """Installs, once for the process, the audit hook, the hook that wraps a library as it is imported, and the hook that
    marks a forked child; then wraps what is already loaded."""
    global _installed
    with _installing:
        _state.lint = lint
        if not _installed:
            sys.addaudithook(_audit)
            sys.meta_path.insert(0, WrapOnImport())
            if hasattr(os, "register_at_fork"):
                os.register_at_fork(after_in_child=_in_child)
            _installed = True
        wrap_loaded()


def _audit(event, args):
    watcher = _state.watcher
    if watcher is None or event not in events.EVENTS or _state.is_working():
        return
    seen = events.describe(event, args)
    if seen is not None and not placing.quiet():  # asked last: most events are nothing to report, and this walks the stack
        watcher.saw(seen)


def _in_child():
    """After a fork, in the child: it keeps watching, and leaves what it sees where its parent picks it up."""
    _state.reset_thread()
    if _state.watcher is not None:
        _state.watcher.in_forked_child()


# what to wrap

def wrap_loaded(every=True):
    """Wraps what is loaded now. Unless ``every``, a module looked into before is looked into again only if it has gained or
    lost names since."""
    if _state.lint is None:
        return
    for name, module in list(sys.modules.items()):
        if module is not None and _holds_something_to_wrap(name) and (every or _looked_at.get(name) != _size(module)):
            wrap_module(module)
            _looked_at[name] = _size(module)
    _rebind_modules(every)


def _size(module):
    """Which module it is, and how many names it holds."""
    return id(module), len(getattr(module, "__dict__", None) or ())


def _holds_something_to_wrap(name):
    catalogue = _state.lint.catalogue
    return catalogue.watched_library(name) or name in catalogue.FILESYSTEMS or name in OTHERS


def wrap_module(module):
    for owner, attribute, watch in plan(module):
        _apply(owner, attribute, watch)
    if module.__name__ in _state.lint.catalogue.FILESYSTEMS:
        _watch_filesystems(module)


def plan(module):
    """``(owner, attribute, Watch)`` for everything to wrap in a loaded module, by the catalogue: its readers, its writers
    if it is compiled, its ``connect`` if it is a database driver, its openers, and the methods of its frame, reader and
    SQL classes."""
    catalogue = _state.lint.catalogue
    name, namespace = getattr(module, "__name__", ""), getattr(module, "__dict__", None)
    if not isinstance(namespace, dict):
        return
    names = list(namespace)
    yield from OTHERS.get(name, lambda module: ())(module)
    if not catalogue.watched_library(name):
        return
    for attribute, rule in catalogue.watched_names(name, names).items():
        yield module, attribute, _by_rule(name, attribute, rule)
    for attribute, (position, keyword, letters) in catalogue.opener_names(name, names).items():
        reads = f"{name}.{attribute}" in catalogue.DATA_OPENERS
        yield module, attribute, Watch(f"{name}.{attribute}", catalogue.WRITE, "open-write-mode", judges.opener(position, keyword, letters, reads))
    for cls in _classes(namespace, catalogue.FRAME_CLASSES.get(name, ())):
        for attribute in catalogue.frame_writer_names(dir(cls)):
            rule = "always-writes" if attribute.startswith(catalogue.SINK_PREFIX) else "frame-write"
            yield cls, attribute, Watch(f"{name}.{cls.__name__}.{attribute}", catalogue.WRITE, rule, judges.destination, method=True)
    for cls in _classes(namespace, catalogue.READER_CLASSES.get(name, ())):
        for attribute in sorted(catalogue.READ_METHODS & set(dir(cls))):
            yield cls, attribute, Watch(f"{name}.{cls.__name__}.{attribute}", catalogue.READ, f"{name}-read", judges.source, method=True)
    if name in catalogue.SQL_RUNNERS:
        for attribute in sorted(catalogue.SQL_METHODS & set(names)):
            yield module, attribute, Watch(f"{name}.{attribute}", catalogue.SQL, "file-sql", judges.sql, as_caller=True)
        for cls in _classes(namespace, catalogue.SQL_RUNNERS[name]):
            for attribute in sorted(catalogue.SQL_METHODS & set(dir(cls))):
                yield cls, attribute, Watch(f"{name}.{cls.__name__}.{attribute}", catalogue.SQL, "file-sql", judges.sql, method=True, as_caller=True)


def _by_rule(module, attribute, rule):
    """How a function or class the catalogue's rule names is watched: a reader by what it reads from, a writer by where it
    writes, a driver's ``connect`` by what it connects to."""
    catalogue, call = _state.lint.catalogue, f"{module}.{attribute}"
    if rule.code == catalogue.READ:
        return Watch(call, rule.code, rule.name, judges.source)
    if rule.code == catalogue.WRITE:
        return Watch(call, rule.code, rule.name, judges.destination)
    # SQLite says which files its SQL attaches only if asked, connection by connection
    return Watch(call, rule.code, rule.name, judges.connection(module), after=_authorize if module == "sqlite3" else None)


def _classes(namespace, names):
    return [namespace[name] for name in names if isinstance(namespace.get(name), type)]


def _child_processes(module):
    """``_posixsubprocess.fork_exec``: how Python starts a process when it raises no event for it."""
    yield module, "fork_exec", Watch("a child process", _state.lint.PROCESS, "subprocess", _started_unreported)


def _started_unreported(args, kwargs, parameters=None):
    """A process started by ``fork_exec`` that no event of Python's reports: one ``subprocess`` starts is reported by
    ``subprocess``'s own event, so only another caller's is new (``multiprocessing`` starting a worker afresh)."""
    caller = sys._getframe(2)  # this judge, the wrapper, then whoever called fork_exec
    if caller.f_code.co_filename == getattr(sys.modules.get("subprocess"), "__file__", None):
        return None
    return judges.always(judges.child_process)(args, kwargs)


def _other_interpreters(module):
    """Python's hook for what code does is each interpreter's own: code run in another interpreter of the process is seen
    by nothing, so making one and running code in one are themselves what is reported."""
    for function in sorted({"create", "exec", "call", "run_string", "run_func"} & set(vars(module))):
        yield module, function, Watch(f"{module.__name__}.{function}", _state.lint.DYNAMIC, "dynamic-code",
                                      judges.always(judges.another_interpreter))


def _cffi(module):
    """``cffi``'s way of loading a native library, which raises no event (``ctypes`` does)."""
    if isinstance(getattr(module, "FFI", None), type):
        yield module.FFI, "dlopen", Watch("cffi.FFI.dlopen", _state.lint.DYNAMIC, "native-code", judges.always(judges.native_library),
                                          method=True, direct="cffi")


#: Modules outside the catalogue's libraries that hold something to wrap: each gives its ``(owner, attribute, Watch)``.
#: To watch a function the catalogue cannot describe, add its module here.
OTHERS = {"_posixsubprocess": _child_processes, "_interpreters": _other_interpreters, "_xxsubinterpreters": _other_interpreters,
          "cffi.api": _cffi}


# how it is wrapped

def _apply(owner, attribute, watch):
    """Wraps ``owner.attribute``, or notes why it could not be (``UNWATCHED``)."""
    original = vars(owner).get(attribute) if isinstance(owner, type) else None
    original = getattr(owner, attribute, None) if original is None else original
    if original is None or isinstance(original, types.ModuleType):
        return  # nothing there, or a module that happens to be named like a reader
    if getattr(original.__func__ if isinstance(original, classmethod) else original, WATCHED, False):
        _call_it_by_the_shorter(original, watch.call)  # wrapped already, where another module holds it
        return
    try:
        if isinstance(original, type):
            _watch_class(owner, attribute, original, watch)
        elif isinstance(original, classmethod):
            setattr(owner, attribute, classmethod(watched(original.__func__, _as_method(watch))))
            _places.append((owner, attribute, original, watch.call))
        elif isinstance(original, staticmethod) or not callable(original):
            UNWATCHED[watch.call] = "not a plain function"
        else:
            known = _replaced.get(id(original))
            wrapper = known[1] if known is not None else watched(original, watch)
            _call_it_by_the_shorter(wrapper, watch.call)
            setattr(owner, attribute, wrapper)
            _places.append((owner, attribute, original, watch.call))
            if not watch.method:
                _replaced[id(original)] = (original, wrapper)
    except (TypeError, AttributeError) as e:
        UNWATCHED[watch.call] = f"{type(e).__name__}: {e}"


def _call_it_by_the_shorter(wrapper, call):
    """A function many modules hold is called, in findings, by the name nearest the top of its library: the one a job
    most likely wrote."""
    shown = _shown.get(id(wrapper))
    if shown is not None and call.count(".") < shown[0].count("."):
        shown[0] = call


def original_of(wrapper):
    """What a wrapper wraps; ``None`` for anything that is no wrapper."""
    return _originals.get(id(wrapper))


def put_back():
    """The calls whose wrapper is no longer where it was put because the original is there again: something took the
    watch off them."""
    return sorted({call for owner, attribute, original, call in _places if _held(owner, attribute) is original})


def _held(owner, attribute):
    return vars(owner).get(attribute) if isinstance(owner, type) else getattr(owner, attribute, None)


def watched(original, watch):
    """``original`` wrapped: a call of it is first judged, and what the judge says it is about to do is accounted for by
    the watcher, which may refuse it. Without a watcher it is the original."""
    parameters = _parameters(original, watch.method)
    shown = [watch.call]

    def call(args, kwargs):
        if not watch.as_caller:
            return original(*args, **kwargs)
        caller = sys._getframe(2)
        scope = dict(caller.f_locals)
        scope[_CALL] = (original, args, kwargs)
        return eval(_CALL_IT, caller.f_globals, scope)  # noqa: S307 - the text is this module's own, never the job's

    def wrapper(*args, **kwargs):
        watcher, accounted = _state.watcher, False
        if watcher is not None and not placing.quiet():
            reached = watch.judge(args[1:] if watch.method else args, kwargs, parameters)
            accounted = reached is not None and watcher.saw(Seen(reached.code or watch.code, reached.rule or watch.rule, shown[0],
                                                                reached.did, reached.target, reached.paths, watch.direct))
        if accounted:
            # what it opens on the way is the same read or write; what the job's functions it runs do is not (placing.quiet)
            with _state.inside(sys._getframe()):
                result = call(args, kwargs)
        else:
            result = call(args, kwargs)
        return watch.after(result) if watch.after is not None else result

    _look_like(wrapper, original)
    _originals[id(wrapper)] = original
    _shown[id(wrapper)] = shown
    _own.update(id(cell) for cell in wrapper.__closure__ or ())
    _own.update(id(cell) for cell in call.__closure__ or ())
    return wrapper


def _look_like(wrapper, original):
    """Gives a wrapper its original's name, documentation and signature, and the mark of a wrapper; not the original."""
    for attribute in ("__module__", "__name__", "__qualname__", "__doc__"):
        try:
            setattr(wrapper, attribute, getattr(original, attribute))
        except (AttributeError, TypeError):
            pass
    try:
        wrapper.__signature__ = inspect.signature(original)
    except (TypeError, ValueError):
        pass  # compiled, with no signature Python can read: the wrapper's own says it takes anything
    setattr(wrapper, WATCHED, True)


_CALL = "__invaract_call__"
_CALL_IT = compile(f"{_CALL}[0](*{_CALL}[1], **{_CALL}[2])", "<invaract strict mode>", "eval")


def _parameters(function, method):
    """The names of a function's positional parameters, in order (without ``self``); ``None`` when Python cannot say."""
    try:
        names = [p.name for p in inspect.signature(function).parameters.values()
                 if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    except (TypeError, ValueError):
        return None
    return names[1:] if method else names


def _watch_class(module, attribute, cls, watch):
    """A class whose construction reads or writes: its ``__init__`` is wrapped where Python lets the class be changed;
    else a subclass that watches its construction takes its place in the module."""
    if "__init__" in vars(cls):
        try:
            original = cls.__init__
            cls.__init__ = watched(original, _as_method(watch))
            setattr(cls, WATCHED, True)
            _places.append((cls, "__init__", original, watch.call))
            return
        except TypeError:
            pass  # a compiled class: Python does not let it be changed
    parameters = _parameters(cls, method=False)
    plain = cls.__new__ is object.__new__

    def __new__(new_cls, *args, **kwargs):
        watcher = _state.watcher
        if watcher is not None and not placing.quiet():
            reached = watch.judge(args, kwargs, parameters)
            if reached is not None:
                watcher.saw(Seen(reached.code or watch.code, reached.rule or watch.rule, watch.call, reached.did, reached.target, reached.paths))
        return cls.__new__(new_cls) if plain else cls.__new__(new_cls, *args, **kwargs)

    setattr(module, attribute, _stand_in(cls, {"__new__": __new__}))


def _as_method(watch):
    return dataclasses.replace(watch, method=True)


def _stand_in(cls, members):
    """A subclass of a compiled class that takes its place, with ``members`` added: to ``isinstance`` and ``issubclass``
    it is the class it stands in for."""
    class Same(type(cls)):
        def __instancecheck__(self, instance):
            return isinstance(instance, cls)

        def __subclasscheck__(self, subclass):
            return issubclass(subclass, cls)

    return Same(cls.__name__, (cls,), {"__module__": cls.__module__, "__qualname__": cls.__qualname__, "__doc__": cls.__doc__,
                                        WATCHED: True, **members})


def _watch_filesystems(module):
    """Every filesystem class of a module (pyarrow's) replaced by a subclass whose reading and writing methods are watched.
    A file on the local filesystem is judged like any other; one on a remote filesystem is never scratch."""
    catalogue, name = _state.lint.catalogue, module.__name__
    for attribute, cls in list(vars(module).items()):
        if not isinstance(cls, type) or not attribute.endswith("FileSystem") or attribute.startswith("_") or getattr(cls, WATCHED, False):
            continue
        local = attribute == "LocalFileSystem"
        members = {}
        for method in sorted((catalogue.FILESYSTEM_READS | catalogue.FILESYSTEM_WRITES) & set(dir(cls))):
            reads = method in catalogue.FILESYSTEM_READS
            watch = Watch(f"{name}.{attribute}.{method}", catalogue.READ if reads else catalogue.WRITE,
                          "pyarrow-read" if reads else "always-writes", _filesystem_judge(method, reads, local), method=True,
                          after=_remember_stream if method.startswith("open_") else None)
            members[method] = watched(getattr(cls, method), watch)
        if "from_uri" in dir(cls):
            members["from_uri"] = staticmethod(_from_uri(module, cls, f"{name}.{attribute}.from_uri"))
        try:
            setattr(module, attribute, _stand_in(cls, members))
        except TypeError as e:
            UNWATCHED[f"{name}.{attribute}"] = f"{type(e).__name__}: {e}"


def _filesystem_judge(method, reads, local):
    verb = {"open_input_stream": "read", "open_input_file": "read", "open_output_stream": "wrote", "open_append_stream": "appended to",
            "copy_file": "copied a file to", "move": "moved a file to"}.get(method, "deleted")

    def judge(args, kwargs, parameters=None):
        paths = [p for p in list(args[:2]) + [kwargs.get(k) for k in ("path", "src", "dest")] if isinstance(p, str)]
        if not paths:
            return None
        return judges.Reached(f"{verb} {paths[-1]}", paths[-1], tuple(paths) if local else ())
    return judge


def _remember_stream(stream):
    try:
        _state.streams.add(stream)
    except TypeError:
        pass
    return stream


def _from_uri(module, cls, call):
    """``FileSystem.from_uri``: a local address gives the watched local filesystem; any other gives a filesystem made by
    compiled code, whose reads and writes cannot be watched, so reaching it is itself what is reported."""
    lint = _state.lint

    def judge(args, kwargs, parameters=None):
        uri = args[0] if args else kwargs.get("uri")
        if not isinstance(uri, str) or "://" not in uri or uri.startswith("file:"):
            return None
        return judges.Reached(f"opened the filesystem at {uri}, whose reads and writes are not watched from here", uri)

    def local_is_watched(result):
        filesystem, path = result
        stand_in = getattr(module, "LocalFileSystem", None)
        if type(filesystem).__name__ == "LocalFileSystem" and getattr(stand_in, WATCHED, False):
            return stand_in(), path
        return result

    return watched(cls.from_uri, Watch(call, lint.CONNECT, "storage-client", judge, after=local_is_watched))


def _authorize(connection):
    """A SQLite connection made while a run is watched reports each database file its SQL attaches (``ATTACH``, ``VACUUM
    INTO``), through SQLite's own authorizer, which is asked before the statement runs."""
    if _state.watcher is not None:
        try:
            connection.set_authorizer(_attached)
        except Exception:  # noqa: BLE001 - a connection that takes no authorizer is watched by its file alone
            pass
    return connection


def _attached(action, first, second, database, source):
    import sqlite3
    watcher = _state.watcher
    if action == sqlite3.SQLITE_ATTACH and watcher is not None and isinstance(first, str) and not events.in_memory(first):
        try:
            watcher.saw(Seen(_state.lint.SQL, "file-sql", "sqlite3 ATTACH", f"ran SQL that attached the database file {first}", first, (first,)))
        except (ContractViolation, CheckNotRun):
            return sqlite3.SQLITE_DENY  # the refusal is kept by the run; here the statement is stopped
    return sqlite3.SQLITE_OK


# giving the wrapper to whoever holds the original

def _rebind_modules(every=True):
    """Gives every module that holds a wrapped function under a name of its own (``from pyarrow.parquet import
    write_table``, a library's own re-export) the wrapper in its place. Unless ``every``, a module searched before is
    searched again only if something has been wrapped since or it has gained or lost names: once a function is wrapped,
    whoever imports it gets the wrapper."""
    global _searched_for
    if not _replaced:
        return
    every = every or _searched_for != len(_replaced)
    _searched_for = len(_replaced)
    for name, module in list(sys.modules.items()):
        namespace = getattr(module, "__dict__", None)
        if isinstance(namespace, dict) and namespace is not globals() and (every or _searched.get(name) != _size(module)):
            _swap_in(namespace)
            _searched[name] = _size(module)


def _swap_in(holder):
    """Replaces, in a dict or a list, every wrapped original by its wrapper."""
    if _replaced.keys().isdisjoint(map(id, list(holder.values()) if isinstance(holder, dict) else holder)):
        return  # nearly always, and this is asked of every module over and over as a library is imported
    for key, value in list(holder.items()) if isinstance(holder, dict) else list(enumerate(holder)):
        replaced = _replaced.get(id(value))
        if replaced is not None and replaced[0] is value:
            holder[key] = replaced[1]


def rebind_everywhere():
    """Gives the wrapper to whatever else holds a wrapped original from before it was wrapped: a table of writers, a
    default argument, a closure. Done when a run opens, so a reference a job took before it imported the package does not
    lead around the watch."""
    originals = [original for original, _ in _replaced.values()]
    if not originals:
        return
    for holder in gc.get_referrers(*originals):
        if holder is _replaced or holder is _originals or id(holder) in _own:
            continue  # the wrappers' own way to their originals
        if isinstance(holder, (dict, list)):
            _swap_in(holder)
        elif isinstance(holder, types.CellType):
            replaced = _replaced.get(id(holder.cell_contents))
            if replaced is not None:
                holder.cell_contents = replaced[1]
        elif isinstance(holder, tuple):
            _swap_in_defaults(holder)
    # a class may have kept an attribute it looked up before
    getattr(sys, "_clear_internal_caches", getattr(sys, "_clear_type_cache", lambda: None))()


def _swap_in_defaults(defaults):
    """A function whose default arguments hold a wrapped original is given defaults that hold its wrapper."""
    swapped = tuple(_replaced[id(v)][1] if id(v) in _replaced and _replaced[id(v)][0] is v else v for v in defaults)
    for function in gc.get_referrers(defaults):
        if isinstance(function, types.FunctionType) and function.__defaults__ is defaults:
            function.__defaults__ = swapped


# wrapping a library as it is imported

class WrapOnImport(importlib.abc.MetaPathFinder):
    """Wraps a watched library's module when it has been imported: it finds the module as Python would have, and has its
    loader wrap it once it has run."""

    _finding = threading.local()

    def find_spec(self, fullname, path, target=None):
        if _state.lint is None or not _holds_something_to_wrap(fullname) or getattr(self._finding, "busy", False):
            return None
        self._finding.busy = True
        try:
            spec = importlib.util.find_spec(fullname)
        except (ImportError, ValueError, AttributeError):
            return None
        finally:
            self._finding.busy = False
        if spec is None or spec.loader is None or not hasattr(spec.loader, "exec_module"):
            return None
        spec.loader = WrapAfterLoad(spec.loader)
        return spec


class WrapAfterLoad(importlib.abc.Loader):
    def __init__(self, loader):
        self._loader = loader

    def create_module(self, spec):
        return self._loader.create_module(spec)

    def exec_module(self, module):
        """Runs the module, then wraps it. One import of a library loads hundreds of its modules, each inside the last, and no
        code of the job's runs until the first of them returns: so each module wraps only itself, and what they did to each
        other is seen to once, by the outermost."""
        outermost = not getattr(_importing, "library", False)
        _importing.library = True
        try:
            self._loader.exec_module(module)
            # the module is left as any other import leaves it: found and loaded by its own loader
            spec = getattr(module, "__spec__", None)
            if spec is not None and spec.loader is self:
                spec.loader = self._loader
            if getattr(module, "__loader__", None) is self:
                module.__loader__ = self._loader
            _noting_a_failure(module, _wrap_loading)
        finally:
            if outermost:
                _importing.library = False
                _noting_a_failure(module, lambda module: wrap_loaded(every=False))

    def __getattr__(self, name):
        return getattr(self._loader, name)


#: Whether this thread is importing a watched library (``WrapAfterLoad.exec_module``).
_importing = threading.local()


def _wrap_loading(module):
    wrap_module(module)
    _looked_at[module.__name__] = _size(module)


def _noting_a_failure(module, wrap):
    """An import must not fail on the watch: the gap is listed instead."""
    try:
        wrap(module)
    except Exception as e:  # noqa: BLE001
        UNWATCHED[getattr(module, "__name__", "?")] = f"{type(e).__name__}: {e}"
