# tests/test_guard_sys_modules_deletion.py
"""Guard against deleting ``sys.modules`` entries by hand in tests.

A fixture that imports integration modules freshly and removes the new keys
with ``del sys.modules[name]`` after ``yield`` leaves them in place whenever
setup fails before ``yield``: the import or a binding check raises, the code
after ``yield`` never runs, and modules bound to the real Home Assistant
modules stay in ``sys.modules`` for every later test. Hand every new key to
``monkeypatch`` instead (``monkeypatch.setitem(sys.modules, name,
sys.modules.pop(name))`` in a ``finally`` block, or ``monkeypatch.delitem``);
``monkeypatch`` undoes it on teardown, also after a failed setup.

Seen, anywhere in a file (module level, functions, fixtures, methods, nested
functions, lambdas):

* ``del <table>[...]``, also as one target of several in one ``del`` and
  inside a parenthesized or bracketed target list;
* calls of ``__delitem__``, ``popitem`` and ``clear`` on the table;
* ``<table>`` is ``sys.modules`` or an alias from ``import sys as <name>``,
  ``from sys import modules [as <name>]`` or a plain ``<name> = sys.modules``,
  wherever in the file the alias is bound.

Not seen: ``pop`` with or without a used result (most such calls are
legitimate), indirect access (``getattr(sys, "modules")``, ``vars(sys)``,
``operator.delitem``, ``dict.__delitem__(sys.modules, ...)``), other alias
forms (``s = sys``, walrus, annotated or tuple assignment) and text inside
strings or comments. An alias counts for the whole file, regardless of scope;
the name ``sys`` counts as the module even where a parameter shadows it, and a
deletion inside a decorator is reported under the decorated function.

The one allowed deleter is the swap to the real Home Assistant modules in
``tests/conftest.py``; ``ALLOWED_DELETERS`` names it with its reason.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path

_DELETING_CALLS = frozenset({"__delitem__", "popitem", "clear"})

ALLOWED_DELETERS: dict[tuple[str, str], str] = {
    ("tests/conftest.py", "use_real_homeassistant_modules"): (
        "The fixture is the swap itself: it removes every homeassistant* key so the "
        "real package can be imported and puts the saved stub modules back with "
        "sys.modules.update in its finally block."
    ),
}


class _Aliases:
    """Names that refer to ``sys`` or to ``sys.modules`` in one file."""

    def __init__(self, tree: ast.Module) -> None:
        self.sys_names = {"sys"}
        self.modules_names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "sys":
                        self.sys_names.add(alias.asname or "sys")
            elif isinstance(node, ast.ImportFrom) and node.module == "sys":
                for alias in node.names:
                    if alias.name == "modules":
                        self.modules_names.add(alias.asname or "modules")
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and self.is_modules(node.value):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        self.modules_names.add(target.id)

    def is_modules(self, node: ast.expr) -> bool:
        if isinstance(node, ast.Name):
            return node.id in self.modules_names
        return (
            isinstance(node, ast.Attribute)
            and node.attr == "modules"
            and isinstance(node.value, ast.Name)
            and node.value.id in self.sys_names
        )


def _delete_targets(targets: list[ast.expr]) -> Iterator[ast.expr]:
    """Yield each target of a ``del``, also inside parentheses or brackets."""

    for target in targets:
        if isinstance(target, (ast.Tuple, ast.List)):
            yield from _delete_targets(target.elts)
        else:
            yield target


class _DeletionFinder(ast.NodeVisitor):
    """Collect ``(line, enclosing scope)`` for every deletion from the table."""

    def __init__(self, aliases: _Aliases) -> None:
        self._is_modules = aliases.is_modules
        self._scope: list[str] = []
        self.found: set[tuple[int, str]] = set()

    def _name(self) -> str:
        return ".".join(self._scope) or "<module>"

    def _visit_scope(
        self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef
    ) -> None:
        self._scope.append(node.name)
        self.generic_visit(node)
        self._scope.pop()

    visit_FunctionDef = _visit_scope
    visit_AsyncFunctionDef = _visit_scope
    visit_ClassDef = _visit_scope

    def visit_Delete(self, node: ast.Delete) -> None:
        for target in _delete_targets(node.targets):
            if isinstance(target, ast.Subscript) and self._is_modules(target.value):
                self.found.add((node.lineno, self._name()))
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        if (
            isinstance(func, ast.Attribute)
            and func.attr in _DELETING_CALLS
            and self._is_modules(func.value)
        ):
            self.found.add((node.lineno, self._name()))
        self.generic_visit(node)


def find_sys_modules_deletions(source: str) -> list[tuple[int, str]]:
    """Return ``(line, enclosing function)`` for each deletion from ``sys.modules``."""

    tree = ast.parse(source)
    finder = _DeletionFinder(_Aliases(tree))
    finder.visit(tree)
    return sorted(finder.found)


def _deletions_under_tests() -> list[tuple[str, int, str]]:
    tests_root = Path(__file__).parent
    return [
        (path.relative_to(tests_root.parent).as_posix(), line, name)
        for path in sorted(tests_root.rglob("*.py"))
        for line, name in find_sys_modules_deletions(path.read_text(encoding="utf-8"))
    ]


def test_no_test_file_deletes_from_sys_modules() -> None:
    """No test file removes a ``sys.modules`` entry outside the allowed deleter."""

    offenses = [
        f"{path}:{line} ({name})"
        for path, line, name in _deletions_under_tests()
        if (path, name) not in ALLOWED_DELETERS
    ]
    assert not offenses, (
        "Test files delete sys.modules entries by hand; code after `yield` does "
        "not run when setup fails. Wrap the import, the checks and the `yield` in "
        "`try` and hand every new key to monkeypatch in the `finally` block "
        "(monkeypatch.setitem(sys.modules, name, sys.modules.pop(name))):\n"
        + "\n".join(offenses)
    )


def test_every_allowed_deleter_still_deletes() -> None:
    """Each entry of ``ALLOWED_DELETERS`` still matches a deletion."""

    seen = {(path, name) for path, _line, name in _deletions_under_tests()}
    stale = sorted(
        f"{path}::{name}" for path, name in ALLOWED_DELETERS if (path, name) not in seen
    )
    assert not stale, "Allowed deleters without a deletion:\n" + "\n".join(stale)


_FORMS = [
    "import sys",  # 1
    "import sys as _s",  # 2
    "from sys import modules as mods",  # 3
    "table = sys.modules",  # 4
    'del sys.modules["custom_components.googlefindmy.button"]',  # 5
    "del _s.modules[key]",  # 6
    "del mods[key]",  # 7
    "del table[key]",  # 8
    "del other[key], sys.modules[key]",  # 9
    "sys.modules.__delitem__(key)",  # 10
    "sys.modules.popitem()",  # 11
    "sys.modules.clear()",  # 12
    "def gfmy(monkeypatch):",  # 13
    "    yield None",  # 14
    "    for name in names:",  # 15
    "        del sys.modules[name]",  # 16
    "async def cleanup():",  # 17
    "    import sys as inner",  # 18
    "    del inner.modules[key]",  # 19
    "class Holder:",  # 20
    "    def drop(self):",  # 21
    "        del sys.modules[key]",  # 22
    "reset = lambda: sys.modules.clear()",  # 23
    "del (sys.modules[key],)",  # 24
    "del [other[key], (sys.modules[a], table[b])]",  # 25
]


def test_detector_sees_every_deletion_form() -> None:
    """Positive control: each deletion form is reported on its line."""

    lines = [line for line, _name in find_sys_modules_deletions("\n".join(_FORMS))]
    assert lines == [5, 6, 7, 8, 9, 10, 11, 12, 16, 19, 22, 23, 24, 25]


def test_detector_names_the_enclosing_function() -> None:
    """The report names the function or method that deletes."""

    found = dict(find_sys_modules_deletions("\n".join(_FORMS)))
    assert found[16] == "gfmy"
    assert found[19] == "cleanup"
    assert found[22] == "Holder.drop"
    assert found[23] == "<module>"
    assert found[5] == "<module>"


def test_detector_ignores_other_tables_strings_and_registered_pops() -> None:
    """Negative control: registered pops, other tables and text stay allowed."""

    source = "\n".join(
        [
            "import sys",  # 1
            "value = sys.modules.pop(key)",  # 2
            "monkeypatch.setitem(sys.modules, key, sys.modules.pop(key))",  # 3
            "monkeypatch.delitem(sys.modules, key)",  # 4
            "sys.modules.pop(key, None)",  # 5
            "del sys.path[0]",  # 6
            "del other[key]",  # 7
            "modules = {}",  # 8
            "del modules[key]",  # 9
            "del sys.modules[__name__].helper",  # 10
            'text = f"del sys.modules[__name__].{name}"',  # 11
            "# del sys.modules[key]",  # 12
        ]
    )
    assert find_sys_modules_deletions(source) == []
