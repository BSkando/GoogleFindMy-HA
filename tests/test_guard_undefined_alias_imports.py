# tests/test_guard_undefined_alias_imports.py
"""The integration never uses the deprecated ``UNDEFINED`` aliases on a modern core.

Home Assistant 2026.12 replaced ``UNDEFINED`` / ``UndefinedType`` in
``homeassistant.helpers.typing`` with the ``Undefined`` sentinel and turned the
old names into deprecated aliases (``DeprecatedAlias(..., "2027.12")``).  Every
import of them from a custom integration is logged, and from 2027.12 it raises
``ImportError``.

``config_flow.py`` only needs the sentinel for ``_FallbackConfigSubentryFlow``,
which exists solely in the ``except ImportError`` branch taken by cores without
``ConfigSubentryFlow``.  Importing the aliases next to ``ConfigSubentryFlow`` in
the ``try`` body is therefore unused on a modern core, logs two warnings at every
start from 2026.12, and from 2027.12 would push a modern core onto the legacy
fallback path.  This guard keeps every use of the aliases inside an
``except ImportError`` handler, in every module of the integration.

What counts as a use:

- ``from homeassistant.helpers.typing import UNDEFINED`` (or ``UndefinedType``);
- an attribute ``.UNDEFINED`` / ``.UndefinedType`` on a name bound by
  ``import homeassistant.helpers.typing as x`` or
  ``from homeassistant.helpers import typing [as x]``;
- the attribute chain ``homeassistant.helpers.typing.UNDEFINED`` after a plain
  ``import homeassistant.helpers.typing``.

What counts as guarded: the use sits in the body of an ``except`` handler whose
type is ``ImportError`` or a tuple that contains it. A bare ``except:`` or
``except Exception:`` does not count, because it would hide unrelated errors on
the fallback path as well. ``getattr`` with a string is out of scope.

The effect on the installed core is checked by
``tests/test_config_flow_undefined_alias_runtime.py``.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_PACKAGE = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"
_TYPING_MODULE = "homeassistant.helpers.typing"
_DEPRECATED_ALIASES = frozenset({"UNDEFINED", "UndefinedType"})


def _catches_import_error(handler: ast.ExceptHandler) -> bool:
    """Return whether ``handler`` names ``ImportError`` (alone or in a tuple)."""
    kinds = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    return any(
        (isinstance(kind, ast.Name) and kind.id == "ImportError")
        or (
            isinstance(kind, ast.Attribute)
            and kind.attr == "ImportError"
            and isinstance(kind.value, ast.Name)
            and kind.value.id == "builtins"
        )
        for kind in kinds
        if kind is not None
    )


def _guarded_nodes(tree: ast.AST) -> set[int]:
    """Return the ids of all nodes inside the body of an ``except ImportError``."""
    guarded: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ExceptHandler) and _catches_import_error(node):
            for statement in node.body:
                guarded.update(id(child) for child in ast.walk(statement))
    return guarded


def _module_aliases(tree: ast.AST) -> tuple[set[str], bool]:
    """Return local names bound to the typing module and whether it is imported plainly."""
    names: set[str] = set()
    plain = False
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == _TYPING_MODULE:
                    if alias.asname:
                        names.add(alias.asname)
                    else:
                        plain = True
        elif (
            isinstance(node, ast.ImportFrom) and node.module == "homeassistant.helpers"
        ):
            for alias in node.names:
                if alias.name == "typing":
                    names.add(alias.asname or "typing")
    return names, plain


def _dotted(node: ast.expr) -> str | None:
    """Return ``a.b.c`` for a chain of attributes on a name, else ``None``."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    return ".".join(reversed(parts))


def _unguarded_alias_uses(tree: ast.AST) -> list[int]:
    """Return the lines that use a deprecated alias outside ``except ImportError``."""
    guarded = _guarded_nodes(tree)
    module_names, plain_import = _module_aliases(tree)
    offenders: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            used = node.module == _TYPING_MODULE and any(
                alias.name in _DEPRECATED_ALIASES for alias in node.names
            )
        elif isinstance(node, ast.Attribute) and node.attr in _DEPRECATED_ALIASES:
            used = (
                isinstance(node.value, ast.Name) and node.value.id in module_names
            ) or (plain_import and _dotted(node.value) == _TYPING_MODULE)
        else:
            used = False
        if used and id(node) not in guarded:
            offenders.append(node.lineno)
    return sorted(offenders)


_REJECTED = {
    "import_in_try_body": (
        "try:\n"
        "    from homeassistant.helpers.typing import UNDEFINED, UndefinedType\n"
        "except ImportError:\n"
        "    from homeassistant.helpers.typing import UNDEFINED\n",
        [2],
    ),
    "import_in_except_exception": (
        "try:\n"
        "    import missing\n"
        "except Exception:\n"
        "    from homeassistant.helpers.typing import UNDEFINED\n",
        [4],
    ),
    "import_in_bare_except": (
        "try:\n"
        "    import missing\n"
        "except:\n"
        "    from homeassistant.helpers.typing import UndefinedType\n",
        [4],
    ),
    "from_helpers_import_typing": (
        "from homeassistant.helpers import typing\n\nVALUE = typing.UNDEFINED\n",
        [3],
    ),
    "import_typing_as_alias": (
        "import homeassistant.helpers.typing as t\n"
        "\n"
        "def f(x: t.UndefinedType) -> None: ...\n",
        [3],
    ),
    "plain_import_attribute_chain": (
        "import homeassistant.helpers.typing\n"
        "\n"
        "VALUE = homeassistant.helpers.typing.UNDEFINED\n",
        [3],
    ),
}

_ACCEPTED = {
    "tuple_with_import_error": (
        "try:\n"
        "    import missing\n"
        "except (ImportError, AttributeError):\n"
        "    from homeassistant.helpers.typing import UNDEFINED\n"
    ),
    "nested_fallback_like_config_flow": (
        "try:\n"
        "    from homeassistant.config_entries import ConfigSubentryFlow\n"
        "except ImportError:\n"
        "    try:\n"
        "        from homeassistant.helpers.typing import UNDEFINED, UndefinedType\n"
        "    except ImportError:\n"
        "        UNDEFINED = object()\n"
    ),
    "stdlib_typing_is_not_the_core_module": (
        "import typing\n\nVALUE = typing.UNDEFINED\n"
    ),
}


@pytest.mark.parametrize(
    ("source", "lines"), list(_REJECTED.values()), ids=list(_REJECTED)
)
def test_guard_rejects_unguarded_alias_use(source: str, lines: list[int]) -> None:
    """Every shape the guard exists to reject is reported, so it cannot pass vacuously."""
    assert _unguarded_alias_uses(ast.parse(source)) == lines


@pytest.mark.parametrize("source", list(_ACCEPTED.values()), ids=list(_ACCEPTED))
def test_guard_accepts_guarded_or_unrelated_use(source: str) -> None:
    """Uses inside ``except ImportError`` and unrelated ``typing`` modules pass."""
    assert _unguarded_alias_uses(ast.parse(source)) == []


def test_integration_uses_undefined_aliases_only_in_import_error_fallbacks() -> None:
    """No module of the integration uses the deprecated aliases outside a fallback."""
    modules = sorted(_PACKAGE.rglob("*.py"))
    assert modules, _PACKAGE
    offenders = {
        str(path.relative_to(_PACKAGE.parents[1])): lines
        for path in modules
        if (lines := _unguarded_alias_uses(ast.parse(path.read_text(encoding="utf-8"))))
    }
    assert offenders == {}
