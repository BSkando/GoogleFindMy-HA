# tests/test_guard_undefined_alias_imports.py
"""The integration uses the deprecated ``UNDEFINED`` aliases only inside ``except ImportError``.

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
- an attribute ``.UNDEFINED`` / ``.UndefinedType`` whose base resolves to
  ``homeassistant.helpers.typing`` through any ``import`` or ``from ... import``
  binding in the module, for example ``import homeassistant.helpers.typing as t``
  with ``t.UNDEFINED``, ``from homeassistant import helpers`` with
  ``helpers.typing.UNDEFINED``, or ``import homeassistant.const`` with
  ``homeassistant.helpers.typing.UNDEFINED``.

What counts as guarded: the use sits in the body of an ``except`` handler whose
type is ``ImportError`` or a tuple that contains it. A bare ``except:`` or
``except Exception:`` does not count, because it would hide unrelated errors on
the fallback path as well. The guard checks the handler type only, not whether
the matching ``try`` body can fail on a supported core.

Not seen by this guard: ``getattr`` with a string, ``importlib.import_module``
or ``__import__`` calls, names inside string annotations, and
``from homeassistant.helpers.typing import *`` (the last one is rejected by
ruff ``F403``).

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


def _module_bindings(tree: ast.AST) -> dict[str, set[str]]:
    """Map every local name bound by an import to all dotted paths it may refer to.

    A later binding of the same name never replaces an earlier one, so a
    ``try``/``except ImportError`` pair that binds one name twice keeps both.
    """
    bindings: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname:
                    bindings.setdefault(alias.asname, set()).add(alias.name)
                else:
                    head = alias.name.partition(".")[0]
                    bindings.setdefault(head, set()).add(head)
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            for alias in node.names:
                bindings.setdefault(alias.asname or alias.name, set()).add(
                    f"{node.module}.{alias.name}"
                )
    return bindings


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


def _resolves_to_typing_module(node: ast.expr, bindings: dict[str, set[str]]) -> bool:
    """Return whether any binding makes ``node`` name ``homeassistant.helpers.typing``."""
    dotted = _dotted(node)
    if dotted is None:
        return False
    head, _, rest = dotted.partition(".")
    return any(
        (f"{target}.{rest}" if rest else target) == _TYPING_MODULE
        for target in bindings.get(head, ())
    )


def _unguarded_alias_uses(tree: ast.AST) -> list[int]:
    """Return the lines that use a deprecated alias outside ``except ImportError``."""
    guarded = _guarded_nodes(tree)
    bindings = _module_bindings(tree)
    offenders: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            used = node.module == _TYPING_MODULE and any(
                alias.name in _DEPRECATED_ALIASES for alias in node.names
            )
        elif isinstance(node, ast.Attribute) and node.attr in _DEPRECATED_ALIASES:
            used = _resolves_to_typing_module(node.value, bindings)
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
    "parent_package_alias": (
        "import homeassistant.helpers as h\n\nVALUE = h.typing.UNDEFINED\n",
        [3],
    ),
    "from_homeassistant_import_helpers": (
        "from homeassistant import helpers\n\nVALUE = helpers.typing.UNDEFINED\n",
        [3],
    ),
    "root_package_alias": (
        "import homeassistant as ha\n\nKIND = ha.helpers.typing.UndefinedType\n",
        [3],
    ),
    "same_name_bound_twice": (
        "try:\n"
        "    import homeassistant.helpers.typing as t\n"
        "except ImportError:\n"
        "    import missing as t\n"
        "\n"
        "KIND = t.UndefinedType\n",
        [6],
    ),
    "same_name_bound_twice_reversed": (
        "try:\n"
        "    import missing as t\n"
        "except ImportError:\n"
        "    import homeassistant.helpers.typing as t\n"
        "\n"
        "VALUE = t.UNDEFINED\n",
        [6],
    ),
    "other_submodule_binds_root": (
        "import homeassistant.const\n\nVALUE = homeassistant.helpers.typing.UNDEFINED\n",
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
    "other_core_module_attribute": (
        "import homeassistant.helpers.entity as entity\n\nVALUE = entity.UNDEFINED\n"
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
