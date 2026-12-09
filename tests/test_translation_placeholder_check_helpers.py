# tests/test_translation_placeholder_check_helpers.py
"""Branches of two AST helpers that the translation tree does not reach.

Running the checker over the shipped translations enters
``_enclosing_function`` and ``_apply_ann_assign_to_keys`` only on their
found-it paths. These cases pin the other branches: a call at module scope,
a call inside ``async def``, a bare annotated declaration, an annotated
assignment to another name or to an attribute and a dynamic annotated value.
"""

from __future__ import annotations

import ast

from script import translation_placeholder_check as check


def _call(tree: ast.Module) -> ast.Call:
    return next(node for node in ast.walk(tree) if isinstance(node, ast.Call))


def _ann(source: str) -> ast.AnnAssign:
    stmt = ast.parse(source).body[0]
    assert isinstance(stmt, ast.AnnAssign)
    return stmt


def test_enclosing_function_is_none_at_module_scope() -> None:
    tree = ast.parse("f(x)\n")
    assert check._enclosing_function(tree, _call(tree)) is None


def test_enclosing_function_finds_async_def() -> None:
    tree = ast.parse("async def outer():\n    if True:\n        f(x)\n")
    found = check._enclosing_function(tree, _call(tree))
    assert isinstance(found, ast.AsyncFunctionDef)
    assert found.name == "outer"


def test_enclosing_function_returns_the_nearest() -> None:
    tree = ast.parse("def outer():\n    def inner():\n        f(x)\n")
    found = check._enclosing_function(tree, _call(tree))
    assert isinstance(found, ast.FunctionDef)
    assert found.name == "inner"


def test_bare_annotated_declaration_adds_no_keys() -> None:
    assert check._apply_ann_assign_to_keys(_ann("ph: dict[str, str]\n"), "ph") is None


def test_annotated_assignment_to_another_name_is_ignored() -> None:
    stmt = _ann('other: dict[str, str] = {"a": "1"}\n')
    assert check._apply_ann_assign_to_keys(stmt, "ph") is None


def test_annotated_assignment_to_an_attribute_is_ignored() -> None:
    """The only caller never passes this; the helper still answers ``None``."""
    stmt = _ann('self.ph: dict[str, str] = {"a": "1"}\n')
    assert check._apply_ann_assign_to_keys(stmt, "ph") is None


def test_dynamic_annotated_value_is_drift() -> None:
    stmt = _ann("ph: dict[str, str] = build()\n")
    assert check._apply_ann_assign_to_keys(stmt, "ph") is check._DRIFT_SENTINEL


def test_literal_annotated_value_yields_its_keys() -> None:
    stmt = _ann('ph: dict[str, str] = {"a": "1", "b": "2"}\n')
    assert check._apply_ann_assign_to_keys(stmt, "ph") == {"a", "b"}
