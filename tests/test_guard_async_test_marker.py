# tests/test_guard_async_test_marker.py
"""Guard requiring an explicit asyncio marker on every async test.

``tests/AGENTS.md`` (Async tests) mandates that coroutine tests carry
``@pytest.mark.asyncio`` (or a module-level ``pytestmark = pytest.mark.asyncio``).
The repository runs ``asyncio_mode = "auto"``, which still *collects* unmarked
``async def test_*`` functions, so the omission passes silently today and only
surfaces in review. This guard fails loudly instead, mirroring the sibling
``test_no_asyncio_run_in_tests`` guard: the legacy files below are frozen as a
documented backlog, and no new violations may be added outside the allowlist.

The converse is guarded too, without an allowlist: a plain ``def test_*`` must
not carry the marker, neither directly nor through a class or module
``pytestmark``. pytest-asyncio only warns about it, and the warning sat in the
CI summary of PR #1515 for two tests that ran synchronously under a module
marker.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

# Pre-existing files whose async tests rely solely on ``asyncio_mode = "auto"``
# without an explicit marker. Do not add new entries; mark new async tests
# instead. Shrinking this list (by adding markers) is always welcome.
LEGACY_ALLOWLIST: set[str] = {
    "tests/test_aas_token_retrieval.py",
    "tests/test_api_location_selection.py",
    "tests/test_coordinator_locate_basics.py",
    "tests/test_coordinator_polling_basics.py",
    "tests/test_coordinator_polling_branches.py",
    "tests/test_coordinator_snapshot.py",
    "tests/test_device_tracker.py",
    "tests/test_fcmpushclient_close_log_level.py",
    "tests/test_get_owner_key.py",
    "tests/test_last_seen_sensor_no_map_attributes.py",
    "tests/test_map_view_unique_id_resolution.py",
    "tests/test_nova_request.py",
    "tests/test_restart_required_issue.py",
    "tests/test_sensor_coverage_supplement.py",
    "tests/test_shared_key_retrieval.py",
}


def _references_asyncio_marker(node: ast.AST) -> bool:
    """Whether an expression refers to ``pytest.mark.asyncio``.

    Matches the precise ``.mark.asyncio`` attribute chain (covering the bare
    decorator, its call form, and list-valued ``pytestmark``) rather than any
    attribute named ``asyncio``, so an unrelated ``.asyncio`` symbol inside,
    say, a ``parametrize`` argument cannot mask an unmarked test.
    """

    for sub in ast.walk(node):
        if (
            isinstance(sub, ast.Attribute)
            and sub.attr == "asyncio"
            and isinstance(sub.value, ast.Attribute)
            and sub.value.attr == "mark"
        ):
            return True
    return False


def _has_module_asyncio_pytestmark(tree: ast.Module) -> bool:
    for stmt in tree.body:
        if not isinstance(stmt, ast.Assign):
            continue
        if any(
            isinstance(target, ast.Name) and target.id == "pytestmark"
            for target in stmt.targets
        ) and _references_asyncio_marker(stmt.value):
            return True
    return False


def _unmarked_async_tests(path: Path) -> list[tuple[int, str]]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    if _has_module_asyncio_pytestmark(tree):
        return []
    offenders: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.AsyncFunctionDef):
            continue
        if not node.name.startswith("test_"):
            continue
        if any(_references_asyncio_marker(deco) for deco in node.decorator_list):
            continue
        offenders.append((node.lineno, node.name))
    return offenders


def test_async_tests_declare_asyncio_marker() -> None:
    """Fail loudly if an async test lacks an explicit asyncio marker."""

    offenses: list[tuple[str, int, str]] = []
    tests_root = Path(__file__).parent
    # Anchor relative paths at the known ``tests/`` root instead of the volatile
    # process cwd, so the allowlist matches regardless of where pytest runs.
    repo_root = tests_root.parent
    for path in tests_root.rglob("*.py"):
        if path.name == Path(__file__).name:
            continue
        rel_path = path.relative_to(repo_root).as_posix()
        if rel_path in LEGACY_ALLOWLIST:
            continue
        for lineno, name in _unmarked_async_tests(path):
            offenses.append((rel_path, lineno, name))

    if offenses:
        lines = [
            f"File: {file}\nLine: {lineno}\nTest: {name}\n"
            for file, lineno, name in offenses
        ]
        message = (
            "ASYNC TEST CONTRACT VIOLATION DETECTED!\n"
            "------------------------------------------------------------\n"
            + "\n".join(lines)
            + "WHY THIS IS WRONG:\n"
            "tests/AGENTS.md requires every coroutine test to carry an explicit\n"
            "asyncio marker. asyncio_mode='auto' still collects unmarked tests, so\n"
            "the omission passes silently and only surfaces in review.\n\n"
            "HOW TO FIX:\n"
            "1. Add '@pytest.mark.asyncio' above the async test, or\n"
            "2. Add 'pytestmark = pytest.mark.asyncio' at module scope.\n"
            "------------------------------------------------------------\n"
        )
        pytest.fail(message)


def _is_asyncio_pytestmark(stmt: ast.stmt) -> bool:
    return (
        isinstance(stmt, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "pytestmark"
            for target in stmt.targets
        )
        and _references_asyncio_marker(stmt.value)
    )


def _sync_tests_under_asyncio_marker(path: Path) -> list[tuple[int, str]]:
    """Plain ``def test_*`` functions an asyncio marker reaches.

    The marker reaches a test from its own decorators, from a decorator or a
    ``pytestmark`` of an enclosing class, or from the module ``pytestmark``.
    """

    tree = ast.parse(path.read_text(encoding="utf-8"))
    offenders: list[tuple[int, str]] = []

    def _visit(body: list[ast.stmt], marked: bool) -> None:
        for node in body:
            if isinstance(node, ast.ClassDef):
                _visit(
                    node.body,
                    marked
                    or any(_references_asyncio_marker(d) for d in node.decorator_list)
                    or any(_is_asyncio_pytestmark(stmt) for stmt in node.body),
                )
            elif isinstance(node, ast.FunctionDef) and node.name.startswith("test"):
                if marked or any(
                    _references_asyncio_marker(d) for d in node.decorator_list
                ):
                    offenders.append((node.lineno, node.name))

    _visit(tree.body, any(_is_asyncio_pytestmark(stmt) for stmt in tree.body))
    return offenders


def test_sync_tests_carry_no_asyncio_marker() -> None:
    """Fail if an asyncio marker reaches a test that is not a coroutine."""

    tests_root = Path(__file__).parent
    repo_root = tests_root.parent
    offenses = [
        f"{path.relative_to(repo_root).as_posix()}:{lineno}: {name}"
        for path in sorted(tests_root.rglob("*.py"))
        for lineno, name in _sync_tests_under_asyncio_marker(path)
    ]
    assert not offenses, (
        "An asyncio marker reaches these synchronous tests; pytest-asyncio "
        "only warns. Make each one 'async def' (tests/AGENTS.md, Async tests), "
        "or move a test that must stay synchronous out of the marker's reach:\n"
        + "\n".join(offenses)
    )


def test_the_converse_guard_sees_every_way_the_marker_reaches(
    tmp_path: Path,
) -> None:
    """Decorator, class marker and module marker each count; coroutines do not."""

    direct = tmp_path / "test_direct.py"
    direct.write_text(
        "import pytest\n\n@pytest.mark.asyncio\ndef test_a():\n    pass\n",
        encoding="utf-8",
    )
    in_class = tmp_path / "test_in_class.py"
    in_class.write_text(
        "import pytest\n\nclass TestX:\n    pytestmark = pytest.mark.asyncio\n\n"
        "    def test_b(self):\n        pass\n\n"
        "    async def test_c(self):\n        pass\n",
        encoding="utf-8",
    )
    module = tmp_path / "test_module.py"
    module.write_text(
        "import pytest\n\npytestmark = [pytest.mark.asyncio]\n\n"
        "def test_d():\n    pass\n\nasync def test_e():\n    pass\n\n"
        "def helper():\n    pass\n",
        encoding="utf-8",
    )

    assert _sync_tests_under_asyncio_marker(direct) == [(4, "test_a")]
    assert _sync_tests_under_asyncio_marker(in_class) == [(6, "test_b")]
    assert _sync_tests_under_asyncio_marker(module) == [(5, "test_d")]
