# tests/test_fusion_invariant_contract.py
"""Every fusion invariant in the contract has a test, and every test's invariant is listed.

The invariants of the aged overlap fusion carry an identifier ``FUSION-INV-n``
in ``custom_components/googlefindmy/AGENTS.md``. A test names the invariant it
protects in its docstring. This file compares both sets, so a later change can
neither drop the last test of an invariant nor cite one the contract no longer
lists; it checks that each list entry names exactly the test files that cite
its invariant, and it binds the release invariant to the constant it rests on.

Only the list entries (``- `FUSION-INV-n`: ...``) count as the contract; an
identifier that survives only in running prose is not listed. Test files are
searched recursively under ``tests/``. Not seen: a test function whose
docstring names an invariant but which is skipped or marked ``xfail`` still
counts, and a class docstring does not count.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / "custom_components" / "googlefindmy" / "AGENTS.md"
_ID = re.compile(r"FUSION-INV-\d+")
_ENTRY = re.compile(r"^- `(FUSION-INV-\d+)`:(.*)$")
_TEST_FILE = re.compile(r"`(tests/[\w/]+\.py)`")


def _test_ids() -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for path in sorted((ROOT / "tests").rglob("test_*.py")):
        if path.name == Path(__file__).name:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(
                node, (ast.FunctionDef, ast.AsyncFunctionDef)
            ) and node.name.startswith("test_"):
                for ident in _ID.findall(ast.get_docstring(node) or ""):
                    rel = path.relative_to(ROOT).as_posix()
                    found.setdefault(ident, []).append(f"{rel}::{node.name}")
    return found


def _contract_entries() -> dict[str, set[str]]:
    """List entries of the contract: identifier -> test files the entry names."""
    entries: dict[str, set[str]] = {}
    for line in CONTRACT.read_text(encoding="utf-8").splitlines():
        match = _ENTRY.match(line)
        if match:
            entries[match.group(1)] = set(_TEST_FILE.findall(match.group(2)))
    return entries


def _contract_ids() -> set[str]:
    return set(_contract_entries())


def test_every_contract_invariant_is_named_by_a_test() -> None:
    missing = _contract_ids() - set(_test_ids())
    assert not missing, f"invariants without a test: {sorted(missing)}"


def test_every_named_invariant_is_in_the_contract() -> None:
    contract = _contract_ids()
    orphans = {i: t for i, t in _test_ids().items() if i not in contract}
    assert not orphans, f"tests name invariants the contract does not list: {orphans}"


def test_each_entry_names_the_files_of_its_tests() -> None:
    """The files a list entry names are exactly the files whose tests cite it."""
    cited = {
        ident: {test.split("::")[0] for test in tests}
        for ident, tests in _test_ids().items()
    }
    drift = {
        ident: {"named": sorted(files), "cited": sorted(cited.get(ident, set()))}
        for ident, files in _contract_entries().items()
        if files != cited.get(ident, set())
    }
    assert not drift, drift


def test_contract_lists_invariants() -> None:
    assert _ID.search(CONTRACT.read_text(encoding="utf-8")), (
        "contract lists no FUSION-INV"
    )


def test_release_invariant_names_its_constant() -> None:
    """The contract line of the reference release names the module constant it rests on."""
    lines = [
        line
        for line in CONTRACT.read_text(encoding="utf-8").splitlines()
        if "FUSION-INV-17" in line
    ]
    assert lines and all("FUSION_REFERENCE_RELEASE_K" in line for line in lines), lines
