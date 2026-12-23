# tests/test_conftest_release_generation.py
"""Pin what ``_release_generation`` clears when a real HA generation is dropped.

``use_real_homeassistant_modules`` imports a fresh generation of the real
``homeassistant*`` modules per test. Module-level caches, the shared YAML dumper
and the caches of ``typing`` kept old generations alive, so a test process grew
with every such test until the Python 3.14 CI runner gave up.
``_release_generation`` cuts these references on teardown. These tests pin its
reach: what belongs to the dropped generation goes, what belongs to anything else
stays, and objects that are not modules (tests park such objects under
``homeassistant*`` names) are skipped. The last tests run the fixture itself:
a generation really becomes collectable, and repeated imports share their code
objects, which coverage on Python 3.14 never lets go.
"""

from __future__ import annotations

import functools
import gc
import importlib
import importlib.util
import typing
import weakref
from collections.abc import Iterator
from importlib.machinery import SourceFileLoader
from types import ModuleType

import pytest
import yaml

from tests.conftest import _release_generation


def _module_with_cache(module_name: str, owner: str) -> tuple[ModuleType, object]:
    """Build a module holding one cached function owned by ``owner``."""

    module = ModuleType(module_name)

    @functools.lru_cache(maxsize=1)
    def cached(value: int) -> object:
        return object()

    cached.__module__ = owner
    module.cached = cached  # type: ignore[attr-defined]
    cached(1)
    return module, cached


def _filled(cached: object) -> int:
    info = cached.cache_info()  # type: ignore[attr-defined]
    return int(info.currsize)


def test_a_home_assistant_cache_of_the_dropped_generation_is_cleared() -> None:
    module, cached = _module_with_cache(
        "homeassistant.helpers.fake", "homeassistant.helpers.fake"
    )
    assert _filled(cached) == 1

    _release_generation([module])

    assert _filled(cached) == 0


def test_a_cache_owned_by_another_package_is_left_alone() -> None:
    module, cached = _module_with_cache("homeassistant.helpers.fake", "other_lib")

    _release_generation([module])

    assert _filled(cached) == 1


def test_objects_that_are_not_modules_are_skipped() -> None:
    module, cached = _module_with_cache(
        "homeassistant.helpers.fake", "homeassistant.helpers.fake"
    )

    _release_generation([0, None, module])

    assert _filled(cached) == 0


def _registered_class(owner: str) -> type:
    """Return a class owned by ``owner`` that the safe dumper knows."""

    cls = type("Fake", (), {"__module__": owner})
    yaml.SafeDumper.add_representer(cls, lambda dumper, value: None)
    return cls


def test_a_yaml_handler_for_a_class_of_the_generation_is_removed() -> None:
    module = ModuleType("homeassistant.helpers.fake")
    module.Fake = _registered_class(module.__name__)  # type: ignore[attr-defined]

    _release_generation([module])

    assert module.Fake not in yaml.SafeDumper.yaml_representers


def test_a_yaml_handler_for_any_other_class_is_left_alone() -> None:
    module = ModuleType("homeassistant.helpers.fake")
    foreign = _registered_class("other_lib")
    module.Fake = foreign  # type: ignore[attr-defined]
    try:
        _release_generation([module])

        assert foreign in yaml.SafeDumper.yaml_representers
        assert dict in yaml.SafeDumper.yaml_representers
    finally:
        del yaml.SafeDumper.yaml_representers[foreign]


def test_a_class_used_in_a_type_expression_is_released() -> None:
    cls = type("Fake", (), {})
    typing.Optional[cls]  # noqa: B018, UP045 - fills the cache of ``typing``
    released = weakref.ref(cls)
    del cls

    _release_generation([])
    gc.collect()

    assert released() is None


@pytest.mark.parametrize(
    "module_name",
    [
        "homeassistant.helpers.entity_registry",
        "custom_components.googlefindmy.eid_clock_recovery",
    ],
)
def test_repeated_imports_get_the_same_code_object(
    module_name: str, use_real_homeassistant_modules: None
) -> None:
    # Ask the loader instead of importing twice: a module imported here and left
    # in ``sys.modules`` would reach other tests.
    spec = importlib.util.find_spec(module_name)
    assert spec is not None
    loader = spec.loader
    assert isinstance(loader, SourceFileLoader)

    first = loader.get_code(module_name)

    assert first is not None
    assert loader.get_code(module_name) is first


@pytest.fixture(scope="module")
def released_modules() -> Iterator[dict[str, weakref.ref[ModuleType]]]:
    """Fail when a recorded module outlives the test that imported it.

    Module scope, because the check has to run after every function fixture is
    torn down: the autouse deprecation recorder holds a binding of the current
    generation until then.  The test that uses it has to stay the last one here: a
    later generation overwrites the registered overloads of this one and would
    hide them.
    """
    recorded: dict[str, weakref.ref[ModuleType]] = {}
    yield recorded
    gc.collect()
    assert "get_code" not in vars(SourceFileLoader)
    assert recorded
    assert [name for name, ref in recorded.items() if ref() is not None] == []


def test_the_fixture_leaves_no_generation_behind(
    released_modules: dict[str, weakref.ref[ModuleType]],
    use_real_homeassistant_modules: None,
) -> None:
    for name in (
        "homeassistant.core",
        "homeassistant.helpers.entity_registry",
        "homeassistant.helpers.selector",
    ):
        released_modules[name] = weakref.ref(importlib.import_module(name))
