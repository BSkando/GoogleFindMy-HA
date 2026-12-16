# tests/test_conftest_release_generation.py
"""Pin what ``_release_generation`` clears when a real HA generation is dropped.

``use_real_homeassistant_modules`` imports a fresh generation of the real
``homeassistant*`` modules per test. Its ``lru_cache`` helpers kept the last
``hass`` alive, and the 28 files using the fixture grew one process to 9.5 GB,
enough to take down the Python 3.14 CI runner. ``_release_generation`` empties
those caches on teardown. These tests pin its reach: Home Assistant caches are
cleared, caches owned by anything else stay, and objects that are not modules
(tests park such objects under ``homeassistant*`` names) are skipped.
"""

from __future__ import annotations

import functools
from types import ModuleType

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
