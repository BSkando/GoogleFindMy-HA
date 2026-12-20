# tests/test_local_eid_resolution_switch.py
"""The option ``local_eid_resolution_enabled`` drives resolver and BLE callback.

Both exist once per Home Assistant, the option once per config entry. They run
while at least one entry in ``LOADED`` or ``SETUP_IN_PROGRESS`` has it on. Only
such an entry creates them; the end of every setup and every unload match them
to the options again. The global timers are never touched by the option.

Two harnesses:

* The ``world`` tests run the real config entry manager with the integration
  imported afresh against the real Home Assistant modules. Their setup and
  unload handlers call the production functions in the order of
  ``async_setup_entry`` and ``_async_unload_parent_entry``; events hold a
  setup at a phase so that the races are reproduced and not hoped for.
* The other tests use the doubles of ``tests/test_ble_scanner_lifecycle.py``
  and, for the two calls in ``async_setup_entry`` itself, the harness of
  ``tests/test_hass_data_layout.py``.
"""

from __future__ import annotations

import asyncio
import importlib
import logging
import sys
import time
from collections.abc import AsyncIterator, Callable, Iterator
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from homeassistant.config_entries import ConfigEntryState

import custom_components.googlefindmy as gfm
from custom_components.googlefindmy.const import DATA_EID_RESOLVER, DOMAIN
from custom_components.googlefindmy.eid_resolver import GoogleFindMyEIDResolver
from tests.helpers import ha_plugin
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_hass_data_layout import _prepare_async_setup_entry_harness

KEY = "local_eid_resolution_enabled"
UNSUB = "ble_scanner_unsub"
TIMERS = {"restart_check_registered": True, "url_refresh_registered": True}
PACKAGE = "custom_components.googlefindmy"
PLUGIN_COMMON = f"{ha_plugin.PLUGIN}.common"
SCANNER_MODULE = f"{PACKAGE}.fmdn_finder.ble_scanner"

pytestmark = pytest.mark.asyncio


# --------------------------------------------------------------------------- #
# Doubles                                                                      #
# --------------------------------------------------------------------------- #


def _entry(
    entry_id: str, *, on: bool, state: ConfigEntryState = ConfigEntryState.LOADED
) -> SimpleNamespace:
    entry = make_config_entry(entry_id=entry_id)
    entry.options = {KEY: on}
    entry.state = state
    return entry


def _hass(bucket: dict[str, Any], *entries: SimpleNamespace) -> SimpleNamespace:
    return SimpleNamespace(
        data={DOMAIN: bucket},
        config=SimpleNamespace(components={"bluetooth"}),
        config_entries=SimpleNamespace(async_entries=lambda _domain: list(entries)),
        async_create_task=asyncio.ensure_future,
    )


def _active(hass: Any) -> bool:
    module = importlib.import_module(f"{PACKAGE}.local_eid_resolution")
    return bool(module._local_eid_resolution_active(hass))


# --------------------------------------------------------------------------- #
# async_setup_entry itself                                                     #
# --------------------------------------------------------------------------- #


async def _count_starts(
    monkeypatch: pytest.MonkeyPatch, factory: Callable[..., type[Any]], *, on: bool
) -> tuple[list[str], dict[str, Any]]:
    """Run the real ``async_setup_entry`` and record what it starts."""
    harness = _prepare_async_setup_entry_harness(
        monkeypatch, factory, asyncio.get_running_loop()
    )
    integration = harness.integration
    harness.entry.options[KEY] = on
    started: list[str] = []

    async def _resolver(_hass: Any, bucket: Any) -> None:
        started.append("resolver")
        bucket[DATA_EID_RESOLVER] = Mock(spec=integration.GoogleFindMyEIDResolver)

    async def _scanner(_hass: Any, *, replace_existing: bool = True) -> None:
        started.append("scanner")

    monkeypatch.setattr(integration, "_async_ensure_shared_eid_resolver", _resolver)
    monkeypatch.setattr(integration, "_async_setup_shared_ble_scanner", _scanner)
    assert await integration.async_setup(harness.hass, {}) is True
    assert await integration.async_setup_entry(harness.hass, harness.entry) is True
    return started, harness.hass.data[DOMAIN]


async def test_single_entry_disabled_creates_no_resolver(
    monkeypatch: pytest.MonkeyPatch, stub_coordinator_factory: Callable[..., type[Any]]
) -> None:
    """The creation is counted: the release at the end would hide one."""
    started, bucket = await _count_starts(
        monkeypatch, stub_coordinator_factory, on=False
    )
    assert started.count("resolver") == 0
    assert DATA_EID_RESOLVER not in bucket


async def test_disabled_registers_no_ble_callback(
    monkeypatch: pytest.MonkeyPatch, stub_coordinator_factory: Callable[..., type[Any]]
) -> None:
    """No registration either, and the control: switched on, both start once."""
    off, _ = await _count_starts(monkeypatch, stub_coordinator_factory, on=False)
    assert off.count("scanner") == 0
    on, _ = await _count_starts(monkeypatch, stub_coordinator_factory, on=True)
    assert on == ["resolver", "scanner"]


# --------------------------------------------------------------------------- #
# Counting rule                                                                #
# --------------------------------------------------------------------------- #


async def test_setup_in_progress_entry_counts() -> None:
    """An entry that is setting up with the option on keeps resolution active."""
    hass = _hass(
        {},
        _entry("off", on=False),
        _entry("on", on=True, state=ConfigEntryState.SETUP_IN_PROGRESS),
    )
    assert _active(hass) is True


@pytest.mark.parametrize("state", ["SETUP_RETRY", "NOT_LOADED"])
async def test_retry_entry_does_not_count(state: str) -> None:
    """An entry Home Assistant never unloads must not hold the resolver."""
    hass = _hass(
        {},
        _entry("off", on=False),
        _entry("on", on=True, state=getattr(ConfigEntryState, state)),
    )
    assert _active(hass) is False


async def test_unload_half_never_reads_own_option() -> None:
    """A reload stores the option before it unloads; that half ignores it."""
    unloading = _entry("a", on=True, state=ConfigEntryState.UNLOAD_IN_PROGRESS)
    assert _active(_hass({}, unloading, _entry("b", on=False))) is False
    unloading.options = {KEY: False}
    assert _active(_hass({}, unloading, _entry("b", on=True))) is True


async def test_active_is_total_without_config_entries() -> None:
    """No manager or no counted entry: nothing was switched off."""
    assert _active(SimpleNamespace(data={})) is True
    assert _active(_hass({})) is True
    retry = _entry("a", on=False, state=ConfigEntryState.SETUP_RETRY)
    assert _active(_hass({}, retry)) is True


# --------------------------------------------------------------------------- #
# Restore and release helpers                                                  #
# --------------------------------------------------------------------------- #


async def test_restore_does_not_recreate_when_disabled() -> None:
    """A switched-off entry misses only the timers; without entry, all three."""
    entry = _entry("a", on=False)
    hass = _hass({}, entry)
    assert gfm._missing_shared_singletons(hass, {}, entry) == {"timers"}
    assert gfm._missing_shared_singletons(hass, {}) == {"timers", "resolver", "scanner"}


async def test_release_helper_awaits_running_save() -> None:
    """The helper returns only after a storage write that was running."""
    saved = asyncio.Event()
    order: list[str] = []
    resolver = Mock(spec=GoogleFindMyEIDResolver)

    async def _wait() -> None:
        await saved.wait()
        order.append("saved")

    resolver.async_wait_stopped = _wait
    unsub = Mock(side_effect=lambda: order.append("callback"))
    bucket: dict[str, Any] = {DATA_EID_RESOLVER: resolver, UNSUB: unsub, **TIMERS}
    task = asyncio.ensure_future(
        gfm._async_release_ble_singletons(_hass(bucket), bucket)
    )
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    assert not task.done()
    assert bucket == TIMERS  # released before the wait, timers kept
    saved.set()
    await task
    assert order == ["callback", "saved"]
    resolver.stop.assert_called_once_with()


async def test_release_helper_without_resolver() -> None:
    """A BLE callback without a resolver is still removed."""
    unsub = Mock()
    bucket: dict[str, Any] = {UNSUB: unsub}
    await gfm._async_release_ble_singletons(_hass(bucket), bucket)
    unsub.assert_called_once_with()
    assert bucket == {}


async def test_release_helper_without_scanner_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the optional scanner module the resolver is released anyway."""
    monkeypatch.setitem(sys.modules, SCANNER_MODULE, None)
    resolver = Mock(spec=GoogleFindMyEIDResolver)
    bucket: dict[str, Any] = {DATA_EID_RESOLVER: resolver}
    await gfm._async_release_ble_singletons(_hass(bucket), bucket)
    resolver.async_wait_stopped.assert_awaited_once_with()
    assert bucket == {}


async def test_release_helper_with_removed_scanner_handle() -> None:
    """A handle that Home Assistant already removed does not abort the release."""
    resolver = Mock(spec=GoogleFindMyEIDResolver)
    bucket: dict[str, Any] = {
        DATA_EID_RESOLVER: resolver,
        UNSUB: Mock(side_effect=ValueError("list.remove(x): x not in list")),
    }
    await gfm._async_release_ble_singletons(_hass(bucket), bucket)
    resolver.async_wait_stopped.assert_awaited_once_with()
    assert bucket == {}


async def test_surplus_check_without_scanner_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the scanner module only the resolver counts as left over."""
    assert gfm._has_ble_singletons({UNSUB: Mock()}) is True
    monkeypatch.setitem(sys.modules, SCANNER_MODULE, None)
    assert gfm._has_ble_singletons({UNSUB: Mock()}) is False
    assert gfm._has_ble_singletons({DATA_EID_RESOLVER: object()}) is True


async def test_unload_release_reports_not_last() -> None:
    """The remaining entry still uses the SPOT transport: False, timers stay."""
    resolver = Mock(spec=GoogleFindMyEIDResolver)
    bucket: dict[str, Any] = {DATA_EID_RESOLVER: resolver, UNSUB: Mock(), **TIMERS}
    hass = _hass(
        bucket,
        _entry("a", on=True, state=ConfigEntryState.UNLOAD_IN_PROGRESS),
        _entry("b", on=False),
    )
    released = await gfm._async_release_shared_singletons_if_last(hass, bucket, "a")
    assert released is False
    assert bucket == TIMERS


# --------------------------------------------------------------------------- #
# Real config entry manager                                                    #
# --------------------------------------------------------------------------- #


class _World:
    """The integration's shared parts behind real config entries."""

    def __init__(self, hass: Any, common: ModuleType, mod: ModuleType) -> None:
        self.hass = hass
        self.common = common
        self.mod = mod
        self.flow = importlib.import_module(f"{PACKAGE}.config_flow")
        self.states = importlib.import_module(
            "homeassistant.config_entries"
        ).ConfigEntryState
        self.bucket: dict[str, Any] = hass.data.setdefault(DOMAIN, {})
        self.made: list[Any] = []
        self.registered = 0
        self.refreshed = 0
        self.hold: dict[Any, asyncio.Event] = {}
        self.fail: dict[str, str] = {}

    def add(self, name: str, **options: Any) -> Any:
        entry = self.common.MockConfigEntry(
            domain=DOMAIN,
            title=name,
            unique_id=name,
            options=options,
            version=self.flow.ConfigFlow.VERSION,
        )
        entry.add_to_hass(self.hass)
        return entry

    async def start(self, entry: Any) -> None:
        await self.hass.config_entries.async_setup(entry.entry_id)

    async def phase(self, entry: Any, name: str) -> None:
        await asyncio.sleep(0)
        if event := self.hold.get((entry.title, name)):
            await event.wait()
        if self.fail.get(entry.title) == name:
            exceptions = importlib.import_module("homeassistant.exceptions")
            raise exceptions.ConfigEntryNotReady(name)

    async def setup(self, hass: Any, entry: Any) -> bool:
        """Follow the order of ``async_setup_entry``."""
        self.mod.discard_pending_entry_reload(hass, entry.entry_id)
        self.bucket.update(TIMERS)
        await self.phase(entry, "fetch")
        await self.mod._async_start_ble_singletons(hass, self.bucket, entry)
        await self.phase(entry, "platforms")
        await self.mod._async_restore_shared_singletons(hass, self.bucket, entry)
        return True

    async def unload(self, hass: Any, entry: Any) -> bool:
        await asyncio.sleep(0)  # the real unload yields before the release
        await self.mod._async_release_shared_singletons_if_last(
            hass, self.bucket, entry.entry_id
        )
        return True

    async def settle(self) -> None:
        for _ in range(40):
            await asyncio.sleep(0)

    @property
    def running(self) -> tuple[bool, bool]:
        """Whether the resolver and the BLE callback exist."""
        return DATA_EID_RESOLVER in self.bucket, UNSUB in self.bucket


@pytest.fixture
def real_modules(
    use_real_homeassistant_modules: None, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[ModuleType, ModuleType]]:
    """Import the plugin's ``common`` and the integration against real modules.

    Pattern of ``tests/test_stale_device_removal.py`` and
    ``tests/test_setup_retry_reason_translation.py``; every new key is handed
    to ``monkeypatch``, which removes it on teardown.
    """
    plugin = pytest.importorskip(ha_plugin.PLUGIN)

    def _ours() -> set[str]:
        return {
            name
            for name in sys.modules
            if name == PACKAGE
            or name.startswith(f"{PACKAGE}.")
            or name == PLUGIN_COMMON
            or name.startswith(f"{PLUGIN_COMMON}.")
        }

    for name in _ours():
        monkeypatch.delitem(sys.modules, name)
    parent = importlib.import_module("custom_components")
    monkeypatch.setattr(parent, "googlefindmy", None, raising=False)
    monkeypatch.setattr(plugin, "common", None, raising=False)
    try:
        yield (
            importlib.import_module(PLUGIN_COMMON),
            importlib.import_module(PACKAGE),
        )
    finally:
        for name in sorted(_ours()):
            monkeypatch.setitem(sys.modules, name, sys.modules.pop(name))


@pytest.fixture
async def world(
    real_modules: tuple[ModuleType, ModuleType], monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[_World]:
    """Set up the component with real entries and counted singletons."""
    from homeassistant.helpers import frame
    from homeassistant.setup import async_setup_component

    common, mod = real_modules
    with common.mock_storage():
        async with common.async_test_home_assistant() as hass:
            frame.async_setup(hass)
            w = _World(hass, common, mod)
            resolver_class = mod.GoogleFindMyEIDResolver
            post_init = resolver_class.__post_init__

            def _count(self: Any) -> None:
                w.made.append(self)
                post_init(self)

            async def _refresh(self: Any, *, wait: bool = False) -> None:
                w.refreshed += 1
                if event := w.hold.get("refresh"):
                    await event.wait()

            async def _register(_hass: Any, *, replace_existing: bool = True) -> bool:
                w.registered += 1
                w.bucket[UNSUB] = lambda: None
                return True

            async def _arm(_hass: Any, bucket: Any) -> None:
                bucket.update(TIMERS)

            scanner = importlib.import_module(SCANNER_MODULE)
            monkeypatch.setattr(resolver_class, "__post_init__", _count)
            monkeypatch.setattr(resolver_class, "async_refresh", _refresh)
            monkeypatch.setattr(scanner, "async_setup_ble_scanner", _register)
            monkeypatch.setattr(mod, "_bluetooth_loaded", lambda _hass: True)
            monkeypatch.setattr(mod, "_async_ensure_restart_required_check", _arm)

            common.mock_integration(
                hass,
                common.MockModule(
                    DOMAIN, async_setup_entry=w.setup, async_unload_entry=w.unload
                ),
                built_in=False,
            )
            common.mock_platform(hass, f"{DOMAIN}.config_flow", w.flow)
            assert await async_setup_component(hass, DOMAIN, {})
            try:
                yield w
            finally:
                search = w.bucket.pop(mod.DATA_CLOCK_AUTO_SEARCH, None)
                if search is not None:
                    search.stop()
                    await search.async_wait_stopped()
                for resolver in w.made:
                    resolver.stop()
                    await resolver.async_wait_stopped()
                await hass.async_stop(force=True)


async def _switch(w: _World, entry: Any, value: bool) -> None:
    """Change the option through the options flow, as a user does."""
    options = w.hass.config_entries.options
    result = await options.async_init(entry.entry_id)
    result = await options.async_configure(
        result["flow_id"], {"next_step_id": "settings"}
    )
    assert result["step_id"] == "settings"
    result = await options.async_configure(result["flow_id"], {KEY: value})
    assert result["type"] == "create_entry"
    await w.hass.async_block_till_done(wait_background_tasks=True)
    assert entry.state is w.states.LOADED


async def test_switch_through_real_options_flow(
    world: _World, caplog: pytest.LogCaptureFixture
) -> None:
    """Off releases, on rebuilds, and nothing on the way is deprecated."""
    caplog.set_level(logging.DEBUG)
    entry = world.add("a")
    await world.start(entry)
    assert world.running == (True, True)

    await _switch(world, entry, False)
    assert entry.options[KEY] is False
    assert world.running == (False, False)
    assert len(world.made) == 1

    await _switch(world, entry, True)
    assert world.running == (True, True)
    assert len(world.made) == 2
    assert not [r for r in caplog.records if "deprecat" in r.getMessage().lower()]


async def _reload_with(w: _World, entry: Any, value: bool) -> None:
    w.hass.config_entries.async_update_entry(entry, options={KEY: value})
    await w.hass.config_entries.async_reload(entry.entry_id)


async def test_disable_by_reload_releases_resolver_keeps_timers(world: _World) -> None:
    """The last enabled account switches off while another stays loaded."""
    a, b = world.add("a"), world.add("b", **{KEY: False})
    await world.start(a)
    await world.start(b)
    torn: list[str] = []
    for name in ("_teardown_restart_required_check", "_teardown_url_refresh_timer"):
        setattr(world.mod, name, lambda *_args, _name=name: torn.append(_name))

    await _reload_with(world, a, False)

    assert world.running == (False, False)
    assert len(world.made) == 1
    assert torn == []
    assert {key: world.bucket.get(key) for key in TIMERS} == TIMERS


async def test_mixed_entries_keep_resolver(world: _World) -> None:
    """One enabled account is enough for the whole instance."""
    a, b = world.add("a"), world.add("b")
    await world.start(a)
    await world.start(b)
    await _reload_with(world, b, False)
    assert world.running == (True, True)
    assert len(world.made) == 1


async def test_unload_of_last_enabled_entry_releases_ble_singletons(
    world: _World,
) -> None:
    """The disabled account that stays loaded does not keep them."""
    a, b = world.add("a"), world.add("b", **{KEY: False})
    await world.start(a)
    await world.start(b)
    await world.hass.config_entries.async_unload(a.entry_id)
    assert b.state is world.states.LOADED
    assert world.running == (False, False)


async def test_reload_of_enabled_entry_rebuilds_resolver_in_mixed_mode(
    world: _World,
) -> None:
    """The unload half releases, the setup half creates a new instance."""
    a, b = world.add("a"), world.add("b", **{KEY: False})
    await world.start(a)
    await world.start(b)
    first = world.bucket[DATA_EID_RESOLVER]
    await world.hass.config_entries.async_reload(a.entry_id)
    assert world.running == (True, True)
    assert world.bucket[DATA_EID_RESOLVER] is not first
    assert len(world.made) == 2


async def test_reenable_by_reload_restores_resolution(world: _World) -> None:
    """Off at start, then on: the reload brings both back."""
    entry = world.add("a", **{KEY: False})
    await world.start(entry)
    assert (world.running, world.made) == ((False, False), [])
    await _reload_with(world, entry, True)
    assert world.running == (True, True)


@pytest.mark.parametrize("name", ["STORAGE_KEY", "ANCHOR_STORAGE_KEY"])
async def test_both_stores_untouched_while_disabled(
    world: _World, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """Learned locks and clocks are neither read nor written while off."""
    module = importlib.import_module(f"{PACKAGE}.eid_resolver")
    touched: list[str] = []
    real_store = module.Store

    def _store(hass: Any, version: int, key: str, *args: Any, **kwargs: Any) -> Any:
        touched.append(key)
        return real_store(hass, version, key, *args, **kwargs)

    monkeypatch.setattr(module, "Store", _store)
    entry = world.add("a", **{KEY: False})
    await world.start(entry)
    assert getattr(module, name) not in touched
    await _reload_with(world, entry, True)
    assert getattr(module, name) in touched  # control: the spy sees the store


async def test_start_race_enabled_fails_first_fetch(world: _World) -> None:
    """A disabled account creates nothing for one that then fails to set up."""
    a, b = world.add("a", **{KEY: False}), world.add("b")
    world.hold["b", "fetch"] = asyncio.Event()
    world.fail["b"] = "fetch"
    pending = asyncio.ensure_future(world.start(b))
    await world.settle()
    await world.start(a)
    assert a.state is world.states.LOADED
    world.hold["b", "fetch"].set()
    await pending
    assert b.state is world.states.SETUP_RETRY
    assert (world.running, world.made) == ((False, False), [])


async def test_unload_during_refresh_of_disabled(world: _World) -> None:
    """The enabled account goes while the disabled one waits for the refresh."""
    a, b = world.add("a", **{KEY: False}), world.add("b")
    await world.start(b)
    registered = world.registered
    world.hold["refresh"] = asyncio.Event()
    pending = asyncio.ensure_future(world.start(a))
    await world.settle()
    await world.hass.config_entries.async_unload(b.entry_id)
    world.hold["refresh"].set()
    await pending
    assert a.state is world.states.LOADED
    assert world.running == (False, False)
    assert (len(world.made), world.registered) == (1, registered)


async def test_disabled_joins_running_resolver(world: _World) -> None:
    """A disabled account's trackers are resolved while another one is on."""
    a, b = world.add("a", **{KEY: False}), world.add("b")
    await world.start(b)
    refreshed, registered = world.refreshed, world.registered
    await world.start(a)
    assert world.running == (True, True)
    assert len(world.made) == 1
    assert (world.refreshed, world.registered) == (refreshed + 1, registered + 1)


async def test_enabled_creates_after_disabled_finished(world: _World) -> None:
    """The disabled account finishes first; the enabled one still gets both."""
    a, b = world.add("a", **{KEY: False}), world.add("b")
    world.hold["b", "platforms"] = asyncio.Event()
    pending = asyncio.ensure_future(world.start(b))
    await world.settle()
    first = world.bucket[DATA_EID_RESOLVER]
    await world.start(a)
    world.hold["b", "platforms"].set()
    await pending
    assert b.state is world.states.LOADED
    assert world.running == (True, True)
    assert world.bucket[DATA_EID_RESOLVER] is first


async def test_leftover_released_by_disabled_setup(world: _World) -> None:
    """A failed enabled account leaves a resolver; the next setup removes it."""
    b = world.add("b")
    await world.start(world.add("z", **{KEY: False}))
    world.fail["b"] = "platforms"
    await world.start(b)
    assert b.state is world.states.SETUP_RETRY
    assert world.running == (True, True)
    await world.start(world.add("a", **{KEY: False}))
    assert world.running == (False, False)


async def test_no_search_is_left_by_an_unload_during_the_refresh(
    world: _World,
) -> None:
    """The enabled account goes while the disabled one waits for the refresh.

    The setup of the disabled account finds no resolver after its refresh and
    creates no automatic clock search: it would hold a timer on a stopped
    resolver.
    """
    a, b = world.add("a", **{KEY: False}), world.add("b")
    await world.start(b)
    assert world.mod.DATA_CLOCK_AUTO_SEARCH in world.bucket
    world.hold["refresh"] = asyncio.Event()
    pending = asyncio.ensure_future(world.start(a))
    await world.settle()
    await world.hass.config_entries.async_unload(b.entry_id)
    world.hold["refresh"].set()
    await pending
    assert world.mod.DATA_CLOCK_AUTO_SEARCH not in world.bucket
    assert DATA_EID_RESOLVER not in world.bucket


async def test_the_search_stops_with_the_last_enabled_account(
    world: _World,
) -> None:
    """Two accounts, one already off: unloading the other stops the search."""
    a, b = world.add("a"), world.add("b", **{KEY: False})
    await world.start(a)
    await world.start(b)
    search = world.bucket[world.mod.DATA_CLOCK_AUTO_SEARCH]
    assert search._unsub is not None
    await world.hass.config_entries.async_unload(a.entry_id)
    assert world.mod.DATA_CLOCK_AUTO_SEARCH not in world.bucket
    assert search._unsub is None
    assert search._stopped is True


# --------------------------------------------------------------------------- #
# The repair issues of the automatic clock search follow the option            #
# --------------------------------------------------------------------------- #

AUTO = "automatic_clock_search"
DEV = "device-registry-id-1"


def _clock_modules() -> tuple[Any, Any, Any]:
    search = importlib.import_module(f"{PACKAGE}.clock_auto_search")
    repairs = importlib.import_module(f"{PACKAGE}.repairs")
    registry = importlib.import_module("homeassistant.helpers.issue_registry")
    return search, repairs, registry


def _issue(w: _World) -> Any:
    search, _repairs, registry = _clock_modules()
    return registry.async_get(w.hass).async_get_issue(
        DOMAIN, search.beacon_clock_not_found_issue_id(DEV)
    )


def _search_store(w: _World) -> Any:
    search, _repairs, _registry = _clock_modules()
    return search.Store(
        w.hass, search.AUTO_SEARCH_STORAGE_VERSION, search.AUTO_SEARCH_STORAGE_KEY
    )


async def _seed_event(w: _World, *, retry: bool = False, age_s: int = 3600) -> None:
    """Store a failed short search of ``DEV``, created ``age_s`` ago."""
    now = int(time.time())
    created = now - age_s
    await _search_store(w).async_save(
        {
            "devices": {
                DEV: {
                    "pair_date": created - 3600,
                    "event": {
                        "trigger": "pair_date",
                        "created": created,
                        "state": "pending" if retry else "not_found",
                        "pair_date": created - 3600,
                        "retry": retry,
                        "full": False,
                        "short_done": False,
                        "rate": 100.0,
                        "targets": 3,
                    },
                }
            }
        }
    )


def _list_device(
    w: _World,
    monkeypatch: pytest.MonkeyPatch,
    owner: Any,
    *,
    pair_date: int | None = None,
) -> dict[str, Any]:
    """Let every resolver list ``DEV`` for ``owner``; return the search hooks."""
    hooks: dict[str, Any] = {"targets": 0, "started": asyncio.Event(), "cancelled": 0}
    identity = SimpleNamespace(
        registry_id=DEV,
        config_entry_id=owner.entry_id,
        pair_date=int(time.time()) - 7200 if pair_date is None else pair_date,
        pair_date_is_fallback=False,
        identity_key=b"k" * 32,
        canonical_id="acct:dev1",
        device_type=None,
        trackable_components=1,
    )

    async def _recover(self: Any, identities: Any, **kwargs: Any) -> dict[str, Any]:
        hooks["started"].set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            hooks["cancelled"] += 1
            raise
        return {}

    cls = w.mod.GoogleFindMyEIDResolver
    monkeypatch.setattr(cls, "clock_search_identities", lambda self: {DEV: [identity]})
    monkeypatch.setattr(
        cls, "clock_search_target_count", lambda self, *a, **k: hooks["targets"]
    )
    monkeypatch.setattr(cls, "async_recover_beacon_clock", _recover)
    return hooks


async def _reload(w: _World, entry: Any, **changes: Any) -> None:
    w.hass.config_entries.async_update_entry(
        entry, options={**entry.options, **changes}
    )
    await w.hass.config_entries.async_reload(entry.entry_id)
    await w.hass.async_block_till_done()


def _fix_flow(w: _World) -> Any:
    _search, repairs, _registry = _clock_modules()
    flow = repairs.BeaconClockSearchRepairFlow(DEV)
    flow.hass = w.hass
    return flow


async def test_switching_off_for_all_accounts_removes_the_clock_issue(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Off for both accounts during a requested search: the issue goes.

    The running search is cancelled, its event stays stored, an open dialog
    names the switch, and switching back on shows the request again as it
    was before the confirmation.
    """
    search_module, _repairs, _registry = _clock_modules()
    a, b = world.add("a", **{AUTO: True}), world.add("b", **{AUTO: True})
    hooks = _list_device(world, monkeypatch, a)
    await _seed_event(world)
    await world.start(a)
    await world.start(b)
    assert _issue(world).translation_key == "beacon_clock_near_scanner"
    search = world.bucket[world.mod.DATA_CLOCK_AUTO_SEARCH]
    assert await search.async_request_retry(DEV) == search_module.RETRY_REQUESTED
    assert _issue(world).translation_key == "beacon_clock_searching"
    hooks["targets"] = 1
    await search.async_tick(now=time.time() + search_module.AUTO_SEARCH_FULL_WAIT_S + 5)
    await hooks["started"].wait()
    assert search.search_task is not None
    stop_form = await _fix_flow(world).async_step_init()
    assert stop_form["step_id"] == "stop"
    open_dialog = _fix_flow(world)

    await _reload(world, a, **{KEY: False})
    # The other account still has it on: nothing changes.
    assert world.mod.DATA_CLOCK_AUTO_SEARCH in world.bucket
    assert _issue(world) is not None
    await _reload(world, b, **{KEY: False})

    assert world.mod.DATA_CLOCK_AUTO_SEARCH not in world.bucket
    assert search._unsub is None
    assert hooks["cancelled"] == 1
    assert _issue(world) is None
    stored = await _search_store(world).async_load()
    assert stored["devices"][DEV]["event"] is not None
    done = await open_dialog.async_step_stop({})
    assert (done["type"], done["reason"]) == ("abort", "local_resolution_off")
    done = await _fix_flow(world).async_step_confirm({})
    assert (done["type"], done["reason"]) == ("abort", "local_resolution_off")

    await _reload(world, b, **{KEY: True})
    issue = _issue(world)
    assert issue is not None
    assert issue.translation_key == "beacon_clock_near_scanner"
    event = world.bucket[world.mod.DATA_CLOCK_AUTO_SEARCH].event_for(DEV)
    assert (event.state, event.retry) == ("not_found", False)
    done = await open_dialog.async_step_stop({})
    assert (done["type"], done["reason"]) == ("abort", "search_not_running")


async def test_back_on_with_the_automatic_search_off_shows_no_issue(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    a = world.add("a", **{AUTO: True})
    _list_device(world, monkeypatch, a)
    await _seed_event(world)
    await world.start(a)
    assert _issue(world) is not None
    open_dialog = _fix_flow(world)
    await _reload(world, a, **{KEY: False})
    assert _issue(world) is None
    await _reload(world, a, **{AUTO: False})
    assert _issue(world) is None
    await _reload(world, a, **{KEY: True})
    assert _issue(world) is None
    search = world.bucket[world.mod.DATA_CLOCK_AUTO_SEARCH]
    assert search.event_for(DEV) is not None
    done = await open_dialog.async_step_confirm({})
    assert (done["type"], done["reason"]) == ("abort", "automatic_search_off")
    assert search.event_for(DEV) is None
    assert _issue(world) is None


async def test_an_ignored_clock_issue_goes_and_comes_back_unignored(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    search_module, _repairs, registry = _clock_modules()
    a = world.add("a", **{AUTO: True})
    _list_device(world, monkeypatch, a)
    await _seed_event(world)
    await world.start(a)
    issue_id = search_module.beacon_clock_not_found_issue_id(DEV)
    registry.async_ignore_issue(world.hass, DOMAIN, issue_id, True)
    await world.hass.config_entries.async_reload(a.entry_id)
    await world.hass.async_block_till_done()
    # A plain reload keeps the ignore.
    assert _issue(world).dismissed_version is not None

    await _reload(world, a, **{KEY: False})
    assert _issue(world) is None
    await _reload(world, a, **{KEY: True})
    assert _issue(world) is not None
    assert _issue(world).dismissed_version is None


async def test_the_last_enabled_account_unloading_leaves_the_issue_to_the_dialog(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The limit: an unload is not told whether a reload follows.

    The issue stays when the account with the option on is unloaded while
    one with it off stays loaded; its dialog names the switch and closes it.
    """
    a, b = world.add("a", **{AUTO: True}), world.add("b", **{KEY: False})
    _list_device(world, monkeypatch, a)
    await _seed_event(world)
    await world.start(a)
    await world.start(b)
    await world.hass.config_entries.async_unload(a.entry_id)
    assert world.mod.DATA_CLOCK_AUTO_SEARCH not in world.bucket
    assert _issue(world) is not None
    done = await _fix_flow(world).async_step_init()
    assert (done["type"], done["reason"]) == ("abort", "local_resolution_off")
    assert _issue(world) is None


async def test_a_requested_search_after_a_restart_shows_the_request(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    a = world.add("a", **{AUTO: True})
    _list_device(world, monkeypatch, a)
    await _seed_event(world, retry=True)
    await world.start(a)
    issue = _issue(world)
    assert issue is not None
    assert issue.translation_key == "beacon_clock_near_scanner"


async def test_a_requested_search_of_a_switched_off_account_shows_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    a = world.add("a", **{AUTO: False})
    _list_device(world, monkeypatch, a)
    await _seed_event(world, retry=True)
    await world.start(a)
    assert _issue(world) is None
    search = world.bucket[world.mod.DATA_CLOCK_AUTO_SEARCH]
    event = search.event_for(DEV)
    assert event is not None
    assert event.retry is False
    await search.async_tick()
    assert search.event_for(DEV) is None
    assert _issue(world) is None


async def test_a_setup_with_resolution_off_removes_a_left_clock_issue(
    world: _World,
) -> None:
    search_module, _repairs, registry = _clock_modules()
    registry.async_create_issue(
        world.hass,
        DOMAIN,
        search_module.beacon_clock_not_found_issue_id(DEV),
        is_fixable=True,
        is_persistent=True,
        severity=registry.IssueSeverity.WARNING,
        translation_key="beacon_clock_near_scanner",
        translation_placeholders={"device": "x", "targets": "0", "hours": "1"},
        data={"device_id": DEV},
    )
    await _seed_event(world)
    await world.start(world.add("a", **{KEY: False, AUTO: True}))
    assert _issue(world) is None
    stored = await _search_store(world).async_load()
    assert stored["devices"][DEV]["event"]["state"] == "not_found"


async def test_a_request_that_lapsed_while_off_does_not_show(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    search_module, _repairs, _registry = _clock_modules()
    a = world.add("a", **{AUTO: True})
    age_s = search_module.AUTO_SEARCH_PAIR_DATE_MAX_AGE_S + 3600
    # The device still reports the pairing date of the stored event.
    _list_device(world, monkeypatch, a, pair_date=int(time.time()) - age_s - 3600)
    await _seed_event(world, age_s=age_s)
    await world.start(a)
    assert _issue(world) is None
    search = world.bucket[world.mod.DATA_CLOCK_AUTO_SEARCH]
    await search.async_tick()
    assert search.event_for(DEV) is None
