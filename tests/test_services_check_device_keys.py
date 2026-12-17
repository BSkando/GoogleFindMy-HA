# tests/test_services_check_device_keys.py
"""Contract tests for the ``check_device_keys`` action."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any

import pytest
import voluptuous as vol
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError

from custom_components.googlefindmy import const, services
from custom_components.googlefindmy.key_check import fingerprint
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.service_doubles import FakeServiceCall, FakeServiceRegistry

# Arbitrary test bytes, no real key material.
EIK = bytes(range(32))
OTHER_EIK = bytes(range(64, 96))
BLOB = b"\xa1" * 60
DEVICE_ID = "device-1"
REGISTRY_ID = "ha-device-1"
PAIR_DATE = 1794787200  # 2026-11-16 UTC


class _Resolver:
    """Resolver double. Its own key path must not run for the check."""

    async def _normalize_identities(self, *_args: Any, **_kwargs: Any) -> list[Any]:
        raise AssertionError("the resolver's key path ran")


class _Harness:
    """Registers the services against doubles and exposes the key check handler."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.resolver: _Resolver | None = _Resolver()
        self.cache = object()
        self.session = object()
        self.decrypt_calls: list[dict[str, Any]] = []
        self.decryptor_caches: list[Any] = []
        self.fetch_calls: list[dict[str, Any]] = []
        self.undecryptable: dict[bytes, Exception] = {}
        self.hanging: set[bytes] = set()
        self.identities = [
            SimpleNamespace(canonical_id="account:other", identity_key=OTHER_EIK),
            SimpleNamespace(
                canonical_id=f"account:{DEVICE_ID}",
                identity_key=None,
                encrypted_identity_key=BLOB,
                registry_id=REGISTRY_ID,
                pair_date=PAIR_DATE,
                secrets_creation_date=None,
                owner_key_version=4,
            ),
        ]
        harness = self

        class _Decryptor:
            """Read-only decryptor double: records the cache and every call."""

            def __init__(self, cache: Any) -> None:
                harness.decryptor_caches.append(cache)

            async def decrypt(
                self, blob: bytes, version: int | None = None, **kwargs: Any
            ) -> list[bytes]:
                harness.decrypt_calls.append(
                    {"blob": blob, "version": version, **kwargs}
                )
                if blob in harness.undecryptable:
                    raise harness.undecryptable[blob]
                if blob in harness.hanging:
                    await asyncio.Event().wait()
                return [EIK]

        async def _fetch(**kwargs: Any) -> Any:
            self.fetch_calls.append(kwargs)
            raise ConnectionError("no network in tests")

        monkeypatch.setattr(services, "ReadOnlyKeyDecryptor", _Decryptor)
        monkeypatch.setattr(services, "async_fetch_device_list", _fetch)
        monkeypatch.setattr(
            services, "async_get_clientsession", lambda _hass: self.session
        )

        def _identities() -> list[Any]:
            if self.identities_error is not None:
                raise self.identities_error
            return list(self.identities)

        self.identities_error: Exception | None = None
        self.coordinator: Any = SimpleNamespace(
            get_device_display_name=lambda _id: "x",
            get_active_device_identities=_identities,
            cache=self.cache,
            _device_location_data={
                DEVICE_ID: {
                    "identity_key": EIK,
                    "encrypted_identity_key": BLOB,
                    "owner_key_version": 3,
                    "pair_date": PAIR_DATE,
                }
            },
            data=[{"id": DEVICE_ID, "encrypted_identity_key": BLOB}],
            _last_device_list=[],
        )
        self.runtime = SimpleNamespace(coordinator=self.coordinator)
        entry = make_config_entry(entry_id="entry-1", runtime_data=self.runtime)
        manager = SimpleNamespace(
            async_entries=lambda _domain=None: [entry],
            async_get_entry=lambda _id: entry,
        )
        self.hass = SimpleNamespace(
            data={
                const.DOMAIN: {
                    "entries": {"entry-1": self.runtime},
                    const.DATA_EID_RESOLVER: self.resolver,
                }
            },
            services=FakeServiceRegistry(),
            config_entries=manager,
            config=SimpleNamespace(components=set()),
        )
        self.ctx = {
            "domain": const.DOMAIN,
            "resolve_canonical": lambda _hass, device_id: (device_id, device_id),
            "is_active_entry": lambda _entry: True,
            "primary_active_entry": lambda entries: entries[0] if entries else None,
            "opt": lambda _entry, _key, default: default,
            "default_map_view_token_expiration": False,
            "opt_map_view_token_expiration_key": const.OPT_MAP_VIEW_TOKEN_EXPIRATION,
            "redact_url_token": lambda url: url,
            "soft_migrate_entry": lambda *_args: None,
        }

    async def register(self) -> None:
        await services.async_register_services(self.hass, self.ctx)

    @property
    def key(self) -> tuple[str, str]:
        return (const.DOMAIN, services.SERVICE_CHECK_DEVICE_KEYS)

    @property
    def handler(self) -> Any:
        return self.hass.services.handlers[self.key]

    @property
    def schema(self) -> Any:
        return self.hass.services.schemas[self.key]

    def call(self, **data: Any) -> FakeServiceCall:
        return FakeServiceCall(data=self.schema({"device_id": DEVICE_ID, **data}))


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> _Harness:
    return _Harness(monkeypatch)


@pytest.mark.asyncio
async def test_registered_through_the_admin_helper(harness: _Harness) -> None:
    """Every caller must be an administrator.

    The shared registry double does not keep ``supports_response``; the
    response-only registration and the rejection of other users are asserted
    under real Home Assistant modules in ``tests/test_services_permissions.py``.
    """
    await harness.register()
    assert harness.key in harness.hass.services.admin_services


@pytest.mark.asyncio
async def test_the_schema_requires_a_device_and_defaults_to_no_refresh(
    harness: _Harness,
) -> None:
    await harness.register()
    schema = harness.schema
    assert schema({"device_id": "d"}) == {"device_id": "d", "refresh": False}
    assert schema({"device_id": "d", "refresh": True})["refresh"] is True
    with pytest.raises(vol.Invalid):
        schema({})
    with pytest.raises(vol.Invalid):
        schema({"device_id": "d", "unknown": 1})
    with pytest.raises(vol.Invalid):
        schema({"device_id": "d", "refresh": "perhaps"})


@pytest.mark.asyncio
async def test_the_report_compares_the_resolver_with_the_records(
    harness: _Harness,
) -> None:
    await harness.register()
    report = await harness.handler(harness.call())

    assert report["refresh"] is False
    assert report["resolver"]["identity_keys"] == [fingerprint(EIK)]
    assert report["resolver"]["pair_date"] == "2026-11-16"
    cache = report["sources"]["cache"]
    assert cache["resolver_key_found"] is True
    assert cache["plaintext_matches_encrypted"] is True
    assert report["sources"]["live"]["decrypts_to"] == [fingerprint(EIK)]
    assert report["sources"]["last"] == {"present": False}
    assert report["consistent"]["identity_key"] is True
    assert "fresh" not in report["sources"]
    assert harness.fetch_calls == []

    text = json.dumps(report)
    assert EIK.hex() not in text
    assert BLOB.hex() not in text


@pytest.mark.asyncio
async def test_the_resolver_keys_are_derived_for_this_device_only(
    harness: _Harness,
) -> None:
    """Without the resolver's key path, which may fetch or refresh a key.

    The other device's identity carries a plaintext key; it must not reach
    the report. This device's identity is decrypted the way the resolver
    decrypts it: bound to the registry id, the MCU order not needed here.
    """
    await harness.register()
    report = await harness.handler(harness.call())
    assert report["resolver"]["identity_keys"] == [fingerprint(EIK)]
    assert fingerprint(OTHER_EIK) not in json.dumps(report)
    assert harness.decrypt_calls[0] == {
        "blob": BLOB,
        "version": 4,
        "envelope_aad": REGISTRY_ID,
        "flipped_first": False,
    }


@pytest.mark.asyncio
async def test_the_decryption_uses_the_entry_cache_and_the_google_id(
    harness: _Harness,
) -> None:
    await harness.register()
    await harness.handler(harness.call())
    # One read-only decryptor per call, over the entry's token cache.
    assert harness.decryptor_caches == [harness.cache]
    source_calls = harness.decrypt_calls[1:]
    assert source_calls == [
        {"blob": BLOB, "version": 3, "envelope_aad": DEVICE_ID},
        {"blob": BLOB, "version": None, "envelope_aad": DEVICE_ID},
    ]


@pytest.mark.asyncio
async def test_the_envelope_is_bound_to_the_google_id_without_its_account_prefix(
    harness: _Harness,
) -> None:
    """The id in a location response lacks the account prefix a caller may hold."""
    harness.ctx["resolve_canonical"] = lambda _hass, device_id: (
        f"account:{device_id}",
        f"account:{device_id}",
    )
    await harness.register()
    await harness.handler(harness.call())
    assert {call["envelope_aad"] for call in harness.decrypt_calls[1:]} == {DEVICE_ID}


@pytest.mark.asyncio
async def test_the_device_list_is_fetched_only_on_request(harness: _Harness) -> None:
    await harness.register()
    report = await harness.handler(harness.call(refresh=True))

    assert harness.fetch_calls == [{"session": harness.session, "cache": harness.cache}]
    assert report["refresh"] is True
    # The double refuses the connection: the class is reported, the
    # comparison of the records still stands.
    assert report["fresh_error"] == "ConnectionError"
    assert report["registration"] is None
    assert report["sources"]["fresh"] == {"present": False}
    assert report["sources"]["cache"]["resolver_key_found"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["no_resolver", "identities_raise"])
async def test_no_resolver_key_is_a_finding_not_an_error(
    harness: _Harness, failure: str
) -> None:
    if failure == "no_resolver":
        harness.hass.data[const.DOMAIN].pop(const.DATA_EID_RESOLVER)
    else:
        harness.identities_error = RuntimeError("identities not readable")
    await harness.register()
    report = await harness.handler(harness.call())

    assert report["resolver"]["identity_keys"] == []
    assert report["sources"]["cache"]["present"] is True
    assert report["sources"]["cache"]["resolver_key_found"] is None
    # A failed step says so; a missing resolver is no failure.
    assert report["resolver"]["error"] == (
        None if failure == "no_resolver" else "RuntimeError"
    )


@pytest.mark.asyncio
async def test_a_device_no_runtime_knows_is_a_translated_error(
    harness: _Harness,
) -> None:
    await harness.register()
    harness.runtime.coordinator = None
    with pytest.raises(ServiceValidationError) as raised:
        await harness.handler(harness.call())
    assert raised.value.translation_key == "device_not_found"
    assert harness.decrypt_calls == []


@pytest.mark.asyncio
async def test_a_registered_device_without_a_coordinator_is_a_translated_error(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The registry names the entry, but its runtime holds no coordinator."""
    device = SimpleNamespace(id=REGISTRY_ID, config_entry_id="entry-1")
    registry = SimpleNamespace(
        async_get=lambda device_id: device if device_id == REGISTRY_ID else None
    )
    monkeypatch.setattr(services.dr, "async_get", lambda _hass: registry)
    await harness.register()
    harness.runtime.coordinator = None
    with pytest.raises(ServiceValidationError) as raised:
        await harness.handler(harness.call(device_id=REGISTRY_ID))
    assert raised.value.translation_key == "beacon_keys_unavailable"
    assert harness.decrypt_calls == []
    assert harness.decryptor_caches == []


@pytest.mark.asyncio
async def test_an_unknown_device_is_a_translated_error(harness: _Harness) -> None:
    await harness.register()

    def _unknown(_hass: Any, _device_id: str) -> tuple[str, str]:
        raise HomeAssistantError("unknown")

    harness.ctx["resolve_canonical"] = _unknown
    with pytest.raises(ServiceValidationError) as raised:
        await harness.handler(harness.call(device_id="nope"))
    assert raised.value.translation_key == "device_not_found"
    assert harness.decrypt_calls == []


@pytest.mark.asyncio
async def test_the_report_names_the_identities_the_resolver_left_out(
    harness: _Harness,
) -> None:
    from custom_components.googlefindmy import key_check

    gap_blob = b"\xb3" * 60
    harness.identities.append(
        SimpleNamespace(
            canonical_id=f"account:{DEVICE_ID}",
            identity_key=None,
            encrypted_identity_key=gap_blob,
            registry_id=REGISTRY_ID,
            owner_key_version=5,
        )
    )
    harness.undecryptable[gap_blob] = key_check.OwnerKeyVersionGapError()
    await harness.register()
    report = await harness.handler(harness.call())
    assert report["resolver"]["identity_keys"] == [fingerprint(EIK)]
    assert report["resolver"]["not_decrypted"] == ["OwnerKeyVersionGapError"]
    assert report["resolver"]["error"] is None


@pytest.mark.asyncio
async def test_not_decrypted_stays_empty_when_the_resolver_fails(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A step that timed out lists nothing, even what it had left out."""
    from custom_components.googlefindmy import key_check

    hanging_blob = b"\xb4" * 60
    harness.identities.append(
        SimpleNamespace(
            canonical_id=f"account:{DEVICE_ID}",
            identity_key=None,
            encrypted_identity_key=hanging_blob,
            registry_id=REGISTRY_ID,
            owner_key_version=4,
        )
    )
    harness.undecryptable[BLOB] = key_check.OwnerKeyVersionGapError()
    harness.hanging.add(hanging_blob)
    monkeypatch.setattr(services, "_CHECK_DEVICE_KEYS_RESOLVER_TIMEOUT_S", 0.05)
    await harness.register()
    report = await harness.handler(harness.call())
    # The derivation left BLOB out before it ran into the time limit.
    resolver_blobs = [call["blob"] for call in harness.decrypt_calls]
    assert resolver_blobs[:2] == [BLOB, hanging_blob]
    assert report["resolver"]["error"] == "TimeoutError"
    assert report["resolver"]["not_decrypted"] == []
