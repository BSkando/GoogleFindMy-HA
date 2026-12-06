# custom_components/googlefindmy/SpotApi/UploadPrecomputedPublicKeyIds/upload_precomputed_public_key_ids.py
#
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.
#
from __future__ import annotations

import time
from typing import TYPE_CHECKING

from custom_components.googlefindmy.const import MICRO
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    ROTATION_PERIOD,
    EidVariant,
    generate_eid_variant,
)
from custom_components.googlefindmy.FMDNCrypto.mcu_utils import is_mcu_tracker
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypt_locations import (
    OwnerKeyVersionUnavailableError,
    StaleOwnerKeyError,
    async_retrieve_identity_key,
)
from custom_components.googlefindmy.ProtoDecoders.DeviceUpdate_pb2 import (
    DevicesList,
    PublicKeyIdList,
    UploadPrecomputedPublicKeyIdsRequest,
)
from custom_components.googlefindmy.SpotApi.CreateBleDevice.config import (
    max_truncated_eid_seconds_server,
)
from custom_components.googlefindmy.SpotApi.CreateBleDevice.util import hours_to_seconds
from custom_components.googlefindmy.SpotApi.spot_request import (
    SpotGrpcStatusError,
    async_spot_request,
)

if TYPE_CHECKING:
    from custom_components.googlefindmy.Auth.token_cache import TokenCache

# Google's server rejects UploadPrecomputedPublicKeyIds requests containing
# more than 40 devices with "Invalid GRPC payload".  Split into batches.
# See upstream: https://github.com/leonboe1/GoogleFindMyTools/issues/37
_MAX_DEVICES_PER_BATCH = 40


_LOG_PREFIX = "[UploadPrecomputedPublicKeyIds]"

# Failures of the key lookup that concern one tracker only, as the coordinator
# reads them (coordinator/polling.py, _decrypt_failure_is_account_wide): the
# tracker is skipped and the others go on. Any other failure stops the lookup.
# It may concern the account's session or keys (an invalid session arrives as
# ConfigEntryAuthFailed), and every further tracker would run the same failing
# chain again. Limit: a lookup that succeeds still makes a Spot call of its own.
# For a DIY tracker some of the decrypt attempts always fail, so
# async_retrieve_identity_key fetches the E2EE metadata for diagnostics on every
# tracker and swallows that call's errors; a session or rate-limit failure there
# does not stop this loop. The coordinator pays the same per-tracker cost on
# every poll; the shared key path is not changed here.
_PER_TRACKER_ERRORS: tuple[type[Exception], ...] = (
    StaleOwnerKeyError,
    OwnerKeyVersionUnavailableError,
)

# Upload failures that concern one batch: a gRPC status Spot returns for this
# request without retries (for example INVALID_ARGUMENT for one bad payload).
# Any other failure (session, rate limit, token cache, transport after its
# retries) would hit the next batch the same way, so it stops the rest.
_PER_BATCH_ERRORS: tuple[type[Exception], ...] = (SpotGrpcStatusError,)


def refresh_custom_trackers(*_args: object, **_kwargs: object) -> None:
    """Deprecated sync shim: the key lookup and the upload are async only."""

    raise RuntimeError(
        "refresh_custom_trackers is no longer synchronous; use "
        "await async_refresh_custom_trackers(device_list, cache=cache)"
    )


async def async_refresh_custom_trackers(
    device_list: DevicesList, *, cache: TokenCache
) -> None:
    """Upload precomputed EIDs for the DIY (MCU) trackers in ``device_list``.

    Only trackers ``is_mcu_tracker`` accepts are sent; Google and vendor trackers
    never are. A failure known to concern one tracker skips it; any other
    failure the key lookup raises stops it before anything is sent (its
    swallowed diagnostic metadata call excepted, see ``_PER_TRACKER_ERRORS``). A tracker is
    only sent with exactly one key candidate: with several, the right one is
    unknown and a wrong one would upload EIDs that never match. Batches go out
    one after the other, each through ``async_spot_request`` with its own
    bounded retries; an empty reply is the method's success. A gRPC status
    error skips the batch, any other failure stops the rest. Messages name the exception type and a counter, never its text: a
    foreign error text may carry key or payload bytes.
    """

    all_device_eids: list[UploadPrecomputedPublicKeyIdsRequest.DevicePublicKeyIds] = []
    tracker_number = 0

    for device in device_list.deviceMetadata:
        registration = device.information.deviceRegistration
        if not is_mcu_tracker(registration):
            continue
        tracker_number += 1
        canonic_ids = device.identifierInformation.canonicIds.canonicId
        if not canonic_ids:
            print(
                f"{_LOG_PREFIX} Skipping DIY tracker {tracker_number}: it has no "
                "canonic ID."
            )
            continue
        canonic_id = canonic_ids[0].id
        try:
            identity_keys = await async_retrieve_identity_key(
                registration, cache=cache, device_id=canonic_id
            )
        except _PER_TRACKER_ERRORS as exc:
            print(
                f"{_LOG_PREFIX} Skipping DIY tracker {tracker_number}: its identity "
                f"key is not available ({type(exc).__name__})."
            )
            continue
        except Exception as exc:  # noqa: BLE001 - CancelledError passes
            print(
                f"{_LOG_PREFIX} Stopped at DIY tracker {tracker_number}: the key "
                f"lookup failed ({type(exc).__name__}). The other trackers were "
                "not tried and nothing was uploaded."
            )
            return
        if len(identity_keys) != 1:
            print(
                f"{_LOG_PREFIX} Skipping DIY tracker {tracker_number}: "
                f"{len(identity_keys)} identity key candidates, exactly one needed."
            )
            continue

        new_truncated_ids = UploadPrecomputedPublicKeyIdsRequest.DevicePublicKeyIds()
        new_truncated_ids.pairDate = registration.pairDate
        new_truncated_ids.canonicId.id = canonic_id
        start_timestamp = int(time.time() - hours_to_seconds(3))
        next_eids = get_next_eids(
            identity_keys[0],
            new_truncated_ids.pairDate,
            start_timestamp,
            duration_seconds=max_truncated_eid_seconds_server,
        )
        for next_eid in next_eids:
            new_truncated_ids.clientList.publicKeyIdInfo.append(next_eid)
        all_device_eids.append(new_truncated_ids)

    if not all_device_eids:
        return

    total = len(all_device_eids)
    batches = [
        all_device_eids[i : i + _MAX_DEVICES_PER_BATCH]
        for i in range(0, total, _MAX_DEVICES_PER_BATCH)
    ]
    num_batches = len(batches)

    print(
        f"{_LOG_PREFIX} Updating your registered "
        f"{MICRO}C devices ({total} device(s) in {num_batches} batch(es))..."
    )

    for batch_idx, batch in enumerate(batches, 1):
        request = UploadPrecomputedPublicKeyIdsRequest()
        for device_eids in batch:
            request.deviceEids.append(device_eids)
        try:
            await async_spot_request(
                "UploadPrecomputedPublicKeyIds",
                request.SerializeToString(),
                cache=cache,
                empty_reply_ok=True,
            )
        except _PER_BATCH_ERRORS as exc:
            print(
                f"{_LOG_PREFIX} Failed to refresh custom trackers "
                f"(batch {batch_idx}/{num_batches}, {type(exc).__name__}). "
                "Please file a bug report. Continuing..."
            )
        except Exception as exc:  # noqa: BLE001 - CancelledError passes
            print(
                f"{_LOG_PREFIX} Stopped at batch {batch_idx}/{num_batches} "
                f"({type(exc).__name__}). The remaining batches were not sent."
            )
            return


def get_next_eids(
    eik: bytes, pair_date: int, start_date: int, duration_seconds: int
) -> list[PublicKeyIdList.PublicKeyIdInfo]:
    duration_seconds = int(duration_seconds)
    public_key_id_list: list[PublicKeyIdList.PublicKeyIdInfo] = []

    start_offset = start_date - pair_date
    current_time_offset = start_offset - (start_offset % ROTATION_PERIOD)

    static_eid = generate_eid_variant(eik, 0, EidVariant.LEGACY_SECP160R1_X20_BE)

    while current_time_offset <= start_offset + duration_seconds:
        timestamp = pair_date + current_time_offset

        info = PublicKeyIdList.PublicKeyIdInfo()
        info.timestamp.seconds = timestamp
        info.publicKeyId.truncatedEid = static_eid[:10]

        public_key_id_list.append(info)

        current_time_offset += 1024

    return public_key_id_list
