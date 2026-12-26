# custom_components/googlefindmy/orphaned_token_files.py
"""Find, report and delete token files that no config entry owns any more."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import stat
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir
from homeassistant.util import dt as dt_util

from .const import DOMAIN, ISSUE_ORPHANED_TOKEN_FILES_KEY, STORAGE_KEY
from .ha_typing import callback

_LOGGER = logging.getLogger(__name__)

# ``homeassistant.helpers.storage.STORAGE_DIR``, part of its on-disk layout.
_STORAGE_DIR = ".storage"
_LOCK_KEY = "orphaned_token_files_lock"
_REMOVING_KEY = "orphaned_token_files_removing"
_ENTRY_ID = r"(?P<entry_id>[0-9A-HJKMNP-TV-Z]{26}|[0-9a-f]{32})"
_TOKEN_FILE = re.compile(rf"{re.escape(STORAGE_KEY)}_{_ENTRY_ID}")
_CORRUPT_COPY = re.compile(rf"{re.escape(STORAGE_KEY)}_{_ENTRY_ID}\.corrupt\..+")


@dataclass(frozen=True, slots=True)
class OrphanScan:
    """Orphaned token files by name with their modification time."""

    orphans: dict[str, float]
    corrupt_copies: int

    @property
    def issue_id(self) -> str:
        """Return the issue id of exactly this set of files."""
        digest = hashlib.sha256("\n".join(sorted(self.orphans)).encode()).hexdigest()
        return f"{ISSUE_ORPHANED_TOKEN_FILES_KEY}_{digest[:12]}"

    @property
    def placeholders(self) -> dict[str, str]:
        """Return number and dates; never a name, an id or an account."""
        times = self.orphans.values()
        return {
            "count": str(len(self.orphans)),
            "oldest": _local_date(min(times)),
            "newest": _local_date(max(times)),
            "corrupt_count": str(self.corrupt_copies),
        }


def _local_date(timestamp: float) -> str:
    moment: datetime = dt_util.as_local(datetime.fromtimestamp(timestamp, UTC))
    return moment.date().isoformat()


def _list_files(directory: str) -> tuple[dict[str, float], int]:
    """List token files and count damaged copies (blocking)."""
    files: dict[str, float] = {}
    corrupt = 0
    for name in os.listdir(directory):
        is_token = _TOKEN_FILE.fullmatch(name) is not None
        if not is_token and _CORRUPT_COPY.fullmatch(name) is None:
            continue
        try:
            info = os.lstat(os.path.join(directory, name))
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode):
            continue
        if is_token:
            files[name] = info.st_mtime
        else:
            corrupt += 1
    return files, corrupt


def _unlink_regular(path: str) -> bool:
    """Delete a regular file; True when it is gone afterwards (blocking)."""
    try:
        if not stat.S_ISREG(os.lstat(path).st_mode):
            return False
        os.unlink(path)
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return True


@callback
def _owned_names(hass: HomeAssistant) -> set[str]:
    """Return the file names of all entries: disabled, ignored, any domain.

    An entry that is being removed counts until its own clean-up is done.
    """
    entry_ids = {entry.entry_id for entry in hass.config_entries.async_entries()}
    return {f"{STORAGE_KEY}_{entry_id}" for entry_id in entry_ids | _removing(hass)}


@callback
def _removing(hass: HomeAssistant) -> set[str]:
    removing: set[str] = hass.data.setdefault(DOMAIN, {}).setdefault(
        _REMOVING_KEY, set()
    )
    return removing


@callback
def async_hold_removed_entry(hass: HomeAssistant, entry_id: str) -> None:
    """Keep the file of an entry owned while its removal still runs.

    Home Assistant drops the entry before it calls ``async_remove_entry``. A
    scan in between would report a file that is about to go, and replacing the
    issue would lose that the user ignored it. ``async_refresh_issue`` with
    ``removed_entry_id`` ends the hold.
    """
    _removing(hass).add(entry_id)


def _lock(hass: HomeAssistant) -> asyncio.Lock:
    lock: asyncio.Lock = hass.data.setdefault(DOMAIN, {}).setdefault(
        _LOCK_KEY, asyncio.Lock()
    )
    return lock


async def async_scan(hass: HomeAssistant) -> OrphanScan:
    """Return the orphaned token files. Raises ``OSError``."""
    files, corrupt = await hass.async_add_executor_job(
        _list_files, hass.config.path(_STORAGE_DIR)
    )
    # Read the entries after the listing: an entry exists before its file.
    owned = _owned_names(hass)
    return OrphanScan({n: t for n, t in files.items() if n not in owned}, corrupt)


async def async_delete(hass: HomeAssistant, names: Iterable[str]) -> tuple[int, int]:
    """Delete those of ``names`` that are still orphaned: (deleted, failed)."""
    deleted = failed = 0
    async with _lock(hass):
        current = (await async_scan(hass)).orphans
        for name in sorted(set(names) & current.keys()):
            if name in _owned_names(hass):
                continue
            if await hass.async_add_executor_job(
                _unlink_regular, hass.config.path(_STORAGE_DIR, name)
            ):
                deleted += 1
            else:
                failed += 1
    return deleted, failed


async def async_refresh_issue(
    hass: HomeAssistant, removed_entry_id: str | None = None
) -> None:
    """Match the repair issue to the files on disk; never raises.

    When the files cannot be listed, an existing issue stays as it is.
    ``removed_entry_id`` ends the hold on that entry. Under the lock, so that no
    scan which listed its file before the clean-up compares it afterwards.
    """
    try:
        async with _lock(hass):
            if removed_entry_id is not None:
                _removing(hass).discard(removed_entry_id)
            _publish(hass, await async_scan(hass))
    except Exception as err:  # noqa: BLE001 - housekeeping must never raise
        _LOGGER.debug("Looking for unused files failed: %s", type(err).__name__)


@callback
def _publish(hass: HomeAssistant, scan: OrphanScan) -> None:
    """Keep one issue for the current set of files and drop every other one."""
    wanted = scan.issue_id if scan.orphans else None
    for _, issue_id in list(ir.async_get(hass).issues):
        if issue_id != wanted and issue_id.startswith(
            f"{ISSUE_ORPHANED_TOKEN_FILES_KEY}_"
        ):
            ir.async_delete_issue(hass, DOMAIN, issue_id)
    if wanted is None:
        return
    ir.async_create_issue(
        hass,
        DOMAIN,
        wanted,
        is_fixable=True,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_ORPHANED_TOKEN_FILES_KEY,
        translation_placeholders=scan.placeholders,
    )
