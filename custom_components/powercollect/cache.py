"""Persistent offline cache for PowerCollect data submissions."""

import asyncio
from collections.abc import Callable
import logging
from typing import Any, TypedDict

from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers.storage import Store

from .api import (
    PowerCollectAPI,
    PowerCollectAuthError,
    PowerCollectConnError,
    PowerCollectDuplicateError,
    PowerCollectRequestError,
    PowerCollectServerError,
    columnar_payload,
)
from .const import (
    DOMAIN,
    HEAD_BLOCK_TIMEOUT,
    HEAD_RETRY_BACKOFF,
    MAX_BATCH_READINGS,
    MAX_CACHED_READINGS,
    MAX_CONSECUTIVE_REJECTIONS,
    STORAGE_VERSION,
)

_LOGGER = logging.getLogger(__name__)

SAVE_DELAY = 10


def _is_submittable(reading: dict[str, Any]) -> bool:
    """Return True if a reading can be encoded for the batch endpoint."""
    try:
        columnar_payload([reading])
    except KeyError, TypeError, ValueError:
        return False
    return True


class CacheData(TypedDict):
    """Payload of the cache's storage file."""

    pending: list[dict[str, Any]]
    donated: int


def _storage_key(entry_id: str) -> str:
    return f"{DOMAIN}.{entry_id}"


async def async_remove_cache(hass: HomeAssistant, entry_id: str) -> None:
    """Delete a config entry's cache file from disk."""
    store: Store[CacheData] = Store(hass, STORAGE_VERSION, _storage_key(entry_id))
    await store.async_remove()


class SubmissionCache:
    """Disk-backed FIFO queue of meter readings awaiting submission.

    Every reading is enqueued instead of being sent directly; a flush then
    drains the queue oldest-first. Readings collected while the server is
    unreachable are therefore delivered in order, with their original
    timestamps, once it is back. The queue survives Home Assistant restarts.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        entry_id: str,
        api: PowerCollectAPI,
        on_meter_unknown: Callable[[str], None],
        on_auth_rejected: Callable[[], None],
    ) -> None:
        """Initialize the cache for one config entry.
        """
        self._hass = hass
        self._api = api
        self._on_meter_unknown = on_meter_unknown
        self._on_auth_rejected = on_auth_rejected
        self._unknown_streaks: dict[str, int] = {}
        self._auth_rejections = 0
        self._store: Store[CacheData] = Store(
            hass, STORAGE_VERSION, _storage_key(entry_id)
        )
        self._save_requested_at: float | None = None
        self._pending: list[dict[str, Any]] = []
        self._donated = 0
        self._head_retries = 0
        self._head_blocked_since: float | None = None
        self._head_retry_after: float = 0.0
        self._listeners: set[CALLBACK_TYPE] = set()
        self._lock = asyncio.Lock()

    async def async_load(self) -> None:
        """Restore pending readings and the donation counter from disk."""
        data = await self._store.async_load()
        if data:
            self._pending = data["pending"]
            self._donated = data["donated"]

    @property
    def has_pending(self) -> bool:
        """Return True if readings are waiting to be submitted."""
        return bool(self._pending)

    @property
    def donated(self) -> int:
        """Return the number of readings the server has accepted."""
        return self._donated

    @callback
    def async_add_listener(self, listener: CALLBACK_TYPE) -> CALLBACK_TYPE:
        """Notify listener when the donation count changes; returns unsubscriber."""
        self._listeners.add(listener)

        @callback
        def _unsubscribe() -> None:
            self._listeners.discard(listener)

        return _unsubscribe

    async def async_save(self) -> None:
        """Write the queue to disk now, so a reload does not lose recent readings."""
        await self._store.async_save(
            CacheData(pending=self._pending, donated=self._donated)
        )

    @callback
    def async_add(
        self, meter_id: str, timestamp: str, fields: dict[str, float]
    ) -> None:
        """Queue a reading and schedule it to be written to disk."""
        self._pending.append({"meter_id": meter_id, "timestamp": timestamp, **fields})
        if len(self._pending) > MAX_CACHED_READINGS:
            del self._pending[: len(self._pending) - MAX_CACHED_READINGS]
            _LOGGER.debug(
                "Submission cache is full (%s readings), dropping oldest reading",
                MAX_CACHED_READINGS,
            )
        self._schedule_save()

    async def async_flush(self) -> None:
        """Submit queued readings oldest-first in batches until empty or the server fails."""
        # A running drain already picks up newly enqueued readings, so don't
        # queue up on the lock; this keeps flush tasks from piling up when
        # submissions fail slowly during an outage.
        if self._lock.locked():
            return
        if self._hass.loop.time() < self._head_retry_after:
            # The batch at the head is known to be failing, so retrying it right
            # away would only repeat the same request against a server that is
            # already struggling with it.
            return
        async with self._lock:
            donated_before = self._donated
            while self._pending:
                batch = self._pending[:MAX_BATCH_READINGS]
                unknown_meters: list[str] = []
                try:
                    accepted, unknown_meters = await self._api.submit_batch(batch)
                except (KeyError, TypeError, ValueError) as err:
                    # A reading restored from an older cache file can be missing
                    # fields or hold the wrong types, which already breaks
                    # encoding the request body. Escaping here would abort every
                    # future flush on the same batch and stall the donation for
                    # good.
                    if self._drop_malformed(batch, err):
                        # Retry the rest of the batch without the bad readings.
                        continue
                    _LOGGER.error(
                        "Dropping %s reading(s) that cannot be encoded: %s",
                        len(batch),
                        err,
                    )
                    accepted = 0
                except (PowerCollectRequestError, PowerCollectDuplicateError) as err:
                    # The server will reject this batch the same way every time, so
                    # keeping it would block everything queued behind it. A duplicate
                    # lands here too: the batch endpoint is idempotent, so readings it
                    # already has are normally skipped rather than reported, and if it
                    # does report them they are not worth retrying either.
                    _LOGGER.error(
                        "Dropping %s reading(s) the server permanently rejects: %s",
                        len(batch),
                        err,
                    )
                    accepted = 0
                except PowerCollectServerError as err:
                    # The server answered, so nothing is unreachable: it is
                    # failing on this batch in particular. Retrying is still
                    # worth it (the failure may be transient), but a batch the
                    # server never accepts must not hold up the queue forever --
                    # the readings behind it are worth more than these.
                    blocked_for = self._note_batch_failure(err, batch)
                    if blocked_for < HEAD_BLOCK_TIMEOUT.total_seconds():
                        break
                    _LOGGER.error(
                        "Server kept failing on this batch for %s, dropping its "
                        "%s reading(s) to unblock the %s queued behind it: %s",
                        HEAD_BLOCK_TIMEOUT,
                        len(batch),
                        len(self._pending) - len(batch),
                        err,
                    )
                    accepted = 0
                except (PowerCollectConnError, PowerCollectAuthError) as err:
                    # Server unreachable or rejecting the client as a whole:
                    # keep everything queued and retry on the next flush. A client
                    # rejected too often is reported, and the user can remove it.
                    self._note_batch_failure(err, batch)
                    if isinstance(err, PowerCollectAuthError):
                        self._auth_rejections += 1
                        if self._auth_rejections == MAX_CONSECUTIVE_REJECTIONS:
                            self._on_auth_rejected()
                    break
                else:
                    self._donated += accepted
                    self._auth_rejections = 0
                    self._note_unknown_meters(batch, unknown_meters)

                # The queue moved, so the head is no longer considered blocked.
                self._head_retries = 0
                self._head_blocked_since = None
                self._head_retry_after = 0.0

                if unknown_meters:
                    _LOGGER.warning(
                        "Server does not know meter(s) %s, dropping their readings",
                        ", ".join(unknown_meters),
                    )

                # Identity rather than slicing, because the cap in async_add may have
                # dropped head items while the submission was in flight.
                submitted = {id(item) for item in batch}
                unknown = set(unknown_meters)
                self._pending = [
                    reading
                    for reading in self._pending
                    if id(reading) not in submitted
                    and reading.get("meter_id") not in unknown
                ]
            self._schedule_save()
            if self._donated != donated_before:
                for listener in list(self._listeners):
                    listener()

    @callback
    def _note_unknown_meters(
        self, batch: list[dict[str, Any]], unknown_meters: list[str]
    ) -> None:
        """Count, per meter, the batches in a row that reported it as unknown."""
        for meter_id in {reading["meter_id"] for reading in batch}:
            if meter_id not in unknown_meters:
                self._unknown_streaks.pop(meter_id, None)
                continue
            streak = self._unknown_streaks.get(meter_id, 0) + 1
            self._unknown_streaks[meter_id] = streak
            if streak >= MAX_CONSECUTIVE_REJECTIONS:
                self._on_meter_unknown(meter_id)

    @callback
    def _note_batch_failure(self, err: Exception, batch: list[dict[str, Any]]) -> float:
        """Record a failed batch submission, returning how long it has blocked."""
        now = self._hass.loop.time()
        if self._head_blocked_since is None:
            self._head_blocked_since = now
        self._head_retries += 1
        self._head_retry_after = now + HEAD_RETRY_BACKOFF.total_seconds()

        blocked_for = now - self._head_blocked_since
        _LOGGER.debug(
            "Batch of %s reading(s) has failed %s time(s) over %.0fs and is "
            "blocking %s queued reading(s) behind it: %s",
            len(batch),
            self._head_retries,
            blocked_for,
            len(self._pending) - len(batch),
            err,
        )
        return blocked_for

    @callback
    def _drop_malformed(self, batch: list[dict[str, Any]], err: Exception) -> int:
        """Drop readings of a batch that cannot be encoded; returns how many."""
        malformed = [reading for reading in batch if not _is_submittable(reading)]
        if not malformed:
            # The batch failed to encode but no single reading is at fault, so
            # there is nothing to single out and the caller has to decide.
            return 0
        _LOGGER.error(
            "Dropping %s malformed cached reading(s) (%s): %s",
            len(malformed),
            err,
            malformed,
        )
        dropped = {id(reading) for reading in malformed}
        self._pending = [
            reading for reading in self._pending if id(reading) not in dropped
        ]
        return len(malformed)

    @callback
    def _schedule_save(self) -> None:
        # Store.async_delay_save pushes its pending write further out on every
        # call, so calling it once per reading starves the write indefinitely
        # and the queue would only reach disk on a clean shutdown. Request a
        # save at most once per SAVE_DELAY so it actually fires.
        now = self._hass.loop.time()
        if self._save_requested_at is not None and now - self._save_requested_at < (
            SAVE_DELAY
        ):
            return
        self._save_requested_at = now
        self._store.async_delay_save(
            lambda: CacheData(pending=self._pending, donated=self._donated), SAVE_DELAY
        )
