"""The PowerCollect integration."""

from datetime import datetime
import logging
from random import uniform

from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN, Platform, UnitOfPower
from homeassistant.core import (
    CALLBACK_TYPE,
    Event,
    EventStateChangedData,
    EventStateReportedData,
    HomeAssistant,
    callback,
)
from homeassistant.exceptions import (
    ConfigEntryError,
    ConfigEntryNotReady,
    HomeAssistantError,
)
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.event import (
    async_call_later,
    async_track_state_change_event,
    async_track_state_report_event,
)
from homeassistant.util.unit_conversion import PowerConverter

from .api import (
    POWERCOLLECT_BASE_URL,
    PowerCollectAPI,
    PowerCollectAuthError,
    PowerCollectConnError,
)
from .cache import SubmissionCache, async_remove_cache
from .config_flow import MeterListEntry
from .const import (
    BATCH_INTERVAL_MAX,
    BATCH_INTERVAL_MIN,
    CONF_ORPHANED_METERS,
    DEBOUNCE_DELAY,
    DEBOUNCE_MAX_WAIT,
    DOMAIN,
)
from .data import PowerCollectConfigEntry, PowerCollectData

_LOGGER = logging.getLogger(__name__)

_PLATFORMS: list[Platform] = [Platform.SENSOR]


def _unknown_meter_issue_prefix(entry_id: str) -> str:
    return f"unknown_meter_{entry_id}_"


def _rejected_client_issue_id(entry_id: str) -> str:
    return f"rejected_client_{entry_id}"


@callback
def _async_create_rejected_client_issue(
    hass: HomeAssistant, entry: PowerCollectConfigEntry
) -> None:
    """Show that the server rejects the client, offering to remove the integration.

    Deactivating a client, its household or the whole account deletes the client's
    API keys, so all of them end up here.
    """
    ir.async_create_issue(
        hass,
        DOMAIN,
        _rejected_client_issue_id(entry.entry_id),
        is_fixable=True,
        is_persistent=False,
        severity=ir.IssueSeverity.ERROR,
        translation_key="rejected_client",
        translation_placeholders={"title": entry.title},
        data={"entry_id": entry.entry_id},
    )


@callback
def _async_sync_unknown_meter_issues(
    hass: HomeAssistant, entry_id: str, orphaned_meters: list[MeterListEntry]
) -> None:
    """Show one repair issue per orphaned meter, and none for any other meter."""
    prefix = _unknown_meter_issue_prefix(entry_id)
    wanted = {prefix + meter.meter_id: meter for meter in orphaned_meters}

    for domain, issue_id in list(ir.async_get(hass).issues):
        if domain == DOMAIN and issue_id.startswith(prefix) and issue_id not in wanted:
            ir.async_delete_issue(hass, DOMAIN, issue_id)

    for issue_id, meter in wanted.items():
        ir.async_create_issue(
            hass,
            DOMAIN,
            issue_id,
            is_fixable=True,
            is_persistent=False,
            severity=ir.IssueSeverity.WARNING,
            translation_key="unknown_meter",
            translation_placeholders={"meter": meter.name},
            data={"entry_id": entry_id, "meter_id": meter.meter_id},
        )


@callback
def _build_payload(hass: HomeAssistant, entity_ids: list[str]) -> dict[str, float]:
    """Build a reading from the current states of a meter's entities."""
    payload: dict[str, float] = {}

    for e_id in entity_ids:
        state_obj = hass.states.get(e_id)
        if state_obj is None or state_obj.state in (STATE_UNAVAILABLE, STATE_UNKNOWN):
            continue

        try:
            val = float(state_obj.state)
            d_class = state_obj.attributes.get("device_class")

            if d_class == "power":
                raw_unit = state_obj.attributes.get(
                    "unit_of_measurement", UnitOfPower.WATT
                )
                payload["power"] = PowerConverter.convert(
                    val, raw_unit, UnitOfPower.WATT
                )
            elif d_class == "energy":
                payload["energy"] = val
            elif d_class == "voltage":
                payload["voltage"] = val
            elif d_class == "current":
                payload["current"] = val

        except ValueError, HomeAssistantError:
            # Non-numeric state, or a unit PowerConverter does not know.
            # Skipping the entity keeps the rest of the meter's snapshot
            # submittable.
            _LOGGER.debug("Skipping unusable state for %s", e_id)

    return payload


async def async_setup_entry(
    hass: HomeAssistant, entry: PowerCollectConfigEntry
) -> bool:
    """Set up PowerCollect from a config entry."""

    api = PowerCollectAPI(
        base_url=POWERCOLLECT_BASE_URL,
        api_key=entry.data["api_key"],
        client_id=entry.data["clientId"],
        session=async_get_clientsession(hass),
    )

    # refresh so the stored client ID does not short-circuit the request: the
    # point here is to find out whether the API key still works.
    try:
        await api.get_client_id(refresh=True)
    except PowerCollectAuthError as e:
        _async_create_rejected_client_issue(hass, entry)
        raise ConfigEntryError(f"PowerCollect rejected the API key: {e}") from e
    except PowerCollectConnError as e:
        raise ConfigEntryNotReady(f"Cannot connect to PowerCollect: {e}") from e
    ir.async_delete_issue(hass, DOMAIN, _rejected_client_issue_id(entry.entry_id))

    meters = [
        MeterListEntry(
            meter_id=m["meter_id"],
            name=m["name"],
            vendor=m["vendor"],
            model=m["model"],
            entity_ids=m["entity_ids"],
        )
        for m in entry.data.get("meters", [])
    ]

    # Meters the server no longer knows. Nothing is collected for them until the
    # user re-registers or removes them through the repair issue.
    orphaned = set(entry.data.get(CONF_ORPHANED_METERS, [])) & {
        meter.meter_id for meter in meters
    }
    _async_sync_unknown_meter_issues(
        hass, entry.entry_id, [m for m in meters if m.meter_id in orphaned]
    )

    @callback
    def _meter_unknown(meter_id: str) -> None:
        if meter_id in orphaned or meter_id not in {m.meter_id for m in meters}:
            return
        _LOGGER.warning(
            "PowerCollect does not know meter %s anymore, stopped collecting its "
            "readings",
            meter_id,
        )
        orphaned.add(meter_id)
        hass.config_entries.async_update_entry(
            entry, data={**entry.data, CONF_ORPHANED_METERS: sorted(orphaned)}
        )
        _async_sync_unknown_meter_issues(
            hass, entry.entry_id, [m for m in meters if m.meter_id in orphaned]
        )

    @callback
    def _auth_rejected() -> None:
        _LOGGER.warning("PowerCollect keeps rejecting the API key")
        _async_create_rejected_client_issue(hass, entry)

    # Readings that could not be submitted (offline/server down) wait here
    # and are resubmitted once the server is reachable again.
    cache = SubmissionCache(hass, entry.entry_id, api, _meter_unknown, _auth_rejected)
    await cache.async_load()

    entry.runtime_data = PowerCollectData(api=api, cache=cache)
    await hass.config_entries.async_forward_entry_setups(entry, _PLATFORMS)

    # Holds the active debounce timers for each meter to group rapid updates
    debounce_timers: dict[str, CALLBACK_TYPE] = {}
    # Monotonic time the current debounce window opened, per meter
    debounce_started: dict[str, float] = {}
    # Last timestamp submitted per meter, to skip same-second resubmissions
    # the server would reject as duplicates
    last_submitted: dict[str, str] = {}

    @callback
    def state_handler(
        event: Event[EventStateChangedData] | Event[EventStateReportedData],
    ) -> None:
        """Handle state writes for observed entities."""
        entity_id = event.data["entity_id"]
        state = event.data["new_state"]

        if state is None or state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN):
            return

        # 1. Find which meter triggered this event
        target_meter = None
        for meter_entry in meters:
            if entity_id in meter_entry.entity_ids:
                target_meter = meter_entry
                break

        if not target_meter or target_meter.meter_id in orphaned:
            return

        meter_id = target_meter.meter_id

        # 2. DEBOUNCE: If a timer is already running for this meter, cancel it!
        window_opened = debounce_started.setdefault(meter_id, hass.loop.time())
        if hass.loop.time() - window_opened >= DEBOUNCE_MAX_WAIT:
            # A meter whose entities write faster than DEBOUNCE_DELAY would
            # otherwise reset the countdown forever and never submit anything.
            # Let the timer that is already armed run out instead.
            return

        if meter_id in debounce_timers:
            debounce_timers[meter_id]()  # Calling the unsubscribe function

        # 3. Build and send the payload
        @callback
        def _collect_and_send(now: datetime) -> None:
            # Clear the timer record
            debounce_timers.pop(meter_id, None)
            debounce_started.pop(meter_id, None)

            # All of the meter's entities are read, not just the one that
            # fired, so that every reading is a complete snapshot.
            current_payload = _build_payload(hass, target_meter.entity_ids)

            if not current_payload:
                return

            # Format: 2024-06-01T12:00:00Z
            iso_timestamp = (
                now.replace(microsecond=0).isoformat().replace("+00:00", "Z")
            )

            if last_submitted.get(meter_id) == iso_timestamp:
                return
            last_submitted[meter_id] = iso_timestamp

            # 4. Queue the reading. The queue is drained by the batch timer below,
            # so a reading never causes a request of its own. Enqueueing also means
            # the reading survives (on disk) if the connection or the server is down.
            cache.async_add(meter_id, iso_timestamp, current_payload)

        debounce_timers[meter_id] = async_call_later(
            hass, DEBOUNCE_DELAY, _collect_and_send
        )

    # Build the master list of entities to listen to
    entities_to_track = [
        entity_id for meter in meters for entity_id in meter.entity_ids
    ]

    if entities_to_track:
        entry.async_on_unload(
            async_track_state_change_event(
                hass,
                entities_to_track,
                state_handler,
            )
        )
        # A meter reporting an unchanged value (steady load, idle plug) only
        # fires EVENT_STATE_REPORTED. Without this the donation stalls for as
        # long as the reading happens to stay constant.
        entry.async_on_unload(
            async_track_state_report_event(
                hass,
                entities_to_track,
                state_handler,
            )
        )

    # Queued readings are submitted as one batch per interval. The interval is drawn
    # anew every time so that installations do not drift into a shared tick and hit
    # the server in bursts.
    cancel_flush: CALLBACK_TYPE | None = None

    async def _flush(now: datetime) -> None:
        nonlocal cancel_flush
        cancel_flush = None
        await cache.async_flush()
        _schedule_flush(uniform(BATCH_INTERVAL_MIN, BATCH_INTERVAL_MAX))

    @callback
    def _schedule_flush(delay: float) -> None:
        nonlocal cancel_flush
        cancel_flush = async_call_later(hass, delay, _flush)

    # Readings restored from disk are submitted by the first flush rather than right
    # away, and that first delay covers the whole interval, so that many installations
    # restarting at once do not all submit at the same moment.
    _schedule_flush(uniform(0, BATCH_INTERVAL_MAX))

    @callback
    def _cancel_flush() -> None:
        if cancel_flush is not None:
            cancel_flush()

    entry.async_on_unload(_cancel_flush)

    # Clean up any timers if the integration is unloaded
    @callback
    def _cancel_timers() -> None:
        for cancel_timer in debounce_timers.values():
            cancel_timer()

    entry.async_on_unload(_cancel_timers)

    return True


async def async_unload_entry(
    hass: HomeAssistant, entry: PowerCollectConfigEntry
) -> bool:
    """Unload a config entry."""
    unloaded = await hass.config_entries.async_unload_platforms(entry, _PLATFORMS)
    if unloaded:
        await entry.runtime_data.cache.async_save()
    return unloaded


async def async_remove_entry(
    hass: HomeAssistant, entry: PowerCollectConfigEntry
) -> None:
    """Delete the cached readings and repair issues when the config entry is removed."""
    await async_remove_cache(hass, entry.entry_id)
    _async_sync_unknown_meter_issues(hass, entry.entry_id, [])
    ir.async_delete_issue(hass, DOMAIN, _rejected_client_issue_id(entry.entry_id))
