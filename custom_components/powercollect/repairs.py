"""Repair flows for the PowerCollect integration."""

from typing import Any

from homeassistant.components.repairs import RepairsFlow
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResult

from .const import CONF_ORPHANED_METERS


class UnknownMeterRepairFlow(RepairsFlow):
    """Remove a meter the server no longer knows from the integration."""

    def __init__(self, entry_id: str, meter_id: str) -> None:
        """Initialize the flow for one meter of one config entry."""
        self._entry_id = entry_id
        self._meter_id = meter_id

    def _get_meter(self) -> dict[str, Any] | None:
        """Return the meter from the config entry, or None if it is gone."""
        entry = self.hass.config_entries.async_get_entry(self._entry_id)
        if entry is None:
            return None
        for meter in entry.data["meters"]:
            if meter["meter_id"] == self._meter_id:
                return meter
        return None

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Show the meter and the option to remove it."""
        meter = self._get_meter()
        if meter is None:
            return self.async_abort(reason="meter_not_found")

        return self.async_show_menu(
            step_id="init",
            menu_options=["remove"],
            description_placeholders={"meter": meter["name"]},
        )

    async def async_step_remove(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Remove the meter from the integration; the server already dropped it."""
        entry = self.hass.config_entries.async_get_entry(self._entry_id)
        meter = self._get_meter()
        if entry is None or meter is None:
            return self.async_abort(reason="meter_not_found")

        # Work on copies: the entry's data must not be changed in place.
        meters = list(entry.data["meters"])
        observed_devices = dict(entry.data.get("observed_devices", {}))
        manual_meters = dict(entry.data.get("manual_meters", {}))
        orphaned_meters = list(entry.data.get(CONF_ORPHANED_METERS, []))

        meters.remove(meter)

        if self._meter_id in orphaned_meters:
            orphaned_meters.remove(self._meter_id)

        # A hardware meter is listed in observed_devices; any other is a custom
        # meter, listed in manual_meters by its name.
        is_hardware = False
        for device_id, meter_id in list(observed_devices.items()):
            if meter_id == self._meter_id:
                del observed_devices[device_id]
                is_hardware = True

        if not is_hardware and meter["name"] in manual_meters:
            del manual_meters[meter["name"]]

        self.hass.config_entries.async_update_entry(
            entry,
            data={
                **entry.data,
                "meters": meters,
                "observed_devices": observed_devices,
                "manual_meters": manual_meters,
                CONF_ORPHANED_METERS: orphaned_meters,
            },
        )
        await self.hass.config_entries.async_reload(entry.entry_id)
        return self.async_create_entry(data={})


class RejectedClientRepairFlow(RepairsFlow):
    """Remove the integration after the server stopped accepting its client."""

    def __init__(self, entry_id: str) -> None:
        """Initialize the flow for one config entry."""
        self._entry_id = entry_id

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Show the option to remove the integration."""
        if self.hass.config_entries.async_get_entry(self._entry_id) is None:
            return self.async_abort(reason="entry_not_found")

        return self.async_show_menu(step_id="init", menu_options=["remove"])

    async def async_step_remove(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Remove the integration."""
        if self.hass.config_entries.async_get_entry(self._entry_id) is None:
            return self.async_abort(reason="entry_not_found")

        await self.hass.config_entries.async_remove(self._entry_id)
        return self.async_create_entry(data={})


async def async_create_fix_flow(
    hass: HomeAssistant, issue_id: str, data: dict[str, Any] | None
) -> RepairsFlow:
    """Create the flow that fixes a PowerCollect issue."""
    assert data is not None
    if "meter_id" in data:
        return UnknownMeterRepairFlow(data["entry_id"], data["meter_id"])
    return RejectedClientRepairFlow(data["entry_id"])
