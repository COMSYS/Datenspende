"""Constants for the PowerCollect integration."""

from datetime import timedelta

DOMAIN = "powercollect"
NAME = "COMSYS Datenspende"

# Group the state writes of a meter's entities into one reading. MAX_WAIT caps
# how long a chatty meter can keep pushing the countdown back.
DEBOUNCE_DELAY = 0.1
DEBOUNCE_MAX_WAIT = 2.0

# Offline submission cache
MAX_CACHED_READINGS = 10_000
CACHE_FLUSH_INTERVAL = timedelta(minutes=5)
# Consecutive failures on the same queued reading before it is reported
HEAD_RETRY_WARN_AFTER = 20
STORAGE_VERSION = 1
