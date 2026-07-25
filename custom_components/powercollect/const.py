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
# Minimum spacing between retries of a queued reading that keeps failing, so a
# blocked queue does not resubmit the same payload once per incoming reading.
HEAD_RETRY_BACKOFF = timedelta(seconds=30)
# How long a single reading the server keeps rejecting with a 5xx may block the
# readings queued behind it before it is given up on.
HEAD_BLOCK_TIMEOUT = timedelta(minutes=15)
STORAGE_VERSION = 1
