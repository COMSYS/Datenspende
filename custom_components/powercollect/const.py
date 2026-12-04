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
# Minimum spacing between retries of a queued batch that keeps failing, so a
# blocked queue does not resubmit the same payload on back-to-back flushes.
HEAD_RETRY_BACKOFF = timedelta(seconds=30)
# How long a batch the server keeps rejecting with a 5xx may block the readings
# queued behind it before it is given up on.
HEAD_BLOCK_TIMEOUT = timedelta(minutes=15)
STORAGE_VERSION = 1

# Number of consecutive rejections from the server that will trigger a UI warning.
MAX_CONSECUTIVE_REJECTIONS = 3

# Keys in the config entry data
CONF_ORPHANED_METERS = "orphaned_meters"

# Readings are submitted in batches rather than one request per reading. The interval is
# drawn anew from this range before every flush, which spreads the submissions of all
# installations out over time instead of aligning them on a shared tick.
BATCH_INTERVAL_MIN = 60
BATCH_INTERVAL_MAX = 90

# Readings per request. The server rejects batches above 10000.
MAX_BATCH_READINGS = 5_000
