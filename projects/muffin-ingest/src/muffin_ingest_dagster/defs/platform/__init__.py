"""The code location itself: the heartbeat, the automation sensor and the event log's upkeep.

STORAGE RETENTION USED TO LIVE HERE AND WAS RETIRED 2026-09-19. `prune_dagster_storage` deleted runs
older than 90 days along with their events — and `get_materialized_partitions` reads exactly those
events, so it was deleting the partition grid, which the price lane now uses as its record of what
has been collected. Measured before removing it: the steady state is ~1 MB/day, so the job was
reclaiming about 365 MB a year to do that, and Dagster's partial index on
`(asset_key, dagster_event_type, partition, id)` serves the grid query whatever the row count.

Dagster OSS prunes nothing by itself: `dagster.yaml`'s `retention:` covers schedule, sensor and
auto-materialize TICKS only. By 2026-12-23 the log had reached 19 GB (~200,000 events a day, the
grids having multiplied it), so `event_log.py` deletes what a later event of the same partition
replaced, and never a partition's newest.
"""
