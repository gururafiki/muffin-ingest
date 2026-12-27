"""The grid of the industries family: thirteen fixed buckets of companies, one asked a week."""

from datetime import timedelta

import dagster as dg
from muffin_ingest.facets import industries

#: STATIC, because the number of buckets never follows the number of companies: a grid that did
#: would move every company to another week each time one was added.
industry_buckets = dg.StaticPartitionsDefinition(list(industries.BUCKET_KEYS))

#: A bucket lands every week, so ten days without one means the schedule stopped or a week failed.
FRESH = dg.FreshnessPolicy.time_window(fail_window=timedelta(days=10))
