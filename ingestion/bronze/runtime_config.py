"""Databricks runtime paths for the Hyderabad Metro GTFS source feeds."""

from pathlib import Path


# Existing Unity Catalog Volume used by the project notebooks.
DEFAULT_GTFS_SOURCE_DIR = Path(
    "/Volumes/anvesh/default/test/bronze/gtfs/hyderabad_metro"
)
