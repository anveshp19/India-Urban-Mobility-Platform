"""Gold namespace and destination allowlist."""
from dataclasses import dataclass

GOLD_DATASETS = (
    "gold_station_summary", "gold_route_summary", "gold_trip_summary",
    "gold_service_calendar", "gold_mobility_daily_metrics", "gold_network_connectivity",
)
GOLD_REJECTION_TABLE = "gold_quality_rejections"


@dataclass(frozen=True)
class GoldConfig:
    catalog: str = "anvesh"
    schema: str = "gold"
    silver_catalog: str = "anvesh"

    def __post_init__(self):
        for value in (self.catalog, self.schema, self.silver_catalog):
            if not value or not value.replace("_", "").isalnum():
                raise ValueError("Catalog and schema must be simple Unity Catalog identifiers.")
        if self.schema.casefold() in {"default", "silver", "bronze_staging", "bronze_control"}:
            raise ValueError("Gold outputs must use a dedicated schema, separate from Bronze and Silver.")

    @property
    def namespace(self):
        return f"{self.catalog}.{self.schema}"

    @property
    def destinations(self):
        return {name: f"{self.namespace}.{name}" for name in (*GOLD_DATASETS, GOLD_REJECTION_TABLE)}

    def validate_destination(self, table_name):
        if table_name not in self.destinations.values():
            raise ValueError(f"Destination is outside the Gold allowlist: {table_name!r}")
        return table_name
