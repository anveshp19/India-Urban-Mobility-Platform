"""Dependency analysis and conservative snapshot strategies for GTFS changes."""
from dataclasses import dataclass

# Dependencies are used to report the affected surface. The current Silver
# writer consumes a complete manifest and Gold contains aggregates, therefore
# any change uses a complete ten-feed Bronze snapshot, full Silver processing,
# and full Gold aggregate recomputation.
SILVER_DEPENDENCIES = {
    "stops": {"stops", "stop_times"},
    "routes": {"routes", "trips", "stop_times", "fare_rules"},
    "agency": {"agency", "routes"},
    "calendar": {"calendar", "trips"},
    "trips": {"trips", "stop_times"},
    "stop_times": {"stop_times"},
    "shapes": {"shapes", "trips"},
    "fare_attributes": {"fare_attributes", "fare_rules"},
    "fare_rules": {"fare_rules"},
    "feed_info": {"feed_info"},
}
GOLD_DEPENDENCIES = {
    "stops": {"gold_station_summary", "gold_network_connectivity", "gold_mobility_daily_metrics"},
    "routes": {"gold_route_summary", "gold_trip_summary", "gold_station_summary",
               "gold_mobility_daily_metrics", "gold_network_connectivity"},
    "trips": {"gold_trip_summary", "gold_route_summary", "gold_station_summary",
              "gold_mobility_daily_metrics", "gold_network_connectivity"},
    "stop_times": {"gold_trip_summary", "gold_route_summary", "gold_station_summary",
                   "gold_mobility_daily_metrics", "gold_network_connectivity"},
    "calendar": {"gold_service_calendar", "gold_trip_summary", "gold_mobility_daily_metrics"},
}


@dataclass(frozen=True)
class IncrementalPlan:
    changed_bronze_datasets: tuple[str, ...]
    affected_silver_datasets: tuple[str, ...]
    affected_gold_datasets: tuple[str, ...]
    bronze_strategy: str
    silver_strategy: str
    gold_strategy: str


@dataclass(frozen=True)
class IncrementalBronzeResult:
    ingestion_result: object | None
    source_records: tuple[object, ...]
    plan: IncrementalPlan
    no_changes: bool


def plan_incremental(changed_bronze_datasets):
    bronze = tuple(sorted({name.removeprefix("bronze_") for name in changed_bronze_datasets}))
    silver, gold = set(), set()
    for dataset in bronze:
        silver.update(SILVER_DEPENDENCIES.get(dataset, {dataset}))
        gold.update(GOLD_DEPENDENCIES.get(dataset, set()))
    if bronze:
        # Preserve the manifest's exactly-one-success-per-feed contract and
        # fully rebuild aggregates whose prior state cannot be safely subtracted.
        silver.update(SILVER_DEPENDENCIES)
        gold.update({"gold_station_summary", "gold_route_summary", "gold_trip_summary",
                     "gold_service_calendar", "gold_mobility_daily_metrics",
                     "gold_network_connectivity"})
    return IncrementalPlan(
        changed_bronze_datasets=bronze,
        affected_silver_datasets=tuple(sorted(silver)),
        affected_gold_datasets=tuple(sorted(gold)),
        bronze_strategy="NO_OP" if not bronze else "FULL_TEN_FEED_SNAPSHOT",
        silver_strategy="NO_OP" if not bronze else "FULL_SILVER_RECOMPUTE",
        gold_strategy="NO_OP" if not bronze else "FULL_GOLD_RECOMPUTE",
    )
