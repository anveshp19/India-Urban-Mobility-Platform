"""Gold quality checks implemented on the project's supported GTFS fields."""
from ingestion.quality import DEFAULT_QUALITY_POLICY, QualityPolicy, QualityReport, Severity


class GoldQualityError(ValueError):
    def __init__(self, message, *, metrics=None, quality_results=()):
        self.metrics = metrics or {}
        self.quality_results = tuple(quality_results)
        super().__init__(message)


KEYS = {
    "gold_station_summary": ("station_id",), "gold_route_summary": ("route_id",),
    "gold_trip_summary": ("trip_id",), "gold_service_calendar": ("service_id",),
    "gold_mobility_daily_metrics": ("date_key",), "gold_network_connectivity": ("station_id",),
}
SOURCE_KEYS = {
    "gold_station_summary": ("stops", "stop_id", "station_id"),
    "gold_route_summary": ("routes", "route_id", "route_id"),
    "gold_trip_summary": ("trips", "trip_id", "trip_id"),
    "gold_service_calendar": ("calendar", "service_id", "service_id"),
}


def _key_difference(source, source_key, output, output_key):
    from pyspark.sql import functions as F
    source_keys = source.select(F.col(source_key).alias("_source_key")).distinct()
    output_keys = output.select(F.col(output_key).alias("_output_key")).distinct()
    missing = source_keys.join(output_keys,
        source_keys._source_key == output_keys._output_key, "left_anti").count()
    extra = output_keys.join(source_keys,
        output_keys._output_key == source_keys._source_key, "left_anti").count()
    return int(missing), int(extra)


def validate_products(products, rejected, *, pipeline_run_id="unknown",
                      stage_execution_id=None, policy: QualityPolicy | None = None,
                      source_frames=None, report: QualityReport | None = None):
    """Validate all Gold products and return row metrics; blocking checks raise.

    Aggregated products are not compared by source/output row equality. Their
    consistency is checked using business relationships and documented counts.
    """
    report = report or QualityReport(pipeline_run_id, stage_execution_id,
                                     policy or DEFAULT_QUALITY_POLICY)
    metrics = {}
    for name, frame in products.items():
        required = KEYS[name]
        missing_columns = sorted(set(required) - set(frame.columns))
        report.add(name, "required_columns", expected=list(required),
                   actual=list(frame.columns), passed=not missing_columns,
                   error_details=(f"missing required columns {missing_columns}" if missing_columns else None))
        if missing_columns:
            continue
        count = int(frame.count())
        nulls = sum(int(frame.where(f"`{key}` IS NULL").count()) for key in required)
        duplicate_count = count - int(frame.select(*required).distinct().count())
        metrics[name] = {"output_count": count, "null_key_count": nulls,
                         "duplicate_key_count": duplicate_count}
        report.add(name, "empty_dataset", expected="> 0", actual=count,
                   passed=count > 0, error_details="empty output in Gold dataset" if not count else None)
        report.add(name, "null_business_key", expected=0, actual=nulls,
                   passed=nulls == 0, error_details=f"{nulls} null business key values" if nulls else None)
        report.add(name, "duplicate_business_key", expected=0, actual=duplicate_count,
                   passed=duplicate_count == 0,
                   error_details=f"{duplicate_count} duplicate business keys" if duplicate_count else None)

        if source_frames and name in SOURCE_KEYS:
            source_name, source_key, output_key = SOURCE_KEYS[name]
            missing_keys, extra_keys = _key_difference(source_frames[source_name], source_key, frame, output_key)
            metrics[name]["missing_key_count"] = missing_keys
            metrics[name]["extra_key_count"] = extra_keys
            report.add(name, "missing_source_keys", expected=0, actual=missing_keys,
                       passed=missing_keys == 0,
                       error_details=f"{missing_keys} source business keys missing from Gold" if missing_keys else None)
            report.add(name, "unexpected_gold_keys", expected=0, actual=extra_keys,
                       passed=extra_keys == 0,
                       error_details=f"{extra_keys} Gold keys absent from current Silver" if extra_keys else None)

    rejected_count = int(rejected.count()) if rejected is not None else 0
    metrics["rejected_count"] = rejected_count
    report.add("__gold__", "rejected_records", expected=0, actual=rejected_count,
               passed=rejected_count == 0, rejected_row_count=rejected_count,
               error_details=f"{rejected_count} records were quarantined" if rejected_count else None)

    if "gold_trip_summary" in products and "gold_route_summary" in products:
        trips, routes = products["gold_trip_summary"], products["gold_route_summary"]
        orphans = int(trips.join(routes.select("route_id").distinct(), "route_id", "left_anti").count())
        metrics["trip_route_orphans"] = orphans
        report.add("gold_trip_summary", "trip_route_referential_integrity", expected=0,
                   actual=orphans, passed=orphans == 0,
                   error_details=f"trip-to-route referential integrity failed for {orphans} rows" if orphans else None)
        trip_count = int(trips.count())
        route_trip_count = int(routes.agg({"trip_count": "sum"}).first()[0] or 0)
        metrics["aggregate_trip_count_check"] = {"trip_rows": trip_count, "route_trip_sum": route_trip_count}
        report.add("gold_route_summary", "trip_aggregate_consistency", expected=trip_count,
                   actual=route_trip_count, passed=trip_count == route_trip_count,
                   error_details=f"route trip aggregate ({route_trip_count}) differs from trip rows ({trip_count})" if trip_count != route_trip_count else None)
    if "gold_trip_summary" in products and "gold_service_calendar" in products:
        trips, services = products["gold_trip_summary"], products["gold_service_calendar"]
        orphans = int(trips.join(services.select("service_id").distinct(), "service_id", "left_anti").count())
        metrics["trip_service_orphans"] = orphans
        report.add("gold_trip_summary", "trip_service_referential_integrity", expected=0,
                   actual=orphans, passed=orphans == 0,
                   error_details=f"trip-to-service referential integrity failed for {orphans} rows" if orphans else None)
    if "gold_trip_summary" in products:
        frame = products["gold_trip_summary"]
        if "scheduled_duration_seconds" in frame.columns:
            invalid = int(frame.where("scheduled_duration_seconds < 0").count())
            metrics["invalid_trip_duration_count"] = invalid
            report.add("gold_trip_summary", "invalid_trip_duration", expected=0,
                       actual=invalid, passed=invalid == 0,
                       error_details=f"{invalid} trip durations are negative" if invalid else None)

    report.add("__gold__", "legitimate_aggregation", expected="documented aggregation rules",
               actual="row counts may reduce or expand by service date", passed=True,
               severity=Severity.INFO)
    if report.blocking_failures:
        details = [item.error_details or item.check_name for item in report.blocking_failures]
        raise GoldQualityError("Gold quality validation failed: " + "; ".join(details),
                               metrics=metrics, quality_results=report.results)
    return metrics
