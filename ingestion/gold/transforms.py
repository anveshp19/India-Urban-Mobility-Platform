"""Spark-native GTFS Gold transformations; unsupported demand metrics are omitted."""
from __future__ import annotations


def _spark_functions():
    try:
        from pyspark.sql import functions as F
    except ImportError as error:
        raise RuntimeError("Gold Spark transformations require PySpark at execution time.") from error
    return F


def _lineage(df, bronze_pipeline_run_id, silver_execution_id, processed_at):
    F = _spark_functions()
    return (df.withColumn("source_bronze_pipeline_run_id", F.lit(bronze_pipeline_run_id))
            .withColumn("source_silver_execution_id", F.lit(silver_execution_id))
            .withColumn("processed_at", F.lit(processed_at).cast("timestamp")))


def _select_if_present(df, name, alias=None, cast=None):
    F = _spark_functions()
    if name not in df.columns:
        return F.lit(None).cast(cast or "string").alias(alias or name)
    expr = F.col(name)
    if cast:
        expr = expr.cast(cast)
    return expr.alias(alias or name)


def build_products(silver, bronze_pipeline_run_id, silver_execution_id, processed_at):
    """Return Gold dataframes keyed by dataset plus a reject dataframe.

    Input frames must already be restricted to the current Bronze/Silver run.
    GTFS calendar bounds are inclusive; extended stop times remain seconds
    since service-day midnight, so times such as 25:10 are never wrapped.
    Daily service dates reflect weekly calendar rules; calendar_dates exceptions
    are not present in this project's configured Silver input set.
    """
    F = _spark_functions()
    stops, routes, trips = silver["stops"], silver["routes"], silver["trips"]
    times, calendar = silver["stop_times"], silver["calendar"]
    rejects = None
    def reject_rows(frame, condition, reason, source_dataset):
        nonlocal rejects
        bad = (frame.where(condition).withColumn("rejection_reason", F.lit(reason))
               .withColumn("source_dataset", F.lit(source_dataset)))
        rejects = bad if rejects is None else rejects.unionByName(bad, allowMissingColumns=True)
        return frame.where(~condition)
    def reject_orphans(frame, key, references, reason, source_dataset):
        nonlocal rejects
        ref = references.select(key).distinct()
        orphan = frame.join(ref, key, "left_anti")
        orphan = (orphan.withColumn("rejection_reason", F.lit(reason))
                  .withColumn("source_dataset", F.lit(source_dataset)))
        rejects = orphan if rejects is None else rejects.unionByName(orphan, allowMissingColumns=True)
        return frame.join(ref, key, "left_semi")

    if {"start_date", "end_date"}.issubset(calendar.columns):
        calendar = reject_rows(calendar,
            F.col("start_date").isNull() | F.col("end_date").isNull() | (F.col("end_date") < F.col("start_date")),
            "INVALID_CALENDAR_DATE_RANGE", "calendar")
    if {"stop_lat", "stop_lon"}.issubset(stops.columns):
        stops = reject_rows(stops,
            F.col("stop_lat").isNull() | F.col("stop_lon").isNull() |
            (F.col("stop_lat") < -90) | (F.col("stop_lat") > 90) |
            (F.col("stop_lon") < -180) | (F.col("stop_lon") > 180),
            "INVALID_STATION_COORDINATES", "stops")

    trips = reject_rows(trips, F.col("trip_id").isNull(), "NULL_TRIP_ID", "trips")
    trips = reject_orphans(trips, "route_id", routes, "UNKNOWN_OR_NULL_ROUTE", "trips")
    trips = reject_orphans(trips, "service_id", calendar, "UNKNOWN_OR_NULL_SERVICE", "trips")
    valid_trip_ids = trips.select("trip_id").distinct()
    valid_stop_ids = stops.select("stop_id").distinct()
    times = reject_orphans(times, "trip_id", valid_trip_ids, "UNKNOWN_OR_NULL_TRIP", "stop_times")
    times = reject_orphans(times, "stop_id", valid_stop_ids, "UNKNOWN_OR_NULL_STOP", "stop_times")

    trip_activity = times.groupBy("trip_id").agg(
        F.count(F.lit(1)).cast("long").alias("stop_time_count"),
        F.countDistinct("stop_id").cast("long").alias("distinct_stop_count"),
        F.min("stop_sequence").cast("long").alias("first_stop_sequence"),
        F.max("stop_sequence").cast("long").alias("last_stop_sequence"),
        F.min("arrival_time_seconds").alias("first_arrival_seconds"),
        F.max("departure_time_seconds").alias("last_departure_seconds"),
    ).withColumn("scheduled_duration_seconds", F.when(
        F.col("last_departure_seconds") >= F.col("first_arrival_seconds"),
        F.col("last_departure_seconds") - F.col("first_arrival_seconds")
    ))

    trip_summary = trips.join(trip_activity, "trip_id", "left").select(
        F.trim("trip_id").alias("trip_id"), F.trim("route_id").alias("route_id"),
        F.trim("service_id").alias("service_id"),
        _select_if_present(trips, "direction_id", cast="integer"),
        _select_if_present(trips, "trip_headsign"),
        "stop_time_count", "distinct_stop_count", "first_stop_sequence", "last_stop_sequence",
        "first_arrival_seconds", "last_departure_seconds", "scheduled_duration_seconds",
    )
    trip_summary = _lineage(trip_summary, bronze_pipeline_run_id, silver_execution_id, processed_at)

    route_activity = trips.groupBy("route_id").agg(
        F.countDistinct("trip_id").cast("long").alias("trip_count"),
        F.countDistinct("service_id").cast("long").alias("service_count"),
    )
    route_stops = (times.join(trips.select("trip_id", "route_id"), "trip_id", "inner")
                   .groupBy("route_id").agg(F.countDistinct("stop_id").cast("long").alias("stop_count")))
    route_summary = routes.join(route_activity, "route_id", "left").join(route_stops, "route_id", "left").select(
        F.trim("route_id").alias("route_id"), _select_if_present(routes, "agency_id"),
        _select_if_present(routes, "route_short_name"), _select_if_present(routes, "route_long_name"),
        _select_if_present(routes, "route_type", cast="integer"),
        F.coalesce("trip_count", F.lit(0)).cast("long").alias("trip_count"),
        F.coalesce("stop_count", F.lit(0)).cast("long").alias("stop_count"),
        F.coalesce("service_count", F.lit(0)).cast("long").alias("service_count"),
    )
    route_summary = _lineage(route_summary, bronze_pipeline_run_id, silver_execution_id, processed_at)

    # Calendar rows are service definitions, not observations of actual operation.
    flags = [name for name in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday") if name in calendar.columns]
    service_calendar = calendar.select(
        F.trim("service_id").alias("service_id"),
        *[_select_if_present(calendar, name, cast="integer") for name in flags],
        _select_if_present(calendar, "start_date", cast="date"),
        _select_if_present(calendar, "end_date", cast="date"),
    )
    if flags:
        active_expr = sum(F.coalesce(F.col(name), F.lit(0)) for name in flags)
        service_calendar = service_calendar.withColumn("active_weekday_count", active_expr.cast("integer"))
    else:
        service_calendar = service_calendar.withColumn("active_weekday_count", F.lit(0).cast("integer"))
    service_calendar = _lineage(service_calendar, bronze_pipeline_run_id, silver_execution_id, processed_at)

    # Station summary is based on stop-time observations; every Silver stop is retained.
    stop_activity = (times.join(trips.select("trip_id", "route_id", "service_id"), "trip_id", "left")
        .groupBy("stop_id").agg(F.countDistinct("trip_id").cast("long").alias("trip_count"),
            F.countDistinct("route_id").cast("long").alias("route_count"),
            F.countDistinct("service_id").cast("long").alias("service_count"),
            F.count(F.lit(1)).cast("long").alias("stop_time_count")))
    station_summary = stops.join(stop_activity, stops.stop_id == stop_activity.stop_id, "left").select(
        F.trim(stops.stop_id).alias("station_id"), _select_if_present(stops, "stop_name", "station_name"),
        _select_if_present(stops, "stop_lat", cast="double"), _select_if_present(stops, "stop_lon", cast="double"),
        _select_if_present(stops, "zone_id"), _select_if_present(stops, "location_type", cast="integer"),
        F.coalesce("trip_count", F.lit(0)).cast("long").alias("trip_count"),
        F.coalesce("route_count", F.lit(0)).cast("long").alias("route_count"),
        F.coalesce("service_count", F.lit(0)).cast("long").alias("service_count"),
        F.coalesce("stop_time_count", F.lit(0)).cast("long").alias("stop_time_count"),
    )
    station_summary = _lineage(station_summary, bronze_pipeline_run_id, silver_execution_id, processed_at)

    network = (times.join(trips.select("trip_id", "route_id"), "trip_id", "inner")
        .groupBy("stop_id").agg(F.countDistinct("route_id").cast("long").alias("route_count"),
             F.countDistinct("trip_id").cast("long").alias("trip_count"),
             F.collect_set("route_id").alias("route_ids"))
        .withColumn("supported_route_transfer_count", F.greatest(F.col("route_count") - F.lit(1), F.lit(0))))
    network = _lineage(network.withColumnRenamed("stop_id", "station_id"), bronze_pipeline_run_id, silver_execution_id, processed_at)

    # Expand inclusive service date bounds; join weekdays only, without asserting observed service.
    calendar_for_daily = calendar
    if not {"start_date", "end_date"}.issubset(calendar_for_daily.columns):
        calendar_for_daily = (calendar_for_daily.withColumn("start_date", F.lit(None).cast("date"))
                              .withColumn("end_date", F.lit(None).cast("date")))
    expanded = calendar_for_daily.select("service_id", "start_date", "end_date", *[f for f in flags]).where(
        F.col("start_date").isNotNull() & F.col("end_date").isNotNull() & (F.col("end_date") >= F.col("start_date"))
    ).select("service_id", F.explode(F.sequence("start_date", "end_date", F.expr("INTERVAL 1 DAY"))).alias("service_date"))
    weekday_col = F.when(F.dayofweek("service_date") == 1, "sunday").when(F.dayofweek("service_date") == 2, "monday").when(F.dayofweek("service_date") == 3, "tuesday").when(F.dayofweek("service_date") == 4, "wednesday").when(F.dayofweek("service_date") == 5, "thursday").when(F.dayofweek("service_date") == 6, "friday").otherwise("saturday")
    flagged = calendar.select("service_id", *flags)
    active = expanded.join(flagged, "service_id", "inner").where(
        F.coalesce(F.element_at(F.create_map(*sum(([F.lit(name), F.col(name)] for name in flags), [])), weekday_col), F.lit(0)) == 1
    ) if flags else expanded.limit(0)
    service_days = active.groupBy("service_date").agg(
        F.countDistinct("service_id").cast("long").alias("service_count"))
    dated_trips = active.join(trips, "service_id", "inner")
    trip_days = dated_trips.groupBy("service_date").agg(F.countDistinct("trip_id").cast("long").alias("trip_count"), F.countDistinct("route_id").cast("long").alias("route_count"))
    daily_stops = dated_trips.select("service_date", "trip_id").join(times.select("trip_id", "stop_id"), "trip_id", "left").groupBy("service_date").agg(F.count(F.col("stop_id")).cast("long").alias("stop_time_count"), F.countDistinct("stop_id").cast("long").alias("station_count"))
    daily = service_days.join(trip_days, "service_date", "left").join(daily_stops, "service_date", "left").select(
        F.col("service_date").cast("date").alias("service_date"),
        F.date_format("service_date", "yyyyMMdd").cast("integer").alias("date_key"),
        "service_count", F.coalesce("trip_count", F.lit(0)).cast("long").alias("trip_count"),
        F.coalesce("route_count", F.lit(0)).cast("long").alias("route_count"),
        F.coalesce("stop_time_count", F.lit(0)).cast("long").alias("stop_time_count"),
        F.coalesce("station_count", F.lit(0)).cast("long").alias("station_count"))
    daily = _lineage(daily, bronze_pipeline_run_id, silver_execution_id, processed_at)

    products = {"gold_station_summary": station_summary, "gold_route_summary": route_summary,
        "gold_trip_summary": trip_summary, "gold_service_calendar": service_calendar,
        "gold_mobility_daily_metrics": daily, "gold_network_connectivity": network}

    # Every primary-key-invalid output is returned explicitly for quarantine.
    key_map = {"gold_station_summary": "station_id", "gold_route_summary": "route_id",
        "gold_trip_summary": "trip_id", "gold_service_calendar": "service_id",
        "gold_mobility_daily_metrics": "date_key", "gold_network_connectivity": "station_id"}
    for name, frame in list(products.items()):
        key = key_map[name]
        dataset = {"gold_station_summary": "stops", "gold_route_summary": "routes",
                   "gold_trip_summary": "trips", "gold_service_calendar": "calendar",
                   "gold_mobility_daily_metrics": "calendar", "gold_network_connectivity": "stop_times"}[name]
        bad = (frame.where(F.col(key).isNull()).withColumn("rejection_reason", F.lit(f"NULL_BUSINESS_KEY:{key}"))
               .withColumn("source_dataset", F.lit(dataset)))
        rejects = bad if rejects is None else rejects.unionByName(bad, allowMissingColumns=True)
        products[name] = frame.where(F.col(key).isNotNull())
    return products, rejects
