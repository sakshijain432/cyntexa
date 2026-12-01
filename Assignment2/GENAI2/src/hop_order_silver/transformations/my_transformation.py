"""HungryHop R2: rebuild one row per order from the order events, with every
time taken from the event's own clock.

Orders that break any quarantine rule go to orders_quarantine with failed_rules
listing every rule they break (Q-A unknown reference, Q-B terminal state,
Q-C clock runs backwards, Q-D bad values). Clean, finance-safe orders go to
orders and are never mixed with broken ones."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import Window

BRONZE = "hop.bronze"


@dp.temporary_view()
def orders_base():
    """One row per order with event times from each event's own clock, plus
    the failed_rules array holding every quarantine rule the order breaks."""
    ev = spark.read.table(f"{BRONZE}.order_events")

    # Duplicated (order, event_type) events in the feed are exact re-sends with
    # identical timestamps and payloads, so min()/max() deduplicate safely.
    o = ev.groupBy("order_id").agg(
        F.min(F.when(F.col("event_type") == "placed", F.col("event_ts"))).cast("timestamp").alias("placed_ts"),
        F.min(F.when(F.col("event_type") == "accepted", F.col("event_ts"))).cast("timestamp").alias("accepted_ts"),
        F.min(F.when(F.col("event_type") == "picked_up", F.col("event_ts"))).cast("timestamp").alias("picked_up_ts"),
        F.min(F.when(F.col("event_type") == "delivered", F.col("event_ts"))).cast("timestamp").alias("delivered_ts"),
        F.min(F.when(F.col("event_type") == "cancelled", F.col("event_ts"))).cast("timestamp").alias("cancelled_ts"),
        F.max(F.when(F.col("event_type") == "placed", F.col("customer_id"))).alias("customer_id"),
        F.max(F.when(F.col("event_type") == "placed", F.col("restaurant_id"))).alias("restaurant_id"),
        F.max(F.when(F.col("event_type") == "placed", F.col("zone_id"))).alias("zone_id"),
        F.max(F.when(F.col("event_type") == "placed", F.col("delivery_class"))).alias("delivery_class"),
        F.max(F.when(F.col("event_type") == "placed", F.col("promised_minutes"))).cast("int").alias("promised_minutes"),
        F.max(F.when(F.col("event_type") == "placed", F.col("order_value"))).cast("double").alias("order_value"),
        F.max(F.when(F.col("event_type") == "placed", F.col("platform"))).alias("platform"),
        F.max(F.when(F.col("event_type") == "cancelled", F.col("cancelled_by"))).alias("cancelled_by"),
        F.max(F.when(F.col("event_type") == "picked_up", F.col("rider_id"))).alias("picked_up_rider"),
        F.max(F.when(F.col("event_type") == "delivered", F.col("rider_id"))).alias("delivered_rider"),
        F.sum(F.when(F.col("event_type") == "delivered", 1).otherwise(0)).alias("n_delivered"),
        F.sum(F.when(F.col("event_type") == "cancelled", 1).otherwise(0)).alias("n_cancelled"),
    )

    # Reference files for Q-A membership checks.
    customers = spark.read.table(f"{BRONZE}.customers").select(F.col("customer_id").alias("known_customer_id"))
    zones = spark.read.table(f"{BRONZE}.zones").select(F.col("zone_id").alias("known_zone_id"))
    riders = spark.read.table(f"{BRONZE}.riders").select("rider_id")

    # Current restaurant state from the CDC feed: latest op per restaurant wins.
    latest_op = Window.partitionBy("restaurant_id").orderBy(F.col("op_ts").desc())
    restaurants = (
        spark.read.table(f"{BRONZE}.restaurants_cdc")
        .withColumn("op_rank", F.row_number().over(latest_op))
        .where((F.col("op_rank") == 1) & (F.upper(F.col("op")) != "DELETE"))
        .select(F.col("restaurant_id").alias("known_restaurant_id"))
    )

    # Orders naming at least one rider that is not in the riders file.
    unknown_rider_orders = (
        ev.where(F.col("rider_id").isNotNull())
        .select("order_id", "rider_id").distinct()
        .join(riders, "rider_id", "left_anti")
        .select("order_id").distinct()
        .withColumn("has_unknown_rider", F.lit(True))
    )

    o = (
        o.join(customers, o.customer_id == customers.known_customer_id, "left")
         .join(restaurants, o.restaurant_id == restaurants.known_restaurant_id, "left")
         .join(zones, o.zone_id == zones.known_zone_id, "left")
         .join(unknown_rider_orders, "order_id", "left")
    )

    # Q-A unknown reference: customer, restaurant or zone not in its file, or a named rider missing.
    q_a = (
        F.col("known_customer_id").isNull()
        | F.col("known_restaurant_id").isNull()
        | F.col("known_zone_id").isNull()
        | F.coalesce(F.col("has_unknown_rider"), F.lit(False))
    )
    # Q-B terminal state: not exactly one of a delivered or a cancelled event.
    q_b = (F.col("n_delivered") + F.col("n_cancelled")) != 1
    # Q-C clock runs backwards: each time from the event's own clock.
    q_c = (
        (F.col("accepted_ts") < F.col("placed_ts"))
        | (F.col("picked_up_ts") < F.col("accepted_ts"))
        | (F.col("delivered_ts") < F.col("picked_up_ts"))
    )
    # Q-D bad values.
    cls, promise, value = F.col("delivery_class"), F.col("promised_minutes"), F.col("order_value")
    q_d = (
        (value <= 0)
        | ~F.coalesce(cls.isin("instant", "standard"), F.lit(False))
        | ((cls == "instant") & ~F.coalesce(promise == 10, F.lit(False)))
        | ((cls == "standard") & ~F.coalesce(promise.isin(30, 35, 40, 45), F.lit(False)))
    )

    failed_rules = F.array_compact(
        F.array(
            F.when(q_a, F.lit("Q-A")),
            F.when(q_b, F.lit("Q-B")),
            F.when(q_c, F.lit("Q-C")),
            F.when(q_d, F.lit("Q-D")),
        )
    )

    return (
        o.withColumn("failed_rules", failed_rules)
         .withColumn("rider_id", F.coalesce(F.col("delivered_rider"), F.col("picked_up_rider")))
         .drop("picked_up_rider", "delivered_rider", "known_customer_id",
               "known_restaurant_id", "known_zone_id", "has_unknown_rider")
    )


@dp.materialized_view(
    name="orders",
    comment="Clean finance-safe orders: one row per order, every time from the event's own clock. Orders breaking any quarantine rule are excluded and live in orders_quarantine.",
)
def orders():
    base = spark.read.table("orders_base")
    return base.where(F.size(F.col("failed_rules")) == 0).select(
        "order_id", "customer_id", "restaurant_id", "zone_id", "rider_id",
        "delivery_class", "promised_minutes", "order_value", "platform",
        "placed_ts", "accepted_ts", "picked_up_ts", "delivered_ts", "cancelled_ts",
        "cancelled_by",
    )


@dp.materialized_view(
    name="orders_quarantine",
    comment="Orders breaking at least one quarantine rule; failed_rules lists every rule they break (Q-A unknown reference, Q-B terminal state, Q-C clock runs backwards, Q-D bad values).",
)
def orders_quarantine():
    base = spark.read.table("orders_base")
    return base.where(F.size(F.col("failed_rules")) > 0).select(
        "order_id", "customer_id", "restaurant_id", "zone_id", "rider_id",
        "delivery_class", "promised_minutes", "order_value", "platform",
        "placed_ts", "accepted_ts", "picked_up_ts", "delivered_ts", "cancelled_ts",
        "cancelled_by", "n_delivered", "n_cancelled", "failed_rules",
    )
