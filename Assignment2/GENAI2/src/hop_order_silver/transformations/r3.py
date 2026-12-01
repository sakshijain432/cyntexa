"""HungryHop R3: SCD2 restaurant history, built with Auto CDC.

Full history of every restaurant built from the bronze CDC feed: each change
row becomes a version valid from its own op_ts up to, but not including, the
next change's op_ts; the latest version stays open (NULL __END_AT). Auto CDC
sequences on op_ts (not feed arrival order), so changes that arrive out of
order still land in the right place, and each update merges only the new feed
rows into the existing history instead of rebuilding it from scratch.

An order belongs to the version in force at the moment it was placed:
__START_AT <= order_placed_ts < __END_AT (NULL __END_AT = open version)."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view()
def restaurant_cdc():
    """CDC feed normalized: op_ts cast to timestamp so it can order versions."""
    return spark.readStream.table("hop.bronze.restaurants_cdc").select(
        "restaurant_id",
        "name",
        "cuisine",
        "zone_id",
        "rating",
        "is_active",
        "op",
        F.col("op_ts").cast("timestamp").alias("op_ts"),
    )


dp.create_streaming_table(
    name="dim_restaurant_scd2",
    comment="Restaurant SCD2 history: one row per change, valid from __START_AT up to but not including __END_AT; NULL __END_AT marks the open version. Orders match the version in force at placed_ts.",
)

dp.create_auto_cdc_flow(
    target="dim_restaurant_scd2",
    source="restaurant_cdc",
    keys=["restaurant_id"],
    sequence_by="op_ts",
    except_column_list=["op", "op_ts"],
    apply_as_deletes=F.expr("upper(op) = 'DELETE'"),
    stored_as_scd_type=2,
)
