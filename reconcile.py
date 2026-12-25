"""Match source payments to delivered payments, one ID at a time."""
import sys

from pyspark.sql import DataFrame, SparkSession, functions as F

SCHEMA = "payment_id string, amount decimal(18,2), event_time timestamp"


def reconcile(source: DataFrame, target: DataFrame, cutoff: str) -> DataFrame:
    """Return one row per payment that needs attention.

    LATE means the event happened after the cutoff, so it belongs to the
    next run. MISSING means it should be here and has to be recovered.
    """
    src = source.groupBy("payment_id").agg(
        F.first("amount").alias("source_amount"),
        F.first("event_time").alias("event_time"),
    )
    tgt = target.groupBy("payment_id").agg(
        F.count("*").alias("copies"),
        F.min("amount").alias("min_amount"),
        F.max("amount").alias("max_amount"),
    )
    amount_differs = (F.col("min_amount") != F.col("source_amount")) | (
        F.col("max_amount") != F.col("source_amount")
    )
    status = (
        F.when(F.col("source_amount").isNull(), "UNEXPECTED")
        .when(
            F.col("copies").isNull() & (F.col("event_time") > F.lit(cutoff).cast("timestamp")),
            "LATE",
        )
        .when(F.col("copies").isNull(), "MISSING")
        .when(amount_differs, "AMOUNT_MISMATCH")
        .when(F.col("copies") > 1, "DUPLICATE")
        .otherwise("OK")
    )
    return (
        src.join(tgt, "payment_id", "full_outer")
        .withColumn("status", status)
        .where("status != 'OK'")
        .select("payment_id", "status", "source_amount", "max_amount", "copies")
        .orderBy("payment_id")
    )


if __name__ == "__main__":
    source_path, target_path, cutoff = sys.argv[1:4]
    spark = SparkSession.builder.appName("payment-reconciliation").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    source = spark.read.csv(source_path, header=True, schema=SCHEMA)
    target = spark.read.csv(target_path, header=True, schema=SCHEMA)
    print(f"Row counts: source {source.count()}, target {target.count()}")
    reconcile(source, target, cutoff).show(truncate=False)
