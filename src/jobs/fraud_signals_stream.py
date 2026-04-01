from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json, struct
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType


SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("payment_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("risk_score", DoubleType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("signal_type", StringType(), False),
    ]
)


def build_session() -> SparkSession:
    return SparkSession.builder.appName("fraud-signals-stream").getOrCreate()


def main() -> None:
    spark = build_session()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "fraud.events")
        .load()
    )

    parsed = raw_stream.select(from_json(col("value").cast("string"), SCHEMA).alias("event"))
    valid = parsed.select("event.*").withWatermark("event_time", "10 minutes").dropDuplicates(["event_id"])
    invalid = parsed.filter(col("event").isNull()).select(to_json(struct("*")).alias("payload"))

    (
        valid.writeStream.outputMode("append")
        .option("checkpointLocation", "/opt/spark/checkpoints/fraud_signals")
        .foreachBatch(lambda batch_df, _: batch_df.write.mode("append").saveAsTable("fraud_signals"))
        .start()
    )

    (
        invalid.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("topic", "fraud.events.dlq")
        .option("checkpointLocation", "/opt/spark/checkpoints/fraud_signals_dlq")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
