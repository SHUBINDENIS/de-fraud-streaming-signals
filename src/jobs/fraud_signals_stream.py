from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    approx_count_distinct,
    array,
    array_remove,
    avg,
    col,
    concat_ws,
    count,
    countDistinct,
    current_timestamp,
    from_json,
    lit,
    max as spark_max,
    sha2,
    size,
    sum as spark_sum,
    to_json,
    unix_timestamp,
    when,
    window,
    struct,
)
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from de_fraud_streaming_signals.settings import StreamingSettings
from de_fraud_streaming_signals.sink.postgres import upsert_batch_to_postgres


SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("payment_id", StringType(), False),
        StructField("merchant_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("card_fingerprint", StringType(), False),
        StructField("country_code", StringType(), False),
        StructField("currency", StringType(), False),
        StructField("amount", DoubleType(), False),
        StructField("status", StringType(), False),
        StructField("risk_score", DoubleType(), False),
        StructField("payment_method", StringType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("ingestion_time", TimestampType(), False),
    ]
)


def build_session() -> SparkSession:
    return (
        SparkSession.builder.appName("fraud-signals-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def _checkpoint(settings: StreamingSettings, name: str) -> str:
    return f"{settings.checkpoint_root}/{name}"


def _invalid_condition() -> object:
    return (
        col("event").isNull()
        | col("event.event_id").isNull()
        | col("event.payment_id").isNull()
        | col("event.merchant_id").isNull()
        | col("event.customer_id").isNull()
        | col("event.card_fingerprint").isNull()
        | col("event.country_code").isNull()
        | col("event.currency").isNull()
        | col("event.amount").isNull()
        | (col("event.amount") <= lit(0.0))
        | col("event.risk_score").isNull()
        | (col("event.risk_score") < 0.0)
        | (col("event.risk_score") > 1.0)
        | (~col("event.status").isin("captured", "failed", "chargeback"))
        | col("event.event_time").isNull()
        | col("event.ingestion_time").isNull()
    )


def _timeliness_minutes() -> object:
    return (
        unix_timestamp(col("ingestion_time")) - unix_timestamp(col("event_time"))
    ) / lit(60.0)


def _base_enriched_stream(processable: DataFrame, settings: StreamingSettings) -> DataFrame:
    suspicious_reasons = array_remove(
        array(
            when(col("risk_score") >= lit(settings.high_risk_threshold), lit("high_risk_score")),
            when(col("amount") >= lit(settings.large_amount_threshold), lit("large_amount")),
            when(col("status").isin("failed", "chargeback"), lit("failed_or_chargeback")),
            when(col("timeliness_class") == lit("late_within_watermark"), lit("late_event")),
        ),
        lit(None),
    )

    return processable.withColumn(
        "suspicious_reasons",
        suspicious_reasons,
    ).withColumn(
        "alert_required",
        size(col("suspicious_reasons")) > 0,
    )


def _start_postgres_query(
    stream_df: DataFrame,
    table_name: str,
    checkpoint_name: str,
    settings: StreamingSettings,
    output_mode: str,
) -> object:
    return (
        stream_df.writeStream.outputMode(output_mode)
        .option("checkpointLocation", _checkpoint(settings, checkpoint_name))
        .foreachBatch(lambda batch_df, batch_id: upsert_batch_to_postgres(batch_df, batch_id, table_name, settings))
        .start()
    )


def main() -> None:
    settings = StreamingSettings.from_env()
    spark = build_session()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap_servers.replace("localhost", "kafka"))
        .option("subscribe", settings.source_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    raw_payload = col("value").cast("string")
    parsed = raw_stream.select(
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        raw_payload.alias("raw_payload"),
        from_json(raw_payload, SCHEMA).alias("event"),
    )

    invalid_condition = _invalid_condition()
    invalid = parsed.where(invalid_condition).select(
        lit(None).cast("string").alias("key"),
        to_json(
            struct(
                "raw_payload",
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "kafka_timestamp",
                when(col("event").isNull(), lit("json_parse_failed"))
                .otherwise(lit("schema_validation_failed"))
                .alias("error_reason"),
            )
        ).alias("value"),
    )

    valid = parsed.where(~invalid_condition).select(
        col("event.event_id").alias("event_id"),
        col("event.payment_id").alias("payment_id"),
        col("event.merchant_id").alias("merchant_id"),
        col("event.customer_id").alias("customer_id"),
        col("event.card_fingerprint").alias("card_fingerprint"),
        col("event.country_code").alias("country_code"),
        col("event.currency").alias("currency"),
        col("event.amount").alias("amount"),
        col("event.status").alias("status"),
        col("event.risk_score").alias("risk_score"),
        col("event.payment_method").alias("payment_method"),
        col("event.event_time").alias("event_time"),
        col("event.ingestion_time").alias("ingestion_time"),
        col("kafka_topic"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("kafka_timestamp"),
    ).withColumn(
        "timeliness_minutes",
        _timeliness_minutes(),
    ).withColumn(
        "timeliness_class",
        when(col("timeliness_minutes") > lit(settings.watermark_delay_minutes), lit("too_late"))
        .when(col("timeliness_minutes") > lit(0), lit("late_within_watermark"))
        .otherwise(lit("on_time")),
    )

    too_late = valid.where(col("timeliness_class") == lit("too_late")).select(
        lit(None).cast("string").alias("key"),
        to_json(
            struct(
                "event_id",
                "payment_id",
                "merchant_id",
                "card_fingerprint",
                "event_time",
                "ingestion_time",
                "timeliness_minutes",
                "timeliness_class",
            )
        ).alias("value"),
    )

    processable = (
        valid.where(col("timeliness_class") != lit("too_late"))
        .withWatermark("event_time", settings.watermark_delay)
        .dropDuplicates(["event_id"])
    )
    enriched = _base_enriched_stream(processable, settings).withColumn("updated_at", current_timestamp())

    signal_events = enriched.select(
        "event_id",
        "payment_id",
        "merchant_id",
        "customer_id",
        "card_fingerprint",
        "country_code",
        "currency",
        "amount",
        "status",
        "risk_score",
        "payment_method",
        "event_time",
        "ingestion_time",
        "timeliness_class",
        to_json(col("suspicious_reasons")).alias("suspicious_reasons_json"),
        "alert_required",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "updated_at",
    )

    merchant_summary = enriched.groupBy(
        window(col("event_time"), "10 minutes", "5 minutes"),
        col("merchant_id"),
    ).agg(
        count("*").alias("transactions_total"),
        spark_sum(when(col("status") == "failed", 1).otherwise(0)).alias("failed_transactions"),
        spark_sum(when(col("alert_required"), 1).otherwise(0)).alias("suspicious_transactions"),
        avg("risk_score").alias("avg_risk_score"),
        approx_count_distinct("card_fingerprint").alias("unique_cards"),
    ).select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("merchant_id"),
        col("transactions_total"),
        col("failed_transactions"),
        col("suspicious_transactions"),
        col("avg_risk_score"),
        col("unique_cards"),
        current_timestamp().alias("updated_at"),
    )

    failed_bursts = enriched.where(col("status") == lit("failed")).groupBy(
        window(col("event_time"), "10 minutes", "5 minutes"),
        col("merchant_id"),
    ).agg(
        count("*").alias("failed_transactions"),
        approx_count_distinct("card_fingerprint").alias("distinct_cards"),
        spark_max("risk_score").alias("max_risk_score"),
    ).where(col("failed_transactions") >= lit(3)).select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("merchant_id"),
        col("failed_transactions"),
        col("distinct_cards"),
        col("max_risk_score"),
        lit(True).alias("burst_flag"),
        current_timestamp().alias("updated_at"),
    )

    card_velocity = enriched.groupBy(
        window(col("event_time"), "10 minutes", "5 minutes"),
        col("card_fingerprint"),
    ).agg(
        countDistinct("payment_id").alias("payment_attempts"),
        approx_count_distinct("merchant_id").alias("merchant_count"),
        spark_max("risk_score").alias("max_risk_score"),
    ).where(col("payment_attempts") >= lit(3))

    event_alerts = enriched.where(col("alert_required")).select(
        sha2(concat_ws("||", lit("event"), col("event_id")), 256).alias("alert_id"),
        when(col("risk_score") >= lit(settings.high_risk_threshold), lit("high_risk_transaction"))
        .when(col("status") == lit("chargeback"), lit("chargeback_event"))
        .when(col("status") == lit("failed"), lit("failed_payment"))
        .otherwise(lit("late_event_review"))
        .alias("alert_type"),
        col("event_id"),
        col("merchant_id"),
        col("card_fingerprint"),
        lit(None).cast("timestamp").alias("window_start"),
        lit(None).cast("timestamp").alias("window_end"),
        when(col("risk_score") >= lit(settings.high_risk_threshold), lit("high")).otherwise(lit("medium")).alias("severity"),
        to_json(
            struct(
                "payment_id",
                "amount",
                "currency",
                "status",
                "risk_score",
                "timeliness_class",
                "suspicious_reasons",
            )
        ).alias("details_json"),
        current_timestamp().alias("created_at"),
    )

    repeated_card_alerts = card_velocity.select(
        sha2(concat_ws("||", lit("repeated_card"), col("card_fingerprint"), col("window.start").cast("string")), 256).alias("alert_id"),
        lit("repeated_card_usage").alias("alert_type"),
        lit(None).cast("string").alias("event_id"),
        lit(None).cast("string").alias("merchant_id"),
        col("card_fingerprint"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        lit("high").alias("severity"),
        to_json(
            struct(
                "payment_attempts",
                "merchant_count",
                "max_risk_score",
            )
        ).alias("details_json"),
        current_timestamp().alias("created_at"),
    )

    burst_alerts = failed_bursts.select(
        sha2(concat_ws("||", lit("merchant_burst"), col("merchant_id"), col("window_start").cast("string")), 256).alias("alert_id"),
        lit("merchant_failed_burst").alias("alert_type"),
        lit(None).cast("string").alias("event_id"),
        col("merchant_id"),
        lit(None).cast("string").alias("card_fingerprint"),
        col("window_start"),
        col("window_end"),
        lit("high").alias("severity"),
        to_json(
            struct(
                "failed_transactions",
                "distinct_cards",
                "max_risk_score",
            )
        ).alias("details_json"),
        current_timestamp().alias("created_at"),
    )

    alerts = event_alerts.unionByName(repeated_card_alerts).unionByName(burst_alerts)

    invalid_query = (
        invalid.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap_servers.replace("localhost", "kafka"))
        .option("topic", settings.dlq_topic)
        .option("checkpointLocation", _checkpoint(settings, "dlq"))
        .start()
    )

    late_query = (
        too_late.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap_servers.replace("localhost", "kafka"))
        .option("topic", settings.late_topic)
        .option("checkpointLocation", _checkpoint(settings, "late-events"))
        .start()
    )

    signal_query = _start_postgres_query(signal_events, "fraud_signal_events", "signal-events", settings, "append")
    merchant_query = _start_postgres_query(merchant_summary, "merchant_risk_summary", "merchant-summary", settings, "update")
    burst_query = _start_postgres_query(failed_bursts, "failed_transaction_bursts", "failed-bursts", settings, "update")
    alert_query = _start_postgres_query(alerts, "transaction_alerts", "transaction-alerts", settings, "update")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
