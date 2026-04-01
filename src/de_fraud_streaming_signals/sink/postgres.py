from typing import Any

from de_fraud_streaming_signals.settings import StreamingSettings


TABLE_CONFIG = {
    "fraud_signal_events": {
        "columns": [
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
            "suspicious_reasons_json",
            "alert_required",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "updated_at",
        ],
        "conflict_columns": ["event_id"],
    },
    "merchant_risk_summary": {
        "columns": [
            "window_start",
            "window_end",
            "merchant_id",
            "transactions_total",
            "failed_transactions",
            "suspicious_transactions",
            "avg_risk_score",
            "unique_cards",
            "updated_at",
        ],
        "conflict_columns": ["window_start", "window_end", "merchant_id"],
    },
    "failed_transaction_bursts": {
        "columns": [
            "window_start",
            "window_end",
            "merchant_id",
            "failed_transactions",
            "distinct_cards",
            "max_risk_score",
            "burst_flag",
            "updated_at",
        ],
        "conflict_columns": ["window_start", "window_end", "merchant_id"],
    },
    "transaction_alerts": {
        "columns": [
            "alert_id",
            "alert_type",
            "event_id",
            "merchant_id",
            "card_fingerprint",
            "window_start",
            "window_end",
            "severity",
            "details_json",
            "created_at",
        ],
        "conflict_columns": ["alert_id"],
    },
}


def _import_psycopg() -> Any:
    try:
        import psycopg  # type: ignore[import-not-found]
    except ModuleNotFoundError as exc:  # pragma: no cover - runtime dependency
        raise RuntimeError("psycopg is required for Postgres sink writes") from exc
    return psycopg


def _serialize_rows(batch_df: Any, columns: list[str]) -> list[tuple[Any, ...]]:
    return [tuple(row[column] for column in columns) for row in batch_df.collect()]


def upsert_batch_to_postgres(
    batch_df: Any,
    batch_id: int,
    table_name: str,
    settings: StreamingSettings,
) -> None:
    del batch_id
    config = TABLE_CONFIG[table_name]
    columns = config["columns"]
    conflict_columns = config["conflict_columns"]
    rows = _serialize_rows(batch_df, columns)
    if not rows:
        return

    psycopg = _import_psycopg()
    placeholders = ", ".join(["%s"] * len(columns))
    insert_columns = ", ".join(columns)
    update_columns = [column for column in columns if column not in conflict_columns]
    conflict_clause = ", ".join(conflict_columns)
    update_clause = ", ".join([f"{column} = EXCLUDED.{column}" for column in update_columns])
    sql = (
        f"INSERT INTO {table_name} ({insert_columns}) VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict_clause}) DO UPDATE SET {update_clause}"
    )

    with psycopg.connect(settings.postgres_dsn) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(sql, rows)
        connection.commit()
