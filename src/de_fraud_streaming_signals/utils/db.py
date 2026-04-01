from contextlib import contextmanager
from typing import Any, Iterator

from de_fraud_streaming_signals.settings import StreamingSettings


def _import_psycopg() -> Any:
    try:
        import psycopg  # type: ignore[import-not-found]
    except ModuleNotFoundError as exc:  # pragma: no cover - runtime dependency
        raise RuntimeError("psycopg is required for database inspection") from exc
    return psycopg


@contextmanager
def connect(settings: StreamingSettings) -> Iterator[Any]:
    psycopg = _import_psycopg()
    connection = psycopg.connect(settings.postgres_dsn)
    try:
        yield connection
    finally:
        connection.close()


def fetch_rows(connection: Any, sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
    with connection.cursor() as cursor:
        cursor.execute(sql, params or ())
        columns = [column.name if hasattr(column, "name") else column[0] for column in cursor.description or []]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
