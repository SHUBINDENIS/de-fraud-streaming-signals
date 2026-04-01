from dataclasses import dataclass
from pathlib import Path
import os


def _read_dotenv(dotenv_path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not dotenv_path.exists():
        return values
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _resolve(name: str, dotenv_values: dict[str, str], default: str) -> str:
    return os.getenv(name) or dotenv_values.get(name) or default


@dataclass(frozen=True)
class StreamingSettings:
    project_root: Path
    data_dir: Path
    bootstrap_servers: str
    source_topic: str
    dlq_topic: str
    late_topic: str
    checkpoint_root: str
    watermark_delay_minutes: int
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    high_risk_threshold: float
    large_amount_threshold: float

    @classmethod
    def from_env(cls) -> "StreamingSettings":
        project_root = Path(__file__).resolve().parents[2]
        dotenv_values = _read_dotenv(project_root / ".env")
        return cls(
            project_root=project_root,
            data_dir=project_root / "data",
            bootstrap_servers=_resolve("KAFKA_BOOTSTRAP_SERVERS", dotenv_values, "localhost:9092"),
            source_topic=_resolve("SOURCE_TOPIC", dotenv_values, "fraud.transactions.v1"),
            dlq_topic=_resolve("DLQ_TOPIC", dotenv_values, "fraud.transactions.dlq.v1"),
            late_topic=_resolve("LATE_TOPIC", dotenv_values, "fraud.transactions.late.v1"),
            checkpoint_root=_resolve("CHECKPOINT_ROOT", dotenv_values, "./checkpoints/fraud-signals"),
            watermark_delay_minutes=int(_resolve("WATERMARK_DELAY_MINUTES", dotenv_values, "15")),
            postgres_host=_resolve("POSTGRES_HOST", dotenv_values, "localhost"),
            postgres_port=int(_resolve("POSTGRES_PORT", dotenv_values, "5433")),
            postgres_db=_resolve("POSTGRES_DB", dotenv_values, "fraud"),
            postgres_user=_resolve("POSTGRES_USER", dotenv_values, "fraud"),
            postgres_password=_resolve("POSTGRES_PASSWORD", dotenv_values, "fraud"),
            high_risk_threshold=float(_resolve("HIGH_RISK_THRESHOLD", dotenv_values, "0.90")),
            large_amount_threshold=float(_resolve("LARGE_AMOUNT_THRESHOLD", dotenv_values, "500")),
        )

    @property
    def watermark_delay(self) -> str:
        return f"{self.watermark_delay_minutes} minutes"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} "
            f"port={self.postgres_port} "
            f"dbname={self.postgres_db} "
            f"user={self.postgres_user} "
            f"password={self.postgres_password}"
        )
