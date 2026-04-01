from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "README.md"

REQUIRED_PATHS = [
    ROOT / "Makefile",
    ROOT / "compose.yml",
    ROOT / ".env.example",
    ROOT / ".gitignore",
    ROOT / ".github" / "workflows" / "ci.yml",
    ROOT / "docs" / "architecture.md",
    ROOT / "docs" / "runbook.md",
    ROOT / "docs" / "README.md",
    ROOT / "docker" / "postgres" / "init" / "01_fraud_sink.sql",
    ROOT / "data" / "sample" / "events" / "baseline.jsonl",
    ROOT / "data" / "sample" / "events" / "late_events.jsonl",
    ROOT / "src" / "producer" / "mock_fraud_producer.py",
    ROOT / "src" / "jobs" / "fraud_signals_stream.py",
    ROOT / "src" / "de_fraud_streaming_signals" / "cli.py",
    ROOT / "src" / "de_fraud_streaming_signals" / "validation.py",
    ROOT / "src" / "de_fraud_streaming_signals" / "processing" / "signals.py",
    ROOT / "src" / "de_fraud_streaming_signals" / "sink" / "postgres.py",
    ROOT / "src" / "schemas" / "fraud_event.json",
    ROOT / "tests" / "test_scaffold.py",
    ROOT / "tests" / "test_cli.py",
    ROOT / "tests" / "test_job_contract.py",
    ROOT / "tests" / "test_validation.py",
    ROOT / "tests" / "test_signals.py",
]

README_SECTIONS = [
    "## 1. Problem",
    "## 2. Architecture",
    "## 3. Stack",
    "## 4. Data Flow",
    "## 5. How to Run",
    "## 6. Delivery / Processing Semantics",
    "## 7. Failure Handling",
    "## 8. Result Tables",
]


def main() -> None:
    missing = [str(path.relative_to(ROOT)) for path in REQUIRED_PATHS if not path.exists()]
    if missing:
        raise SystemExit(f"Missing required files: {missing}")

    text = README.read_text(encoding="utf-8")
    missing_sections = [section for section in README_SECTIONS if section not in text]
    if missing_sections:
        raise SystemExit(f"README missing sections: {missing_sections}")

    required_terms = [
        "checkpoint",
        "watermark",
        "DLQ",
        "fraud_signal_events",
        "merchant_risk_summary",
        "transaction_alerts",
    ]
    missing_terms = [term for term in required_terms if term not in text]
    if missing_terms:
        raise SystemExit(f"README missing streaming terms: {missing_terms}")

    print("Repository scaffold is valid.")


if __name__ == "__main__":
    main()
