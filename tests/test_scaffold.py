from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_readme_contains_required_sections() -> None:
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    for section in (
        "## 1. Problem",
        "## 2. Architecture",
        "## 3. Stack",
        "## 4. Data Flow",
        "## 5. How to Run",
        "## 6. Delivery / Processing Semantics",
        "## 7. Failure Handling",
        "## 8. Result Tables",
    ):
        assert section in text


def test_streaming_reliability_assets_exist() -> None:
    assert (ROOT / "docs" / "README.md").exists()
    assert (ROOT / "src" / "producer" / "mock_fraud_producer.py").exists()
    assert (ROOT / "src" / "jobs" / "fraud_signals_stream.py").exists()
    assert (ROOT / "src" / "de_fraud_streaming_signals" / "validation.py").exists()
    assert (ROOT / "src" / "de_fraud_streaming_signals" / "sink" / "postgres.py").exists()
    assert (ROOT / "data" / "sample" / "events" / "baseline.jsonl").exists()
