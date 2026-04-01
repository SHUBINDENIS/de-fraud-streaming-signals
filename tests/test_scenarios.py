from de_fraud_streaming_signals.producer.scenarios import list_scenarios, load_scenario_lines
from de_fraud_streaming_signals.settings import StreamingSettings


def test_scenario_files_exist_and_are_listed() -> None:
    settings = StreamingSettings.from_env()
    scenarios = list_scenarios(settings)
    assert scenarios == ["baseline", "duplicates", "late_events", "malformed"]


def test_load_scenario_lines_returns_raw_messages() -> None:
    settings = StreamingSettings.from_env()
    lines = load_scenario_lines(settings, "malformed")
    assert len(lines) == 3
    assert lines[-1] == "not-a-valid-json-line"
