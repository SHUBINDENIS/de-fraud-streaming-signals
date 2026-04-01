from pathlib import Path

from de_fraud_streaming_signals.settings import StreamingSettings


def scenario_path(settings: StreamingSettings, scenario_name: str) -> Path:
    return settings.data_dir / "sample" / "events" / f"{scenario_name}.jsonl"


def list_scenarios(settings: StreamingSettings) -> list[str]:
    return sorted(path.stem for path in (settings.data_dir / "sample" / "events").glob("*.jsonl"))


def load_scenario_lines(settings: StreamingSettings, scenario_name: str) -> list[str]:
    path = scenario_path(settings, scenario_name)
    if not path.exists():
        raise FileNotFoundError(f"Scenario not found: {scenario_name}")
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
