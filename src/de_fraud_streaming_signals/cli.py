import argparse
from typing import Iterable

from de_fraud_streaming_signals.producer.kafka_publisher import publish_scenario
from de_fraud_streaming_signals.producer.scenarios import list_scenarios
from de_fraud_streaming_signals.settings import StreamingSettings
from de_fraud_streaming_signals.utils.db import connect, fetch_rows


INSPECTABLE_TABLES = {
    "fraud_signal_events",
    "merchant_risk_summary",
    "failed_transaction_bursts",
    "transaction_alerts",
}


def _format_rows(rows: list[dict[str, object]]) -> str:
    if not rows:
        return "No rows returned."
    columns = list(rows[0].keys())
    widths = {
        column: max(len(column), max(len(str(row[column])) for row in rows))
        for column in columns
    }
    header = " | ".join(column.ljust(widths[column]) for column in columns)
    separator = "-+-".join("-" * widths[column] for column in columns)
    body = [
        " | ".join(str(row[column]).ljust(widths[column]) for column in columns)
        for row in rows
    ]
    return "\n".join([header, separator, *body])


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Fraud streaming CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    produce = subparsers.add_parser("produce", help="Publish a scenario into Kafka")
    produce.add_argument("--scenario", required=True, help="Scenario name from data/sample/events")
    produce.add_argument("--delay-ms", type=int, default=100, help="Delay between messages")

    inspect = subparsers.add_parser("inspect", help="Inspect sink tables in Postgres")
    inspect.add_argument("--table", required=True, help="Table name")
    inspect.add_argument("--limit", type=int, default=20, help="Row limit")

    subparsers.add_parser("scenarios", help="List available scenarios")
    return parser


def _print_scenarios(scenarios: Iterable[str]) -> None:
    for scenario in scenarios:
        print(scenario)


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    settings = StreamingSettings.from_env()

    if args.command == "produce":
        count = publish_scenario(settings, args.scenario, args.delay_ms)
        print(f"Published {count} raw messages to {settings.source_topic}")
        return

    if args.command == "inspect":
        if args.table not in INSPECTABLE_TABLES:
            parser.error(f"Unsupported table: {args.table}")
        with connect(settings) as connection:
            rows = fetch_rows(
                connection,
                f"SELECT * FROM {args.table} ORDER BY 1, 2 NULLS FIRST LIMIT %s",
                (args.limit,),
            )
        print(_format_rows(rows))
        return

    if args.command == "scenarios":
        _print_scenarios(list_scenarios(settings))
        return

    parser.error(f"Unsupported command: {args.command}")
