from de_fraud_streaming_signals.cli import INSPECTABLE_TABLES, build_parser


def test_produce_command_parses_scenario_and_delay() -> None:
    parser = build_parser()
    args = parser.parse_args(["produce", "--scenario", "baseline", "--delay-ms", "250"])

    assert args.command == "produce"
    assert args.scenario == "baseline"
    assert args.delay_ms == 250


def test_inspect_command_defaults_limit() -> None:
    parser = build_parser()
    args = parser.parse_args(["inspect", "--table", "fraud_signal_events"])

    assert args.command == "inspect"
    assert args.table == "fraud_signal_events"
    assert args.limit == 20


def test_supported_inspectable_tables_cover_all_sink_outputs() -> None:
    assert INSPECTABLE_TABLES == {
        "fraud_signal_events",
        "merchant_risk_summary",
        "failed_transaction_bursts",
        "transaction_alerts",
    }
