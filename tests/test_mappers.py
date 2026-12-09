from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import pytest

from src.domain.entities.recommendation import TradeRecommendation
from src.domain.entities.registration import ServiceRegistration
from src.domain.value_objects.bands import DonchianBands
from src.domain.value_objects.confidence import Confidence
from src.domain.value_objects.price import Price
from src.domain.value_objects.signal import Signal
from src.infrastructure.mappers.candle_mapper import CandleMapper
from src.infrastructure.mappers.event_mapper import EventMapper
from src.infrastructure.mappers.recommendation_mapper import RecommendationMapper


def _sample_registration() -> ServiceRegistration:
    return ServiceRegistration(
        service_name="strategy-stroylov",
        account_id="stroylov-v",
        account_name="Виталий Стройлов",
        group_id="МИБ-401",
        strategy_id="hybrid-breakout-stroylov",
        strategy_name="Hybrid Breakout",
        description="Проверка обмена с платформой",
    )


class TestCandleMapper:
    def test_parse_platform_envelope_and_context_fields(self) -> None:
        raw_json = json.dumps({
            "eventId": "595a23b4-9eb0-4589-850b-0d775b03dabc",
            "eventType": "market.candle.closed",
            "schemaVersion": "1.0",
            "occurredAt": "2026-10-14T08:00:00Z",
            "correlationId": "run-example-SBER-000051",
            "causationId": None,
            "producer": "market-data-loader",
            "payload": {
                "runId": "run-001",
                "instrument": {"ticker": "sber"},
                "sequenceNumber": 51,
                "candleTime": "2024-05-10T10:00:00Z",
                "tradingDate": "2024-05-10",
                "sessionPhase": "MAIN_SESSION",
                "isWarmup": True,
                "open": "281.40",
                "high": "283.00",
                "low": "280.10",
                "close": "282.50",
                "volume": 250000,
                "timeframe": "1m",
            },
        }).encode("utf-8")

        event_type, cmd = CandleMapper.parse_kafka_envelope(raw_json)
        assert event_type == "market.candle.closed"
        assert cmd is not None
        assert cmd.ticker == "SBER"
        assert cmd.interval == "1m"
        assert cmd.trading_date == "2024-05-10"
        assert cmd.session_phase == "MAIN_SESSION"
        assert cmd.is_warmup is True
        assert cmd.open == Decimal("281.40")
        assert cmd.close == Decimal("282.50")
        assert cmd.timestamp == datetime(2024, 5, 10, 10, 0, 0, tzinfo=timezone.utc)

    def test_skips_non_candle_event_type(self) -> None:
        raw_json = json.dumps({
            "eventId": "evt-other",
            "eventType": "market.run.started",
            "schemaVersion": "1.0",
            "payload": {},
        }).encode("utf-8")

        event_type, cmd = CandleMapper.parse_kafka_envelope(raw_json)
        assert event_type == "market.run.started"
        assert cmd is None

    def test_negative_malformed_inputs(self) -> None:
        # Битый JSON
        with pytest.raises(json.JSONDecodeError):
            CandleMapper.parse_kafka_envelope(b"{not-json")

        # Невалидный UTF-8
        with pytest.raises(UnicodeDecodeError):
            CandleMapper.parse_kafka_envelope(b"\xff\xfe\xfd")

        # Отсутствуют обязательные цены
        with pytest.raises(KeyError):
            CandleMapper.parse_kafka_envelope(
                json.dumps({"eventType": "market.candle.closed", "payload": {"ticker": "T"}}).encode("utf-8")
            )

        # Нечисловая цена
        with pytest.raises(InvalidOperation):
            CandleMapper.parse_kafka_envelope(
                json.dumps({
                    "eventType": "market.candle.closed",
                    "payload": {"ticker": "T", "open": "abc", "high": "10", "low": "9", "close": "10"},
                }).encode("utf-8")
            )


class TestRecommendationMapper:
    def test_platform_envelope_and_metadata_sanitization(self) -> None:
        now = datetime.now(timezone.utc)
        reg = _sample_registration()
        rec = TradeRecommendation(
            ticker="SBER",
            timestamp=now,
            signal=Signal.BUY,
            close=Price("282.50"),
            bands=DonchianBands(upper=280.0, lower=270.0),
            confidence=Confidence(0.85),
            metadata={"strategy": "donchian", "secretLeak": "must-be-filtered"},
        )
        rec.enrich_context(
            source_event_id="candle-evt-1",
            correlation_id="run-example-SBER-000051",
            run_id="run-001",
            sequence_number=51,
            processing_time_ms=2,
            default_order_quantity=3,
        )

        parsed = json.loads(
            RecommendationMapper.to_kafka_json(
                recommendation=rec,
                registration=reg,
                secret_key="EXAMPLE-KEY",
                schema_version="1.0",
            )
        )

        assert parsed["eventId"] != "candle-evt-1"
        assert parsed["eventType"] == "strategy.recommendation.created"
        assert parsed["correlationId"] == "run-example-SBER-000051"
        assert parsed["causationId"] == "candle-evt-1"
        assert parsed["producer"] == "strategy-stroylov"

        payload = parsed["payload"]
        assert payload["secretKey"] == "EXAMPLE-KEY"
        assert payload["instrument"] == "SBER"
        assert payload["signal"] == "BUY"
        assert payload["suggestedQuantity"] == 3
        assert payload["metadata"]["close"] == "282.50"
        assert payload["metadata"]["strategy"] == "donchian"
        assert "secret" not in json.dumps(payload["metadata"]).lower()


class TestEventMapper:
    def test_registration_and_heartbeat_and_results(self) -> None:
        reg = _sample_registration()
        reg.mark_candle_processed(event_id="evt-1", sequence_number=51, published=True)

        event_id, reg_json = EventMapper.to_registration_envelope(
            registration=reg, secret_key="EXAMPLE-KEY", schema_version="1.0"
        )
        parsed_reg = json.loads(reg_json)
        assert parsed_reg["eventId"] == event_id
        assert parsed_reg["eventType"] == "account.registration.request"
        assert parsed_reg["payload"]["secretKey"] == "EXAMPLE-KEY"

        parsed_hb = json.loads(
            EventMapper.to_heartbeat_json(registration=reg, secret_key="EXAMPLE-KEY", app_version="1.0.0")
        )
        assert parsed_hb["eventType"] == "account.service.heartbeat"
        assert parsed_hb["payload"]["processedCandles"] == 1

        approved_bytes = json.dumps({
            "eventId": "res-1",
            "eventType": "account.registration.result",
            "causationId": "req-1",
            "payload": {"accountId": "stroylov-v", "serviceName": "strategy-stroylov", "status": "REGISTERED"},
        }).encode("utf-8")
        cmd_ok = EventMapper.parse_registration_result(approved_bytes)
        assert cmd_ok.success is True
        assert cmd_ok.status == "REGISTERED"

        rec_result_bytes = json.dumps({
            "eventId": "rec-res-1",
            "eventType": "strategy.recommendation.result",
            "payload": {
                "accountId": "stroylov-v",
                "strategyId": "hybrid-breakout-stroylov",
                "instrument": "SBER",
                "sequenceNumber": 51,
                "recommendationId": "rec-uuid-1",
                "accountExecution": {"status": "EXECUTED"},
            },
        }).encode("utf-8")
        assert EventMapper.parse_recommendation_result(rec_result_bytes).execution_status == "EXECUTED"

    def test_negative_event_mapper_edge_cases(self) -> None:
        with pytest.raises(json.JSONDecodeError):
            EventMapper.parse_registration_result(b"invalid-json")

        # Неизвестный или пустой статус безопасно трактуется как REJECTED
        empty_status_bytes = json.dumps({"payload": {"accountId": "a"}}).encode("utf-8")
        cmd = EventMapper.parse_registration_result(empty_status_bytes)
        assert cmd.success is False
        assert cmd.status == "REJECTED"
