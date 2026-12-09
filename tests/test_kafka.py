from datetime import datetime, timezone
from decimal import Decimal
import json
from pydantic import ValidationError
import pytest

from src.application.use_cases.process_candle import ProcessCandleUseCase
from src.domain.entities.recommendation import TradeRecommendation
from src.domain.entities.registration import ServiceRegistration
from src.infrastructure.config.settings import Settings
from src.infrastructure.kafka.client import KafkaConnectionManager
from src.infrastructure.kafka.consumer import KafkaConsumerService
from src.infrastructure.strategy.donchian import DonchianStrategyAdapter


class _FakeKafkaMessage:
    def __init__(self, topic: str, raw_bytes: bytes | None, offset: int = 1, partition: int = 0) -> None:
        self._topic = topic
        self._raw = raw_bytes
        self._offset = offset
        self._partition = partition

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes | None:
        return self._raw

    def offset(self) -> int:
        return self._offset

    def partition(self) -> int:
        return self._partition

    def error(self):
        return None


def _json_msg(topic: str, payload: dict, offset: int = 1) -> _FakeKafkaMessage:
    return _FakeKafkaMessage(topic, json.dumps(payload).encode("utf-8"), offset=offset)


class _FakeConsumer:
    def __init__(self) -> None:
        self.committed: list[tuple[int, bool]] = []

    def commit(self, *, message, asynchronous: bool = True) -> None:
        self.committed.append((message.offset(), asynchronous))


class TestKafkaSecurityAndConfig:
    def test_kafka_security_config_and_secret_redaction(self) -> None:
        cfg = Settings(
            _env_file=None,
            kafka_bootstrap_servers="omsu.7bits.it:9094",
            kafka_username="example-key",
            kafka_password="example-secret-password",
            kafka_group_id="strategy-stroylov-v1",
            kafka_ca_location="/etc/ssl/certs/ca-certificates.crt",
        )
        manager = KafkaConnectionManager(settings=cfg)

        producer_cfg = manager.build_producer_config()
        assert producer_cfg["security.protocol"] == "SASL_SSL"
        assert producer_cfg["sasl.mechanism"] == "SCRAM-SHA-256"
        assert producer_cfg["enable.ssl.certificate.verification"] is True
        assert producer_cfg["enable.idempotence"] is True

        answers_cfg = manager.build_consumer_config(cfg.kafka_answers_group_id)
        candles_cfg = manager.build_consumer_config(cfg.kafka_candles_group_id)
        assert answers_cfg["group.id"] == "strategy-stroylov-v1.answers"
        assert candles_cfg["group.id"] == "strategy-stroylov-v1.candles"
        assert answers_cfg["enable.auto.commit"] is False

        rep = repr(cfg)
        assert "example-secret-password" not in rep
        assert "example-key" not in rep
        assert cfg.effective_secret_key == "example-key"

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"app_version": "v1.0.0"},
            {"app_version": "latest"},
            {"strategy_type": "unknown"},
            {"eod_close_time": "25:00"},
            {"strategy_window": 1},
            {"default_order_quantity": 0},
            {"pairs_window": 2},
            {"pairs_z_entry": 1.5, "pairs_z_exit": 1.5},
        ],
    )
    def test_negative_invalid_settings_fail_validation(self, kwargs: dict) -> None:
        with pytest.raises(ValidationError):
            Settings(_env_file=None, **kwargs)


class TestKafkaConsumerResilience:
    @pytest.mark.asyncio
    async def test_candle_offset_not_committed_when_publish_fails(self) -> None:
        class FailingPublisher:
            async def publish_recommendation(self, rec: TradeRecommendation) -> None:
                raise RuntimeError("Broker delivery not confirmed")

        cfg = Settings(_env_file=None, kafka_username="k", kafka_password="p")
        reg = ServiceRegistration(service_name="test-svc", account_id="acc-1")
        reg.activate(datetime.now(timezone.utc))

        use_case = ProcessCandleUseCase(
            strategy=DonchianStrategyAdapter(window=2),
            publisher=FailingPublisher(),  # type: ignore[arg-type]
            registration=reg,
        )
        service = KafkaConsumerService(
            connection_manager=KafkaConnectionManager(cfg),
            process_candle_use_case=use_case,
            settings=cfg,
            registration=reg,
        )

        fake_consumer = _FakeConsumer()
        candle_msg = _json_msg(
            topic="market.candle.default",
            offset=42,
            payload={
                "eventId": "evt-42",
                "eventType": "market.candle.closed",
                "schemaVersion": "1.0",
                "payload": {
                    "runId": "run-1",
                    "instrument": {"ticker": "SBER"},
                    "sequenceNumber": 42,
                    "candleTime": "2026-10-14T10:00:00Z",
                    "open": "280.00",
                    "high": "282.00",
                    "low": "279.00",
                    "close": "281.50",
                    "volume": 1000,
                },
            },
        )

        with pytest.raises(RuntimeError, match="Broker delivery not confirmed"):
            await service._handle_candle_message(fake_consumer, candle_msg)

        assert fake_consumer.committed == []

    @pytest.mark.asyncio
    async def test_malformed_messages_do_not_stop_consumer(self) -> None:
        published: list[TradeRecommendation] = []

        class OkPublisher:
            async def publish_recommendation(self, rec: TradeRecommendation) -> None:
                published.append(rec)

        cfg = Settings(_env_file=None, kafka_username="k", kafka_password="p")
        reg = ServiceRegistration(service_name="test-svc", account_id="acc-1")
        reg.activate(datetime.now(timezone.utc))

        use_case = ProcessCandleUseCase(
            strategy=DonchianStrategyAdapter(window=2),
            publisher=OkPublisher(),  # type: ignore[arg-type]
            registration=reg,
        )
        service = KafkaConsumerService(
            connection_manager=KafkaConnectionManager(cfg),
            process_candle_use_case=use_case,
            settings=cfg,
            registration=reg,
        )

        fake_consumer = _FakeConsumer()

        # 1. Невалидный JSON, пустой payload, отсутствующие поля и невалидный high < low
        bad_messages = [
            _FakeKafkaMessage("market.candle.default", b"{broken-json", offset=10),
            _FakeKafkaMessage("market.candle.default", None, offset=11),
            _json_msg("market.candle.default", {"eventType": "market.candle.closed", "payload": {}}, offset=12),
            _json_msg(
                "market.candle.default",
                {
                    "eventId": "evt-bad-ohlc",
                    "eventType": "market.candle.closed",
                    "payload": {
                        "instrument": {"ticker": "SBER"},
                        "open": "280.00",
                        "high": "270.00",
                        "low": "279.00",
                        "close": "275.00",
                        "volume": 100,
                    },
                },
                offset=13,
            ),
        ]
        for msg in bad_messages:
            await service._handle_candle_message(fake_consumer, msg)

        assert len(published) == 0
        assert [off for off, _ in fake_consumer.committed] == [10, 11, 12, 13]

        # 2. Невалидное сообщение в теме ответов тоже не роняет consumer
        assert await service._handle_answer_message(
            fake_consumer,
            _FakeKafkaMessage("account.registration.result", b"{bad", offset=1),
        ) is False

        # 3. После плохих сообщений следующая корректная свеча успешно обрабатывается
        valid_msg = _json_msg(
            topic="market.candle.default",
            offset=77,
            payload={
                "eventId": "evt-77",
                "eventType": "market.candle.closed",
                "schemaVersion": "1.0",
                "payload": {
                    "runId": "run-1",
                    "instrument": {"ticker": "SBER"},
                    "sequenceNumber": 77,
                    "candleTime": "2026-10-14T10:00:00Z",
                    "open": "280.00",
                    "high": "282.00",
                    "low": "279.00",
                    "close": "281.50",
                    "volume": 1000,
                },
            },
        )
        await service._handle_candle_message(fake_consumer, valid_msg)

        assert len(published) == 1
        assert published[0].close.decimal_value == Decimal("281.50")
        assert fake_consumer.committed[-1] == (77, False)
