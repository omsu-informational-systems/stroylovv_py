from datetime import datetime, timezone
import pytest

from src.application.commands.process_candle import ProcessCandleCommand
from src.application.commands.process_recommendation_result import (
    ProcessRecommendationResultCommand,
)
from src.application.commands.process_registration_result import (
    ProcessRegistrationResultCommand,
)
from src.application.use_cases.health_check import HealthCheckUseCase
from src.application.use_cases.process_candle import ProcessCandleUseCase
from src.application.use_cases.process_recommendation_result import (
    ProcessRecommendationResultUseCase,
)
from src.application.use_cases.process_registration_result import (
    ProcessRegistrationResultUseCase,
)
from src.application.use_cases.register_service import RegisterServiceUseCase
from src.application.use_cases.send_heartbeat import SendHeartbeatUseCase
from src.domain.entities.recommendation import TradeRecommendation
from src.domain.entities.registration import ServiceRegistration
from src.domain.exceptions.base import InvalidCandleDataError, InvalidPriceError
from src.infrastructure.strategy.donchian import DonchianStrategyAdapter


class TestProcessCandleUseCase:
    @pytest.mark.asyncio
    async def test_process_candle_and_deduplication(self) -> None:
        published: list[TradeRecommendation] = []

        class FakeRecPublisher:
            async def publish_recommendation(self, rec: TradeRecommendation) -> None:
                published.append(rec)

        reg = ServiceRegistration(
            service_name="breakout-strategy",
            account_id="stroylov-v",
            group_id="МИБ-401",
            strategy_id="donchian-v1",
        )
        reg.activate(datetime.now(timezone.utc))

        use_case = ProcessCandleUseCase(
            strategy=DonchianStrategyAdapter(window=2),
            publisher=FakeRecPublisher(),  # type: ignore[arg-type]
            registration=reg,
            default_order_quantity=2,
        )

        now = datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc)
        cmd1 = ProcessCandleCommand(
            ticker="GAZP",
            timestamp=now,
            open="100.00",
            high="105.00",
            low="95.00",
            close="100.00",
            volume=1000.0,
            interval="1m",
            event_id="evt-1",
            correlation_id="corr-1",
            run_id="run-1",
            sequence_number=1,
        )
        rec1 = await use_case.execute(cmd1)
        assert rec1 is not None
        assert rec1.signal == "HOLD"
        assert published[-1].suggested_quantity == 0
        assert reg.processed_candles == 1

        # Повторный eventId -> игнорируется
        assert await use_case.execute(cmd1) is None
        assert len(published) == 1

        # Заполняем окно и пробиваем вверх
        await use_case.execute(
            ProcessCandleCommand(
                ticker="GAZP", timestamp=now, open="100.00", high="105.00",
                low="95.00", close="101.00", volume=1200.0, interval="1m",
                event_id="evt-2", run_id="run-1", sequence_number=2,
            )
        )
        rec3 = await use_case.execute(
            ProcessCandleCommand(
                ticker="GAZP", timestamp=now, open="102.00", high="115.00",
                low="101.00", close="112.00", volume=2000.0, interval="1m",
                event_id="evt-3", correlation_id="corr-3", run_id="run-1", sequence_number=3,
            )
        )
        assert rec3 is not None
        assert rec3.signal == "BUY"
        assert published[-1].suggested_quantity == 2
        assert published[-1].source_event_id == "evt-3"
        assert reg.last_processed_sequence_number == 3

    @pytest.mark.asyncio
    async def test_negative_rejected_registration_and_invalid_candle_and_broker_failure(self) -> None:
        published: list[TradeRecommendation] = []

        class FakeRecPublisher:
            async def publish_recommendation(self, rec: TradeRecommendation) -> None:
                published.append(rec)

        reg = ServiceRegistration(service_name="breakout-strategy")
        reg.reject("Платформа отклонила доступ")

        use_case = ProcessCandleUseCase(
            strategy=DonchianStrategyAdapter(window=2),
            publisher=FakeRecPublisher(),  # type: ignore[arg-type]
            registration=reg,
        )

        res = await use_case.execute(
            ProcessCandleCommand(
                ticker="SBER", timestamp=datetime.now(timezone.utc),
                open="250.00", high="255.00", low="245.00", close="250.00",
                volume=1000.0, event_id="evt-rej",
            )
        )
        assert res is not None
        assert len(published) == 0

        # Негативный тест: нарушение инвариантов свечи
        reg.activate(datetime.now(timezone.utc))
        with pytest.raises(InvalidPriceError):
            await use_case.execute(
                ProcessCandleCommand(
                    ticker="SBER", timestamp=datetime.now(timezone.utc),
                    open="-10.00", high="255.00", low="245.00", close="250.00",
                    volume=1000.0,
                )
            )
        with pytest.raises(InvalidCandleDataError):
            await use_case.execute(
                ProcessCandleCommand(
                    ticker="SBER", timestamp=datetime.now(timezone.utc),
                    open="250.00", high="240.00", low="245.00", close="250.00",
                    volume=1000.0,
                )
            )

        # Негативный тест: ошибка брокера пробрасывается, счётчики не фиксируются
        class FailingPublisher:
            async def publish_recommendation(self, rec: TradeRecommendation) -> None:
                raise RuntimeError("Kafka unavailable")

        failing_uc = ProcessCandleUseCase(
            strategy=DonchianStrategyAdapter(window=2),
            publisher=FailingPublisher(),  # type: ignore[arg-type]
            registration=reg,
        )
        with pytest.raises(RuntimeError, match="Kafka unavailable"):
            await failing_uc.execute(
                ProcessCandleCommand(
                    ticker="SBER", timestamp=datetime.now(timezone.utc),
                    open="250.00", high="255.00", low="245.00", close="250.00",
                    volume=1000.0, event_id="evt-fail",
                )
            )
        assert reg.is_duplicate_event("evt-fail") is False


class TestRegistrationAndHeartbeatUseCases:
    @pytest.mark.asyncio
    async def test_register_and_process_results_and_heartbeat(self) -> None:
        published_regs: list[ServiceRegistration] = []

        class FakeRegPub:
            async def publish_registration(self, registration: ServiceRegistration) -> str:
                return "reg-event-123"

        class FakeHbPub:
            async def publish_heartbeat(self, registration: ServiceRegistration) -> None:
                published_regs.append(registration)

        reg = ServiceRegistration(
            service_name="breakout-strategy",
            account_id="stroylov-v",
            group_id="МИБ-401",
            strategy_id="hybrid-breakout-stroylov",
        )
        reg_uc = RegisterServiceUseCase(publisher=FakeRegPub(), registration=reg)  # type: ignore[arg-type]
        hb_uc = SendHeartbeatUseCase(publisher=FakeHbPub(), registration=reg)  # type: ignore[arg-type]
        reg_res_uc = ProcessRegistrationResultUseCase(registration=reg)
        rec_res_uc = ProcessRecommendationResultUseCase(registration=reg)

        assert await reg_uc.execute() == "reg-event-123"
        assert await hb_uc.execute() is False  # До подтверждения heartbeat не уходит

        # Чужой отказ игнорируется
        assert await reg_res_uc.execute(
            ProcessRegistrationResultCommand(
                service_name="other", account_id="other", causation_id="req-other",
                status="REJECTED", success=False, reason="Foreign",
            )
        ) is False

        # Собственный отказ блокирует сервис
        assert await reg_res_uc.execute(
            ProcessRegistrationResultCommand(
                service_name="breakout-strategy", account_id="stroylov-v", causation_id="reg-event-123",
                status="REJECTED", success=False, reason="Invalid key",
            )
        ) is True
        assert reg.is_rejected is True
        assert await hb_uc.execute() is False

        # Подтверждение активирует heartbeat
        assert await reg_res_uc.execute(
            ProcessRegistrationResultCommand(
                service_name="breakout-strategy", account_id="stroylov-v", causation_id="reg-event-123",
                status="REGISTERED", success=True, reason="OK",
            )
        ) is True
        assert await hb_uc.execute() is True
        assert len(published_regs) == 1

        # Фильтрация результатов рекомендаций
        assert await rec_res_uc.execute(
            ProcessRecommendationResultCommand(account_id="other", strategy_id="other", instrument="SBER", sequence_number=1)
        ) is False
        assert await rec_res_uc.execute(
            ProcessRecommendationResultCommand(
                account_id="stroylov-v", strategy_id="hybrid-breakout-stroylov",
                instrument="SBER", sequence_number=1, recommendation_id="rec-1", execution_status="EXECUTED",
            )
        ) is True

    def test_health_check_use_case_up_and_degraded(self) -> None:
        uc = HealthCheckUseCase(service_name="test-svc", service_version="1.0.0")
        assert uc.execute({"kafka": ("UP", "Connected")}).status == "UP"
        assert uc.execute({"kafka": ("DOWN", "Refused")}).status == "DEGRADED"
        assert uc.execute({"registration": ("DEGRADED", "Rejected")}).status == "DEGRADED"
