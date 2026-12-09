from datetime import datetime, timezone
from decimal import Decimal
import pytest

from src.domain.entities.candle import Candle
from src.domain.entities.registration import ServiceRegistration
from src.domain.exceptions.base import (
    InvalidCandleDataError,
    InvalidConfidenceError,
    InvalidPriceError,
)
from src.domain.value_objects.bands import DonchianBands
from src.domain.value_objects.confidence import Confidence
from src.domain.value_objects.interval import CandleInterval
from src.domain.value_objects.price import Price


class TestValueObjects:
    def test_price_valid_and_decimal(self) -> None:
        p = Price("281.40")
        assert p.value == 281.40
        assert float(p) == 281.40
        assert p.decimal_value == Decimal("281.40")
        assert p.to_decimal_str() == "281.40"
        assert p == Price(Decimal("281.40"))

    @pytest.mark.parametrize("bad_price", [0.0, -10.0, "0", "-5.5", "not-a-number", "NaN", "Inf", True])
    def test_price_rejects_invalid_values(self, bad_price) -> None:
        with pytest.raises(InvalidPriceError):
            Price(bad_price)

    def test_confidence_bounds(self) -> None:
        assert float(Confidence(0.0)) == 0.0
        assert float(Confidence(0.75)) == 0.75
        assert float(Confidence(1.0)) == 1.0

        with pytest.raises(InvalidConfidenceError):
            Confidence(-0.01)
        with pytest.raises(InvalidConfidenceError):
            Confidence(1.01)

    def test_donchian_bands_and_interval(self) -> None:
        bands = DonchianBands(upper=110.0, lower=95.0)
        assert bands.width == 15.0
        assert CandleInterval.ONE_MINUTE.is_intraday is True
        assert CandleInterval.DAILY.is_intraday is False

        with pytest.raises(InvalidPriceError):
            DonchianBands(upper=90.0, lower=100.0)


class TestCandleEntity:
    def test_valid_candle_and_trading_date_msk(self) -> None:
        # 2026-11-21 21:30 UTC == 2026-11-22 00:30 MSK
        ts = datetime(2026, 11, 21, 21, 30, tzinfo=timezone.utc)
        candle = Candle(
            ticker="GAZP",
            timestamp=ts,
            open=Price(100.0),
            high=Price(105.0),
            low=Price(95.0),
            close=Price(102.0),
            volume=10000.0,
            interval=CandleInterval.ONE_MINUTE,
        )
        assert candle.effective_trading_date() == "2026-11-22"

        candle_explicit = Candle(
            ticker="GAZP",
            timestamp=ts,
            open=Price(100.0),
            high=Price(105.0),
            low=Price(95.0),
            close=Price(102.0),
            volume=10000.0,
            trading_date="2026-11-21",
        )
        assert candle_explicit.effective_trading_date() == "2026-11-21"

    def test_candle_negative_invariants(self) -> None:
        now = datetime.now(timezone.utc)

        # empty ticker
        with pytest.raises(InvalidCandleDataError):
            Candle(ticker="   ", timestamp=now, open=Price(100), high=Price(105), low=Price(95), close=Price(100), volume=10)

        # high < low
        with pytest.raises(InvalidCandleDataError):
            Candle(ticker="GAZP", timestamp=now, open=Price(100), high=Price(94), low=Price(95), close=Price(96), volume=10)

        # high < close
        with pytest.raises(InvalidCandleDataError):
            Candle(ticker="GAZP", timestamp=now, open=Price(100), high=Price(101), low=Price(95), close=Price(105), volume=10)

        # low > open
        with pytest.raises(InvalidCandleDataError):
            Candle(ticker="GAZP", timestamp=now, open=Price(90), high=Price(105), low=Price(95), close=Price(100), volume=10)

        # negative volume
        with pytest.raises(InvalidCandleDataError):
            Candle(ticker="GAZP", timestamp=now, open=Price(100), high=Price(105), low=Price(95), close=Price(100), volume=-1.0)


class TestServiceRegistration:
    def test_registration_lifecycle_and_dedup(self) -> None:
        reg = ServiceRegistration(
            service_name="breakout-strategy",
            account_id="stroylov-v",
            group_id="МИБ-401",
            strategy_id="donchian-v1",
            max_seen_events=2,
        )
        assert reg.can_send_heartbeat is False
        assert reg.status_label == "UNKNOWN"

        reg.record_registration_requested("req-1")
        assert reg.matches_registration_result(causation_id="req-1") is True
        assert reg.matches_registration_result(causation_id="req-other") is False

        reg.activate(datetime.now(timezone.utc))
        assert reg.can_send_heartbeat is True
        assert reg.can_publish_recommendations is True
        assert reg.status_label == "UP"

        reg.mark_candle_processed(event_id="e1", sequence_number=1, published=True)
        reg.mark_candle_processed(event_id="e2", sequence_number=2, published=True)
        reg.mark_candle_processed(event_id="e3", sequence_number=3, published=False)

        assert reg.is_duplicate_event("e1") is False  # вытеснен из LRU
        assert reg.is_duplicate_event("e2") is True
        assert reg.is_duplicate_event("e3") is True
        assert reg.processed_candles == 3
        assert reg.published_recommendations == 2
        assert reg.last_processed_sequence_number == 3

    def test_registration_rejection_blocks_publishing(self) -> None:
        reg = ServiceRegistration(
            service_name="breakout-strategy",
            account_id="stroylov-v",
            strategy_id="donchian-v1",
        )
        reg.reject("   ")
        assert reg.is_rejected is True
        assert reg.is_active is False
        assert reg.can_publish_recommendations is False
        assert reg.can_send_heartbeat is False
        assert reg.status_label == "DOWN"
        assert reg.rejection_reason != ""

        assert reg.matches_recommendation_result(account_id="", strategy_id="donchian-v1") is False
        assert reg.matches_recommendation_result(account_id="other", strategy_id="donchian-v1") is False
