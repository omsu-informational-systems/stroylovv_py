from datetime import datetime, timedelta, timezone
import pytest

from src.domain.entities.candle import Candle
from src.domain.entities.channel import DonchianChannel
from src.domain.entities.hybrid_basket import HybridTrioModel
from src.domain.entities.pair import PairsTradingModel
from src.domain.exceptions.base import (
    DomainError,
    InvalidPairConfigError,
    InvalidWindowSizeError,
)
from src.domain.ports.strategy import StrategyPort
from src.domain.value_objects.interval import CandleInterval
from src.domain.value_objects.price import Price
from src.domain.value_objects.signal import Signal
from src.infrastructure.strategy.donchian import DonchianStrategyAdapter
from src.infrastructure.strategy.hybrid_trio import HybridTrioStrategyAdapter
from src.infrastructure.strategy.pairs_trading import PairsTradingStrategyAdapter


def _candle(
    ticker: str,
    close: float,
    *,
    high: float | None = None,
    low: float | None = None,
    volume: float = 1000.0,
    interval: CandleInterval = CandleInterval.DAILY,
    ts: datetime | None = None,
    run_id: str | None = None,
    trading_date: str | None = None,
    session_phase: str | None = None,
    is_warmup: bool = False,
) -> Candle:
    timestamp = ts or datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc)
    h = high if high is not None else close + 0.5
    l = low if low is not None else close - 0.5
    return Candle(
        ticker=ticker,
        timestamp=timestamp,
        open=Price(close),
        high=Price(h),
        low=Price(l),
        close=Price(close),
        volume=volume,
        interval=interval,
        run_id=run_id,
        trading_date=trading_date,
        session_phase=session_phase,
        is_warmup=is_warmup,
    )


class TestDonchianStrategy:
    def test_breakout_lifecycle_and_no_spam_when_in_position(self) -> None:
        channel = DonchianChannel(window=3, allow_short=True)

        # Прогрев окна 3 свечи -> HOLD
        for _ in range(3):
            rec, _ = channel.process_candle(_candle("SBER", 102.0, high=105.0, low=98.0))
            assert rec.signal is Signal.HOLD

        # Пробой вверх -> BUY (позиция LONG)
        rec_buy, _ = channel.process_candle(_candle("SBER", 108.0, high=110.0, low=102.0))
        assert rec_buy.signal is Signal.BUY
        assert rec_buy.confidence_value > 0.0

        # Повторный пробой вверх при уже открытом LONG -> HOLD (без дублирующих покупок)
        rec_hold_long, _ = channel.process_candle(_candle("SBER", 112.0, high=113.0, low=109.0))
        assert rec_hold_long.signal is Signal.HOLD

        # Пробой вниз -> SELL (закрытие LONG)
        rec_sell, _ = channel.process_candle(_candle("SBER", 90.0, high=101.0, low=88.0))
        assert rec_sell.signal is Signal.SELL
        assert rec_sell.confidence_value > 0.0

    def test_reproducibility_on_identical_sequence(self) -> None:
        seq = [
            _candle("T", 280.0, high=282.0, low=278.0),
            _candle("T", 281.0, high=283.0, low=279.0),
            _candle("T", 285.0, high=286.0, low=280.0),
            _candle("T", 277.0, high=282.0, low=276.0),
        ]
        m1 = DonchianChannel(window=2)
        m2 = DonchianChannel(window=2)

        out1 = [(r.signal, r.upper_band, r.lower_band, r.confidence_value) for r, _ in (m1.process_candle(c) for c in seq)]
        out2 = [(r.signal, r.upper_band, r.lower_band, r.confidence_value) for r, _ in (m2.process_candle(c) for c in seq)]
        assert out1 == out2

    def test_run_id_and_instrument_isolation(self) -> None:
        channel = DonchianChannel(window=2)

        # Прогрев для run-1 / SBER
        for _ in range(2):
            channel.process_candle(_candle("SBER", 100.0, high=105.0, low=95.0, run_id="run-1"))

        # Для run-2 / SBER окно ещё не заполнено -> HOLD даже при высокой цене
        rec_run2, _ = channel.process_candle(_candle("SBER", 150.0, high=151.0, low=149.0, run_id="run-2"))
        assert rec_run2.signal is Signal.HOLD

        # Для run-1 / GAZP окно тоже не заполнено -> HOLD
        rec_gazp, _ = channel.process_candle(_candle("GAZP", 150.0, high=151.0, low=149.0, run_id="run-1"))
        assert rec_gazp.signal is Signal.HOLD

        # Для run-1 / SBER пробой срабатывает
        rec_run1, _ = channel.process_candle(_candle("SBER", 110.0, high=111.0, low=104.0, run_id="run-1"))
        assert rec_run1.signal is Signal.BUY

    def test_eod_close_rule_and_no_overnight_carry(self) -> None:
        channel = DonchianChannel(window=2, eod_close_time="23:40")
        day1_base = datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc)  # 13:00 MSK

        # 2 свечи прогрева в рамках дня 1
        channel.process_candle(_candle("T", 280.0, high=282.0, low=278.0, interval=CandleInterval.ONE_MINUTE, ts=day1_base))
        channel.process_candle(_candle("T", 281.0, high=282.0, low=278.0, interval=CandleInterval.ONE_MINUTE, ts=day1_base + timedelta(minutes=1)))

        # Вход BUY в 13:02 MSK
        rec_entry, _ = channel.process_candle(
            _candle("T", 285.0, high=286.0, low=281.0, interval=CandleInterval.ONE_MINUTE, ts=day1_base + timedelta(minutes=2))
        )
        assert rec_entry.signal is Signal.BUY

        # Закрытие торгового дня в 23:40 MSK (20:40 UTC) -> стратегия сама закрывает LONG через SELL
        eod_ts = datetime(2026, 12, 9, 20, 40, tzinfo=timezone.utc)
        rec_eod, _ = channel.process_candle(
            _candle("T", 284.0, high=285.0, low=283.0, interval=CandleInterval.ONE_MINUTE, ts=eod_ts)
        )
        assert rec_eod.signal is Signal.SELL
        assert rec_eod.confidence_value == 1.0
        assert "EOD" in rec_eod.reason

        # После EOD в тот же день новых входов нет -> HOLD
        rec_after, _ = channel.process_candle(
            _candle("T", 295.0, high=296.0, low=290.0, interval=CandleInterval.ONE_MINUTE, ts=eod_ts + timedelta(minutes=1))
        )
        assert rec_after.signal is Signal.HOLD

        # На следующий торговый день торговля возобновляется
        day2_ts = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)
        rec_day2, _ = channel.process_candle(
            _candle("T", 305.0, high=306.0, low=300.0, interval=CandleInterval.ONE_MINUTE, ts=day2_ts)
        )
        assert rec_day2.signal is Signal.BUY

    def test_negative_donchian_configs_and_edge_cases(self) -> None:
        with pytest.raises(InvalidWindowSizeError):
            DonchianChannel(window=1)
        with pytest.raises(DomainError):
            DonchianChannel(window=5, eod_close_time="25:99")
        with pytest.raises(DomainError):
            DonchianChannel(window=5, eod_close_time="invalid")

        # allow_short=False блокирует вход в короткую позицию, is_warmup и flat свечи -> HOLD
        channel = DonchianChannel(window=2, allow_short=False)
        for _ in range(2):
            rec_w, _ = channel.process_candle(_candle("T", 100.0, high=105.0, low=95.0, is_warmup=True))
            assert rec_w.signal is Signal.HOLD

        rec_flat, _ = channel.process_candle(_candle("T", 100.0, high=100.0, low=100.0, volume=100.0))
        assert rec_flat.signal is Signal.HOLD

        rec_zero_vol, _ = channel.process_candle(_candle("T", 100.0, high=105.0, low=95.0, volume=0.0))
        assert rec_zero_vol.signal is Signal.HOLD

        rec_no_short, _ = channel.process_candle(_candle("T", 80.0, high=85.0, low=79.0))
        assert rec_no_short.signal is Signal.HOLD


class TestPairsTradingStrategy:
    def test_divergence_signals_eod_and_run_isolation(self) -> None:
        adapter = PairsTradingStrategyAdapter(primary_ticker="T", benchmark_ticker="SBER", window=5, z_entry=1.5, z_exit=0.4)
        assert isinstance(adapter, StrategyPort)

        # Разогрев в run-1
        for _ in range(5):
            adapter.evaluate(_candle("SBER", 290.0, run_id="run-1"))
            rec_warm = adapter.evaluate(_candle("T", 270.0, run_id="run-1"))
            assert rec_warm.signal is Signal.HOLD

        # Отставание T -> BUY T, SELL SBER
        adapter.evaluate(_candle("SBER", 290.0, run_id="run-1"))
        rec_buy = adapter.evaluate(_candle("T", 250.0, run_id="run-1"))
        assert rec_buy.signal is Signal.BUY

        rec_sell_bench = adapter.evaluate(_candle("SBER", 290.0, run_id="run-1"))
        assert rec_sell_bench.signal is Signal.SELL

        # Изоляция run-2 -> на тех же тикерах в другом прогоне окно ещё пустое (HOLD)
        rec_other_run = adapter.evaluate(_candle("T", 250.0, run_id="run-2"))
        assert rec_other_run.signal is Signal.HOLD

        # EOD закрывает открытую позицию пары
        eod_ts = datetime(2026, 12, 9, 20, 45, tzinfo=timezone.utc)
        rec_eod = adapter.evaluate(
            _candle("T", 255.0, interval=CandleInterval.ONE_MINUTE, ts=eod_ts, run_id="run-1")
        )
        assert rec_eod.signal is Signal.SELL

    def test_negative_pairs_invariants_and_guards(self) -> None:
        with pytest.raises(InvalidPairConfigError):
            PairsTradingModel(primary_ticker="", benchmark_ticker="SBER", window=5)
        with pytest.raises(InvalidPairConfigError):
            PairsTradingModel(primary_ticker="SBER", benchmark_ticker="sber", window=5)
        with pytest.raises(InvalidPairConfigError):
            PairsTradingModel(primary_ticker="T", benchmark_ticker="SBER", window=2)
        with pytest.raises(InvalidPairConfigError):
            PairsTradingModel(primary_ticker="T", benchmark_ticker="SBER", window=5, z_entry=-1.0)
        with pytest.raises(InvalidPairConfigError):
            PairsTradingModel(primary_ticker="T", benchmark_ticker="SBER", window=5, z_entry=1.5, z_exit=1.5)

        model = PairsTradingModel(primary_ticker="T", benchmark_ticker="SBER", window=3)
        assert model.process_candle(_candle("GAZP", 120.0))[0].signal is Signal.HOLD
        assert model.process_candle(_candle("T", 270.0, volume=0.0))[0].signal is Signal.HOLD
        assert model.process_candle(_candle("T", 270.0, high=270.0, low=270.0))[0].signal is Signal.HOLD

        # Микроскопическая волатильность спреда -> HOLD
        for _ in range(3):
            model.process_candle(_candle("SBER", 290.0))
            rec_flat_std, _ = model.process_candle(_candle("T", 270.0))
        assert rec_flat_std.signal is Signal.HOLD


class TestHybridTrioStrategy:
    def test_momentum_breakout_and_synergy_double_confirmation(self) -> None:
        adapter = HybridTrioStrategyAdapter(
            primary_ticker="T",
            benchmark_ticker="SBER",
            momentum_ticker="OZON",
            donchian_window=3,
            pairs_window=4,
            z_entry=1.5,
            z_exit=0.4,
            volume_multiplier=1.2,
        )
        assert isinstance(adapter, StrategyPort)

        # Моментум OZON: прогрев -> ложный пробой (низкий объём) -> истинный пробой
        for _ in range(3):
            assert adapter.evaluate(_candle("OZON", 3520.0, high=3550.0, low=3500.0, volume=1000.0)).signal is Signal.HOLD
        assert adapter.evaluate(_candle("OZON", 3600.0, high=3610.0, low=3540.0, volume=500.0)).signal is Signal.HOLD
        rec_true = adapter.evaluate(_candle("OZON", 3650.0, high=3660.0, low=3590.0, volume=2000.0))
        assert rec_true.signal is Signal.BUY
        assert rec_true.confidence_value > 0.0

        # Синергия SBER + T
        for _ in range(4):
            adapter.evaluate(_candle("SBER", 290.0, high=292.0, low=288.0))
            adapter.evaluate(_candle("T", 270.0, high=272.0, low=268.0))
        adapter.evaluate(_candle("SBER", 305.0, high=306.0, low=295.0))
        rec_synergy = adapter.evaluate(_candle("T", 250.0, high=252.0, low=248.0))
        assert rec_synergy.signal is Signal.BUY
        assert rec_synergy.confidence_value == 1.0

    def test_negative_hybrid_invariants_and_foreign_tickers(self) -> None:
        with pytest.raises(InvalidPairConfigError):
            HybridTrioModel("T", "SBER", "OZON", donchian_window=1, pairs_window=5)
        with pytest.raises(InvalidPairConfigError):
            HybridTrioModel("T", "SBER", "OZON", donchian_window=5, pairs_window=2)
        with pytest.raises(InvalidPairConfigError):
            HybridTrioModel("SBER", "SBER", "OZON", donchian_window=5, pairs_window=5)
        with pytest.raises(InvalidPairConfigError):
            HybridTrioModel("T", "SBER", "OZON", donchian_window=5, pairs_window=5, z_entry=1.5, z_exit=1.6)

        model = HybridTrioModel("T", "SBER", "OZON", donchian_window=3, pairs_window=3)
        for ticker in ("GAZP", "MAGN", "MOEX"):
            rec, _ = model.process_candle(_candle(ticker, 150.0))
            assert rec.signal is Signal.HOLD
            assert rec.confidence_value == 0.0

        assert model.process_candle(_candle("OZON", 200.0, volume=0.0))[0].signal is Signal.HOLD
        assert model.process_candle(_candle("OZON", 200.0, high=200.0, low=200.0))[0].signal is Signal.HOLD
