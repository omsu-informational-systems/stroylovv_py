from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import math

from src.domain.entities._session_rules import (
    closing_signal_for_position,
    is_end_of_trading_day,
    parse_eod_close_time,
    resolve_run_key,
)
from src.domain.entities.candle import Candle
from src.domain.entities.recommendation import TradeRecommendation
from src.domain.events.recommendation_events import RecommendationCreatedEvent
from src.domain.exceptions.base import InvalidPairConfigError
from src.domain.value_objects.bands import DonchianBands
from src.domain.value_objects.confidence import Confidence
from src.domain.value_objects.price import Price
from src.domain.value_objects.signal import Signal


@dataclass
class _PairRunState:
    """Изолированное состояние парного арбитража для конкретного прогона run_id."""

    ratios: deque[float]
    last_prices: dict[str, float] = field(default_factory=dict)
    primary_position: Signal = Signal.HOLD
    benchmark_position: Signal = Signal.HOLD
    trading_date: str = ""
    closed_for_day: bool = False


class PairsTradingModel:
    """
    Доменный агрегат парного арбитража (Statistical Arbitrage / Pairs Trading).

    Обеспечивает:
    - Изоляцию состояний между прогонами (run_id).
    - Расчёт динамического отношения цен и Z-score отклонения спреда.
    - Закрытие открытых позиций в конце торгового дня (правило EOD).
    - Защиту от пустых свечей (volume <= 0 или high == low).
    """

    DEFAULT_EOD_CLOSE_TIME: str = "23:40"

    def __init__(
        self,
        primary_ticker: str,
        benchmark_ticker: str,
        window: int,
        z_entry: float = 1.8,
        z_exit: float = 0.5,
        min_std_ratio: float = 0.0005,
        eod_close_time: str = DEFAULT_EOD_CLOSE_TIME,
    ) -> None:
        if not primary_ticker or not primary_ticker.strip():
            raise InvalidPairConfigError("Тикер primary_ticker не может быть пустым")
        if not benchmark_ticker or not benchmark_ticker.strip():
            raise InvalidPairConfigError("Тикер benchmark_ticker не может быть пустым")
        if primary_ticker.upper() == benchmark_ticker.upper():
            raise InvalidPairConfigError("Тикеры пары должны быть различными")
        if window < 3:
            raise InvalidPairConfigError(
                f"Размер окна парного трейдинга должен быть >= 3, получено: {window}"
            )
        if z_entry <= 0:
            raise InvalidPairConfigError(
                f"Порог z_entry должен быть положительным, получено: {z_entry}"
            )
        if z_exit < 0 or z_exit >= z_entry:
            raise InvalidPairConfigError(
                f"Порог z_exit ({z_exit}) должен быть в диапазоне [0, z_entry)"
            )

        self._primary: str = primary_ticker.strip().upper()
        self._benchmark: str = benchmark_ticker.strip().upper()
        self._window: int = window
        self._z_entry: float = z_entry
        self._z_exit: float = z_exit
        self._min_std_ratio: float = min_std_ratio
        self._close_hour, self._close_minute = parse_eod_close_time(eod_close_time)
        self._states: dict[str, _PairRunState] = {}

    @property
    def primary_ticker(self) -> str:
        return self._primary

    @property
    def benchmark_ticker(self) -> str:
        return self._benchmark

    @property
    def window(self) -> int:
        return self._window

    def _get_state(self, run_key: str) -> _PairRunState:
        state = self._states.get(run_key)
        if state is None:
            state = _PairRunState(ratios=deque(maxlen=self._window))
            self._states[run_key] = state
        return state

    @property
    def current_ratio(self) -> float | None:
        state = self._states.get("__default__")
        if state and self._primary in state.last_prices and self._benchmark in state.last_prices:
            bench_price = state.last_prices[self._benchmark]
            if bench_price > 0:
                return state.last_prices[self._primary] / bench_price
        return None

    def process_candle(
        self,
        candle: Candle,
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        ticker = candle.ticker.strip().upper()
        now = datetime.now(tz=timezone.utc)
        close_val = candle.close.value
        run_key = resolve_run_key(candle)
        trading_date = candle.effective_trading_date()
        state = self._get_state(run_key)

        if state.trading_date and trading_date != state.trading_date:
            state.primary_position = Signal.HOLD
            state.benchmark_position = Signal.HOLD
            state.closed_for_day = False
        state.trading_date = trading_date

        if ticker not in (self._primary, self._benchmark):
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason=f"Тикер {ticker} не входит в пару ({self._primary}/{self._benchmark})",
            )

        if is_end_of_trading_day(candle, self._close_hour, self._close_minute):
            state.closed_for_day = True
            pos_attr = "primary_position" if ticker == self._primary else "benchmark_position"
            open_pos = getattr(state, pos_attr)
            if open_pos is not Signal.HOLD:
                close_sig = closing_signal_for_position(open_pos)
                setattr(state, pos_attr, Signal.HOLD)
                return self._create_recommendation(
                    candle, ticker, now, close_sig, candle.close,
                    candle.high.value, candle.low.value, 1.0, trading_date,
                    reason=f"Закрытие позиции ({open_pos.value}) в конце торгового дня (EOD)",
                )
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason="Конец торгового дня (EOD): открытой позиции нет",
            )

        if state.closed_for_day:
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason="Торговый день завершён правилом EOD",
            )

        if candle.volume <= 0 or candle.high.value == candle.low.value:
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason="Пропуск неликвидной свечи (нулевой объём или high == low)",
            )

        state.last_prices[ticker] = close_val

        if self._primary not in state.last_prices or self._benchmark not in state.last_prices:
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason="Ожидание котировок обоих инструментов пары",
            )

        bench_price = state.last_prices[self._benchmark]
        if bench_price <= 0:
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason="Некорректная цена бенчмарка",
            )

        current_ratio = state.last_prices[self._primary] / bench_price
        if ticker == self._primary:
            state.ratios.append(current_ratio)

        if candle.is_warmup or len(state.ratios) < self._window:
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason=f"Накопление окна спреда: {len(state.ratios)}/{self._window}",
            )

        n = len(state.ratios)
        mean_ratio = sum(state.ratios) / n
        variance = sum((r - mean_ratio) ** 2 for r in state.ratios) / n
        std_ratio = math.sqrt(variance)

        if std_ratio < self._min_std_ratio:
            return self._create_recommendation(
                candle, ticker, now, Signal.HOLD, candle.close,
                candle.high.value, candle.low.value, 0.0, trading_date,
                reason="Низкая волатильность спреда",
            )

        z_score = (current_ratio - mean_ratio) / std_ratio
        signal = Signal.HOLD
        confidence_val = 0.0
        reason = f"Спред в нейтральной зоне (Z={z_score:.2f})"

        if ticker == self._primary:
            if z_score <= -self._z_entry:
                signal = Signal.BUY
                confidence_val = min(1.0, abs(z_score) / 3.0)
                state.primary_position = Signal.BUY
                reason = f"{self._primary} отстал от {self._benchmark} (Z={z_score:.2f})"
            elif z_score >= self._z_entry:
                signal = Signal.SELL
                confidence_val = min(1.0, abs(z_score) / 3.0)
                state.primary_position = Signal.SELL
                reason = f"{self._primary} перегрет к {self._benchmark} (Z={z_score:.2f})"
            elif abs(z_score) <= self._z_exit:
                if state.primary_position is not Signal.HOLD:
                    signal = closing_signal_for_position(state.primary_position)
                    confidence_val = 0.5
                    reason = f"Фиксация прибыли по возврату спреда к среднему (Z={z_score:.2f})"
                state.primary_position = Signal.HOLD
            else:
                signal = state.primary_position
                confidence_val = min(1.0, abs(z_score) / 3.0) if signal is not Signal.HOLD else 0.0
                if signal is not Signal.HOLD:
                    reason = f"Удержание позиции пары (Z={z_score:.2f})"
        elif ticker == self._benchmark:
            if z_score >= self._z_entry:
                signal = Signal.BUY
                confidence_val = min(1.0, abs(z_score) / 3.0)
                state.benchmark_position = Signal.BUY
                reason = f"{self._benchmark} отстал от {self._primary} (Z={z_score:.2f})"
            elif z_score <= -self._z_entry:
                signal = Signal.SELL
                confidence_val = min(1.0, abs(z_score) / 3.0)
                state.benchmark_position = Signal.SELL
                reason = f"{self._benchmark} перегрет к {self._primary} (Z={z_score:.2f})"
            elif abs(z_score) <= self._z_exit:
                state.benchmark_position = Signal.HOLD

        band_spread = close_val * (std_ratio / mean_ratio) * self._z_entry
        upper_band = close_val + band_spread
        lower_band = max(0.01, close_val - band_spread)

        return self._create_recommendation(
            candle, ticker, now, signal, candle.close,
            upper_band, lower_band, confidence_val, trading_date,
            reason=reason, z_score=z_score, window_size=len(state.ratios),
        )

    def _create_recommendation(
        self,
        candle: Candle,
        ticker: str,
        timestamp: datetime,
        signal: Signal,
        close: Price,
        upper: float,
        lower: float,
        confidence: float,
        trading_date: str,
        *,
        reason: str = "",
        z_score: float | None = None,
        window_size: int = 0,
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        bands = DonchianBands(upper=max(upper, lower), lower=min(upper, lower))
        conf_vo = Confidence(round(confidence, 4))
        metadata = {
            "strategy": "pairs",
            "windowSize": window_size,
            "tradingDate": trading_date,
        }
        if z_score is not None:
            metadata["zScore"] = round(z_score, 4)

        rec = TradeRecommendation(
            ticker=ticker,
            timestamp=timestamp,
            signal=signal,
            close=close,
            bands=bands,
            confidence=conf_vo,
            reason=reason,
            metadata=metadata,
            run_id=candle.run_id,
        )

        evt = RecommendationCreatedEvent(
            ticker=ticker,
            timestamp=timestamp,
            signal=signal,
            close=close.value,
            upper_band=bands.upper,
            lower_band=bands.lower,
            confidence=conf_vo.value,
        )

        return rec, evt
