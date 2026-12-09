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
from src.domain.value_objects.signal import Signal


@dataclass
class _HybridRunState:
    """Изолированное состояние гибридной стратегии для конкретного run_id."""

    highs: dict[str, deque[float]] = field(default_factory=dict)
    lows: dict[str, deque[float]] = field(default_factory=dict)
    volumes: dict[str, deque[float]] = field(default_factory=dict)
    last_prices: dict[str, float] = field(default_factory=dict)
    ratios: deque[float] = field(default_factory=deque)
    positions: dict[str, Signal] = field(default_factory=dict)
    benchmark_trending_up: bool = False
    trading_date: str = ""
    closed_for_day: bool = False


class HybridTrioModel:
    """
    Доменный агрегат гибридной стратегии для трио активов:
    - primary_ticker + benchmark_ticker: парный арбитраж с подтверждением тренда
    - momentum_ticker: трендовый пробой с фильтром объёма
    """

    DEFAULT_EOD_CLOSE_TIME: str = "23:40"

    def __init__(
        self,
        primary_ticker: str,
        benchmark_ticker: str,
        momentum_ticker: str,
        donchian_window: int,
        pairs_window: int,
        z_entry: float = 1.8,
        z_exit: float = 0.5,
        volume_multiplier: float = 1.25,
        min_std_ratio: float = 0.0005,
        eod_close_time: str = DEFAULT_EOD_CLOSE_TIME,
    ) -> None:
        p_tick = primary_ticker.strip().upper()
        b_tick = benchmark_ticker.strip().upper()
        m_tick = momentum_ticker.strip().upper()

        if not p_tick or not b_tick or not m_tick:
            raise InvalidPairConfigError("Тикеры активов не могут быть пустыми")

        if len({p_tick, b_tick, m_tick}) != 3:
            raise InvalidPairConfigError("Все три тикера гибридной корзины должны быть уникальными")

        if donchian_window < 2:
            raise InvalidPairConfigError("donchian_window должно быть >= 2")
        if pairs_window < 3:
            raise InvalidPairConfigError("pairs_window должно быть >= 3")
        if z_entry <= 0:
            raise InvalidPairConfigError("z_entry должно быть > 0")
        if z_exit < 0 or z_exit >= z_entry:
            raise InvalidPairConfigError("z_exit должно быть в диапазоне [0, z_entry)")

        self._primary: str = p_tick
        self._benchmark: str = b_tick
        self._momentum: str = m_tick
        self._supported_tickers: set[str] = {p_tick, b_tick, m_tick}

        self._donchian_window = donchian_window
        self._pairs_window = pairs_window
        self._z_entry = z_entry
        self._z_exit = z_exit
        self._vol_mult = volume_multiplier
        self._min_std_ratio = min_std_ratio
        self._close_hour, self._close_minute = parse_eod_close_time(eod_close_time)
        self._states: dict[str, _HybridRunState] = {}

    @property
    def primary_ticker(self) -> str:
        return self._primary

    @property
    def benchmark_ticker(self) -> str:
        return self._benchmark

    @property
    def momentum_ticker(self) -> str:
        return self._momentum

    @property
    def supported_tickers(self) -> set[str]:
        return set(self._supported_tickers)

    def _get_state(self, run_key: str) -> _HybridRunState:
        state = self._states.get(run_key)
        if state is None:
            state = _HybridRunState(ratios=deque(maxlen=self._pairs_window))
            self._states[run_key] = state
        return state

    def _ensure_history(self, state: _HybridRunState, ticker: str) -> None:
        if ticker not in state.highs:
            state.highs[ticker] = deque(maxlen=self._donchian_window)
            state.lows[ticker] = deque(maxlen=self._donchian_window)
            state.volumes[ticker] = deque(maxlen=self._donchian_window)

    def process_candle(
        self,
        candle: Candle,
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        ticker = candle.ticker.strip().upper()
        now = datetime.now(tz=timezone.utc)
        run_key = resolve_run_key(candle)
        trading_date = candle.effective_trading_date()
        state = self._get_state(run_key)

        if state.trading_date and trading_date != state.trading_date:
            state.positions.clear()
            state.closed_for_day = False
        state.trading_date = trading_date

        if ticker not in self._supported_tickers:
            return self._build_recommendation(
                candle, now, Signal.HOLD, 0.0, trading_date=trading_date,
                reason=f"Тикер {ticker} вне целевой корзины",
            )

        if is_end_of_trading_day(candle, self._close_hour, self._close_minute):
            state.closed_for_day = True
            open_pos = state.positions.get(ticker, Signal.HOLD)
            if open_pos is not Signal.HOLD:
                close_sig = closing_signal_for_position(open_pos)
                state.positions[ticker] = Signal.HOLD
                return self._build_recommendation(
                    candle, now, close_sig, 1.0, trading_date=trading_date,
                    reason=f"Закрытие позиции ({open_pos.value}) в конце торгового дня (EOD)",
                )
            return self._build_recommendation(
                candle, now, Signal.HOLD, 0.0, trading_date=trading_date,
                reason="Конец торгового дня (EOD): открытой позиции нет",
            )

        if state.closed_for_day:
            return self._build_recommendation(
                candle, now, Signal.HOLD, 0.0, trading_date=trading_date,
                reason="Торговый день завершён правилом EOD",
            )

        if candle.volume <= 0.0 or candle.high.value == candle.low.value:
            return self._build_recommendation(
                candle, now, Signal.HOLD, 0.0, trading_date=trading_date,
                reason="Пропуск неликвидной свечи (нулевой объём или high == low)",
            )

        self._ensure_history(state, ticker)

        if ticker == self._momentum:
            return self._process_momentum(candle, state, trading_date, now)

        return self._process_pairs(candle, state, trading_date, now)

    def _process_momentum(
        self,
        candle: Candle,
        state: _HybridRunState,
        trading_date: str,
        now: datetime,
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        ticker = self._momentum
        highs = state.highs[ticker]
        lows = state.lows[ticker]
        vols = state.volumes[ticker]
        close_val = candle.close.value

        if candle.is_warmup or len(highs) < self._donchian_window:
            highs.append(candle.high.value)
            lows.append(candle.low.value)
            vols.append(candle.volume)
            return self._build_recommendation(
                candle, now, Signal.HOLD, 0.0, trading_date=trading_date,
                reason=f"Накопление окна (моментум): {len(highs)}/{self._donchian_window}",
            )

        upper = max(highs)
        lower = min(lows)
        bands = DonchianBands(upper=upper, lower=lower)
        avg_vol = sum(vols) / len(vols)

        signal = Signal.HOLD
        confidence = 0.0
        reason = "Удержание (нет пробоя или объёма)"
        pos = state.positions.get(ticker, Signal.HOLD)

        if close_val > upper and candle.volume >= (avg_vol * self._vol_mult):
            if pos is not Signal.BUY:
                signal = Signal.BUY
                state.positions[ticker] = Signal.BUY
                confidence = min(1.0, (close_val - upper) / (bands.width or 1.0) * 2.0)
                reason = f"Пробой канала Дончиана с объёмом {candle.volume:.1f} >= {avg_vol * self._vol_mult:.1f}"
        elif close_val < (upper + lower) / 2.0:
            if pos is Signal.BUY:
                signal = Signal.SELL
                state.positions[ticker] = Signal.HOLD
                confidence = 0.6
                reason = "Выход из моментум-позиции при откате ниже середины канала"

        highs.append(candle.high.value)
        lows.append(candle.low.value)
        vols.append(candle.volume)

        return self._build_recommendation(
            candle, now, signal, confidence, upper, lower, reason, trading_date=trading_date
        )

    def _process_pairs(
        self,
        candle: Candle,
        state: _HybridRunState,
        trading_date: str,
        now: datetime,
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        ticker = candle.ticker.strip().upper()
        state.last_prices[ticker] = candle.close.value

        if self._primary in state.last_prices and self._benchmark in state.last_prices:
            bench_p = state.last_prices[self._benchmark]
            if bench_p > 0:
                state.ratios.append(state.last_prices[self._primary] / bench_p)

        highs = state.highs[ticker]
        lows = state.lows[ticker]
        vols = state.volumes[ticker]

        if candle.is_warmup or len(state.ratios) < self._pairs_window or len(highs) < self._donchian_window:
            highs.append(candle.high.value)
            lows.append(candle.low.value)
            vols.append(candle.volume)
            return self._build_recommendation(
                candle, now, Signal.HOLD, 0.0, trading_date=trading_date,
                reason=f"Накопление окна (пары): ratios={len(state.ratios)}/{self._pairs_window}, highs={len(highs)}/{self._donchian_window}",
            )

        n = len(state.ratios)
        mean_r = sum(state.ratios) / n
        var_r = sum((r - mean_r) ** 2 for r in state.ratios) / n
        std_r = math.sqrt(var_r)

        if std_r < self._min_std_ratio:
            highs.append(candle.high.value)
            lows.append(candle.low.value)
            vols.append(candle.volume)
            return self._build_recommendation(
                candle, now, Signal.HOLD, 0.0, trading_date=trading_date,
                reason=f"Низкая волатильность спреда: std={std_r:.6f} < min={self._min_std_ratio}",
            )

        current_r = state.last_prices.get(self._primary, 1.0) / (state.last_prices.get(self._benchmark, 1.0) or 1.0)
        z_score = (current_r - mean_r) / std_r

        if ticker == self._benchmark and len(highs) >= self._donchian_window:
            bench_upper = max(highs)
            bench_lower = min(lows)
            if candle.close.value > bench_upper:
                state.benchmark_trending_up = True
            elif candle.close.value < (bench_upper + bench_lower) / 2.0:
                state.benchmark_trending_up = False

        bench_trending_up = state.benchmark_trending_up
        signal = Signal.HOLD
        confidence = 0.0
        reason = "Удержание (Z-score в нейтральной зоне)"

        if ticker == self._primary:
            if z_score <= -self._z_entry:
                signal = Signal.BUY
                confidence = 1.0 if bench_trending_up else min(1.0, abs(z_score) / 3.0)
                reason = f"Primary отстал (Z={z_score:.2f}), Benchmark тренд={'UP' if bench_trending_up else 'DOWN'}"
                state.positions[ticker] = Signal.BUY
            elif z_score >= self._z_entry:
                signal = Signal.SELL
                confidence = min(1.0, abs(z_score) / 3.0)
                reason = f"Primary перегрет (Z={z_score:.2f})"
                state.positions[ticker] = Signal.SELL
            elif abs(z_score) <= self._z_exit:
                state.positions[ticker] = Signal.HOLD
            else:
                signal = state.positions.get(ticker, Signal.HOLD)
                confidence = min(1.0, abs(z_score) / 3.0) if signal is not Signal.HOLD else 0.0
                if signal is not Signal.HOLD:
                    reason = f"Следование позиции (Z={z_score:.2f})"
        elif ticker == self._benchmark:
            if z_score >= self._z_entry:
                signal = Signal.BUY
                confidence = min(1.0, abs(z_score) / 3.0)
                state.positions[ticker] = Signal.BUY
                reason = f"Benchmark пробой вверх (Z={z_score:.2f})"
            elif z_score <= -self._z_entry:
                signal = Signal.HOLD if bench_trending_up else Signal.SELL
                confidence = min(1.0, abs(z_score) / 3.0) if signal is Signal.SELL else 0.0
                if signal is Signal.SELL:
                    state.positions[ticker] = Signal.SELL
                reason = f"Benchmark пробой вниз (Z={z_score:.2f}), тренд={'UP(игнор)' if bench_trending_up else 'DOWN'}"

        upper_band = candle.close.value * (1 + (std_r / (mean_r or 1.0)) * self._z_entry)
        lower_band = max(0.01, candle.close.value * (1 - (std_r / (mean_r or 1.0)) * self._z_entry))

        highs.append(candle.high.value)
        lows.append(candle.low.value)
        vols.append(candle.volume)

        return self._build_recommendation(
            candle, now, signal, confidence, upper_band, lower_band, reason, trading_date=trading_date
        )

    def _build_recommendation(
        self,
        candle: Candle,
        timestamp: datetime,
        signal: Signal,
        confidence: float,
        upper: float | None = None,
        lower: float | None = None,
        reason: str = "",
        *,
        trading_date: str = "",
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        bands = DonchianBands(
            upper=max(upper or candle.high.value, lower or candle.low.value),
            lower=min(upper or candle.high.value, lower or candle.low.value),
        )
        conf_vo = Confidence(round(confidence, 4))
        ticker = candle.ticker.strip().upper()

        rec = TradeRecommendation(
            ticker=ticker,
            timestamp=timestamp,
            signal=signal,
            close=candle.close,
            bands=bands,
            confidence=conf_vo,
            reason=reason,
            metadata={"strategy": "hybrid", "tradingDate": trading_date},
            run_id=candle.run_id,
        )

        event = RecommendationCreatedEvent(
            ticker=ticker,
            timestamp=timestamp,
            signal=signal,
            close=candle.close.value,
            upper_band=bands.upper,
            lower_band=bands.lower,
            confidence=conf_vo.value,
        )
        return rec, event
