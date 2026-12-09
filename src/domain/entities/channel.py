from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone

from src.domain.entities._session_rules import (
    closing_signal_for_position,
    is_end_of_trading_day,
    parse_eod_close_time,
    resolve_run_key,
)
from src.domain.entities.candle import Candle
from src.domain.entities.recommendation import TradeRecommendation
from src.domain.events.recommendation_events import RecommendationCreatedEvent
from src.domain.exceptions.base import InvalidWindowSizeError
from src.domain.value_objects.bands import DonchianBands
from src.domain.value_objects.confidence import Confidence
from src.domain.value_objects.signal import Signal


@dataclass
class _TickerRunState:
    """Изолированное состояние окна и позиции для пары (run_id, ticker)."""

    highs: deque[float]
    lows: deque[float]
    position: Signal = Signal.HOLD
    trading_date: str = ""
    closed_for_day: bool = False
    _dummy: list[int] = field(default_factory=list, repr=False)


class DonchianChannel:
    """
    Доменный агрегат / модель канала Дончяна.

    Отвечает за:
    - Изолированное хранение скользящего окна (High/Low) и позиции по ключу (run_id, ticker).
    - Определение торгового сигнала (BUY/SELL/HOLD) относительно сформированного коридора цен.
    - Явное правило закрытия открытой позиции в конце торгового дня (EOD).
    - Расчёт силы пробоя (confidence) и заполнение reason/metadata.
    """

    DEFAULT_WINDOW: int = 20
    DEFAULT_EOD_CLOSE_TIME: str = "23:40"

    def __init__(
        self,
        window: int = DEFAULT_WINDOW,
        *,
        allow_short: bool = True,
        eod_close_time: str = DEFAULT_EOD_CLOSE_TIME,
    ) -> None:
        if window < 2:
            raise InvalidWindowSizeError(
                f"Размер окна должен быть >= 2, получено: {window}"
            )
        self._window: int = window
        self._allow_short: bool = allow_short
        self._eod_close_time: str = eod_close_time
        self._close_hour, self._close_minute = parse_eod_close_time(eod_close_time)
        self._states: dict[tuple[str, str], _TickerRunState] = {}

    @property
    def window(self) -> int:
        return self._window

    @property
    def allow_short(self) -> bool:
        return self._allow_short

    def _get_state(self, run_key: str, ticker: str) -> _TickerRunState:
        key = (run_key, ticker)
        state = self._states.get(key)
        if state is None:
            state = _TickerRunState(
                highs=deque(maxlen=self._window),
                lows=deque(maxlen=self._window),
            )
            self._states[key] = state
        return state

    @staticmethod
    def _calculate_confidence(
        close: float,
        bands: DonchianBands,
        signal: Signal,
    ) -> float:
        """Расчёт нормализованной силы пробоя [0.0, 1.0]."""
        if bands.width <= 0 or signal is Signal.HOLD:
            return 0.0
        if signal is Signal.BUY:
            return min(max((close - bands.upper) / bands.width, 0.0), 1.0)
        return min(max((bands.lower - close) / bands.width, 0.0), 1.0)

    def _current_bands(self, state: _TickerRunState, candle: Candle) -> DonchianBands:
        upper = max(state.highs) if state.highs else candle.high.value
        lower = min(state.lows) if state.lows else candle.low.value
        return DonchianBands(upper=max(upper, lower), lower=min(upper, lower))

    def _build_output(
        self,
        candle: Candle,
        state: _TickerRunState,
        trading_date: str,
        bands: DonchianBands,
        signal: Signal,
        confidence_val: float,
        reason: str,
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        confidence = Confidence(round(confidence_val, 4))
        now = datetime.now(tz=timezone.utc)
        ticker = candle.ticker.strip().upper()
        metadata = {
            "strategy": "donchian",
            "windowSize": len(state.highs),
            "targetWindow": self._window,
            "position": state.position.value,
            "tradingDate": trading_date,
            "eodClosed": state.closed_for_day,
        }

        recommendation = TradeRecommendation(
            ticker=ticker,
            timestamp=now,
            signal=signal,
            close=candle.close,
            bands=bands,
            confidence=confidence,
            reason=reason,
            metadata=metadata,
            run_id=candle.run_id,
        )
        event = RecommendationCreatedEvent(
            ticker=ticker,
            timestamp=now,
            signal=signal,
            close=candle.close.value,
            upper_band=bands.upper,
            lower_band=bands.lower,
            confidence=confidence.value,
        )
        return recommendation, event

    def process_candle(
        self,
        candle: Candle,
    ) -> tuple[TradeRecommendation, RecommendationCreatedEvent]:
        """Обработать свечу с учётом изоляции прогона, окна Дончяна и правила EOD."""
        ticker = candle.ticker.strip().upper()
        run_key = resolve_run_key(candle)
        trading_date = candle.effective_trading_date()
        state = self._get_state(run_key, ticker)

        if state.trading_date and trading_date != state.trading_date:
            # Началась новая торговая дата: перенос позиции запрещён правилом стратегии
            state.position = Signal.HOLD
            state.closed_for_day = False
        state.trading_date = trading_date

        # Прогревочные свечи пополняют окно, но не генерируют торговых входов
        if candle.is_warmup:
            if candle.volume > 0.0 and candle.high.value > candle.low.value:
                state.highs.append(candle.high.value)
                state.lows.append(candle.low.value)
            bands = self._current_bands(state, candle)
            return self._build_output(
                candle, state, trading_date, bands, Signal.HOLD, 0.0,
                f"Прогрев окна (warmup): {len(state.highs)}/{self._window}",
            )

        # Явное правило стратегии: закрытие открытой позиции в конце торгового дня (EOD)
        if is_end_of_trading_day(candle, self._close_hour, self._close_minute):
            bands = self._current_bands(state, candle)
            state.closed_for_day = True
            if candle.volume > 0.0 and candle.high.value > candle.low.value:
                state.highs.append(candle.high.value)
                state.lows.append(candle.low.value)
            if state.position is not Signal.HOLD:
                close_sig = closing_signal_for_position(state.position)
                prev_pos = state.position
                state.position = Signal.HOLD
                return self._build_output(
                    candle, state, trading_date, bands, close_sig, 1.0,
                    f"Закрытие позиции ({prev_pos.value}) в конце торгового дня (EOD)",
                )
            return self._build_output(
                candle, state, trading_date, bands, Signal.HOLD, 0.0,
                "Конец торгового дня (EOD): открытая позиция отсутствует",
            )

        if state.closed_for_day:
            bands = self._current_bands(state, candle)
            return self._build_output(
                candle, state, trading_date, bands, Signal.HOLD, 0.0,
                "Торговый день завершён правилом EOD, новые сделки запрещены",
            )

        # Защита от пустых/замороженных свечей
        if candle.volume <= 0.0 or candle.high.value == candle.low.value:
            bands = self._current_bands(state, candle)
            return self._build_output(
                candle, state, trading_date, bands, Signal.HOLD, 0.0,
                "Пропуск неликвидной свечи (нулевой объём или high == low)",
            )

        if len(state.highs) < self._window:
            bands = self._current_bands(state, candle)
            state.highs.append(candle.high.value)
            state.lows.append(candle.low.value)
            return self._build_output(
                candle, state, trading_date, bands, Signal.HOLD, 0.0,
                f"Накопление окна Дончяна: {len(state.highs)}/{self._window}",
            )

        bands = DonchianBands(upper=max(state.highs), lower=min(state.lows))
        close_val = candle.close.value
        signal = Signal.HOLD
        confidence_val = 0.0
        reason = f"Цена внутри канала Дончяна [{bands.lower:.4f}, {bands.upper:.4f}]"

        if state.position is Signal.HOLD:
            if close_val > bands.upper:
                signal = Signal.BUY
                state.position = Signal.BUY
                confidence_val = self._calculate_confidence(close_val, bands, signal)
                reason = f"Пробой верхней границы канала ({close_val:.4f} > {bands.upper:.4f})"
            elif close_val < bands.lower and self._allow_short:
                signal = Signal.SELL
                state.position = Signal.SELL
                confidence_val = self._calculate_confidence(close_val, bands, signal)
                reason = f"Пробой нижней границы канала ({close_val:.4f} < {bands.lower:.4f})"
        elif state.position is Signal.BUY:
            if close_val < bands.lower:
                signal = Signal.SELL
                state.position = Signal.HOLD
                confidence_val = self._calculate_confidence(close_val, bands, signal)
                reason = f"Закрытие длинной позиции по пробою нижней границы ({close_val:.4f} < {bands.lower:.4f})"
            else:
                reason = "Удержание длинной позиции в тренде"
        elif state.position is Signal.SELL:
            if close_val > bands.upper:
                signal = Signal.BUY
                state.position = Signal.HOLD
                confidence_val = self._calculate_confidence(close_val, bands, signal)
                reason = f"Закрытие короткой позиции по пробою верхней границы ({close_val:.4f} > {bands.upper:.4f})"
            else:
                reason = "Удержание короткой позиции в тренде"

        # Обновляем окно текущей свечой только ПОСЛЕ оценки (без заглядывания в будущее)
        state.highs.append(candle.high.value)
        state.lows.append(candle.low.value)

        return self._build_output(
            candle, state, trading_date, bands, signal, confidence_val, reason
        )
