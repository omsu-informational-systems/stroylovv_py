"""Общие вспомогательные правила внутридневных стратегий (чистый Python)."""

from datetime import timezone

from src.domain.entities.candle import MSK_TIMEZONE, Candle
from src.domain.exceptions.base import DomainError
from src.domain.value_objects.signal import Signal

CLOSING_SESSION_PHASES = frozenset(
    {"CLOSING", "CLOSING_AUCTION", "POST_MARKET", "CLOSED"}
)


def parse_eod_close_time(raw_time: str) -> tuple[int, int]:
    """Разобрать время закрытия дня (HH:MM по МСК) с проверкой формата."""
    cleaned = raw_time.strip()
    parts = cleaned.split(":")
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise DomainError(
            f"Некорректный формат времени закрытия дня (ожидается HH:MM): {raw_time!r}"
        )
    hour, minute = int(parts[0]), int(parts[1])
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise DomainError(
            f"Время закрытия дня вне диапазона 00:00..23:59: {raw_time!r}"
        )
    return hour, minute


def resolve_run_key(candle: Candle) -> str:
    """Получить ключ прогона для строгой изоляции состояний разных прогонов."""
    if candle.run_id and candle.run_id.strip():
        return candle.run_id.strip()
    return "__default__"


def is_end_of_trading_day(candle: Candle, close_hour: int, close_minute: int) -> bool:
    """
    Определить, относится ли внутридневная свеча к закрытию торгового дня (EOD).

    Для дневных свечей (1d) правило внутридневного закрытия не применяется.
    """
    if not candle.interval.is_intraday:
        return False

    phase = (candle.session_phase or "").strip().upper()
    if phase in CLOSING_SESSION_PHASES:
        return True

    ts = candle.timestamp
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    msk_dt = ts.astimezone(MSK_TIMEZONE)
    return (msk_dt.hour, msk_dt.minute) >= (close_hour, close_minute)


def closing_signal_for_position(position: Signal) -> Signal:
    """Вернуть закрывающий торговый сигнал для текущей открытой позиции."""
    if position is Signal.BUY:
        return Signal.SELL
    if position is Signal.SELL:
        return Signal.BUY
    return Signal.HOLD
