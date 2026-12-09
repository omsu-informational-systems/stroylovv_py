from enum import Enum


class CandleInterval(str, Enum):
    """Таймфрейм / интервал свечи."""

    ONE_MINUTE = "1m"
    FIVE_MINUTES = "5m"
    FIFTEEN_MINUTES = "15m"
    ONE_HOUR = "1h"
    FOUR_HOURS = "4h"
    DAILY = "1d"

    @property
    def is_intraday(self) -> bool:
        """Является ли интервал внутридневным (требует закрытия в конце торгового дня)."""
        return self is not CandleInterval.DAILY
