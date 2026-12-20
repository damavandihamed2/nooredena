from dataclasses import dataclass
from enum import StrEnum



MARKET_GROUPS = {
    "TSE": "SECURITIES",
    "IFB": "SECURITIES",
    "IFBBASE": "SECURITIES",
    "IME": "IME",
    "IRENEX": "IRENEX",
}


class EventType(StrEnum):

    OPENING = "OPENING"

    BUY = "BUY"
    SELL = "SELL"

    EXERCISE_BUY = "EXERCISE_BUY"
    EXERCISE_SELL = "EXERCISE_SELL"

    BONUS_ALLOCATED = "BONUS_ALLOCATED"
    BONUS_REGISTERED = "BONUS_REGISTERED"

    RIGHTS_ALLOCATED = "RIGHTS_ALLOCATED"
    RIGHTS_SUBSCRIBED = "RIGHTS_SUBSCRIBED"

    RIGHTS_CONVERSION_OUT = "RIGHTS_CONVERSION_OUT"
    RIGHTS_CONVERSION_IN = "RIGHTS_CONVERSION_IN"


BUY_TYPES = {
    EventType.BUY,
    EventType.EXERCISE_BUY,
}


SELL_TYPES = {
    EventType.SELL,
    EventType.EXERCISE_SELL,
}


@dataclass(slots=True)
class Position:

    volume: int = 0
    total_cost: int = 0

    @property
    def avg_cost(self) -> float:

        if self.volume == 0:
            return 0.0

        return self.total_cost / self.volume
