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

    BUY_TO_OPEN = "BUY_TO_OPEN"
    SELL_TO_CLOSE = "SELL_TO_CLOSE"
    SELL_TO_OPEN = "SELL_TO_OPEN"
    BUY_TO_CLOSE = "BUY_TO_CLOSE"

    TRANSFER_OUT = "TRANSFER_OUT"
    TRANSFER_IN = "TRANSFER_IN"

    EXERCISE_BUY = "EXERCISE_BUY"
    EXERCISE_SELL = "EXERCISE_SELL"

    BONUS_ALLOCATED = "BONUS_ALLOCATED"
    BONUS_REGISTERED = "BONUS_REGISTERED"

    RIGHTS_ALLOCATED = "RIGHTS_ALLOCATED"
    RIGHTS_SUBSCRIBED = "RIGHTS_SUBSCRIBED"

    RIGHTS_CONVERSION_OUT = "RIGHTS_CONVERSION_OUT"
    RIGHTS_CONVERSION_IN = "RIGHTS_CONVERSION_IN"

    CAPITAL_COST_ADJUSTMENT = "CAPITAL_COST_ADJUSTMENT"

    RIGHTS_SUBSCRIPTION_OUT = "RIGHTS_SUBSCRIPTION_OUT"
    RIGHTS_SUBSCRIPTION_IN = "RIGHTS_SUBSCRIPTION_IN"

    CAPITAL_REGISTRATION_OUT = "CAPITAL_REGISTRATION_OUT"
    CAPITAL_REGISTRATION_IN = "CAPITAL_REGISTRATION_IN"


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
