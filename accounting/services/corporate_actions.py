from dataclasses import dataclass


SUBSCRIPTION_PRICE = 1_000


@dataclass(frozen=True, slots=True)
class CapitalAllocation:

    stock_volume: int
    stock_cost: int

    bonus_volume: int
    bonus_cost: int

    rights_volume: int
    rights_cost: int

    rights_cost_clamped: bool


def calculate_capital_allocation(
    volume: int,
    total_cost: int,
    previous_capital: int,
    reserve: int,
    contribution: int,
) -> CapitalAllocation:

    volume = int(volume)
    total_cost = int(total_cost)

    previous_capital = int(previous_capital)
    reserve = int(reserve)
    contribution = int(contribution)

    if volume <= 0:
        raise ValueError("Invalid stock volume")

    if total_cost < 0:
        raise ValueError("Invalid stock cost")

    if previous_capital <= 0:
        raise ValueError("Invalid previous capital")

    if reserve < 0 or contribution < 0:
        raise ValueError("Invalid capital increase")

    bonus_volume = (
        volume * reserve
    ) // previous_capital

    rights_volume = (
        volume * contribution
    ) // previous_capital

    subscription_amount = (
        rights_volume * SUBSCRIPTION_PRICE
    )

    numerator = total_cost + subscription_amount

    denominator = (
        volume + bonus_volume + rights_volume
    )

    rights_cost_clamped = (
        rights_volume > 0
        and numerator
        < SUBSCRIPTION_PRICE * denominator
    )

    if rights_cost_clamped:

        numerator = total_cost
        denominator = volume + bonus_volume

        rights_cost = 0

    else:

        rights_cost = (
            rights_volume
            * (
                numerator
                - SUBSCRIPTION_PRICE * denominator
            )
        ) // denominator

    bonus_cost = (
        bonus_volume * numerator
    ) // denominator

    stock_cost = (
        total_cost - bonus_cost - rights_cost
    )

    return CapitalAllocation(
        stock_volume=volume,
        stock_cost=stock_cost,
        bonus_volume=bonus_volume,
        bonus_cost=bonus_cost,
        rights_volume=rights_volume,
        rights_cost=rights_cost,
        rights_cost_clamped=rights_cost_clamped,
    )