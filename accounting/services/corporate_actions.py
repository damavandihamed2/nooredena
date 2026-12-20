from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CapitalAllocation:
    stock_volume: int
    stock_cost: int

    bonus_volume: int
    bonus_cost: int

    rights_volume: int
    rights_cost: int


def calculate_capital_allocation(
    volume: int,
    total_cost: int,
    previous_capital: int,
    contribution: int,
    reserve: int,
    nominal_value: int = 1000,
) -> CapitalAllocation:

    volume = int(volume)
    total_cost = int(total_cost)
    previous_capital = int(previous_capital)
    contribution = int(contribution)
    reserve = int(reserve)
    nominal_value = int(nominal_value)

    if volume <= 0:
        raise ValueError("Position volume must be positive")

    if previous_capital <= 0:
        raise ValueError("Previous capital must be positive")

    if min(total_cost, contribution, reserve) < 0:
        raise ValueError("Negative input values are not allowed")

    if nominal_value <= 0:
        raise ValueError("Nominal value must be positive")

    # Allocate quantities using floor rounding
    bonus_volume = volume * reserve // previous_capital

    rights_volume = volume * contribution // previous_capital

    total_volume = volume + bonus_volume + rights_volume

    adjusted_cost = total_cost + rights_volume * nominal_value

    # Negative theoretical rights cost
    if adjusted_cost < nominal_value * total_volume:

        rights_cost = 0

        bonus_cost = (
            bonus_volume * total_cost
            // (volume + bonus_volume)
        )

    else:

        bonus_cost = (
            bonus_volume * adjusted_cost
            // total_volume
        )

        rights_cost = (
            rights_volume
            * (adjusted_cost - nominal_value * total_volume)
            // total_volume
        )

    # Allocate rounding residual to ordinary shares
    stock_cost = total_cost - bonus_cost - rights_cost

    return CapitalAllocation(
        stock_volume=volume,
        stock_cost=stock_cost,
        bonus_volume=bonus_volume,
        bonus_cost=bonus_cost,
        rights_volume=rights_volume,
        rights_cost=rights_cost,
    )



result = calculate_capital_allocation(
    volume=100_000,
    total_cost=500_000_000,
    previous_capital=100_000_000,
    contribution=50_000_000,
    reserve=50_000_000,
)
print(result)
assert result.stock_cost + result.bonus_cost + result.rights_cost == 500_000_000


result2 = calculate_capital_allocation(
    volume=100_000,
    total_cost=80_000_000,
    previous_capital=100_000_000,
    contribution=50_000_000,
    reserve=50_000_000,
)
print(result2)
assert result2.stock_cost + result2.bonus_cost + result2.rights_cost == 80_000_000
