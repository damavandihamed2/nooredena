import pandas as pd
from decimal import Decimal, ROUND_CEILING



def prepare_kardex(
    opening_df: pd.DataFrame,
    brokers_df: pd.DataFrame,
) -> pd.DataFrame:

    opening = opening_df.copy()
    trades = brokers_df.copy()

    # Prepare opening positions
    opening["type"] = "OPENING"
    opening["description"] = "مانده ابتدای دوره"
    opening["broker"] = None
    opening["broker_id"] = pd.NA
    opening["debtor"] = 0
    opening["creditor"] = 0

    # Prepare trades
    trades["total_cost"] = pd.NA

    columns = [
        "date",
        "portfolio_id",
        "portfolio",
        "symbol",
        "type",
        "description",
        "broker_id",
        "broker",
        "volume",
        "debtor",
        "creditor",
        "total_cost",
    ]

    kardex = pd.concat(
        [
            opening[columns],
            trades[columns],
        ],
        ignore_index=True,
    )

    # Event priority within each day
    kardex["event_order"] = kardex["type"].map({
        "OPENING": 0,
        "BUY": 1,
        "SELL": 2,
    })

    kardex = kardex.sort_values(
        by=[
            "portfolio_id",
            "symbol",
            "date",
            "event_order",
            "broker_id",
        ],
        kind="stable",
    ).reset_index(drop=True)

    kardex["broker_id"] = kardex["broker_id"].astype("Int64")

    kardex["volume_change"] = kardex["volume"].where(
        kardex["type"] != "SELL",
        -kardex["volume"],
    )

    kardex["balance_volume"] = (
        kardex.groupby(
            ["portfolio_id", "symbol"],
            sort=False,
        )["volume_change"]
        .cumsum()
    )

    return kardex.drop(columns="event_order")


def calculate_kardex(
    kardex_df: pd.DataFrame,
) -> pd.DataFrame:

    df = kardex_df.copy().reset_index(drop=True)

    result_columns = [
        "trade_price",
        "total_cost",
        "avg_cost",
        "sold_cost",
        "realized_pnl",
        "realized_pnl_pct",
    ]

    results = {column: [] for column in result_columns}

    positions = {}

    zero = Decimal("0")

    for row in df.itertuples(index=False):

        key = (row.portfolio_id, row.symbol)

        balance, total_cost = positions.get(
            key, (0, zero)
        )

        volume = int(row.volume)

        trade_price = None
        sold_cost = None
        realized_pnl = None
        realized_pnl_pct = None

        # Opening position
        if row.type == "OPENING":

            balance = volume
            total_cost = Decimal(str(row.total_cost))

        # Buy
        elif row.type == "BUY":

            amount = Decimal(str(row.debtor))

            balance += volume
            total_cost += amount

            trade_price = amount / volume

        # Sell
        elif row.type == "SELL":

            if volume > balance:
                raise ValueError(
                    f"Insufficient position: "
                    f"portfolio_id={row.portfolio_id}, "
                    f"symbol={row.symbol}, "
                    f"date={row.date}, "
                    f"balance={balance}, "
                    f"sell_volume={volume}"
                )

            amount = Decimal(str(row.creditor))

            trade_price = amount / volume

            if volume == balance:
                sold_cost = total_cost
            else:
                sold_cost = (
                        total_cost * volume / balance
                ).to_integral_value(rounding=ROUND_CEILING)

            realized_pnl = amount - sold_cost

            if sold_cost != zero:
                realized_pnl_pct = (
                    realized_pnl / sold_cost * 100
                )

            balance -= volume
            total_cost -= sold_cost

        else:
            raise ValueError(
                f"Unknown event type: {row.type}"
            )

        if balance == 0:
            total_cost = zero

        avg_cost = (
            total_cost / balance
            if balance > 0
            else zero
        )

        positions[key] = (balance, total_cost)

        results["trade_price"].append(trade_price)
        results["total_cost"].append(total_cost)
        results["avg_cost"].append(avg_cost)
        results["sold_cost"].append(sold_cost)
        results["realized_pnl"].append(realized_pnl)
        results["realized_pnl_pct"].append(
            realized_pnl_pct
        )

    for column, values in results.items():
        df[column] = values

    return df

