import pandas as pd
from math import ceil



BUY_TYPES = {"BUY", "EXERCISE_BUY"}
SELL_TYPES = {"SELL", "EXERCISE_SELL"}


def prepare_cardex(
    opening_df: pd.DataFrame,
    brokers_df: pd.DataFrame,
) -> pd.DataFrame:

    opening = opening_df.copy()
    trades = brokers_df.copy()

    # Prepare opening positions
    opening["type"] = "OPENING"
    opening["description"] = "مانده ابتدای دوره"
    opening["broker"] = None
    opening["broker_id"] = None
    opening["debtor"] = 0
    opening["creditor"] = 0

    # Prepare trades
    trades["total_cost"] = None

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

    cardex = pd.concat(
        [
            opening[columns],
            trades[columns],
        ],
        ignore_index=True,
    )

    # Event priority within each day
    cardex["event_order"] = cardex["type"].map({
        "OPENING": 0,
        "BUY": 1,
        "SELL": 2,
    })

    cardex = cardex.sort_values(
        by=[
            "portfolio_id",
            "symbol",
            "date",
            "event_order",
            "broker_id",
        ],
        kind="stable",
    ).reset_index(drop=True)

    cardex["broker_id"] = cardex["broker_id"].astype("Int64")

    cardex["volume_change"] = cardex["volume"].where(
        cardex["type"] != "SELL",
        -cardex["volume"],
    )

    cardex["balance_volume"] = (
        cardex.groupby(
            ["portfolio_id", "symbol"],
            sort=False,
        )["volume_change"]
        .cumsum()
    )

    return cardex.drop(columns="event_order")


def calculate_cardex(
    cardex_df: pd.DataFrame,
) -> pd.DataFrame:

    df = cardex_df.copy().reset_index(drop=True)

    result_columns = [
        "trade_price",
        "total_cost",
        "sold_cost",
        "realized_pnl",
    ]

    results = {column: [] for column in result_columns}

    positions = {}

    for row in df.itertuples(index=False):

        key = (row.portfolio_id, row.symbol)

        balance, total_cost = positions.get(
            key, (0, 0)
        )

        volume = row.volume

        trade_price = None
        sold_cost = None
        realized_pnl = None

        # Opening position
        if row.type == "OPENING":

            balance = volume
            total_cost = row.total_cost

        # Buy
        elif row.type == "BUY":

            amount = row.debtor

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

            amount = row.creditor

            trade_price = amount / volume

            if volume == balance:
                sold_cost = total_cost
            else:
                sold_cost = ceil(volume * (total_cost / balance))

            realized_pnl = amount - sold_cost

            balance -= volume
            total_cost -= sold_cost

        else:
            raise ValueError(
                f"Unknown event type: {row.type}"
            )

        if balance == 0:
            total_cost = 0

        positions[key] = (balance, total_cost)

        results["trade_price"].append(trade_price)
        results["total_cost"].append(total_cost)
        results["sold_cost"].append(sold_cost)
        results["realized_pnl"].append(realized_pnl)

    for column, values in results.items():
        df[column] = values

    return df


