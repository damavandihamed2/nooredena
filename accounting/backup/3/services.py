import pandas as pd



BUY_TYPES = {"BUY", "EXERCISE_BUY"}
SELL_TYPES = {"SELL", "EXERCISE_SELL"}


def prepare_exercise_trades(settlements_df: pd.DataFrame) -> pd.DataFrame:
    """Convert physical settlements to underlying-asset trades."""
    df = settlements_df.loc[settlements_df["exercise_type"].eq(2)].copy()
    required = ["date", "portfolio_id", "portfolio", "broker_id", "broker",
                "symbol", "base_symbol", "option_type", "type", "volume",
                "contract_size", "value"]
    if df[required].isna().any().any():
        raise ValueError("Missing data in physical option settlements")
    if (~df["option_type"].isin([1, 2]) | ~df["type"].isin([1, 2])).any():
        raise ValueError("Invalid option_type or position side")
    if ((df["volume"] <= 0) | (df["contract_size"] <= 0) |
        (df["value"] < 0) | df["base_symbol"].str.strip().eq("")).any():
        raise ValueError("Invalid physical settlement volume, value or base symbol")
    is_buy = df["option_type"].eq(df["type"])
    df["description"] = "اعمال فیزیکی " + df["symbol"].astype(str)
    df["symbol"] = df["base_symbol"].str.strip().str.replace("ی", "ي", regex=False).str.replace("ک", "ك", regex=False)
    df["volume"] = pd.Series([int(v) * int(c) for v, c in zip(df["volume"], df["contract_size"])], index=df.index, dtype="Int64")
    df["type"] = is_buy.map({True: "EXERCISE_BUY", False: "EXERCISE_SELL"})
    values = df["value"].astype("Int64")
    df["debtor"] = values.where(is_buy, 0)
    df["creditor"] = values.where(~is_buy, 0)
    return df[["date", "portfolio_id", "portfolio", "symbol", "type",
               "description", "broker_id", "broker", "volume", "debtor", "creditor"]]


def prepare_cardex(
    opening_df: pd.DataFrame,
    brokers_df: pd.DataFrame,
    settlements_df: pd.DataFrame | None = None,
) -> pd.DataFrame:

    opening = opening_df.copy()
    trades = brokers_df.copy()
    if settlements_df is not None:
        trades = pd.concat([trades, prepare_exercise_trades(settlements_df)], ignore_index=True)

    # Prepare opening positions
    opening["type"] = "OPENING"
    opening["description"] = "مانده ابتدای دوره"
    opening["broker"] = None
    opening["broker_id"] = None
    opening["debtor"] = 0
    opening["creditor"] = 0

    # Prepare trades
    opening["total_cost"] = opening["total_cost"].astype("Int64")
    trades["total_cost"] = pd.Series(pd.NA, index=trades.index, dtype="Int64")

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
        "EXERCISE_BUY": 2,
        "SELL": 3,
        "EXERCISE_SELL": 4,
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

    # cardex["broker_id"] = cardex["broker_id"].astype("int64")

    cardex["volume_change"] = cardex["volume"].where(
        ~cardex["type"].isin(SELL_TYPES),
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

        volume = int(row.volume)

        trade_price = None
        sold_cost = None
        realized_pnl = None

        # Opening position
        if row.type == "OPENING":

            balance = volume
            total_cost = int(row.total_cost)

        # Buy
        elif row.type in BUY_TYPES:

            amount = int(row.debtor)

            balance += volume
            total_cost += amount

            trade_price = amount / volume

        # Sell
        elif row.type in SELL_TYPES:

            if volume > balance:
                ...
                # raise ValueError(
                #     f"Insufficient position: "
                #     f"portfolio_id={row.portfolio_id}, "
                #     f"symbol={row.symbol}, "
                #     f"date={row.date}, "
                #     f"balance={balance}, "
                #     f"sell_volume={volume}"
                # )

            amount = int(row.creditor)

            trade_price = amount / volume

            if volume == balance:
                sold_cost = total_cost
            else:
                try:
                    sold_cost = (volume * total_cost + balance - 1) // balance
                except Exception as e:
                    sold_cost = 0
                    print(
                        f"Insufficient position: "
                        f"portfolio_id={row.portfolio_id}, "
                        f"symbol={row.symbol}, "
                        f"date={row.date}, "
                        f"balance={balance}, "
                        f"sell_volume={volume}"
                    )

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
        df[column] = (pd.array(values, dtype="Int64")
                      if column != "trade_price" else values)

    return df



def get_closing_portfolio(
    cardex_df: pd.DataFrame,
) -> pd.DataFrame:

    closing_df = (
        cardex_df
        .groupby(
            ["portfolio_id", "symbol"],
            sort=False,
        )
        .tail(1)
        .loc[
            :,
            [
                "portfolio_id",
                "portfolio",
                "symbol",
                "balance_volume",
                "total_cost",
            ],
        ]
        .reset_index(drop=True)
    )

    closing_df = closing_df.loc[
        closing_df["balance_volume"] > 0
    ]
    return closing_df


def ready_cardex(
    cardex_df: pd.DataFrame,
) -> pd.DataFrame:

    ready_cardex = cardex_df.copy()

    ready_cardex["buy_volume"] = ready_cardex["volume"] * ready_cardex["type"].isin(BUY_TYPES)
    ready_cardex["buy_value"] = ready_cardex["debtor"]
    ready_cardex["buy_avg_price"] = ready_cardex["trade_price"].where(ready_cardex["type"].isin(BUY_TYPES))

    ready_cardex["sell_volume"] = ready_cardex["volume"] * ready_cardex["type"].isin(SELL_TYPES)
    ready_cardex["sell_value"] = ready_cardex["creditor"]
    ready_cardex["sell_avg_price"] = ready_cardex["trade_price"].where(ready_cardex["type"].isin(SELL_TYPES))
    ready_cardex["sell_total_cost"] = ready_cardex["sold_cost"]
    ready_cardex["sell_profitloss"] = ready_cardex["realized_pnl"]

    ready_cardex["remain_volume"] = ready_cardex["balance_volume"]
    ready_cardex["remain_total_cost"] = ready_cardex["total_cost"].astype(int)
    ready_cardex["remain_avg_cost"] = (ready_cardex["remain_total_cost"] / ready_cardex["remain_volume"].where(
        ready_cardex["remain_volume"] != 0)).fillna(0)

    ready_cardex = ready_cardex[[
        "portfolio", "broker", "symbol", "description", "type", "date", "buy_volume", "buy_value", "buy_avg_price",
        "sell_volume", "sell_value", "sell_avg_price", "sell_total_cost", "sell_profitloss",
        "remain_volume", "remain_avg_cost", "remain_total_cost"]].copy()
    ready_cardex["type"] = ready_cardex["type"].map({
        "BUY": "خرید", "SELL": "فروش", "OPENING": "مانده ابتدای دوره",
        "EXERCISE_BUY": "خرید ناشی از اعمال", "EXERCISE_SELL": "فروش ناشی از اعمال",
    })

    ready_cardex.rename({
        'portfolio': 'سبد', 'broker': 'کارگزاری', 'description': 'شرح', 'type': 'نوع', 'date': 'تاریخ',
        'buy_volume': 'خرید/تعداد', 'buy_value': 'خرید/بهای کل', 'buy_avg_price': 'خرید/بهای هر واحد',
        'sell_volume': 'فروش/تعداد', 'sell_value': 'فروش/خالص مبلغ', 'sell_avg_price': 'فروش/بهای هر واحد',
        'sell_total_cost': 'فروش/بهای تمام شده', 'sell_profitloss': 'فروش/سود و زیان', 'remain_volume': 'مانده/تعداد',
        'remain_avg_cost': 'مانده/بهای هر سهم', 'remain_total_cost': 'مانده/بهای تمام شده کل'}, axis=1, inplace=True)
    return ready_cardex
