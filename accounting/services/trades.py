import pandas as pd


def resolve_rights_corporate_actions(
    trades_df: pd.DataFrame,
    capital_raise_df: pd.DataFrame,
) -> pd.DataFrame:

    trades = trades_df.copy()

    trades["corporate_action_id"] = pd.Series(
        pd.NA,
        index=trades.index,
        dtype="Int64",
    )

    rights_trades = trades.loc[
        trades["asset_type"] == "RIGHTS"
    ]

    capital_raises = capital_raise_df.loc[
        capital_raise_df["contribution"] > 0
    ].copy()

    for index, row in rights_trades.iterrows():

        candidates = capital_raises.loc[
            (capital_raises["symbol"] == row["base_symbol"])
            & (capital_raises["date"] <= row["date"])
            & (
                capital_raises["registration_date"].isna()
                | (
                    capital_raises["registration_date"]
                    >= row["date"]
                )
            )
        ]

        if candidates["underwriting_end_date"].isna().any():
            raise ValueError(
                f"Missing underwriting end date: "
                f"symbol={row['symbol']}, "
                f"date={row['date']}"
            )

        matches = candidates.loc[
            candidates["underwriting_end_date"] >= row["date"]
        ]

        if len(matches) != 1:
            raise ValueError(
                f"Expected exactly one corporate action: "
                f"symbol={row['symbol']}, "
                f"date={row['date']}, "
                f"matches={len(matches)}"
            )

        trades.at[index, "corporate_action_id"] = int(
            matches.iloc[0]["corporate_action_id"]
        )

    return trades

def prepare_trades(
    brokers_df: pd.DataFrame,
    instruments_df: pd.DataFrame,
    capital_raise_df: pd.DataFrame,
    exercise_trades_df: pd.DataFrame | None = None,
) -> pd.DataFrame:

    trades = brokers_df.copy()

    # Combine regular trades and physical exercises
    if exercise_trades_df is not None:

        trades = pd.concat(
            [trades, exercise_trades_df],
            ignore_index=True,
        )

    # Add instrument metadata
    instrument_columns = [
        "symbol",
        "base_symbol",
        "market_id",
        "market",
        "asset_type_id",
        "asset_type",
    ]

    trades["broker_id"] = pd.array(
        [
            int(value) if isinstance(value, str) else value
            for value in trades["broker_id"]
        ],
        dtype="Int64",
    )

    trades["portfolio_id"] = pd.array(
        [
            int(value) if isinstance(value, str) else value
            for value in trades["portfolio_id"]
        ],
        dtype="Int64",
    )

    trades = trades.merge(
        instruments_df[instrument_columns],
        on="symbol",
        how="left",
        validate="many_to_one",
    )

    # Validate instrument mapping
    unmapped = trades.loc[
        trades["asset_type_id"].isna(),
        "symbol",
    ].unique()

    if len(unmapped) > 0:
        raise ValueError(
            f"Unmapped instruments: {unmapped.tolist()}"
        )

    trades["market_id"] = trades["market_id"].astype("int64")

    trades["asset_type_id"] = (
        trades["asset_type_id"].astype("int64")
    )

    # All current trade events affect long positions
    # in underlying assets.
    trades["side"] = 1
    trades["contract_size"] = 1

    # Resolve rights corporate actions
    trades = resolve_rights_corporate_actions(
        trades_df=trades,
        capital_raise_df=capital_raise_df,
    )

    trades = trades[~((trades["symbol"] == "امتياز") & (trades["date"] == "1405/03/10"))]

    columns = [
        "date",
        "portfolio_id",
        "portfolio",
        "market_id",
        "market",
        "asset_type_id",
        "asset_type",
        "symbol",
        "base_symbol",
        "side",
        "contract_size",
        "corporate_action_id",
        "type",
        "description",
        "broker_id",
        "broker",
        "volume",
        "debtor",
        "creditor",
    ]

    return trades[columns]

