import pandas as pd


def prepare_instruments(
    instruments_df: pd.DataFrame,
    capital_raise_df: pd.DataFrame,
) -> pd.DataFrame:

    instruments = instruments_df.copy()

    # Find companies with capital increases
    # through cash contributions.
    eligible_symbols = (
        capital_raise_df.loc[
            capital_raise_df["contribution"] > 0,
            "symbol",
        ]
        .dropna()
        .unique()
    )

    rights = instruments.loc[
        (instruments["asset_type"] == "STOCK")
        & instruments["symbol"].isin(eligible_symbols)
    ].copy()

    rights["base_symbol"] = rights["symbol"]
    rights["symbol"] = rights["symbol"] + "ح"

    rights["asset_type_id"] = 2
    rights["asset_type"] = "RIGHTS"
    rights["symbol_id"] = None

    instruments = pd.concat(
        [instruments, rights],
        ignore_index=True,
    )

    if not instruments["symbol"].is_unique:
        raise ValueError("Duplicate instrument symbols")

    return instruments
