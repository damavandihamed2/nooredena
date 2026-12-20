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