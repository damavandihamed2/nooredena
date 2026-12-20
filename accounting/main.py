import warnings

from utils.database import make_connection
from accounting.repositories import (
    get_trades,
    get_opening_positions,
    get_option_settlement,
    get_instruments,
    get_capital_raises
)
from accounting.services.instruments import prepare_instruments
from accounting.services.cardex import CardexEngine



warnings.filterwarnings("ignore")
db_conn = make_connection()


opening_date = "1404/10/30"
start_date = "1404/11/01"
end_date = "1405/08/30"






opening_df = get_opening_positions(
    opening_date=opening_date,
    db_connection=db_conn,
)

settlements_df = get_option_settlement(
    start_date=start_date,
    end_date=end_date,
    db_connection=db_conn,
)

brokers_df = get_trades(
    start_date=start_date,
    end_date=end_date,
    db_connection=db_conn,
)



# cardex.to_excel(
#     "c:/Users/h.damavandi/Desktop/cardex.xlsx",
#     index=False
# )


instruments_df = get_instruments(
    db_connection=db_conn,
)
capital_raise_df = get_capital_raises(
    db_connection=db_conn,
)

instruments_df = prepare_instruments(
    instruments_df=instruments_df,
    capital_raise_df=capital_raise_df,
)

instruments_df.groupby(
    ["market", "asset_type"]
).size().unstack(fill_value=0)




from accounting.services.trades import prepare_trades

from accounting.services.option_exercises import (
    prepare_exercise_trades,
)


exercise_trades_df = prepare_exercise_trades(
    settlements_df=settlements_df,
)

trades_df = prepare_trades(
    brokers_df=brokers_df,
    instruments_df=instruments_df,
    capital_raise_df=capital_raise_df,
    exercise_trades_df=exercise_trades_df,
)

assert len(trades_df) == (
    len(brokers_df) + len(exercise_trades_df)
)
trades_df.groupby(
    ["asset_type", "type"]
).size().unstack(fill_value=0)
rights_df = trades_df.loc[
    trades_df["asset_type"] == "RIGHTS",
    [
        "date",
        "portfolio",
        "symbol",
        "base_symbol",
        "type",
        "volume",
        "corporate_action_id",
    ],
]

assert rights_df["corporate_action_id"].notna().all()

assert trades_df["debtor"].sum() == (
    brokers_df["debtor"].sum()
    + exercise_trades_df["debtor"].sum()
)

assert trades_df["creditor"].sum() == (
    brokers_df["creditor"].sum()
    + exercise_trades_df["creditor"].sum()
)
