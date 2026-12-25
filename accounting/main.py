from utils.database import make_connection

from accounting.repositories import (
    get_trades,
    get_option_trades,
    get_opening_positions,
    get_option_settlement,
    get_instruments,
    get_capital_raises,
    get_asset_transfers,
)

from accounting.services.instruments import (
    prepare_instruments,
)

from accounting.services.option_exercises import (
    prepare_exercise_trades,
)

from accounting.services.trades import (
    prepare_trades,
)

from accounting.services.cardex import CardexEngine

from accounting.services.event_processor import (
    build_events,
    process_events,
)


opening_date = "1404/10/30"
start_date = "1404/11/01"
end_date = "1405/08/30"


# ==========================================
# 1. Load source data
# ==========================================

db_conn = make_connection()

try:

    opening_df = get_opening_positions(
        opening_date=opening_date,
        db_connection=db_conn,
    )

    brokers_df = get_trades(
        start_date=start_date,
        end_date=end_date,
        db_connection=db_conn,
    )

    option_trades_df = get_option_trades(
        start_date=start_date,
        end_date=end_date,
        db_connection=db_conn,
    )

    settlements_df = get_option_settlement(
        start_date=start_date,
        end_date=end_date,
        db_connection=db_conn,
    )

    transfers_df = get_asset_transfers(
        start_date=start_date,
        end_date=end_date,
        db_connection=db_conn,
    )

    capital_raise_df = get_capital_raises(
        db_connection=db_conn,
    )

    instruments_df = get_instruments(
        db_connection=db_conn,
    )

finally:

    db_conn.close()


# ==========================================
# 2. Prepare instrument metadata
# ==========================================

instruments_df = prepare_instruments(
    instruments_df=instruments_df,
    capital_raise_df=capital_raise_df,
)


# ==========================================
# 3. Prepare physical option exercises
# ==========================================

exercise_trades_df = prepare_exercise_trades(
    settlements_df=settlements_df,
)


# ==========================================
# 4. Prepare and enrich trades
# ==========================================

trades_df = prepare_trades(
    brokers_df=brokers_df,
    instruments_df=instruments_df,
    capital_raise_df=capital_raise_df,
    exercise_trades_df=exercise_trades_df,
)


# ==========================================
# 5. Prepare corporate actions
# ==========================================

corporate_actions_df = capital_raise_df.rename(
    columns={
        "corporate_action_id": "id",
    }
)


# ==========================================
# 6. Build chronological events
# ==========================================

events = build_events(
    trades_df=trades_df,
    corporate_actions_df=corporate_actions_df,
    transfers_df=transfers_df,
    opening_date=opening_date,
    end_date=end_date,
)


# ==========================================
# 7. Initialize Cardex Engine
# ==========================================

engine = CardexEngine()

engine.load_opening_positions(
    opening_df=opening_df,
)


# ==========================================
# 8. Process events
# ==========================================

process_events(
    engine=engine,
    events=events,
)


# ==========================================
# 9. Generate outputs
# ==========================================

cardex_df = engine.get_cardex()

closing_df = engine.get_closing_positions(
    end_date=end_date,
)






option_opening_df = opening_df.loc[
    opening_df["asset_type"].eq("OPTION")
].copy()

engine = CardexEngine()

engine.load_opening_positions(
    opening_df=option_opening_df,
)

events = build_events(
    trades_df=trades_df.iloc[:0].copy(),
    corporate_actions_df=corporate_actions_df,
    option_trades_df=option_trades_df,
    opening_date=opening_date,
    end_date=end_date,
)

adjustment_events = [
    event
    for event in events
    if event.event_type == "OPTION_CONTRACT_ADJUSTMENT"
]

print(len(adjustment_events))


process_events(
    engine=engine,
    events=events,
)

option_cardex_df = engine.get_cardex()

option_closing_df = engine.get_closing_positions(
    end_date=end_date,
)

adjustments_df = option_cardex_df.loc[
    option_cardex_df["type"].eq(
        "OPTION_CONTRACT_ADJUSTMENT"
    )
].copy()


assert adjustments_df["volume_change"].eq(0).all()
assert adjustments_df["cost_change"].eq(0).all()

assert adjustments_df["realized_pnl"].eq(0).all()

assert adjustments_df["debtor"].eq(0).all()
assert adjustments_df["creditor"].eq(0).all()

assert adjustments_df["underlying_volume_change"].eq(
    adjustments_df["balance_volume"]
    * (
        adjustments_df["contract_size"]
        - adjustments_df["previous_contract_size"]
    )
).all()


adjustment_columns = [
    "date",
    "portfolio",
    "symbol",
    "base_symbol",
    "side",
    "balance_volume",
    "previous_contract_size",
    "contract_size",
    "underlying_volume_change",
    "total_cost",
    "source_corporate_action_id",
]

print(
    adjustments_df[adjustment_columns]
    .to_string(index=False)
)

tt = adjustments_df[adjustment_columns]


t = option_cardex_df.loc[
    option_cardex_df["symbol"].eq("ضملت1209"),
    [
        "date",
        "type",
        "side",
        "volume",
        "balance_volume",
        "contract_size",
        "total_cost",
        "realized_pnl",
    ],
]
