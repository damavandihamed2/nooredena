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


assert cardex_df["description"].notna().all()

assert (
    cardex_df["description"]
    .str.strip()
    .ne("")
    .all()
)








cardex_df.to_excel("cardex_1405-08-30.xlsx", index=False)
closing_df.to_excel("portfolio_1405-08-30.xlsx", index=False)






from utils.database import make_connection
from accounting.repositories import get_opening_positions
from accounting.services.cardex import CardexEngine

db_conn = make_connection()

try:
    opening_df = get_opening_positions(
        opening_date="1404/10/30",
        db_connection=db_conn,
    )
finally:
    db_conn.close()

engine = CardexEngine()

engine.load_opening_positions(
    opening_df=opening_df,
)

cardex_df = engine.get_cardex()

closing_df = engine.get_closing_positions(
    end_date="1404/10/30",
)
