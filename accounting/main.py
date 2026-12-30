from pandas.core.frame import DataFrame

from utils.database import make_connection

from accounting.repositories import (
    get_trades,
    get_option_trades,
    get_opening_positions,
    get_option_settlement,
    get_instruments,
    get_capital_raises,
    get_asset_transfers,
    get_option_expiration_date,
)

from accounting.services.instruments import (
    prepare_instruments,
)

from accounting.services.option_settlements import prepare_option_expirations, symbol_key

from accounting.services.trades import (
    prepare_trades,
)

from accounting.services.cardex import CardexEngine

from accounting.services.event_processor import (
    build_events,
    process_events,
)

def run() -> tuple[DataFrame, DataFrame]:
    opening_date = "1404/10/30"
    start_date = "1404/11/01"
    end_date = "1405/08/30"


    # Load source data.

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

        option_expirations_df = get_option_expiration_date(
            # start_date=start_date,
            # end_date=end_date,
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


    expiration_dates = prepare_option_expirations(option_expirations_df)

    for symbol in opening_df.loc[opening_df["asset_type"].eq("OPTION"), "symbol"]:
        expiry = expiration_dates.get(symbol_key(symbol))
        if expiry is None:
            raise ValueError(f"Missing expiration date for opening option: {symbol}")
        if expiry <= opening_date:
            raise ValueError(f"Expired option present in opening snapshot: {symbol}")

    # Prepare instrument metadata.

    instruments_df = prepare_instruments(
        instruments_df=instruments_df,
        capital_raise_df=capital_raise_df,
    )

    # Prepare and enrich trades.

    trades_df = prepare_trades(
        brokers_df=brokers_df,
        instruments_df=instruments_df,
        capital_raise_df=capital_raise_df,
    )

    # Prepare corporate actions.

    corporate_actions_df = capital_raise_df.rename(
        columns={
            "corporate_action_id": "id",
        }
    )

    #######################################################

    missing_base_symbols = settlements_df.loc[
        settlements_df["base_symbol"].isna()
    ].copy()

    print(missing_base_symbols.to_string(index=False))

    missing_base_symbols["symbol"].unique()

    #######################################################


    # Build chronological events.

    events = build_events(
        trades_df=trades_df,
        corporate_actions_df=corporate_actions_df,
        transfers_df=transfers_df,
        option_trades_df=option_trades_df,
        option_settlements_df=settlements_df,
        option_expirations_df=option_expirations_df,
        instruments_df=instruments_df,
        opening_date=opening_date,
        end_date=end_date,
    )

    # Initialize Cardex Engine.

    engine = CardexEngine()

    engine.load_opening_positions(
        opening_df=opening_df,
    )

    # Process events.

    try:
        process_events(
            engine=engine,
            events=events,
        )
    except RuntimeError as exc:
        print("Original error:", repr(exc.__cause__))
        raise


    # Generate outputs.

    cardex_df = engine.get_cardex()

    closing_df = engine.get_closing_positions(
        end_date=end_date,
    )
    return cardex_df, closing_df

if __name__ == "__main__":

    cardex_df, closing_df = run()
    cardex_df.to_excel("c:/users/h.damavandi/desktop/cardex_df.xlsx")
    closing_df.to_excel("c:/users/h.damavandi/desktop/closing_df.xlsx")

    import pandas as pd

    ddn = pd.read_excel("c:/users/h.damavandi/desktop/ddn14050830.xlsx")
    ddn = ddn.groupby(["portfolio_id", "symbol"], as_index=False).sum()

    ddn["symbol"] = ddn["symbol"].str.replace(
        r"^گژ", "", regex=True).str.replace(
        r"^ذژ", "", regex=True).str.replace(
        r"^ذ", "", regex=True).str.replace(
        r"^سژ", "", regex=True)

    ddn.sort_values(by=["symbol"], inplace=True, ignore_index=True)

    ddn["symbol"] = ddn["symbol"].replace({"ک": "ك", "ی": "ي"}, regex=True, inplace=False)

    ddn.rename(
        columns={"volume": "volume_ddn"},
        inplace=True,
    )

    df = closing_df.merge(ddn, on=["portfolio_id", "symbol"], how="outer")
    df.to_excel("c:/users/h.damavandi/desktop/df.xlsx", index=False)

