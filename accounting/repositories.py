from pathlib import Path

import pandas as pd


BASE_DIR = Path(__file__).resolve().parent.parent

QUERIES_DIR = Path(__file__).parent / "queries"

TRADES_QUERY = (QUERIES_DIR / "trades.sql").read_text(encoding="utf-8")
OPENING_POSITIONS_QUERY = (QUERIES_DIR / "opening_positions.sql").read_text(encoding="utf-8")

TRADES_OPTION_QUERY = (QUERIES_DIR / "trades_option.sql").read_text(encoding="utf-8")
OPTION_SETTLEMENT_QUERY = (QUERIES_DIR / "option_settlement.sql").read_text(encoding="utf-8")
OPTION_EXPIRATION_DATE_QUERY = (QUERIES_DIR / "option_expiration_date.sql").read_text(encoding="utf-8")
ASSET_TRANSFERS_QUERY = (QUERIES_DIR / "asset_transfers.sql").read_text(encoding="utf-8")

CAPITAL_RAISE_QUERY = (QUERIES_DIR / "capital_raise.sql").read_text(encoding="utf-8")

INSTRUMENTS_QUERY = (QUERIES_DIR / "instruments.sql").read_text(encoding="utf-8")


def get_instruments(db_connection) -> pd.DataFrame:

    return pd.read_sql(
        sql=INSTRUMENTS_QUERY,
        con=db_connection,
    )


def get_trades(
    start_date: str,
    end_date: str,
    db_connection,
) -> pd.DataFrame:

    return pd.read_sql(
        sql=TRADES_QUERY,
        con=db_connection,
        params=(start_date, end_date),
        coerce_float=False,
    )


def get_opening_positions(
    opening_date: str,
    db_connection,
) -> pd.DataFrame:

    df = pd.read_sql(
        sql=OPENING_POSITIONS_QUERY,
        con=db_connection,
        params=(opening_date,),
        coerce_float=False,
    )

    return df


def get_option_trades(
    start_date: str,
    end_date: str,
    db_connection,
) -> pd.DataFrame:

    return pd.read_sql(
        sql=TRADES_OPTION_QUERY,
        con=db_connection,
        params=(start_date, end_date),
        coerce_float=False,
    )


def get_option_settlement(
    start_date: str,
    end_date: str,
    db_connection,
) -> pd.DataFrame:

    df = pd.read_sql(
        sql=OPTION_SETTLEMENT_QUERY,
        con=db_connection,
        params=(start_date, end_date),
        coerce_float=False,
    )

    return df


def get_option_expiration_date(
        # start_date: str,
        # end_date: str,
        db_connection,
) -> pd.DataFrame:

    df = pd.read_sql(
        sql=OPTION_EXPIRATION_DATE_QUERY,
        con=db_connection,
        # params=(start_date, end_date),
        coerce_float=False,
    )

    return df


def get_capital_raises(
    db_connection,
) -> pd.DataFrame:

    df = pd.read_sql(
        sql=CAPITAL_RAISE_QUERY,
        con=db_connection,
    )

    return df


def get_asset_transfers(
    start_date: str,
    end_date: str,
    db_connection,
) -> pd.DataFrame:

    df = pd.read_sql(
        sql=ASSET_TRANSFERS_QUERY,
        con=db_connection,
        params=(start_date, end_date),
        coerce_float=False,
    )

    return df

