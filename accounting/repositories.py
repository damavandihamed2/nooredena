from pathlib import Path

import pandas as pd


BASE_DIR = Path(__file__).resolve().parent.parent

QUERIES_DIR = Path(__file__).parent / "queries"

TRADES_QUERY = (QUERIES_DIR / "trades.sql").read_text(encoding="utf-8")
OPENING_POSITIONS_QUERY = (QUERIES_DIR / "opening_positions.sql").read_text(encoding="utf-8")

def get_trades(
    start_date: str,
    end_date: str,
    db_connection,
) -> pd.DataFrame:

    return pd.read_sql(
        sql=TRADES_QUERY,
        con=db_connection,
        params=(start_date, end_date),
    )


def get_opening_positions(
    opening_date: str,
    db_connection,
) -> pd.DataFrame:

    df = pd.read_sql(
        sql=OPENING_POSITIONS_QUERY,
        con=db_connection,
        params=(opening_date,),
    )

    return df
