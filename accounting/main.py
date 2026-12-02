import warnings

from utils.database import make_connection
from accounting.services import prepare_kardex, calculate_kardex
from accounting.repositories import get_trades, get_opening_positions



warnings.filterwarnings("ignore")
db_conn = make_connection()


opening_date = "1405/04/31"
start_date = "1405/05/01"
end_date = "1405/05/31"


opening_df = get_opening_positions(
    opening_date=opening_date,
    db_connection=db_conn,
)

brokers_df = get_trades(
    start_date=start_date,
    end_date=end_date,
    db_connection=db_conn,
)



kardex_df = prepare_kardex(
    opening_df=opening_df,
    brokers_df=brokers_df,
)

kardex_df = calculate_kardex(
    kardex_df=kardex_df,
)


closed_positions = kardex_df.loc[
    kardex_df["balance_volume"] == 0
]

invalid_closed_positions = closed_positions.loc[
    closed_positions["total_cost"] != 0
]


negative_costs = kardex_df.loc[
    kardex_df["total_cost"] < 0
]

sample = kardex_df.loc[
    (kardex_df["portfolio_id"] == 1)
    & (kardex_df["symbol"] == "اعتماد")
]



closing_df = (
    kardex_df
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
            "avg_cost",
        ],
    ]
    .reset_index(drop=True)
)

closing_df = closing_df.loc[
    closing_df["balance_volume"] > 0
]


actual_closing_df = get_opening_positions(
    opening_date=end_date,
    db_connection=db_conn,
)

kardex_df.to_excel("c:\\Users\\h.damavandi\\Desktop\\kardex.xlsx")
