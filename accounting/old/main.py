import warnings

from utils.database import make_connection
from accounting.old.services import prepare_cardex, calculate_cardex
from accounting.old.repositories import get_trades, get_opening_positions



warnings.filterwarnings("ignore")
db_conn = make_connection()


opening_date = "1405/07/30"
start_date = "1405/08/01"
end_date = "1405/08/30"


opening_df = get_opening_positions(
    opening_date=opening_date,
    db_connection=db_conn,
)

brokers_df = get_trades(
    start_date=start_date,
    end_date=end_date,
    db_connection=db_conn,
)

cardex_df = prepare_cardex(
    opening_df=opening_df,
    brokers_df=brokers_df,
)
cardex_df = calculate_cardex(
    cardex_df=cardex_df,
)

# closed_positions = cardex_df.loc[
#     cardex_df["balance_volume"] == 0
#     ]
# invalid_closed_positions = closed_positions.loc[
#     closed_positions["total_cost"] != 0
# ]
# negative_costs = cardex_df.loc[
#     cardex_df["total_cost"] < 0
#     ]
# sample = cardex_df.loc[
#     (cardex_df["portfolio_id"] == 1)
#     & (cardex_df["symbol"] == "اعتماد")
# ]

closing_df = (
    cardex_df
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


cardex_df["buy_volume"] = cardex_df["volume"] * (cardex_df["type"] == "BUY")
cardex_df["buy_value"] = cardex_df["debtor"]
cardex_df["buy_avg_price"] = cardex_df["buy_value"] / cardex_df["buy_volume"]

cardex_df["sell_volume"] = cardex_df["volume"] * (cardex_df["type"] == "SELL")
cardex_df["sell_value"] = cardex_df["creditor"]
cardex_df["sell_avg_price"] = (cardex_df["sell_value"] / cardex_df["sell_volume"]).astype(float)
cardex_df["sell_total_cost"] = cardex_df["sold_cost"].astype(float)
cardex_df["sell_profitloss"] = cardex_df["realized_pnl"].astype(float)

cardex_df["remain_volume"] = cardex_df["balance_volume"]
cardex_df["remain_total_cost"] = cardex_df["total_cost"].astype(int)
cardex_df["remain_avg_cost"] = cardex_df["remain_total_cost"] / cardex_df["remain_volume"]

cardex_df_ = cardex_df[[
    "portfolio", "broker", "symbol", "description", "type", "date", "buy_volume", "buy_value", "buy_avg_price",
    "sell_volume", "sell_value", "sell_avg_price", "sell_total_cost", "sell_profitloss",
    "remain_volume", "remain_avg_cost", "remain_total_cost"]]
cardex_df_["type"] = cardex_df_["type"].str.replace("BUY", "خرید").replace(
    "SELL", "فروش").str.replace("OPENING", "مانده ابتدای دوره")

cardex_df_.rename({
    'portfolio': 'سبد', 'broker': 'کارگزاری', 'description': 'شرح', 'type': 'نوع', 'date': 'تاریخ',
    'buy_volume': 'خرید/تعداد', 'buy_value': 'خرید/بهای کل', 'buy_avg_price': 'خرید/بهای هر واحد',
    'sell_volume': 'فروش/تعداد', 'sell_value': 'فروش/خالص مبلغ', 'sell_avg_price': 'فروش/بهای هر واحد',
    'sell_total_cost': 'فروش/بهای تمام شده', 'sell_profitloss': 'فروش/سود و زیان', 'remain_volume': 'مانده/تعداد',
    'remain_avg_cost': 'مانده/بهای هر سهم', 'remain_total_cost': 'مانده/بهای تمام شده کل'}, axis=1, inplace=True)

cardex_df_.to_excel("c:\\Users\\h.damavandi\\Desktop\\cardex.xlsx", index=False)
