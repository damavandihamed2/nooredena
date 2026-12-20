import warnings

from utils.database import make_connection, insert_to_database
from accounting.repositories import (
    get_trades,
    get_opening_positions,
    get_option_settlement
)
from accounting.services import (
    prepare_cardex,
    calculate_cardex,
    get_closing_portfolio,
    ready_cardex
)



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

cardex_df = prepare_cardex(
    opening_df=opening_df,
    brokers_df=brokers_df,
    settlements_df=settlements_df,
)

cardex_df = calculate_cardex(
    cardex_df=cardex_df,
)

# closing_df = get_closing_portfolio(
#     cardex_df=cardex_df
# )

cardex = ready_cardex(
    cardex_df=cardex_df
)

cardex.to_excel(
    "c:/Users/h.damavandi/Desktop/cardex.xlsx",
    index=False
)




import pandas as pd
from utils.database import make_connection, insert_to_database
db_conn = make_connection()


p = pd.read_excel("c:/users/h.damavandi/Desktop/portfolio.xlsx")
p.drop(columns="id", inplace=True)
insert_to_database(p, "nooredenadb.accounting.portfolio_history_v2")



