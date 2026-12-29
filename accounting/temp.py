import pandas as pd
from utils.database import make_connection, insert_to_database

db_ = make_connection()
dup = pd.read_sql("select * FROM nooredenadb.accounting.option_base_symbol", db_)
dup_ = dup[dup.duplicated(keep=False)].reset_index(drop=True)
dup.drop_duplicates(keep="first", inplace=True, ignore_index=True)

insert_to_database(dup, "nooredenadb.accounting.option_base_symbol", db_)



