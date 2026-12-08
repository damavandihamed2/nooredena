import pandas as pd
import requests as rq
import os, sys, warnings, jdatetime, time, random

from utils.custom_logger import get_logger
from utils.database import make_connection, insert_to_database


warnings.filterwarnings("ignore")
db_conn = make_connection()

try:
    filename = os.path.basename(__file__)
except:
    filename = "avalhami.py"
logger = get_logger(db_connection=db_conn, file_name=filename,
                    project_dir=os.path.dirname(os.path.abspath(sys.argv[0])))


last_date = pd.read_sql(
    "SELECT fundId, MAX(jalaliDate) as date FROM [nooredenadb].[funds].[avalhami_nav] GROUP BY fundId", db_conn)
yesterday = (jdatetime.datetime.today() - jdatetime.timedelta(days=1)).strftime('%Y/%m/%d')

base_url = "https://www.avalhami.ir/api/v1/public/nav"
headers = {'Accept': 'application/json, text/plain, */*', 'Accept-Language': 'en-US,en;q=0.9', 'sec-ch-ua-mobile': '?0',
           'Cache-Control': 'no-cache', 'Connection': 'keep-alive', 'Pragma': 'no-cache', 'Sec-Fetch-Dest': 'empty',
           'Sec-Fetch-Mode': 'cors', 'Sec-Fetch-Site': 'same-origin', 'Referer': 'https://www.avalhami.ir/',
           'sec-ch-ua': '"Chromium";v="148", "Google Chrome";v="148", "Not/A)Brand";v="99"',
           'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) '
                         'Chrome/148.0.0.0 Safari/537.36', 'sec-ch-ua-platform': '"Windows"'}

for i in range(len(last_date)):
    id_ = last_date["fundId"].iloc[i]
    day = last_date["date"].iloc[i]
    if day != yesterday:
        t = 1
        while True:
            try:
                response = rq.get(f'{base_url}/{id_}', headers=headers, verify=False)
                df = pd.DataFrame(response.json())
                df["fundId"] = id_
                crsr = db_conn.cursor()
                crsr.execute(f"DELETE FROM [nooredenadb].[funds].[avalhami_nav] WHERE fundId = {id_}")
                crsr.close()
                insert_to_database(dataframe=df, database_table="[nooredenadb].[funds].[avalhami_nav]")
                break
            except Exception as e:
                t += 1
                logger.error(e)
                time.sleep(random.randint(50, 101) / 10)
