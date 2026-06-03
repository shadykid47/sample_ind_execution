import direct_redis, json
import datetime
import requests
import zipfile
import io
import pandas as pd
import schedule
import time
from xxx.comms import Comms
from xxx.utility import *

tg = Comms()
r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')


def update_prices():
    try : 
        today = datetime.datetime.now()

        # Calculate the previous day
        # previous_day = today - datetime.timedelta(days=1)
        previous_day = get_last_trading_day_ts(today)

        # Format the date as YYYYMMDD
        formatted_prev_date = previous_day.strftime('%Y%m%d')
        print(f'Link formatted date : {formatted_prev_date}')

        exchangeTOsymbol = r.get('exchangeTOsymbol')
        symbolTOexchange = r.get('symbolTOexchange')

        prev_day_positions = r.hgetall('prev_open_trades') # user:rms_list
        flat_list_prev_day_positions = [item for sublist in prev_day_positions.values() for item in sublist]
        symbol_set_zerodha = set()

        indices = ['NIFTY 50', 'NIFTY BANK', 'NIFTY MID SELECT', 'NIFTY FIN SERVICE', 'SENSEX', 'BANKEX']
        symbol_set_zerodha.update(indices)

        # Updating symbol_set_zerodha
        for item in flat_list_prev_day_positions:
            if 'symbol' in item:
                symbol_set_zerodha.add(item['symbol'])

        #NSE Bhavcopy
        linkopt = f'https://nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{formatted_prev_date}_F_0000.csv.zip'
        
        header = {
                'Accept':'/',
                'Accept-Encoding': 'gzip, deflate, br, zstd',
                'Accept-Language': 'en-US,en;q=0.9',
                'Priority':'u=1, i',
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'
            }
        
        response1 = requests.get(linkopt, headers=header, timeout=10)
        
        zip_file1 = zipfile.ZipFile(io.BytesIO(response1.content))
        csv_filename1 = zip_file1.namelist()[0]
        
        with zip_file1.open(csv_filename1, 'r') as csvfile1:
            nse_bhavcopy = pd.read_csv(csvfile1,dtype={'XpryDt':str})
            nse_bhavcopy = nse_bhavcopy[nse_bhavcopy['TckrSymb'].isin(['NIFTY', 'BANKNIFTY', 'FINNIFTY', 'MIDCPNIFTY'])]
            nse_bhavcopy['Symbol'] = nse_bhavcopy['FinInstrmId'].map(exchangeTOsymbol)
            nse_bhavcopy = nse_bhavcopy[nse_bhavcopy['Symbol'].isna() == False]

        #Equity Derivatives Market Summary
        linkopt1 = f'https://www.bseindia.com/download/Bhavcopy/Derivative/MS_{formatted_prev_date}-01.CSV'
        
        homepage_headers = {
            "User-Agent": 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.36',
            "Referer": "https://www.bseindia.com/",
            "Accept-Language": "en-US,en;q=0.5",
            "Accept-Encoding": "gzip, deflate, br",
            "Connection": "keep-alive"
        }
        
        response1 = requests.get(linkopt1, headers=homepage_headers, timeout=10,allow_redirects=True)
        
        bse_bhavcopy = pd.read_csv(io.StringIO(response1.text))
        bse_bhavcopy = bse_bhavcopy[(bse_bhavcopy['Product Code'].isin( ['BSXOPT', 'BKXOPT', 'BSXFUT'])) ]
        bse_bhavcopy['Symbol'] = bse_bhavcopy['Series ID'].map(exchangeTOsymbol)
        bse_bhavcopy = bse_bhavcopy.dropna()

        bhavcopy_settlement_price_bse = {x['Symbol']: x['Close Price'] for _, x in bse_bhavcopy.iterrows() if x['Symbol'] in symbolTOexchange}
        bhavcopy_settlement_price_nse = {x['Symbol']: x['ClsPric'] for _, x in nse_bhavcopy.iterrows() if x['Symbol'] in symbolTOexchange}

        bhavcopy_settlement_price_dict = {
            **bhavcopy_settlement_price_bse,
            **bhavcopy_settlement_price_nse
        }

        exchange_ids = [symbolTOexchange[x] for x in bhavcopy_settlement_price_dict]
        
        # Update previous day rms positions settlement price
        for user, rms_list in prev_day_positions.items():
            for item in rms_list:
                if 'ExchangeInstrumentID' in item and item['ExchangeInstrumentID'] in exchange_ids:
                    item['OrderAverageTradedPrice'] = bhavcopy_settlement_price_dict[item['symbol']]

        r.hmset('live_user_rms_prev_day', prev_day_positions)

        print('Settlement price updated in user rms successfully !!')

        # Update last candle close
        # Set the time to 15:29:00
        timestamp = previous_day.replace(hour=15, minute=29, second=0, microsecond=0)

        # Format the timestamp as 'YYYY-MM-DD HH:MM:SS'
        formatted_timestamp = timestamp.strftime('%Y-%m-%d %H:%M:%S')

        for instrument, value in bhavcopy_settlement_price_dict.items():
            last_candle = r.hget(f"l.tick_{formatted_timestamp}", instrument)
            if isinstance(last_candle, (bytes, str)):
                last_candle = json.loads(last_candle)
            if last_candle is not None :
                last_candle['c'] = value
            else :
                last_candle = {'o': value, 'h': value, 'l': value, 'c': value }    

            r.hset(f'l.{instrument}', formatted_timestamp, json.dumps(last_candle))
            r.hset(f"l.tick_{formatted_timestamp}", instrument, json.dumps(last_candle))
            r.set(f'ltp.{instrument}', value)

        print('Settlement price updated successfully !!')

        tg.ping('Settlement prices updated successfully !!')
    except Exception as e:
        tg.ping(f'ERROR : Settlement price not update. e : {e}')

# Schedule the script to run itself at 8:30 AM
schedule.every().day.at("08:30").do(update_prices)

print("Scheduler is running. The script will execute at 8:30 AM daily.")

while True:
    schedule.run_pending()
    time.sleep(1)