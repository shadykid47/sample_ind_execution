print("#####------------------------------#####")
print("STARTING NEW WS CODE")
print("#####------------------------------#####")

from kiteconnect import KiteConnect
import logging
from kiteconnect import KiteTicker
import time, datetime, os, gzip
import pandas as pd, polars as pl
import pickle, random, json
import xxx.definitions as defs
from copy import copy
import queue, multiprocessing, threading
from multiprocessing import Process
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
from itertools import repeat
from xxx.comms import Comms
# from xxx.data_classes import TickEvent
from urllib.parse import urlparse, parse_qs
from selenium import webdriver
import traceback
# from selenium.webdriver import FirefoxOptions, FirefoxService
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.common.by import By
import time, random, pyotp, direct_redis, sys
from xxx.utility import *
from xxx.live_ems import strike_diff_dict 
import py_vollib_vectorized
from py_vollib_vectorized import price_dataframe
# import zmq

# context = zmq.Context()
# socket = context.socket(zmq.PUSH)
# socket.bind("tcp://127.0.0.1:5555")  # or ipc:///tmp/queue for Unix socket


tg = Comms()


holidays = {datetime.date(2023, 1, 26): 'Republic Day',
                datetime.date(2023, 3, 7): 'Holi',
                datetime.date(2023, 3, 30): 'Ram Navami',
                datetime.date(2023, 4, 4): 'Mahavir Jayanti',
                datetime.date(2023, 4, 7):  'Good Friday',
                datetime.date(2023, 4, 14):  'Dr.Baba Saheb Ambedkar Jayanti',
                datetime.date(2023, 5, 1): 'Maharashtra Day',
                datetime.date(2023, 6, 29): 'Bakri Id',
                datetime.date(2023, 8, 15): 'Independence Day',
                datetime.date(2023, 9, 19): 'Ganesh Chaturthi',
                datetime.date(2023, 10, 2): 'Mahatma Gandhi Jayanti',
                datetime.date(2023, 10, 24): 'Dussehra',
                datetime.date(2023, 11, 14): 'Diwali-Balipratipada',
                datetime.date(2023, 11, 27): 'Gurunanak Jayanti',
                datetime.date(2023, 12, 25): 'Christmas' ,

                datetime.date(2024, 1, 26): 'Republic Day',
                datetime.date(2024, 3, 8): 'Mahashivratri',
                datetime.date(2024, 3, 25): 'Holi',
                datetime.date(2024, 3, 29): 'Good Friday',
                datetime.date(2024, 4, 11): 'Id-Ul-Fitr (Ramadan Eid)',
                datetime.date(2024, 4, 17): 'Shri Ram Navmi',
                datetime.date(2024, 5, 1): 'Maharashtra Day',
                datetime.date(2024, 6, 17): 'Bakri Id',
                datetime.date(2024, 7, 17): 'Moharram',
                datetime.date(2024, 8, 15): 'Independence Day/Parsi New Year',
                datetime.date(2024, 10, 2): 'Mahatma Gandhi Jayanti',
                datetime.date(2024, 11, 1): 'Diwali Laxmi Pujan*',
                datetime.date(2024, 11, 15): 'Gurunanak Jayanti',
                datetime.date(2024, 12, 25): 'Christmas',

                datetime.date(2025, 2, 26)  : 'Mahaveer Jayanti',
                datetime.date(2025, 3, 14)	:	'Holi',
                datetime.date(2025, 3, 31)	:	'Id-Ul-Fitr datetime.date(Ramadan Eid)',
                datetime.date(2025, 4, 10)	:	'Shri Mahavir Jayanti',
                datetime.date(2025, 4, 14)	:	'Dr. Baba Saheb Ambedkar Jayanti',
                datetime.date(2025, 4, 18)	:	'Good Friday',
                datetime.date(2025, 5, 1)	:	'Maharashtra Day',
                datetime.date(2025, 8, 15)	:	'Independence Day',
                datetime.date(2025, 8, 27)	:	'Ganesh Chaturthi',
                datetime.date(2025, 10, 2)	:	'Mahatma Gandhi Jayanti/Dussehra',
                datetime.date(2025, 10, 21)	:	'Diwali Laxmi Pujan',
                datetime.date(2025, 10, 22)	:	'Balipratipada',
                datetime.date(2025, 11, 5)	:	'Prakash Gurpurb Sri Guru Nanak Dev',
                datetime.date(2025, 12, 25)	:	'Christmas',
                }


# print(sys.path)
logging.basicConfig(filename='logs/zerodha_ws_error_log.log', level=logging.DEBUG, format='%(asctime)s - %(message)s')
# -----------------------

# logging.basicConfig(level=logging.ERROR)

r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')
pipeline = r.pipeline()


pid = os.getpid()
r.set('ws_pid', pid)

marketSQOffLimit = datetime.time(15, 21, 0)
marketStartTime = datetime.time(9, 15)


account_info =[{'USER_ID': 'VNW346', 'PASS': 'MILLION$5758', 'pin': 'HXIMRE2LPR5GHOM3FZGEH72ZFIWANBCX',
                'api_key': '1t06i7x4klkzq57w', 'api_secret': '84vnmtckyohy2m1c55wcgdixour72u1e'}]

# account_info =[{'USER_ID': 'WU6872', 'PASS': 'ZerodhaRocks$$1', 'pin': 'XSJ2QG6OW6NR6K3SYZKWSSJY55IJAWJ4',
#                 'api_key': 'pbpqygj7xsjhfgfy', 'api_secret': 'yh7mhnxej1xhazhlgvpt7pz63vmzyq4k'}]

# account_info =[{'USER_ID': 'KL8793', 'PASS': '@Guru108', 'pin': 'EHEZIY6YV5KHL2BE7Y5DDAFJ43OPYXKC',
#                 'api_key': '8d15lh3maz9irlox', 'api_secret': 'dayfo77s5wvpbc54fwp471ldt85y0xx0'}]

AC = account_info[-1]


def login_and_host(request_token):
    api_key = AC['api_key']
    api_secret = AC['api_secret']
    # print("---------------------------------------------------")
    print("Generating Kite Session")
    kite = KiteConnect(api_key)
    tokens = kite.generate_session(request_token, api_secret)
    print('Kite session generated')
    kite.set_access_token( tokens["access_token"] )
    print('Initializing Kite access tokens')
    access_token = tokens["access_token"]
    public_token = tokens["public_token"]
    user_id = tokens["user_id"]
    auth = "&api_key="+api_key+"&access_token="+access_token
    print('All tokens generated')
    print('Zerodha -- Logged in Successfully at %s'%(time.strftime("%d-%b-%Y %A %H:%M:%S", time.localtime())))
    kws = KiteTicker(api_key, access_token)
    # print("###########################################################")
    login_credentials={'kws':kws,'kite':kite,'access_token':access_token,'public_token':public_token,
                    'user_id':user_id,'auth':auth,'api_key':api_key,'api_secret':api_secret,
                    'update_time':datetime.datetime.now()}
    r.set('live_login_credentials', login_credentials)
    print('Login credentials Hosted Successfully')
    # print(login_credentials['kite'].profile())
    # print("###########################################################")
    print('Fetching all instrument list')
    instrument_id = kite.instruments()
    inst = pd.DataFrame(instrument_id)

    file_path = defs.INST_PATH + str(datetime.datetime.now().date()).replace('-', '') + '_inst.pkl.gz'
    with gzip.open(file_path, 'wb') as file:
        pickle.dump(inst, file)

    # inst.to_csv(defs.INST_PATH + str(datetime.datetime.now().date()).replace('-', '') + '_inst.csv.gz', compression='gzip', index=False)

    r.set('inst_df', inst)
    print('Intrument Ids Hosted Successfully')
    # print("###########################################################")

def get_request_token(AC):
    try:
        url_ = "https://kite.trade/connect/login?api_key=" + AC['api_key'] + "&v=3"
        
        # options = FirefoxOptions()
        # service = FirefoxService(executable_path='/root/geckodriver')
        # options.add_argument('--headless')

        options = Options()
        options.add_argument('--headless')
        options.add_argument('--no-sandbox')
        options.add_argument('--disable-dev-shm-usage')
        driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=options)
        print("Headless Chrome Initialized")
        driver.get(url_)

        print(driver.current_url)
        time.sleep(random.sample([5, 6, 7], 1)[0])
        print('Title :: ', driver.title)
        print('Current URL :: ', driver.current_url)

        driver.find_element(By.CSS_SELECTOR, """div#container input[type="text"]""").send_keys(AC['USER_ID'])

        print("Login ID Submitted")
        time.sleep(random.sample([2, 3, 4], 1)[0])
        driver.find_element(By.CSS_SELECTOR, """div#container input[type="password"]""").send_keys(AC['PASS'])
        print("Login Pass Submitted")
        time.sleep(random.sample([2, 3, 4], 1)[0])
        driver.find_element(By.CSS_SELECTOR, """div#container button[type="submit"]""").click()
        print("Login ID Pass CLICK")
        time.sleep(random.sample([5, 6, 7], 1)[0])

        totp = pyotp.TOTP(AC['pin'])
        current_pin = totp.now()
        while True:
            totp = pyotp.TOTP(AC['pin'])
            new_pin = totp.now()
            print("Getting new pin", time_now())
            if new_pin != current_pin:
                break
            time.sleep(2)

        # driver.find_element(By.CSS_SELECTOR, """#totp""").send_keys(new_pin)
        driver.find_element(By.XPATH, """//input[@label="External TOTP"]""").send_keys(new_pin)
        print("TOPT Entered")
        print("PIN Submitted")
        time.sleep(random.sample([1, 2, 3], 1)[0])

        URL = driver.current_url
        print(URL)
        parsed_url = urlparse(URL)
        url_elements = parse_qs(parsed_url.query)
        request_token = url_elements['request_token'][0]
        driver.quit()
        # tg.ping('Request token generated Successfully')
        print("Request token generated Successfully")
        return request_token
    
    except KeyboardInterrupt:
        print("Keyboard Interrupt")
        driver.quit()
    
    except Exception as e:
        print(datetime.datetime.now())
        print(f'Error in get_request_token : {e}')
        # tg.ping(f'Error in get_request_token : {e}')
        driver.quit()
        return None

def get_underlying(symbol):
    if symbol.startswith('NIFTY') : return 'NIFTY'
    elif symbol.startswith('BANKNIFTY') : return 'BANKNIFTY'
    elif symbol.startswith('FINNIFTY') : return 'FINNIFTY'
    elif symbol.startswith('MIDCPNIFTY') : return 'MIDCPNIFTY'
    elif symbol.startswith('SENSEX') : return 'SENSEX'
    elif symbol.startswith('BANKEX') : return 'BANKEX'

def get_time_to_expiry(timestamp, date_string):
    # try:
        symbol_expiry_date = datetime.datetime.strptime(date_string, "%y%m%d")
        expiry_timestamp = datetime.datetime.combine(symbol_expiry_date, datetime.time(15,30))
        seconds_left = (expiry_timestamp - timestamp).total_seconds()
        annulazied = seconds_left/21772800
        return annulazied
    # except:
    #     print(timestamp, date_string)
    #     return 0

def convert_symbol_lite(row):
    if row['tradingsymbol'] == 'NIFTY 50':
        return 'NIFTYSPOT'
    elif row['tradingsymbol'] == 'GIFT NIFTY':
        return 'GIFTNIFTYSPOT'
    elif row['tradingsymbol'] == 'NIFTY BANK':
        return 'BANKNIFTYSPOT'
    elif row['tradingsymbol'] == 'NIFTY FIN SERVICE':
        return 'FINNIFTYSPOT'
    elif row['tradingsymbol'] == 'NIFTY MID SELECT':
        return 'MIDCPNIFTYSPOT'
    elif row['tradingsymbol'] == 'SENSEX':
        return 'SENSEXSPOT'
    elif row['tradingsymbol'] == 'BANKEX':
        return 'BANKEXSPOT'
    elif row['tradingsymbol'] == 'INDIA VIX':
        return 'INDIAVIX'

    # print(row)
    if row['segment'] in ['NFO-FUT', 'NFO-OPT', 'BFO-OPT', 'BFO-FUT']:
        inst_type = row['instrument_type']
        if inst_type in ['CE', 'PE']:
            name = row['name']
            strike = int(row['strike'])
            symbol = row['tradingsymbol']
            expiry = row['expiry'].strftime('%y%m%d')
            new_symbol = f'{name}{expiry}{strike}{inst_type}'
            return new_symbol
        elif inst_type in ['FUT']:
            name = row['name']
            expiry = row['expiry']#.strftime('%y%m%d')
            if expiry in first_monthly_expiry:
                new_symbol = f'{name}-I'
            elif expiry in second_monthly_expiry:
                new_symbol = f'{name}-II'
            # elif expiry in third_month_futures:
            #     new_symbol = f'{name}{expiry}-III'
            else:
                new_symbol = row['tradingsymbol']
            return new_symbol
    else:
        return row['tradingsymbol']

def get_candles(symbol, i):
    with candles_lock:
        print(f'Loading Previous Candles for : {symbol}', sep='', end='\r', flush=True)
        # logging.info(f'Loading Previous Candles for : {symbol}')
        # _df = r.hgetall(f'l.{symbol}')
        # # if symbol not in ['NIFTYSPOT', 'BANKNIFTYSPOT', 'FINNIFTYSPOT', 'MIDCPNIFTYSPOT', 'SENSEXSPOT', 'BANKEXSPOT']:
        # #     keys = list(_df.keys())
        # #     for k in keys:
        # #         if k.date() < datetime.datetime.now().date() + datetime.timedelta(days=-7):
        # #             del _df[k]
        # # else:
        # #     keys = list(_df.keys())
        # #     for k in keys:
        # #         if k.date() < datetime.datetime.now().date() + datetime.timedelta(days=-61):
        # #             del _df[k]


        # candles_1[symbol] = _df
        ltp = r.get(f'ltp.{symbol}')
        if ltp is None : ltp = 0
        ltp_dict[symbol] = ltp

def load_instrument(i):
    symbol = zerodhaTOsymbol[i]
    if r.exists(f'l.{symbol}'):
        get_candles(symbol, i)


print("###########################################################")
# request_token = get_request_token(AC)
# request_token = input('Enter Request Token : ')
login = False

while True:
    decision = market_hours()
    if decision=='OPEN':
        print('##### MARKET OPEN :: Starting Web Socket.')
        # tg.ping('MARKET OPEN :: Starting Web Socket.')
        break
    get_up_time=datetime.datetime.fromtimestamp(decision+time.time()).strftime('%H:%M:%S %A, %d-%b-%Y')
    print('Login Credentials will be updated again @ ',get_up_time)
    # tg.ping('MARKET CLOSED :: Zerodha Login Credentials will be updated again @ '+ get_up_time)
    time.sleep(decision)

r.delete('ZERODHA_TICKS')
r.delete('candle_init_lag7')

login_data = r.get('live_login_credentials')

if login_data is not None and not login :
    last_update_time = login_data['update_time']
    # try:
    if last_update_time < datetime.datetime.now() - datetime.timedelta(hours=7) :
        print('Refreshing Kite Session')
        login_and_host(get_request_token(AC))
        
else:
    login_and_host(get_request_token(AC))

print('Kite Session loaded'.upper())


login_credentials = r.get('live_login_credentials')
inst = r.get('inst_df')
print("###########################################################")
# tg.ping("Logged in successfully to Zerodha Account")


    #----------------------
nearest_monthly_expiry_n = min([d for d in list(set(inst[(inst.tradingsymbol.str.contains('FUT')) & (inst.name=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_monthly_expiry_fn = min([d for d in list(set(inst[(inst.tradingsymbol.str.contains('FUT')) & (inst.name=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_monthly_expiry_bn = min([d for d in list(set(inst[(inst.tradingsymbol.str.contains('FUT')) & (inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_monthly_expiry_mn = min([d for d in list(set(inst[(inst.tradingsymbol.str.contains('FUT')) & (inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])

nearest_weekly_expiry_n = min([d for d in list(set(inst[(inst.name=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_bn = min([d for d in list(set(inst[(inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_fn = min([d for d in list(set(inst[(inst.name=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_mn = min([d for d in list(set(inst[(inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])


first_monthly_expiry_n = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_n = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='NIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_n])
# try:
    # third_monthly_expiry_n = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='NIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_n])
# except:
    # third_monthly_expiry_n = datetime.date(1997, 1, 1)

first_monthly_expiry_fn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_fn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='FINNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_fn])
# try:
    # third_monthly_expiry_fn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='FINNIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_fn])
# except:
    # third_monthly_expiry_fn = datetime.date(1997, 1, 1)

first_monthly_expiry_bn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_bn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_bn])
# try:
    # third_monthly_expiry_bn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_bn])
# except:
    # third_monthly_expiry_bn = datetime.date(1997, 1, 1)

first_monthly_expiry_mn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_mn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_mn])
# try:
    # third_monthly_expiry_mn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_mn])
# except:
    # third_monthly_expiry_mn = datetime.date(1997, 1, 1)

sensex_expiries = [d for d in list(set(inst[(inst.segment == 'BFO-FUT') & (inst.name=='SENSEX')]['expiry'].tolist())) if d>=datetime.datetime.now().date()]

lowest_month = min(sensex_expiries).month
first_monthly_expiry_sex = max([x for x in sensex_expiries if x.month == lowest_month])
# second_month = min([x for x in sensex_expiries if x.month > lowest_month]).month
# second_monthly_expiry_sex = max([x for x in sensex_expiries if x.month == second_month])
# third_month = min([x for x in sensex_expiries if x.month > second_month]).month
# third_monthly_expiry_sex = max([x for x in sensex_expiries if x.month == third_month])

bankex_expiries = [d for d in list(set(inst[(inst.segment == 'BFO-FUT') & (inst.name=='BANKEX')]['expiry'].tolist())) if d>=datetime.datetime.now().date()]

lowest_month = min(bankex_expiries).month
first_monthly_expiry_bankex = max([x for x in bankex_expiries if x.month == lowest_month])


first_monthly_expiry = [first_monthly_expiry_n, first_monthly_expiry_bn, first_monthly_expiry_fn, first_monthly_expiry_mn, first_monthly_expiry_sex, first_monthly_expiry_bankex ]
second_monthly_expiry = [second_monthly_expiry_n, second_monthly_expiry_bn, second_monthly_expiry_fn, second_monthly_expiry_mn]
# try:
# third_monthly_expiry = [third_monthly_expiry_n, third_monthly_expiry_bn, third_monthly_expiry_fn, third_monthly_expiry_mn, third_monthly_expiry_sex]
# except:
#     pass

nearest_weekly_expiry_n = min([d for d in list(set(inst[(inst.name=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_bn = min([d for d in list(set(inst[(inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_fn = min([d for d in list(set(inst[(inst.name=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_mn = min([d for d in list(set(inst[(inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_sex = min([d for d in list(set(inst[(inst.name=='SENSEX')&(inst.segment=='BFO-OPT')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_bankex = min([d for d in list(set(inst[(inst.name=='BANKEX')&(inst.segment=='BFO-OPT')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])

next_weekly_expiry_n = min([d for d in list(set(inst[(inst.name=='NIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_n])
next_weekly_expiry_bn = min([d for d in list(set(inst[(inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_bn])
next_weekly_expiry_fn = min([d for d in list(set(inst[(inst.name=='FINNIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_fn])
next_weekly_expiry_mn = min([d for d in list(set(inst[(inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_mn])
next_weekly_expiry_sex = min([d for d in list(set(inst[(inst.name=='SENSEX')&(inst.segment=='BFO-OPT')]['expiry'].tolist())) if d>nearest_weekly_expiry_sex])
next_weekly_expiry_bankex = min([d for d in list(set(inst[(inst.name=='BANKEX')&(inst.segment=='BFO-OPT')]['expiry'].tolist())) if d>nearest_weekly_expiry_sex])


print("Nearest Monthly Expiry NIFTY :: ",nearest_monthly_expiry_n)
# tg.ping("Nearest Monthly Expiry NIFTY :: " + str(nearest_monthly_expiry_n))
print("Nearest Monthly Expiry BANKNIFTY :: ",nearest_monthly_expiry_bn)
# tg.ping("Nearest Monthly Expiry BANKNIFTY :: " + str(nearest_monthly_expiry_bn))
print("Nearest Monthly Expiry FINNIFTY :: ",nearest_monthly_expiry_fn)
# tg.ping("Nearest Monthly Expiry FINNIFTY :: " + str(nearest_monthly_expiry_fn))
print("Nearest Monthly Expiry MIDCPNIFTY :: ",nearest_monthly_expiry_mn)
print("Nearest Monthly Expiry SENSEX :: ",first_monthly_expiry_sex)
print("Nearest Monthly Expiry BANKEX :: ",first_monthly_expiry_bankex)

nearest_expiries_dict = {}
# tg.ping("Nearest Monthly Expiry MIDCPNIFTY :: " + str(nearest_monthly_expiry_mn))
print("Nearest Weekly & Next week Expiry NIFTY :: ",nearest_weekly_expiry_n, next_weekly_expiry_n)
nearest_expiries_dict['NIFTY'] = nearest_weekly_expiry_n.strftime('%y%m%d')
# tg.ping("Nearest Weekly Expiry NIFTY :: " + str(nearest_weekly_expiry_n))
print("Nearest Weekly & Next week Expiry BANKNIFTY :: ",nearest_weekly_expiry_bn, next_weekly_expiry_bn)
nearest_expiries_dict['BANKNIFTY'] = nearest_weekly_expiry_bn.strftime('%y%m%d')
# tg.ping("Nearest Weekly Expiry BANKNIFTY :: " + str(nearest_weekly_expiry_bn))
print("Nearest Weekly & Next week Expiry FINNIFTTY :: ",nearest_weekly_expiry_fn, next_weekly_expiry_fn)
nearest_expiries_dict['FINNIFTY'] = nearest_weekly_expiry_fn.strftime('%y%m%d')
# tg.ping("Nearest Weekly Expiry FINNIFTTY :: " + str(nearest_weekly_expiry_fn))
print("Nearest Weekly & Next week Expiry MIDCPNIFTY :: ",nearest_weekly_expiry_mn, next_weekly_expiry_mn)
nearest_expiries_dict['MIDCPNIFTY'] = nearest_weekly_expiry_mn.strftime('%y%m%d')
# tg.ping("Nearest Weekly Expiry MIDCPNIFTY :: " + str(nearest_weekly_expiry_mn))
print("Nearest Weekly & Next week Expiry SENSEX :: ",nearest_weekly_expiry_sex, next_weekly_expiry_sex)
nearest_expiries_dict['SENSEX'] = nearest_weekly_expiry_sex.strftime('%y%m%d')
# tg.ping("Nearest Weekly Expiry SENSEX :: " + str(nearest
print("Nearest Weekly & Next week Expiry BANKEX :: ",nearest_weekly_expiry_bankex, next_weekly_expiry_bankex)
nearest_expiries_dict['BANKEX'] = nearest_weekly_expiry_bankex.strftime('%y%m%d')

r.hmset('nearest_expiries', nearest_expiries_dict)

next_nearest_expiries_dict = {}

next_nearest_expiries_dict['NIFTY'] = next_weekly_expiry_n.strftime('%y%m%d')
next_nearest_expiries_dict['BANKNIFTY'] = next_weekly_expiry_bn.strftime('%y%m%d')
next_nearest_expiries_dict['FINNIFTY'] = next_weekly_expiry_fn.strftime('%y%m%d')
next_nearest_expiries_dict['MIDCPNIFTY'] = next_weekly_expiry_mn.strftime('%y%m%d')
next_nearest_expiries_dict['SENSEX'] = next_weekly_expiry_sex.strftime('%y%m%d')
next_nearest_expiries_dict['BANKEX'] = next_weekly_expiry_bankex.strftime('%y%m%d')

r.hmset('next_nearest_expiries', next_nearest_expiries_dict)

inst['symbol'] = inst.apply(convert_symbol_lite, axis=1) 
all_inst = inst[
    (inst.tradingsymbol.isin(['NIFTY 50'])) | 
    (inst.tradingsymbol.isin(['GIFT NIFTY'])) | 
    (inst.tradingsymbol.isin(['NIFTY BANK'])) | 
    (inst.tradingsymbol.isin(['NIFTY FIN SERVICE'])) | 
    (inst.tradingsymbol.isin(['NIFTY MID SELECT'])) | 
    (inst.tradingsymbol.isin(['SENSEX'])) | 
    (inst.tradingsymbol.isin(['BANKEX'])) |

    ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')) | 
    ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')) |
    ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')) | 
    ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')) | 
    ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')) | 
    ((inst.name.isin(['BANKEX']))&(inst.segment=='BFO-FUT')) |

    ((inst.name=='NIFTY')&(inst.segment=='NFO-OPT')) |
    ((inst.name=='BANKNIFTY')&(inst.segment=='NFO-OPT')) |
    ((inst.name=='FINNIFTY')&(inst.segment=='NFO-OPT')) | 
    ((inst.name=='MIDCPNIFTY')&(inst.segment=='NFO-OPT')) |
    ((inst.name=='SENSEX')&(inst.segment=='BFO-OPT')) |
    ((inst.name=='BANKEX')&(inst.segment=='BFO-OPT'))
    ]

# inst_req = inst[
#     (inst.tradingsymbol.isin(['NIFTY 50'])) | 
#     (inst.tradingsymbol.isin(['NIFTY BANK'])) | 
#     (inst.tradingsymbol.isin(['NIFTY FIN SERVICE'])) | 
#     (inst.tradingsymbol.isin(['NIFTY MID SELECT'])) | 
#     (inst.tradingsymbol.isin(['SENSEX'])) | 

#     ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_n)) | 
#     ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_bn)) |
#     ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_fn)) | 
#     ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_mn)) | 
#     ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_sex)) | 

#     ((inst.name=='NIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_n)) |
#     ((inst.name=='BANKNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_bn)) |
#     ((inst.name=='FINNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_fn)) | 
#     ((inst.name=='MIDCPNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_mn)) |
#     ((inst.name=='SENSEX')&(inst.segment=='BFO-OPT')&(inst.expiry==nearest_weekly_expiry_sex))
#     ]

#----------------------
#######################
inst_vix = inst[inst.tradingsymbol.isin(['INDIA VIX'])]

# NIFTY ----------------------------------------------------------
# if nearest_weekly_expiry_n != datetime.datetime.now().date():
#     inst_N = inst[(inst.tradingsymbol.isin(['NIFTY 50'])) | # Index
#                 ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_n)) | # Futures
#                 ((inst.name=='NIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_n))] # Bank Nifty OC
# else:
inst_N = inst[(inst.tradingsymbol.isin(['NIFTY 50'])) | # Index
            #   (inst.tradingsymbol.isin(['GIFT NIFTY'])) | # Index
            ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_n)) | # Futures
            ((inst.name=='NIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_n)) |
            ((inst.name=='NIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==next_weekly_expiry_n))]
    
token_info_N = {x['instrument_token']:x for x in inst_N.to_dict('records')}

r.set('inst_N', inst_N)
r.set('token_info_N', token_info_N)
print("Nifty Instrument list retrieved & hosted :: ",inst_N.shape)
# tg.ping("Nifty Instrument list retrieved & hosted :: "+str(inst_N.shape))


# BANK NIFTY ----------------------------------------------------------
if nearest_weekly_expiry_bn != datetime.datetime.now().date():
    inst_BN = inst[(inst.tradingsymbol.isin(['NIFTY BANK'])) | # Index
                ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_bn)) | # Futures
                ((inst.name=='BANKNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_bn)) # Bank Nifty OC
    ]
else:
    inst_BN = inst[(inst.tradingsymbol.isin(['NIFTY BANK'])) | # Index
                ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_bn)) | # Futures
                ((inst.name=='BANKNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_bn)) 
                # ((inst.name=='BANKNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==next_weekly_expiry_bn))
                ]
    
token_info_BN = {x['instrument_token']:x for x in inst_BN.to_dict('records')}

r.set('inst_BN', inst_BN)
r.set('token_info_BN', token_info_BN)
print("Bank Nifty Instrument list retrieved & hosted :: ",inst_BN.shape)
# tg.ping("Bank Nifty Instrument list retrieved & hosted :: "+str(inst_BN.shape))

# FIN NIFTY ----------------------------------------------------------
if nearest_weekly_expiry_fn != datetime.datetime.now().date():
    inst_FN = inst[(inst.tradingsymbol.isin(['NIFTY FIN SERVICE'])) | # Index
                ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_fn))  # Futures
                # ((inst.name=='FINNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_fn)) # Bank Nifty OC
    ]
else:
    inst_FN = inst[(inst.tradingsymbol.isin(['NIFTY FIN SERVICE'])) | # Index
                ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_fn))  # Futures
                # ((inst.name=='FINNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_fn)) 
                # ((inst.name=='FINNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==next_weekly_expiry_fn))
                ]
token_info_FN = {x['instrument_token']:x for x in inst_FN.to_dict('records')}

r.set('inst_FN', inst_FN)
r.set('token_info_FN', token_info_FN)
print("Fin Nifty Instrument list retrieved & hosted :: ",inst_FN.shape)
# tg.ping("Fin Nifty Instrument list retrieved & hosted :: "+str(inst_FN.shape))

# MIDCPNIFTY ----------------------------------------------------------
if nearest_weekly_expiry_mn != datetime.datetime.now().date():
    inst_MN = inst[(inst.tradingsymbol.isin(['NIFTY MID SELECT']))  # Index
                # ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_mn)) | # Futures
                # ((inst.name=='MIDCPNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_mn))
                ] # Bank Nifty OC
else:
    inst_MN = inst[(inst.tradingsymbol.isin(['NIFTY MID SELECT']))  # Index
                # ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==nearest_monthly_expiry_mn)) | # Futures
                # ((inst.name=='MIDCPNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==nearest_weekly_expiry_mn)) |
                # ((inst.name=='MIDCPNIFTY')&(inst.segment=='NFO-OPT')&(inst.expiry==next_weekly_expiry_mn))
                ]
    
token_info_MN = {x['instrument_token']:x for x in inst_MN.to_dict('records')}

r.set('inst_MN', inst_MN)
r.set('token_info_MN', token_info_MN)
print("Midcap Nifty Instrument list retrieved & hosted :: ",inst_MN.shape)
# tg.ping("Midcap Nifty Instrument list retrieved & hosted :: "+str(inst_MN.shape))

# SENSEX ----------------------------------------------------------
# if nearest_weekly_expiry_sex != datetime.datetime.now().date():
#     inst_SS = inst[(inst.tradingsymbol.isin(['SENSEX'])) | # Index
#                 ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_sex)) | # Futures
#                 ((inst.name=='SENSEX')&(inst.segment=='BFO-OPT')&(inst.expiry==nearest_weekly_expiry_sex))] # Bank Nifty OC
# else:
inst_SS = inst[(inst.tradingsymbol.isin(['SENSEX'])) | # Index
            ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_sex)) | # Futures
            ((inst.name=='SENSEX')&(inst.segment=='BFO-OPT')&(inst.expiry==nearest_weekly_expiry_sex)) |
            ((inst.name=='SENSEX')&(inst.segment=='BFO-OPT')&(inst.expiry==next_weekly_expiry_sex))]

token_info_SS = {x['instrument_token']:x for x in inst_SS.to_dict('records')}
#----------------------
r.set('inst_SS', inst_SS)
r.set('token_info_SS', token_info_SS)
# tg.ping("Sensex Instrument list retrieved & hosted :: "+str(inst_SS.shape))
print("Sensex Instrument list retrieved & hosted :: ",inst_SS.shape)

# BANKEX ----------------------------------------------------------
if nearest_weekly_expiry_bankex != datetime.datetime.now().date():
    inst_BK = inst[(inst.tradingsymbol.isin(['BANKEX']))  # Index
                # ((inst.name.isin(['BANKEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_bankex)) | # Futures
                # ((inst.name=='BANKEX')&(inst.segment=='BFO-OPT')&(inst.expiry==nearest_weekly_expiry_bankex))
                ] # Bank Nifty OC
else:
    inst_BK = inst[(inst.tradingsymbol.isin(['BANKEX']))  # Index
                # ((inst.name.isin(['BANKEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_bankex)) | # Futures
                # ((inst.name=='BANKEX')&(inst.segment=='BFO-OPT')&(inst.expiry==nearest_weekly_expiry_bankex)) |
                # ((inst.name=='BANKEX')&(inst.segment=='BFO-OPT')&(inst.expiry==next_weekly_expiry_bankex))
                ]
    
token_info_BK = {x['instrument_token']:x for x in inst_BK.to_dict('records')}

r.set('inst_BK', inst_BK)
r.set('token_info_BK', token_info_BK)
print("Bankex Instrument list retrieved & hosted :: ",inst_BK.shape)
#######################

# It looks like the code snippet you provided is not complete or clear enough to determine what it is
# doing. The text "inst_re" is not a valid Python statement or function. If you can provide more
# context or a complete code snippet, I would be happy to help explain what it is doing.
inst_req = pd.concat([inst_N, inst_BN, inst_SS, inst_MN, inst_FN, inst_vix, inst_BK]).reset_index(drop=True)

print("Required Instrument list retrieved :: ",inst_req.shape)
#----------------------

token_info_req = {x['instrument_token']:x for x in inst_req.to_dict('records')}

r.set('inst_REQ', inst_req)
r.set('token_info_REQ', token_info_req)
print('All required instruments, tokens & symbols are Hosted')

# telegram_msg("Initiating Data Pool Connection")
req_instrument_token = inst_req.instrument_token.tolist()
req_instrument_symbols = inst_req.tradingsymbol.tolist()
r.hset('req_instrument_symbols', str(datetime.datetime.now().date()),  req_instrument_symbols)

token_dict = {y['instrument_token']:{'Symbol': y['tradingsymbol']} for x,y in inst_req.iterrows()}

#################################################################################
inst = r.get('inst_df')

# UPDATING EXPIRIES
for index in ['NIFTY', 'BANKNIFTY', 'FINNIFTY', 'MIDCPNIFTY', 'SENSEX', 'BANKEX']:
    new_expiries = list(inst[inst.name==index].expiry.unique())
    expiries = r.hget('list_of_expiries', index)
    if expiries is None:
        expiries = []
    for e in new_expiries:
        if e not in expiries:
            expiries.append(e)
    
    expiries = [x for x in expiries if type(x) == datetime.date]
    r.hset('list_of_expiries', index, expiries)


# FIRST MONTH FUTURES
first_month_futures = inst[
    ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_n)) | 
    ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_bn)) |
    ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_fn)) | 
    ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_mn)) |
    ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_sex)) |
    ((inst.name.isin(['BANKEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_bankex))
]
r.set('first_month_futures', first_month_futures)
# SECOND MONTH FUTURES
second_month_futures = inst[
    ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_n)) | 
    ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_bn)) |
    ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_fn)) | 
    ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_mn)) 
]
r.set('second_month_futures', second_month_futures)

# # THIRD MONTH FUTURES
# third_month_futures = inst[
#     ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_n)) | 
#     ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_bn)) |
#     ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_fn)) | 
#     ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_mn)) |
#     ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==third_monthly_expiry_sex))
# ]
# r.set('third_month_futures', third_month_futures)

monthly_futures = pd.concat([first_month_futures, second_month_futures])
r.set('monthly_futures', monthly_futures)

fut_inst = inst[
                ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')) | 
                ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')) | 
                ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')) |
                ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')) | 
                ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')) |
                ((inst.name.isin(['BANKEX']))&(inst.segment=='BFO-FUT'))
            ]
r.set('fut_inst', fut_inst)


zerodhaTOexchange = {int(x['instrument_token']):int(x['exchange_token']) for x in inst_req.to_dict('records')}
exchangeTOzerodha = {int(x['exchange_token']): int(x['instrument_token']) for x in inst_req.to_dict('records')}
zerodhaTOsymbol = {int(x['instrument_token']):x['symbol'] for x in inst_req.to_dict('records')}
symbolTOzerodha = {x['symbol']:int(x['instrument_token']) for x in inst_req.to_dict('records')}
exchangeTOsymbol = {int(x['exchange_token']):x['symbol'] for x in inst_req.to_dict('records')}
symbolTOexchange = {x['symbol']:int(x['exchange_token']) for x in inst_req.to_dict('records')}
r.set('zerodhaTOexchange', zerodhaTOexchange)
r.set('exchangeTOzerodha', exchangeTOzerodha)
r.set('zerodhaTOsymbol', zerodhaTOsymbol)
r.set('symbolTOzerodha', symbolTOzerodha)
r.set('exchangeTOsymbol', exchangeTOsymbol)
r.set('symbolTOexchange', symbolTOexchange)

zerodhaTOstrike = {int(x['instrument_token']):int(x['strike']) for x in inst_req.to_dict('records')}
zerodhaTOexpiry = {int(x['instrument_token']) : str(x['expiry']).replace('-', '')[2:] for x in inst_req.to_dict('records')}
# print(zerodhaTOexpiry)

#################################################################################

subscribed_tokens = pd.concat([inst_SS, inst_BK, inst_FN, inst_N, inst_BN, inst_MN, inst_vix ]).instrument_token.tolist()

if datetime.datetime.now().time() > market_close_time:
    print("Market Closed.")
    # tg.ping("Market Closed.")
    # break
    # continue
###################### WEB SOCKET CONNECTION ######################
kws = KiteTicker(login_credentials['api_key'], login_credentials['access_token'])
# kws = login_credentials['kws']

if os.path.exists(defs.TICK_PATH + f'{datetime.datetime.now().date()}') == False:
    os.makedirs(defs.TICK_PATH + f'{datetime.datetime.now().date()}')
# candles_1 = {}

# EventQ = multiprocessing.Queue()
EventQ = queue.Queue()

def on_ticks(ws, ticks):
    # tick = TickEvent(ticks)
    # r.lpush('ZERODHA_TICKS', ticks)
    
    # print(f"{datetime.datetime.fromtimestamp(time.time()).strftime('%H:%M:%S')}, len : {len(ticks)}",sep='',end="\r",flush=True)
    # print(ticks)
    EventQ.put(ticks)

    # with gzip.open(defs.TICK_PATH + f"{datetime.datetime.now().date()}/{datetime.datetime.now()}.pkl.gz", 'wb') as file:
    #     pickle.dump(ticks, file)

def on_close(ws, close_status_code, close_msg):
    print(f"WebSocket closed with status code {close_status_code} and message: {close_msg}")
    # if close_status_code == 1006:
    #     tg.ping(f"WebSocket closed with status code {close_status_code} and message: {close_msg}")
    #     print('WebSocket closed. Reconnecting...')
    #     ws.on_connect(threaded=True)


def on_connect(ws, response):
    instruments = subscribed_tokens
    ws.subscribe(instruments)
    ws.set_mode(ws.MODE_FULL, instruments)

kws.on_ticks = on_ticks
kws.on_connect = on_connect
kws.on_close = on_close
time_lag = []

try:
    kws.connect(threaded=True)
    print('WEB SOCKET CONNECTED.')
except Exception as e :
    print(datetime.datetime.now())
    print(f'Error connecting to websocket : {e}')
    # tg.ping(f'ERROR IN WEBSOCKET CONNECTION : {e}')

def resample_ticks():
    last_minute = None
    last_update_time = datetime.datetime.now()
    all_ts = []

    while True:
        system_timestamp = datetime.datetime.now()
        
        if last_update_time - system_timestamp > datetime.timedelta(minutes=1):
            print(f"Last update time: {last_update_time}, System timestamp: {system_timestamp}")
            logging.info(f'RESTARTING WEB SOCKET, no update since {last_update_time}')
            break

        try:
            event = EventQ.get(False)
        except queue.Empty:
            pass
            if datetime.datetime.now().time() > market_close_time : break
        else:
            # print(event)
            last_update_time = system_timestamp
            r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}", pickle.dumps(system_timestamp))
            all_ts = []
            ltps = []
            exps = []
            symbols = []
            strikes = []
            ltts = []
            timestamps = []
            flags = []
            spot_ltp = []
            ttes = []
            risk_rates = []
            opens = []
            highs= []
            lows = []
            volumes = []
            ois = []
            
            for tick in event:
                try:
                    instrument_token = tick["instrument_token"]
                    instrument = zerodhaTOsymbol[instrument_token]

                    ltt = tick["exchange_timestamp"]
                    all_ts.append(ltt)
                    
                    ltt_min_1 = datetime.datetime(ltt.year, ltt.month, ltt.day, ltt.hour, ltt.minute)
                    ltt_min_2 = ltt_min_1 - datetime.timedelta(minutes=1)

                    # UPDATING LTP PRICE
                    r.set(f'ltp.{instrument}', tick["last_price"])
                    ltp_dict[instrument] = tick["last_price"]

                    if ltt_min_1.time() < datetime.time(9, 15) and instrument != 'GIFTNIFTYSPOT' :
                        if ltt_min_1.time() >= datetime.time(9, 8) : 
                            continue
                        else : 
                            ltt_min_1 = datetime.datetime(ltt.year, ltt.month, ltt.day, 9, 7)
                        # elif ltt_min_1.time() >= datetime.time(9, 10) and ('SENSEX' in instrument or 'BANKEX' in instrument) : 
                        #     continue
                        # elif 'SENSEX' in instrument or 'BANKEX' in instrument : 
                        #     ltt_min_1 = datetime.datetime(ltt.year, ltt.month, ltt.day, 9, 9)
                        # else : 
                        #     continue

                    ltt_min_1_str = str(ltt_min_1)
                    ltt_min_2_str = str(ltt_min_2)
                    
                    if datetime.datetime.now().time() > datetime.time(15, 30) and instrument != 'GIFTNIFTYSPOT' :
                        continue

                    if ((ltt.weekday() in [5, 6] and ltt.date() != datetime.date(2026, 2, 1)) or ltt.date() in holidays) and instrument != 'GIFTNIFTYSPOT' :
                        continue
                    
                    print(f'{ltt.time()} {instrument} ', sep='', end='\r', flush=True)

                    ### Forming 1 Min Candles...
                    if instrument in candles_1:
                        if ltt_min_1_str in candles_1[instrument]:
                            candles_1[instrument][ltt_min_1_str]["h"] = max(candles_1[instrument][ltt_min_1_str]["h"], tick["last_price"])  # 1
                            candles_1[instrument][ltt_min_1_str]["l"] = min(candles_1[instrument][ltt_min_1_str]["l"], tick["last_price"])  # 2
                            candles_1[instrument][ltt_min_1_str]["c"] = tick["last_price"]  # 3
                            if tick["tradable"]: # for F & O 
                                candles_1[instrument][ltt_min_1_str]["v"] = tick["volume_traded"]
                                candles_1[instrument][ltt_min_1_str]["oi"] = tick['oi']
                                # candles_1[instrument][ltt_min_1_str]["atp"] = tick['average_traded_price']
                                if ltt_min_2 in candles_1[instrument]:
                                    candles_1[instrument][ltt_min_1_str]["v"] = tick["volume_traded"] - candles_1[instrument][ltt_min_2]["v"]  # 3.5
                            else:
                                candles_1[instrument][ltt_min_1_str]["v"] = 0
                                candles_1[instrument][ltt_min_1_str]["oi"] = 0
                                # candles_1[instrument][ltt_min_1_str]["atp"] = 0
                        else:
                            
                            if ltt_min_2_str in candles_1[instrument]:
                                candles_1[instrument].pop(ltt_min_2_str)
                            
                            candles_1[instrument][ltt_min_1_str] = {}
                            candles_1[instrument][ltt_min_1_str]["h"] = copy(tick["last_price"])  # 8
                            candles_1[instrument][ltt_min_1_str]["l"] = copy(tick["last_price"])
                            candles_1[instrument][ltt_min_1_str]["o"] = copy(tick["last_price"])
                            candles_1[instrument][ltt_min_1_str]["c"] = copy(tick["last_price"])
                            candles_1[instrument][ltt_min_1_str]["v"] = 0
                            candles_1[instrument][ltt_min_1_str]["oi"] = 0          
                            candles_1[instrument][ltt_min_1_str]['timestamp'] = ltt_min_1_str                  
                            # candles_1[instrument][ltt_min_1]["atp"] = 0
                            # candles_1[instrument][ltt_min_1]["system_timestamp"] = copy(system_timestamp)
                            time_lag.append((system_timestamp - ltt).total_seconds())

                        # PUBLISH INDIVIDUAL CANDLES AS TICKS 
                        if 'SPOT' in instrument or '-I' in instrument or 'VIX' in instrument:
                            # try:
                            r.hset(f'l.tick_{str(ltt_min_1_str)}', instrument, json.dumps(candles_1[instrument][ltt_min_1_str]))
                            r.hset(f'l.{instrument}', str(ltt_min_1_str), json.dumps(candles_1[instrument][ltt_min_1_str]))
                            # except:
                            #     # r.delete(f'l.tick_{str(ltt_min_1)}')
                            #     # r.delete(f'l.{instrument}')
                            #     pass

                        if tick["tradable"]: # for F & O 
                            if instrument.endswith('CE') or instrument.endswith('PE'):        
                                strike = zerodhaTOstrike[instrument_token]
                                exp = zerodhaTOexpiry[instrument_token]
                                underlying = get_underlying(instrument)
                                spot_price = ltp_dict[f'{underlying}SPOT']
                                tte = get_time_to_expiry(ltt, exp)
                                ### STORING DATA FOR GREEKS CALCULATION
                                risk_rates.append(0.1)
                                symbols.append(instrument)
                                strikes.append(strike)
                                exps.append(exp)
                                ltts.append(ltt)
                                timestamps.append(str(ltt_min_1_str))
                                ltps.append(tick["last_price"])
                                spot_ltp.append(spot_price)
                                ttes.append(tte)
                                if instrument.endswith('CE') : flag = 'c'
                                elif instrument.endswith('PE') : flag = 'p'
                                flags.append(flag)
                                ois.append(tick['oi'])
                                opens.append(candles_1[instrument][ltt_min_1_str]["o"])
                                highs.append(candles_1[instrument][ltt_min_1_str]["h"])
                                lows.append(candles_1[instrument][ltt_min_1_str]["l"])
                                volumes.append(candles_1[instrument][ltt_min_1_str]["v"])       
                    else:
                        candles_1[instrument]={}
                        candles_1[instrument][ltt_min_1_str] = {}
                        candles_1[instrument][ltt_min_1_str]["h"] = copy(tick["last_price"])  # 8
                        candles_1[instrument][ltt_min_1_str]["l"] = copy(tick["last_price"])
                        candles_1[instrument][ltt_min_1_str]["o"] = copy(tick["last_price"])
                        candles_1[instrument][ltt_min_1_str]["c"] = copy(tick["last_price"])
                        candles_1[instrument][ltt_min_1_str]['timestamp'] = ltt_min_1_str
                        candles_1[instrument][ltt_min_1_str]["v"] = 0
                        candles_1[instrument][ltt_min_1_str]["oi"] = 0       

                    last_tick_dict[instrument] = candles_1[instrument][ltt_min_1_str]

                except Exception as e:                    
                    logging.error(f'Error in Resampler: {e}, {tick}')
                    traceback.print_exc()  # Print traceback to console
                    print('RESAMPLER ERROR :: ', e)
                    r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}", pickle.dumps(f'ERROR - {e} {system_timestamp}'))

            # print('step 1', datetime.datetime.now())

            if system_timestamp.time() > datetime.time(15, 30) or system_timestamp.time() < datetime.time(9, 15):
                # print('Market Closed.')
                # tg.ping("Market Closed.")
                continue

            ### NEAREST STRADDLE CANDLES
            for index in ['NIFTY', 'SENSEX', 'BANKNIFTY' ]: # 'MIDCPNIFTY', 'BANKEX', 'BANKNIFTY', 'FINNIFTY'
                index_atm = round(ltp_dict[f'{index}SPOT']/strike_diff_dict[index])*strike_diff_dict[index]
                index_rolling_std = ltp_dict[f'{index}{nearest_expiries_dict[index]}{index_atm}CE'] + ltp_dict[f'{index}{nearest_expiries_dict[index]}{index_atm}PE']
                if f'{index}STRADDLE' in candles_1:
                    if ltt_min_1_str in candles_1[f'{index}STRADDLE']:
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['h'] = max(candles_1[f'{index}STRADDLE'][ltt_min_1_str]['h'], index_rolling_std)
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['l'] = min(candles_1[f'{index}STRADDLE'][ltt_min_1_str]['l'], index_rolling_std)
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['c'] = index_rolling_std
                    else:
                        
                        if ltt_min_2_str in candles_1[f'{index}STRADDLE']:
                                candles_1[f'{index}STRADDLE'].pop(ltt_min_2_str)
                            
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str] = {}
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['h'] = index_rolling_std
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['l'] = index_rolling_std
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['o'] = index_rolling_std
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['c'] = index_rolling_std
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['v'] = 0
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['oi'] = 0
                        candles_1[f'{index}STRADDLE'][ltt_min_1_str]['timestamp'] = ltt_min_1_str
                else:
                    candles_1[f'{index}STRADDLE'] = {}
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str] = {}
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str]['h'] = index_rolling_std
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str]['l'] = index_rolling_std
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str]['o'] = index_rolling_std
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str]['c'] = index_rolling_std
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str]['v'] = 0
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str]['oi'] = 0
                    candles_1[f'{index}STRADDLE'][ltt_min_1_str]['timestamp'] = ltt_min_1_str
                r.hset(f'l.tick_{str(ltt_min_1_str)}', f'{index}STRADDLE', json.dumps(candles_1[f'{index}STRADDLE'][ltt_min_1_str]))
                r.hset(f'l.{index}STRADDLE', str(ltt_min_1_str), json.dumps(candles_1[f'{index}STRADDLE'][ltt_min_1_str]))

                exp = nearest_expiries_dict[index]
                tte = get_time_to_expiry(ltt, exp)
                # STORING DATA FOR GREEKS CALCULATION
                for op in ['CE', 'PE']:
                    risk_rates.append(0.1)
                    symbols.append(f'{index}STRADDLE{op}')
                    strikes.append(index_atm)
                    exps.append(exp)
                    ltts.append(ltt)
                    timestamps.append(str(ltt_min_1_str))
                    ltps.append(index_rolling_std/2)
                    spot_ltp.append(ltp_dict[f'{index}SPOT'])
                    ttes.append(tte)
                    if op == 'CE' : flags.append('c')
                    elif op == 'PE' : flags.append('p')
                    ois.append(0)
                    opens.append(candles_1[f'{index}STRADDLE'][ltt_min_1_str]["o"]/2)
                    highs.append(candles_1[f'{index}STRADDLE'][ltt_min_1_str]["h"]/2)
                    lows.append(candles_1[f'{index}STRADDLE'][ltt_min_1_str]["l"]/2)
                    volumes.append(candles_1[f'{index}STRADDLE'][ltt_min_1_str]["v"])

            # ### NEXT NEAREST STRADDLE CANDLES
            for index in ['NIFTY', 'SENSEX']: # 'MIDCPNIFTY', 'BANKEX'
                index_atm = round(ltp_dict[f'{index}SPOT']/strike_diff_dict[index])*strike_diff_dict[index]
                index_rolling_std = ltp_dict[f'{index}{next_nearest_expiries_dict[index]}{index_atm}CE'] + ltp_dict[f'{index}{next_nearest_expiries_dict[index]}{index_atm}PE']
                if f'{index}NSTRADDLE' in candles_1:
                    if ltt_min_1_str in candles_1[f'{index}NSTRADDLE']:
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['h'] = max(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['h'], index_rolling_std)
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['l'] = min(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['l'], index_rolling_std)
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['c'] = index_rolling_std
                    else:
                        
                        if ltt_min_2_str in candles_1[f'{index}NSTRADDLE']:
                                candles_1[f'{index}NSTRADDLE'].pop(ltt_min_2_str)
                            
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str] = {}
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['h'] = index_rolling_std
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['l'] = index_rolling_std
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['o'] = index_rolling_std
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['c'] = index_rolling_std
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['v'] = 0
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['oi'] = 0
                        candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['timestamp'] = ltt_min_1_str
                else:
                    candles_1[f'{index}NSTRADDLE'] = {}
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str] = {}
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['h'] = index_rolling_std
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['l'] = index_rolling_std
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['o'] = index_rolling_std
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['c'] = index_rolling_std
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['v'] = 0
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['oi'] = 0
                    candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]['timestamp'] = ltt_min_1_str
                r.hset(f'l.tick_{str(ltt_min_1_str)}', f'{index}NSTRADDLE', json.dumps(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]))
                r.hset(f'l.{index}NSTRADDLE', str(ltt_min_1_str), json.dumps(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]))

                exp = next_nearest_expiries_dict[index]
                tte = get_time_to_expiry(ltt, exp)
                # STORING DATA FOR GREEKS CALCULATION
                for op in ['CE', 'PE']:
                    risk_rates.append(0.1)
                    symbols.append(f'{index}NSTRADDLE{op}')
                    strikes.append(index_atm)
                    exps.append(exp)
                    ltts.append(ltt)
                    timestamps.append(str(ltt_min_1_str))
                    ltps.append(index_rolling_std/2)
                    spot_ltp.append(ltp_dict[f'{index}SPOT'])
                    ttes.append(tte)
                    if op == 'CE' : flags.append('c')
                    elif op == 'PE' : flags.append('p')
                    ois.append(0)
                    opens.append(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]["o"]/2)
                    highs.append(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]["h"]/2)
                    lows.append(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]["l"]/2)
                    volumes.append(candles_1[f'{index}NSTRADDLE'][ltt_min_1_str]["v"])

            # print('step 2', datetime.datetime.now())

            ### COMPUTE GREEKS
            opt_df = pl.DataFrame(
                data = {
                    'timestamp': timestamps,
                    'symbol': symbols,
                    'o': opens,
                    'h': highs,
                    'l': lows,
                    'c': ltps,
                    'v': volumes,
                    'oi': ois,
                    'strike': strikes,
                    'expiry': exps,
                    'spot_price': spot_ltp,
                    'flag': flags,
                    'tte': ttes,
                    'r': risk_rates
                },
                schema = {
                    'timestamp': pl.String,
                    'symbol': pl.String,
                    'o': pl.Float64,
                    'h': pl.Float64,
                    'l': pl.Float64,
                    'c': pl.Float64,
                    'v': pl.Int64,
                    'oi': pl.Int64,
                    'strike': pl.Int64,
                    'expiry': pl.String,
                    'c': pl.Float64,
                    'spot_price': pl.Float64,
                    'flag': pl.String,
                    'tte': pl.Float64,
                    'r': pl.Float64
                }
            )

            iv = py_vollib_vectorized.implied_volatility.vectorized_implied_volatility(price=ltps ,S=spot_ltp, K=strikes, t=ttes, r=risk_rates, flag=flags, on_error='ignore')
            iv = pl.DataFrame(iv)
            iv = iv.select(pl.all().round(4))
            final_data = pl.concat([opt_df, iv], how='horizontal')
            greeks_data  = price_dataframe(final_data.to_pandas(), flag_col='flag', underlying_price_col='spot_price', strike_col='strike', annualized_tte_col='tte', riskfree_rate_col="r", sigma_col='IV')
            greeks_data = greeks_data.round(3)
            greeks_data = pl.DataFrame(greeks_data)
            greeks_df = pl.concat([final_data, greeks_data], how='horizontal')
            greeks_df = greeks_df.select([
                'timestamp', 'symbol', 'o', 'h', 'l', 'c', 'v', 'oi', 'IV', 'delta', 'gamma', 'theta', 'vega', 'rho'
            ])
            greeks_dict = greeks_df.to_dicts()
            # r.hmset(f'l.tick_{ltt_min_1_str}', {x['symbol'] : json.dumps(x) for x in greeks_dict})
            for x in greeks_dict : pipeline.hset(f'l.tick_{x["timestamp"]}', str(x['symbol']), json.dumps(x))
            for x in greeks_dict : pipeline.hset(f'l.{x["symbol"]}', str(x['timestamp']), json.dumps(x))
            pipeline.execute()
            # print('step 3', datetime.datetime.now())
            
            # print(greeks_df)
        
        if datetime.datetime.now().time() > datetime.time(9, 15) and datetime.datetime.now().time() < datetime.time(15, 30):

            # r.set('last_tick_dict', last_tick_dict)
            
            # PUBLISH DEPTH
            # try:
            #     r.mset({f"depth.{zerodhaTOsymbol[tick['instrument_token']]}": tick['depth'] for tick in event if 'depth' in tick.keys()})
            # except Exception as e:
            #     pass
                # print('DEPTH ERROR :: ', e)
                # traceback.print_exc()  
                
            # PUBLISH EVENT
            if len(all_ts) != 0:
                latest_ts = max(all_ts)
                ts = datetime.datetime(latest_ts.year, latest_ts.month, latest_ts.day, latest_ts.hour, latest_ts.minute)

                if last_minute is None:
                    last_minute = latest_ts.minute

                elif last_minute != latest_ts.minute:
                    completed_min = ts - datetime.timedelta(minutes=1)
                    if completed_min.time() >= datetime.time(9, 15):
                        r.set('last_timestamp', ltt_min_1_str)
                        r.lpush('EVENTS', {'timestamp': completed_min, 'bar_complete': True})
                        # socket.send_json({'timestamp': completed_min, 'bar_complete': True})
                    last_minute = latest_ts.minute
                else:
                    # r.lpush('EVENTS', {'timestamp': ts, 'bar_complete': False})
                    pass
            else:
                pass
                # print('NO DATA')
        # r.set('candle_init_lag7', time_lag)
        
                                    


if __name__ == "__main__":

    active_dates = r.lrange('active_dates', 0, -1)

    if str(datetime.datetime.now().date()) not in active_dates:
        r.lpush('active_dates', datetime.datetime.now().date())

    candles_1 = {}
    candles = {}
    ltp_dict = {}
    last_tick_dict = {}
    straddle_candles = {}
    current_candle_ticks = []
    mega_df = []
    # opt_data = pl.DataFrame()

    last_minute = None
    load_prev_candles = True
    candles_lock = threading.Lock()

    if load_prev_candles:
        with ThreadPoolExecutor() as executor:
            futures = [executor.submit(load_instrument, i) for i in subscribed_tokens]

    resample_ticks()
                                


    
    