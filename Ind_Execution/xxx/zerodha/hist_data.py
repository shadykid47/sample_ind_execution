print("#####------------------------------#####")
print("STARTING NEW DB UPDATE")
print("#####------------------------------#####")
from kiteconnect import KiteConnect
import logging, numpy as np
from kiteconnect import KiteTicker
import time, datetime, os, gzip
import pandas as pd, polars as pl
import pickle, random, json
import xxx.definitions as defs
from copy import copy
# import queue, multiprocessing, threading
# from multiprocessing import Process
# from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
# from itertools import repeat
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
from xxx.live_ems import EventInterface
from xxx.live_ems import strike_diff_dict 
import arcticdb as adb
import arcticdb_ext
import py_vollib_vectorized
from py_vollib_vectorized import price_dataframe

tg = Comms()
ei = EventInterface()
# print(sys.path)
logging.basicConfig(filename='logs/zerodha_hist_db_update.log', level=logging.DEBUG, format='%(asctime)s - %(message)s')
# -----------------------

# logging.basicConfig(level=logging.ERROR)


ARCTIC_DB_URI = "lmdb:///root/arctic_database"

arctic = adb.Arctic(ARCTIC_DB_URI)
lib = arctic.get_library('instruments', create_if_missing=True)


r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')
pipeline = r.pipeline()


pid = os.getpid()
r.set('ws_pid', pid)

marketSQOffLimit = datetime.time(15, 21, 0)
marketStartTime = datetime.time(9, 15)

# account_info =[{'USER_ID': 'WU6872', 'PASS': 'ZerodhaRocks$$1', 'pin': 'XSJ2QG6OW6NR6K3SYZKWSSJY55IJAWJ4',
#                 'api_key': 'pbpqygj7xsjhfgfy', 'api_secret': 'yh7mhnxej1xhazhlgvpt7pz63vmzyq4k'}]

account_info =[{'USER_ID': 'VNW346', 'PASS': 'MILLION$5758', 'pin': 'HXIMRE2LPR5GHOM3FZGEH72ZFIWANBCX',
                'api_key': '1t06i7x4klkzq57w', 'api_secret': '84vnmtckyohy2m1c55wcgdixour72u1e'}]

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
    r.set('hist_login_credentials', login_credentials)
    print('Login credentials Hosted Successfully')
    # print(login_credentials['kite'].profile())
    # print("###########################################################")
    print('Fetching all instrument list')
    instrument_id = kite.instruments()
    inst = pd.DataFrame(instrument_id)

    # file_path = defs.INST_PATH + str(datetime.datetime.now().date()).replace('-', '') + '_inst.pkl.gz'
    # with gzip.open(file_path, 'wb') as file:
    #     pickle.dump(inst, file)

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
        tg.ping('Request token generated Successfully')
        print("Request token generated Successfully")
        return request_token
    
    except KeyboardInterrupt:
        print("Keyboard Interrupt")
        driver.quit()
    
    except Exception as e:
        print(datetime.datetime.now())
        print(f'Error in get_request_token : {e}')
        tg.ping(f'Error in get_request_token : {e}')
        driver.quit()
        return None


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


def get_underlying(symbol):
    if symbol.startswith('NIFTY') : return 'NIFTY'
    elif symbol.startswith('BANKNIFTY') : return 'BANKNIFTY'
    elif symbol.startswith('FINNIFTY') : return 'FINNIFTY'
    elif symbol.startswith('MIDCPNIFTY') : return 'MIDCPNIFTY'
    elif symbol.startswith('SENSEX') : return 'SENSEX'
    elif symbol.startswith('BANKEX') : return 'BANKEX'

def get_time_to_expiry(row):
    timestamp = row['timestamp']
    date_string = row['expiry']
    symbol_expiry_date = datetime.datetime.strptime(date_string, "%y%m%d")
    expiry_timestamp = datetime.datetime.combine(symbol_expiry_date, datetime.time(15,30))
    seconds_left = (expiry_timestamp - pd.to_datetime(timestamp)).total_seconds()
    annulazied = seconds_left/21772800
    return annulazied

def get_spot_price(row):
    underlying = get_underlying(row['symbol'])
    spot_price = ei.get_tick(row['timestamp'], f'{underlying}SPOT')['c']
    return spot_price




login = False

# while True:
#     decision = market_hours()
#     if decision=='OPEN':
#         print('##### MARKET CLOSED :: Updating DB .')
#         tg.ping('MARKET CLOSED :: Updating DB .')
#         break
#     get_up_time=datetime.datetime.fromtimestamp(decision+time.time()).strftime('%H:%M:%S %A, %d-%b-%Y')
#     print('Login Credentials will be updated again @ ',get_up_time)
#     tg.ping('MARKET CLOSED :: Zerodha Login Credentials will be updated again @ '+ get_up_time)
#     time.sleep(decision)

print('Starting Zerodha Historical Data Update'.upper())

login_data = r.get('hist_login_credentials')

if login_data is not None and not login :
    last_update_time = login_data['update_time']
    # try:
    if last_update_time < datetime.datetime.now() - datetime.timedelta(hours=7) :
        print('Refreshing Kite Session')
        login_and_host(get_request_token(AC))
        
else:
    login_and_host(get_request_token(AC))

print('Kite Session loaded'.upper())

login_credentials = r.get('hist_login_credentials')
kite = login_credentials['kite']
inst = r.get('inst_df')


    #----------------------
nearest_monthly_expiry_n = min([d for d in list(set(inst[(inst['tradingsymbol'].str.contains('FUT')) & (inst['name']=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_monthly_expiry_fn = min([d for d in list(set(inst[(inst['tradingsymbol'].str.contains('FUT')) & (inst['name']=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_monthly_expiry_bn = min([d for d in list(set(inst[(inst['tradingsymbol'].str.contains('FUT')) & (inst['name']=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_monthly_expiry_mn = min([d for d in list(set(inst[(inst['tradingsymbol'].str.contains('FUT')) & (inst['name']=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])

nearest_weekly_expiry_n = min([d for d in list(set(inst[(inst['name']=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_bn = min([d for d in list(set(inst[(inst['name']=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_fn = min([d for d in list(set(inst[(inst['name']=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_mn = min([d for d in list(set(inst[(inst['name']=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])


first_monthly_expiry_n = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_n = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='NIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_n])

first_monthly_expiry_fn = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_fn = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='FINNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_fn])

first_monthly_expiry_bn = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_bn = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='BANKNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_bn])

first_monthly_expiry_mn = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
second_monthly_expiry_mn = min([d for d in list(set(inst[(inst['segment'] == 'NFO-FUT') & (inst['name']=='MIDCPNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_mn])

sensex_expiries = [d for d in list(set(inst[(inst['segment'] == 'BFO-FUT') & (inst['name']=='SENSEX')]['expiry'].tolist())) if d>=datetime.datetime.now().date()]

lowest_month = min(sensex_expiries).month
first_monthly_expiry_sex = max([x for x in sensex_expiries if x.month == lowest_month])

bankex_expiries = [d for d in list(set(inst[(inst['segment'] == 'BFO-FUT') & (inst['name']=='BANKEX')]['expiry'].tolist())) if d>=datetime.datetime.now().date()]

lowest_month = min(bankex_expiries).month
first_monthly_expiry_bankex = max([x for x in bankex_expiries if x.month == lowest_month])


first_monthly_expiry = [first_monthly_expiry_n, first_monthly_expiry_bn, first_monthly_expiry_fn, first_monthly_expiry_mn, first_monthly_expiry_sex, first_monthly_expiry_bankex ]
second_monthly_expiry = [second_monthly_expiry_n, second_monthly_expiry_bn, second_monthly_expiry_fn, second_monthly_expiry_mn]

nearest_weekly_expiry_n = min([d for d in list(set(inst[(inst['name']=='NIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_bn = min([d for d in list(set(inst[(inst['name']=='BANKNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_fn = min([d for d in list(set(inst[(inst['name']=='FINNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_mn = min([d for d in list(set(inst[(inst['name']=='MIDCPNIFTY')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_sex = min([d for d in list(set(inst[(inst['name']=='SENSEX')&(inst['segment']=='BFO-OPT')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])
nearest_weekly_expiry_bankex = min([d for d in list(set(inst[(inst['name']=='BANKEX')&(inst['segment']=='BFO-OPT')]['expiry'].tolist())) if d>=datetime.datetime.now().date()])

next_weekly_expiry_n = min([d for d in list(set(inst[(inst['name']=='NIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_n])
next_weekly_expiry_bn = min([d for d in list(set(inst[(inst['name']=='BANKNIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_bn])
next_weekly_expiry_fn = min([d for d in list(set(inst[(inst['name']=='FINNIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_fn])
next_weekly_expiry_mn = min([d for d in list(set(inst[(inst['name']=='MIDCPNIFTY')]['expiry'].tolist())) if d>nearest_weekly_expiry_mn])
next_weekly_expiry_sex = min([d for d in list(set(inst[(inst['name']=='SENSEX')&(inst['segment']=='BFO-OPT')]['expiry'].tolist())) if d>nearest_weekly_expiry_sex])
next_weekly_expiry_bankex = min([d for d in list(set(inst[(inst['name']=='BANKEX')&(inst['segment']=='BFO-OPT')]['expiry'].tolist())) if d>nearest_weekly_expiry_sex])


inst['symbol'] = inst.apply(convert_symbol_lite, axis=1) 

#######################
inst_vix = inst[inst['tradingsymbol'].isin(['INDIA VIX'])]

indexes = inst[
    (inst['tradingsymbol'].isin(['NIFTY 50'])) | # Index
    (inst['tradingsymbol'].isin(['GIFT NIFTY'])) | # Index
    (inst['tradingsymbol'].isin(['NIFTY BANK'])) | # Index
    (inst['tradingsymbol'].isin(['NIFTY FIN SERVICE'])) | # Index
    (inst['tradingsymbol'].isin(['NIFTY MID SELECT'])) | # Index
    (inst['tradingsymbol'].isin(['SENSEX'])) | # Index
    (inst['tradingsymbol'].isin(['BANKEX'])) | # Index
    (inst['tradingsymbol'].isin(['INDIA VIX'])) # Index
]

options1 = inst[

    ((inst['name'].isin(['NIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_n)) | # Futures
    ((inst['name']=='NIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_n)) |
    # ((inst['name']=='NIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_n))

    ((inst['name'].isin(['BANKNIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_bn)) | # Futures
    ((inst['name']=='BANKNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_bn)) |
    # ((inst['name']=='BANKNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_bn)) |

    # ((inst['name'].isin(['FINNIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_fn)) | # Futures
    # ((inst['name']=='FINNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_fn)) |
    # ((inst['name']=='FINNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_fn)) |

    # ((inst['name'].isin(['MIDCPNIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_mn)) | # Futures
    # ((inst['name']=='MIDCPNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_mn)) |
    # ((inst['name']=='MIDCPNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_mn)) |

    ((inst['name'].isin(['SENSEX']))&(inst['segment']=='BFO-FUT')&(inst['expiry']==first_monthly_expiry_sex)) | # Futures
    ((inst['name']=='SENSEX')&(inst['segment']=='BFO-OPT')&(inst['expiry']==nearest_weekly_expiry_sex)) 
    # ((inst['name']=='SENSEX')&(inst['segment']=='BFO-OPT')&(inst['expiry']==next_weekly_expiry_sex))

    # ((inst['name'].isin(['BANKEX']))&(inst['segment']=='BFO-FUT')&(inst['expiry']==first_monthly_expiry_bankex)) | # Futures
    # ((inst['name']=='BANKEX')&(inst['segment']=='BFO-OPT')&(inst['expiry']==nearest_weekly_expiry_bankex))
]

print(inst)
options2 = inst[

    # ((inst['name'].isin(['NIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_n)) | # Futures
    # ((inst['name']=='NIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_n)) |
    ((inst['name']=='NIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_n)) |

    # ((inst['name'].isin(['BANKNIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_bn)) | # Futures
    # ((inst['name']=='BANKNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_bn)) |
    ((inst['name']=='BANKNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_bn)) |

    # ((inst['name'].isin(['FINNIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_fn)) | # Futures
    # ((inst['name']=='FINNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_fn)) |
    # ((inst['name']=='FINNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_fn)) |

    # ((inst['name'].isin(['MIDCPNIFTY']))&(inst['segment']=='NFO-FUT')&(inst['expiry']==nearest_monthly_expiry_mn)) | # Futures
    # ((inst['name']=='MIDCPNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==nearest_weekly_expiry_mn)) |
    # ((inst['name']=='MIDCPNIFTY')&(inst['segment']=='NFO-OPT')&(inst['expiry']==next_weekly_expiry_mn)) |

    # ((inst['name'].isin(['SENSEX']))&(inst['segment']=='BFO-FUT')&(inst['expiry']==first_monthly_expiry_sex)) | # Futures
    # ((inst['name']=='SENSEX')&(inst['segment']=='BFO-OPT')&(inst['expiry']==nearest_weekly_expiry_sex)) 
    ((inst['name']=='SENSEX')&(inst['segment']=='BFO-OPT')&(inst['expiry']==next_weekly_expiry_sex))

    # ((inst['name'].isin(['BANKEX']))&(inst['segment']=='BFO-FUT')&(inst['expiry']==first_monthly_expiry_bankex)) | # Futures
    # ((inst['name']=='BANKEX')&(inst['segment']=='BFO-OPT')&(inst['expiry']==nearest_weekly_expiry_bankex))
]


inst_req = pd.concat([indexes, options1, options2]).reset_index(drop=True)


zerodhaTOstrike = {int(x['instrument_token']):int(x['strike']) for x in inst_req.to_dict('records')}
zerodhaTOexpiry = {int(x['instrument_token']) : str(x['expiry']).replace('-', '')[2:] for x in inst_req.to_dict('records')}


today_date = datetime.datetime.now().date()
start_date = datetime.datetime.now().date() - datetime.timedelta(days=59)

for i in indexes.instrument_token:

    symbol = inst_req[inst_req.instrument_token==i].symbol.values[0]
    
    # RANDOM SLEEP TIME FOR LIMITING API CALLS
    time.sleep(np.random.choice([0.25, 0.5, 0.7]))

    data_ = kite.historical_data(i, start_date, today_date, 'minute', oi=True) # , continuous=False
    data = pd.DataFrame(data_)

    # print(data)
    if len(data) != 0:
        print(f"(HISTOICAL API) LOADING SPOT DATA : {(symbol)} : LEN {len(data)} TIME : {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", sep='', end='\r', flush=True)
        data.date = data.date.dt.tz_localize(None)
        data = data.rename(columns={'date':'timestamp', 'open':'o', 'high':'h', 'low':'l', 'close':'c', 'volume':'v'})
        data[['v', 'oi']] = data[['v', 'oi']].astype(float)

        # data['symbol'] = symbol
        try :
            lib.update(symbol, data.set_index('timestamp'), upsert=True)
        except Exception as e:
            print(f'ERROR - {symbol} - {e}')
            traceback.print_exc()
            time.sleep(5)
            lib.write(symbol, data.set_index('timestamp'))
            
        data['timestamp'] = data['timestamp'].astype(str)
        data_dict = data.to_dict(orient='records')

        for x in data_dict : pipeline.hset(f'l.{symbol}', str(x['timestamp']), json.dumps(x))
        for x in data_dict : pipeline.hset(f'l.tick_{x["timestamp"]}', symbol, json.dumps(x))

        pipeline.execute()

print('PRICE UPDATED OF SPOT DATA')

for i in options1.instrument_token:

    symbol = inst_req[inst_req.instrument_token==i].symbol.values[0]

    if symbol.endswith('CE') or symbol.endswith('PE'):
        
    
        # RANDOM SLEEP TIME FOR LIMITING API CALLS
        time.sleep(np.random.choice([0.25]))

        data_ = kite.historical_data(i, start_date, today_date, 'minute', oi=True) # , continuous=False
        df = pd.DataFrame(data_)

        # print(data)
        if len(df) != 0:
            print(f"(HISTOICAL API) LOADING DERIVATIVES DATA : {(symbol)} : LEN {len(df)} TIME : {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", sep='', end='\r', flush=True)
            df.date = df.date.dt.tz_localize(None)
            df = df.rename(columns={'date':'timestamp', 'open':'o', 'high':'h', 'low':'l', 'close':'c', 'volume':'v'})
            df[['v', 'oi']] = df[['v', 'oi']].astype(float)

            strike = zerodhaTOstrike[i]
            exp = zerodhaTOexpiry[i]

            df['strike'] = strike
            df['expiry'] = exp
            df['symbol'] = symbol
            flag = 'c' if 'CE' in symbol else 'p'
            df['flag'] = flag
            df['tte'] = df.apply(get_time_to_expiry, axis=1)
            df['r'] = 0.1
            df['spot_price'] = df.apply(get_spot_price, axis=1)
            iv = py_vollib_vectorized.implied_volatility.vectorized_implied_volatility(
                price=df['c'].to_numpy() ,S=df['spot_price'].to_numpy(), K=df['strike'].to_numpy(), t=df['tte'].to_numpy(), 
                r=df['r'].to_numpy(), flag=df['flag'].to_numpy(), on_error='ignore')
            iv = iv.round(4)
            
            df = pd.concat([df, iv], axis=1).dropna()
            greeks_data  = price_dataframe(df, flag_col='flag', underlying_price_col='spot_price', strike_col='strike', annualized_tte_col='tte', riskfree_rate_col="r", sigma_col='IV')
            greeks_data = greeks_data.round(4)
            final_df = pd.concat([df, greeks_data], axis=1)
            final_df1 = final_df[['timestamp', 'o', 'h', 'l', 'c', 'v', 'oi', 'IV', 'delta', 'gamma', 'theta', 'vega', 'rho']] # 
            
            final_df1 = final_df1.sort_values('timestamp').reset_index(drop=True)
            # lib.update(symbol, final_df1.set_index('timestamp'), upsert=True)
            try :
                lib.update(symbol, final_df1.set_index('timestamp'), upsert=True)
            except arcticdb_ext.version_store.StreamDescriptorMismatch:
                print(f'\nSCHEMA MIGRATION - {symbol} - deleting old data and writing with new schema')
                lib.delete(symbol)
                lib.write(symbol, final_df1.set_index('timestamp'))
            except Exception as e:
                print(f'\nERROR - {symbol} - {e}')
                traceback.print_exc()
                lib.write(symbol, final_df1.set_index('timestamp'))
                
            
            final_df = final_df[['timestamp', 'symbol', 'o', 'h', 'l', 'c', 'v', 'oi', 'IV', 'delta', 'gamma', 'theta', 'vega', 'rho']]
            final_df = final_df.sort_values('timestamp').reset_index(drop=True)
            final_df['timestamp'] = final_df['timestamp'].astype(str)
            data_dict = final_df.to_dict(orient='records')
            
            for x in data_dict : pipeline.hset(f'l.{x["symbol"]}', str(x['timestamp']), json.dumps(x))
            for x in data_dict : pipeline.hset(f'l.tick_{x["timestamp"]}', x['symbol'], json.dumps(x))

            pipeline.execute()

print('PRICE UPDATED OF NIFTY AND SENSEX NEAREST WEEK OPTIONS, UPDATING THE REMAINING OPTIONS')

for i in options2.instrument_token:

    symbol = inst_req[inst_req.instrument_token==i].symbol.values[0]

    if symbol.endswith('CE') or symbol.endswith('PE'):
        
    
        # RANDOM SLEEP TIME FOR LIMITING API CALLS
        time.sleep(np.random.choice([0.25]))

        data_ = kite.historical_data(i, start_date, today_date, 'minute', oi=True) # , continuous=False
        df = pd.DataFrame(data_)

        # print(data)
        if len(df) != 0:
            print(f"(HISTOICAL API) LOADING DERIVATIVES DATA : {(symbol)} : LEN {len(df)} TIME : {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", sep='', end='\r', flush=True)
            df.date = df.date.dt.tz_localize(None)
            df = df.rename(columns={'date':'timestamp', 'open':'o', 'high':'h', 'low':'l', 'close':'c', 'volume':'v'})
            df[['v', 'oi']] = df[['v', 'oi']].astype(float)

            strike = zerodhaTOstrike[i]
            exp = zerodhaTOexpiry[i]

            df['strike'] = strike
            df['expiry'] = exp
            df['symbol'] = symbol
            flag = 'c' if 'CE' in symbol else 'p'
            df['flag'] = flag
            df['tte'] = df.apply(get_time_to_expiry, axis=1)
            df['r'] = 0.1
            df['spot_price'] = df.apply(get_spot_price, axis=1)
            iv = py_vollib_vectorized.implied_volatility.vectorized_implied_volatility(
                price=df['c'].to_numpy() ,S=df['spot_price'].to_numpy(), K=df['strike'].to_numpy(), t=df['tte'].to_numpy(), 
                r=df['r'].to_numpy(), flag=df['flag'].to_numpy(), on_error='ignore')
            iv = iv.round(4)
            
            df = pd.concat([df, iv], axis=1).dropna()
            greeks_data  = price_dataframe(df, flag_col='flag', underlying_price_col='spot_price', strike_col='strike', annualized_tte_col='tte', riskfree_rate_col="r", sigma_col='IV')
            greeks_data = greeks_data.round(4)
            final_df = pd.concat([df, greeks_data], axis=1)
            final_df1 = final_df[['timestamp', 'o', 'h', 'l', 'c', 'v', 'oi', 'IV', 'delta', 'gamma', 'theta', 'vega', 'rho']] # 
            final_df1 = final_df1.sort_values('timestamp').reset_index(drop=True)
            # lib.update(symbol, final_df1.set_index('timestamp'), upsert=True)
            try :
                lib.update(symbol, final_df1.set_index('timestamp'), upsert=True)
            except arcticdb_ext.version_store.StreamDescriptorMismatch:
                print(f'\nSCHEMA MIGRATION - {symbol} - deleting old data and writing with new schema')
                lib.delete(symbol)
                lib.write(symbol, final_df1.set_index('timestamp'))
            except Exception as e:
                print(f'\nERROR - {symbol} - {e}')
                traceback.print_exc()
                lib.write(symbol, final_df1.set_index('timestamp'))
                
            
            final_df = final_df[['timestamp', 'symbol', 'o', 'h', 'l', 'c', 'v', 'oi', 'IV', 'delta', 'gamma', 'theta', 'vega', 'rho']]
            final_df = final_df.sort_values('timestamp').reset_index(drop=True)
            final_df['timestamp'] = final_df['timestamp'].astype(str)
            
            data_dict = final_df.to_dict(orient='records')

            for x in data_dict : pipeline.hset(f'l.{x["symbol"]}', str(x['timestamp']), json.dumps(x))
            for x in data_dict : pipeline.hset(f'l.tick_{x["timestamp"]}', x['symbol'], json.dumps(x))

            pipeline.execute()

print('PRICE UPDATED OF NIFTY AND SENSEX NEXT WEEK OPTIONS')