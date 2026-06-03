print("#####------------------------------#####")
print("DAILY DB UPDATE")
print("#####------------------------------#####")
print("###########################################################")
from kiteconnect import KiteConnect
from kiteconnect import KiteTicker
import requests, json, time, datetime, os, gzip
import pandas as pd, numpy as np
import pickle, direct_redis, random, logging
import xxx.definitions as defs
import math
from xxx.utility import *
from copy import copy
import queue
import os, traceback, sys
import json, glob
from xxx.comms import Comms
from urllib.parse import urlparse, parse_qs
from selenium import webdriver
# from selenium.webdriver import FirefoxOptions, FirefoxService
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.common.by import By
import time, random, pyotp, direct_redis
from concurrent.futures import ThreadPoolExecutor
from webdriver_manager.firefox import GeckoDriverManager
from selenium.webdriver.firefox.firefox_binary import FirefoxBinary

tg = Comms()
r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')
logging.basicConfig(filename='logs/daily_db_update.log', level=logging.DEBUG, format='%(asctime)s - %(message)s')


account_info =[{'USER_ID': 'KL8793', 'PASS': '@Guru108', 'pin': 'EHEZIY6YV5KHL2BE7Y5DDAFJ43OPYXKC',
                'api_key': '8d15lh3maz9irlox', 'api_secret': 'dayfo77s5wvpbc54fwp471ldt85y0xx0'}]

AC = account_info[-1]

def get_request_token(AC):
    try:
        url_ = "https://kite.trade/connect/login?api_key=" + AC['api_key'] + "&v=3"
        
        # options = FirefoxOptions()
        # service = FirefoxService(executable_path='/root/geckodriver')
        # options.add_argument('--headless')

        # # Automatically download and use the latest GeckoDriver
        # driver = webdriver.Firefox(options=options, service=service)

        
        # print("Headless Firefox Initialized")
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
            print("Getting new pin", datetime.datetime.now().time())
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
        print(f'Error in get_request_token : {e}')
        tg.ping(f'Error in get_request_token : {e}')
        driver.quit()
        return None
    
def get_underlying(symbol):
    if symbol.startswith('NIFTY') : return 'NIFTY'
    elif symbol.startswith('BANKNIFTY') : return 'BANKNIFTY'
    elif symbol.startswith('FINNIFTY') : return 'FINNIFTY'
    elif symbol.startswith('MIDCPNIFTY') : return 'MIDCPNIFTY'
    elif symbol.startswith('SENSEX') : return 'SENSEX'

def convert_symbol(symbol):
    # SPOT
    if symbol == 'NIFTY 50':
        return 'NIFTYSPOT'
    elif symbol == 'NIFTY BANK':
        return 'BANKNIFTYSPOT'
    elif symbol == 'NIFTY FIN SERVICE':
        return 'FINNIFTYSPOT'
    elif symbol == 'NIFTY MID SELECT':
        return 'MIDCPNIFTYSPOT'
    elif symbol == 'SENSEX':
        return 'SENSEXSPOT'
    elif symbol == 'INDIA VIX':
        return 'INDIAVIX'

    # FUTURES
    elif 'FUT' in symbol:
        # print('fut symbol ,', symbol)
        # print(first_month_futures.tradingsymbol.values)
        
        if symbol in first_month_futures.tradingsymbol.values:
            underlying = symbol[:-8]
            symbol = underlying + '-I'
        elif symbol in second_month_futures.tradingsymbol.values:
            underlying = symbol[:-8]
            symbol = underlying + '-II'
        # elif symbol in third_month_futures.tradingsymbol.values:
        #     underlying = symbol[:-8]
        #     symbol = underlying + '-III'
        
        # print('fut symbol 2 ,', symbol)
        return symbol
    
    # OPTIONS
    elif symbol.endswith('CE') or symbol.endswith('PE'):
        underlying = get_underlying(symbol)
        fut_strings = fut_inst.tradingsymbol.apply(lambda x : x[-8:-3]).unique()
        month_str = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC']
        fut_strings = [x for x in fut_strings if x[-3:] in month_str]
        try:
            if any(x in symbol for x in fut_strings):
                # Entries in fut_strings are present in symbol
                for fut_string in fut_strings:
                    if fut_string in symbol :
                        # print(symbol, fut_string, underlying)
                        expiry = monthly_futures[(monthly_futures.tradingsymbol.apply(lambda x : x[-8:-3])==fut_string)&(monthly_futures.name==underlying)].expiry.iloc[0].strftime('%y%m%d')
                        symbol = symbol.replace(fut_string, expiry)
                        break
                return symbol
            else:
                expiry = symbol.strip(underlying).strip('CE').strip('PE')[:-5]
                expiry_ = datetime.datetime.strptime(expiry, '%y%m%d').strftime('%y%m%d')
                symbol = symbol.replace(expiry, expiry_)
                return symbol
        except:
            return symbol
    else:
        return symbol
    
def get_instrument(i):
    symbol = all_inst[all_inst.instrument_token==i].tradingsymbol.values[0]
            
    if symbol in no_data_list:
        print(f'SKIPPING : {symbol}', sep='', end='\r', flush=True)
        return

    # print(symbol, 2)

    last_date = last_date_global

    if not os.path.exists(f'../data/zerodha/{folder_str}'):
        os.mkdir(f'../data/zerodha/{folder_str}')
    
    if symbol in [x.split('/')[-1][:-7] for x in glob.glob(f'../data/zerodha/{folder_str}/*')]:
        print(f'SKIPPING : {symbol}', sep='', end='\r', flush=True)
        return

    # print(symbol, 3)
    
    # RANDOM SLEEP TIME FOR LIMITING API CALLS
    time.sleep(np.random.choice([1, 1.5, 2, 2.5, 3]))

    data_ = kite.historical_data(i, last_date, today_date, 'minute', oi=True) # , continuous=False
    data = pd.DataFrame(data_)

    # print(data)
    if len(data) != 0:
        print(f"(HISTOICAL API) LOADING DATA : {convert_symbol(symbol)}, NEW : {len(data)} TIME : {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", sep='', end='\r', flush=True)
        data.date = data.date.dt.tz_localize(None)
        data = data.rename(columns={'date':'timestamp', 'open':'o', 'high':'h', 'low':'l', 'close':'c', 'volume':'v'})
        data = data.sort_values('timestamp').reset_index(drop=True)
        # data.to_pickle(f'../data/zerodha/{folder_str}/{symbol}.pkl')
        with gzip.open(f'../data/zerodha/{folder_str}/{symbol}.pkl.gz', 'wb') as file:
            data.to_pickle(file)

        if update_redis:
            if r.hexists('instrument', convert_symbol(symbol)):
                old_data = r.hget('instrument', convert_symbol(symbol))
            else:
                old_data = pd.DataFrame()
            
            if len(old_data) != 0:
                print(f'(HISTOICAL API) UPDATING REDIS {convert_symbol(symbol)}', sep='', end='\r', flush=True)
                data = pd.concat([old_data, data]).drop_duplicates('timestamp').sort_values('timestamp').reset_index(drop=True)
                r.hset('instrument', convert_symbol(symbol), data)

                for x in data.to_dict('records'):
                    if r.hexists(f"tick_{x['timestamp']}", convert_symbol(symbol)):
                        return
                    r.hset(f"tick_{x['timestamp']}", convert_symbol(symbol), x)
            
    else:
        print(f'NO NEW DATA : {convert_symbol(symbol)}', sep='', end='\r', flush=True)
        no_data_list.append(symbol)
        r.hset('no_data', folder_str, {'update_time':datetime.datetime.now(), 'list':no_data_list})


symbol = None
############## MAIN LOGIC ##############

# update_redis = True
login = False

try:
    wait = sys.argv[1]
    if wait == 'True':
        # print('WAITING TILL MARKET CLOSES')
        wait = True
    else:
        wait = False
except:
    # print('WAITING TILL MARKET CLOSES')
    wait = True

try:
    update_redis = sys.argv[2]
    if update_redis == 'True':
        print('WILL UPDATE REDIS')
        update_redis = True
    else:
        print('WILL NOT UPDATE REDIS')
        update_redis = False
except:
    print('WILL UPDATE REDIS')
    update_redis = True

if r.hexists('daily_db_update', str(datetime.datetime.now().date())) :
    if not r.hget('daily_db_update', str(datetime.datetime.now().date())) :
        wait = False
else:
    wait = False

if datetime.datetime.now().weekday() in [5, 6]:
    wait = True

if datetime.datetime.now().time() < datetime.time(15, 30) and datetime.datetime.now().weekday() not in [5, 6]:
    wait = True

if __name__ == '__main__':
    # WAITING LOGIC
    if wait:
        while True:
            decision = market_hours(open_time=datetime.time(15, 35), close_time=datetime.time(15, 50))
            if decision=='OPEN':
                print('##### MARKET CLOSED :: Updating DB .')
                tg.ping('MARKET CLOSED :: Updating DB .')
                break
            get_up_time=datetime.datetime.fromtimestamp(decision+time.time()).strftime('%H:%M:%S %A, %d-%b-%Y')
            print(f"{sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
            tg.ping(f"{sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
            time.sleep(decision)

    print('Starting Zerodha Historical Data Update'.upper())
    
    try:
        login_data = r.get('hist_login_credentials')

        if login_data is not None and not login :
            last_update_time = login_data['update_time']
            # try:
            if last_update_time < datetime.datetime.now() - datetime.timedelta(hours=1) :
                print('Refreshing Kite Session')
                kite = KiteConnect(api_key=AC['api_key'])
                request_token = get_request_token(AC)
                kite.generate_session(request_token, api_secret=AC['api_secret'])
                r.set('hist_login_credentials', {'kite':kite,'update_time':datetime.datetime.now()})
            else:
                kite = login_data['kite']
            # except:
            #     pass
        else:
            kite = KiteConnect(api_key=AC['api_key'])
            request_token = get_request_token(AC)
            kite.generate_session(request_token, api_secret=AC['api_secret'])
            r.set('hist_login_credentials', {'kite':kite,'update_time':datetime.datetime.now()})

        print('Kite Session loaded'.upper())

        ###################### UPDATE PARAMETERS ######################
        last_date_global = datetime.datetime.now().date() 
        today_date = datetime.datetime.now().date() 
        folder_str = f"{str(today_date).replace('-', '')}" # {last_date}-

        if today_date == datetime.datetime.now().date():
            inst = r.get('inst_df')
        else:
        # if inst is None:
            print('Loading Instruments from pickle file'.upper())
            inst_path = defs.INST_PATH + str(today_date).replace('-', '') + '_inst.pkl.gz'
            inst = pd.read_pickle(inst_path)

        first_monthly_expiry_n = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='NIFTY')]['expiry'].tolist())) if d>=today_date])
        second_monthly_expiry_n = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='NIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_n])
        # third_monthly_expiry_n = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='NIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_n])
        
        first_monthly_expiry_fn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='FINNIFTY')]['expiry'].tolist())) if d>=today_date])
        second_monthly_expiry_fn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='FINNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_fn])
        # third_monthly_expiry_fn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='FINNIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_fn])
        
        first_monthly_expiry_bn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>=today_date])
        second_monthly_expiry_bn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_bn])
        # third_monthly_expiry_bn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_bn])
        
        first_monthly_expiry_mn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>=today_date])
        second_monthly_expiry_mn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>first_monthly_expiry_mn])
        # third_monthly_expiry_mn = min([d for d in list(set(inst[(inst.segment == 'NFO-FUT') & (inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>second_monthly_expiry_mn])

        sensex_expiries = [d for d in list(set(inst[(inst.segment == 'BFO-FUT') & (inst.name=='SENSEX')]['expiry'].tolist())) if d>=today_date]

        lowest_month = min(sensex_expiries).month
        first_monthly_expiry_sex = max([x for x in sensex_expiries if x.month == lowest_month])
        second_month = min([x for x in sensex_expiries if x.month > lowest_month]).month
        second_monthly_expiry_sex = max([x for x in sensex_expiries if x.month == second_month])
        # try:
        #     third_month = min([x for x in sensex_expiries if x.month > second_month]).month
        #     third_monthly_expiry_sex = max([x for x in sensex_expiries if x.month == third_month])
        # except:
        #     print('NOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO')
        #     third_monthly_expiry_sex = datetime.date(1999, 1, 1)
        first_monthly_expiry = [first_monthly_expiry_n, first_monthly_expiry_bn, first_monthly_expiry_fn, first_monthly_expiry_mn, first_monthly_expiry_sex]
        second_monthly_expiry = [second_monthly_expiry_n, second_monthly_expiry_bn, second_monthly_expiry_fn, second_monthly_expiry_mn, second_monthly_expiry_sex]
        # third_monthly_expiry = [third_monthly_expiry_n, third_monthly_expiry_bn, third_monthly_expiry_fn, third_monthly_expiry_mn, third_monthly_expiry_sex]

        nearest_weekly_expiry_n = min([d for d in list(set(inst[(inst.name=='NIFTY')]['expiry'].tolist())) if d>=today_date])
        nearest_weekly_expiry_bn = min([d for d in list(set(inst[(inst.name=='BANKNIFTY')]['expiry'].tolist())) if d>=today_date])
        nearest_weekly_expiry_fn = min([d for d in list(set(inst[(inst.name=='FINNIFTY')]['expiry'].tolist())) if d>=today_date])
        nearest_weekly_expiry_mn = min([d for d in list(set(inst[(inst.name=='MIDCPNIFTY')]['expiry'].tolist())) if d>=today_date])
        nearest_weekly_expiry_sex = min([d for d in list(set(inst[(inst.name=='SENSEX')&(inst.segment=='BFO-OPT')]['expiry'].tolist())) if d>=today_date])

        # FIRST MONTH FUTURES
        first_month_futures = inst[
            ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_n)) | 
            ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_bn)) |
            ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_fn)) | 
            ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==first_monthly_expiry_mn)) |
            ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==first_monthly_expiry_sex))
        ]
        
        # SECOND MONTH FUTURES
        second_month_futures = inst[
            ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_n)) | 
            ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_bn)) |
            ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_fn)) | 
            ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==second_monthly_expiry_mn)) |
            ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==second_monthly_expiry_sex))
        ]

        # THIRD MONTH FUTURES
        # third_month_futures = inst[
        #     ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_n)) | 
        #     ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_bn)) |
        #     ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_fn)) | 
        #     ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')&(inst.expiry==third_monthly_expiry_mn)) |
        #     ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')&(inst.expiry==third_monthly_expiry_sex))
        # ]

        monthly_futures = pd.concat([first_month_futures, second_month_futures])

        all_inst = inst[
                (inst.tradingsymbol.isin(['SENSEX'])) |
                (inst.tradingsymbol.isin(['NIFTY 50'])) | 
                (inst.tradingsymbol.isin(['NIFTY BANK'])) | 
                (inst.tradingsymbol.isin(['NIFTY FIN SERVICE'])) | 
                (inst.tradingsymbol.isin(['NIFTY MID SELECT'])) | 

                ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')) | 
                ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')) | 
                ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')) |
                ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')) | 
                ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')) |

                ((inst.name=='SENSEX')&(inst.segment=='BFO-OPT')) |
                ((inst.name=='NIFTY')&(inst.segment=='NFO-OPT')) |
                ((inst.name=='BANKNIFTY')&(inst.segment=='NFO-OPT')) |
                ((inst.name=='FINNIFTY')&(inst.segment=='NFO-OPT')) | 
                ((inst.name=='MIDCPNIFTY')&(inst.segment=='NFO-OPT')) 
        ]

        fut_inst = inst[
            ((inst.name.isin(['SENSEX']))&(inst.segment=='BFO-FUT')) | 
            ((inst.name.isin(['NIFTY']))&(inst.segment=='NFO-FUT')) | 
            ((inst.name.isin(['BANKNIFTY']))&(inst.segment=='NFO-FUT')) |
            ((inst.name.isin(['FINNIFTY']))&(inst.segment=='NFO-FUT')) | 
            ((inst.name.isin(['MIDCPNIFTY']))&(inst.segment=='NFO-FUT')) 

        ]

        print('All Instruments Loaded'.upper())
        
        ###########################################################################
        
        no_data = r.hget('no_data', folder_str)
        if no_data is None:
            no_data_list = []
        elif no_data['update_time'] < datetime.datetime.now() - datetime.timedelta(hours=12) :
            no_data['list'] = no_data_list = []
        else:
            no_data_list = no_data['list']
        
        for i in all_inst.instrument_token.values:
            symbol = all_inst[all_inst.instrument_token==i].tradingsymbol.values[0]
            
            if symbol in no_data_list:
                print(f'SKIPPING : {symbol}', sep='', end='\r', flush=True)
                continue

            # print(symbol, 2)

            last_date = last_date_global

            if not os.path.exists(f'../data/zerodha/{folder_str}'):
                os.mkdir(f'../data/zerodha/{folder_str}')
            
            if symbol in [x.split('/')[-1][:-7] for x in glob.glob(f'../data/zerodha/{folder_str}/*')]:
                print(f'SKIPPING : {symbol}', sep='', end='\r', flush=True)
                continue

            # print(symbol, 3)
            
            # RANDOM SLEEP TIME FOR LIMITING API CALLS
            # time.sleep(np.random.choice([1, 1.5, 2, 2.5, 3]))
            time.sleep(np.random.choice([0.1, 0.25, 0.3, 0.2, 0.15]))
            while True:
                try:
                    data_ = kite.historical_data(i, last_date, today_date, 'minute', oi=True) # , continuous=False
                
                    data = pd.DataFrame(data_)

                    # print(data)
                    if len(data) != 0:
                        print(f"(HISTOICAL API) LOADING DATA : {convert_symbol(symbol)}, NEW : {len(data)} TIME : {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", sep='', end='\r', flush=True)
                        data.date = data.date.dt.tz_localize(None)
                        data = data.rename(columns={'date':'timestamp', 'open':'o', 'high':'h', 'low':'l', 'close':'c', 'volume':'v'})
                        data = data.sort_values('timestamp').reset_index(drop=True)
                        # data.to_pickle(f'../data/zerodha/{folder_str}/{symbol}.pkl')
                        with gzip.open(f'../data/zerodha/{folder_str}/{symbol}.pkl.gz', 'wb') as file:
                            data.to_pickle(file)

                        if update_redis:
                            if r.hexists('instrument', convert_symbol(symbol)):
                                old_data = r.hget('instrument', convert_symbol(symbol))
                                print(f'(HISTOICAL API) UPDATING REDIS {convert_symbol(symbol)}', sep='', end='\r', flush=True)
                                if len(old_data) != 0: data = pd.concat([old_data, data]).drop_duplicates('timestamp').sort_values('timestamp').reset_index(drop=True)
                            
                            r.hset('instrument', convert_symbol(symbol), data)

                            for x in data.to_dict('records'):
                                if r.hexists(f"tick_{x['timestamp']}", convert_symbol(symbol)):
                                    continue
                                r.hset(f"tick_{x['timestamp']}", convert_symbol(symbol), x)
                            
                    else:
                        print(f'NO NEW DATA : {convert_symbol(symbol)}', sep='', end='\r', flush=True)
                        no_data_list.append(symbol)
                        r.hset('no_data', folder_str, {'update_time':datetime.datetime.now(), 'list':no_data_list})

                    break

                except Exception as e:
                    print('ERROR IN DB UPDATE : ', e, ' ', symbol, convert_symbol(symbol))
                    print('TRYING AGAIN FOR SYMBOL : ', symbol, convert_symbol(symbol))
                    time.sleep(5)
                    # if str(e) == 'invalid token':
                    #     print('Refreshing Kite Session Again')
                    #     kite = KiteConnect(api_key=AC['api_key'])
                    #     request_token = get_request_token(AC)
                    #     kite.generate_session(request_token, api_secret=AC['api_secret'])
                    #     r.set('hist_login_credentials', {'kite':kite,'update_time':datetime.datetime.now()})
                    


        # with ThreadPoolExecutor() as executor:
        #     # executor.map(load_instrument, inst_req.instrument_token.values)
        #     futures = [executor.submit(get_instrument, i) for i in all_inst.instrument_token.values]


        tg.ping(f'DB updated for date {today_date}')
        r.hset('daily_db_update', str(today_date), True)

        ########################################### RESTORING LIVE REDIS DATA ###########################################
        inst_req = r.get('inst_REQ')

        for i in list(inst_req.instrument_token) :
            symbol = inst_req[inst_req.instrument_token==i].tradingsymbol.values[0]
            
            if symbol in no_data_list:
                print(f'SKIPPING : {symbol}', sep='', end='\r', flush=True)
                continue
            
            data = r.hget('instrument', convert_symbol(symbol))

            if data is not None and type(data) == pd.DataFrame and len(data) != 0:
                idx = max(-2, -1*len(data.timestamp.dt.date.unique()))
                first_day = data.timestamp.dt.date.unique()[idx]
                update_data = data[data.timestamp.dt.date>=first_day].drop_duplicates('timestamp').set_index('timestamp').to_dict('index')
                r.set(f'l.{convert_symbol(symbol)}', update_data)
                print('RESTORED LIVE DATA : ', convert_symbol(symbol), sep='', end='\r', flush=True)
        
    except KeyboardInterrupt:
        print("Keyboard Interrupt")

    except Exception as e:
        print(f'Error in main : {e}, {symbol}')
        logging.exception(f'Error in main : {e}, {symbol}')
        tg.ping(f'Error in main daily_db_update : {e}')
        traceback.print_exc()
        # break

            
