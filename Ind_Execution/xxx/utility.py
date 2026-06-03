import datetime
import time
from functools import wraps
import xxx.definitions as defs
import pandas as pd

def timeit(func):
    @wraps(func)
    def wrapper(*args, **kwargs):   
        start = time.time()
        result = func(*args, **kwargs)
        print(f'{func.__name__} {args} took {round(time.time()-start, 5)*1000} mili seconds')
        return result
    return wrapper


def retry(max_attempts=1, delay=1, backoff=0, exceptions=(Exception,)):
    """
    Retry decorator that will retry a function call if it fails with specified exceptions.
    
    Args:
        max_attempts (int): Maximum number of attempts (default: 3)
        delay (float): Initial delay between retries in seconds (default: 1)
        backoff (float): Multiplier for delay after each retry (default: 2)
        exceptions (tuple): Tuple of exceptions to catch and retry on (default: Exception)
    """
    def decorator(func):
        def wrapper(*args, **kwargs):
            last_exception = None
            current_delay = delay
            
            for attempt in range(max_attempts):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    last_exception = e
                    if attempt < max_attempts - 1:  # Don't sleep on last attempt
                        print(f"Attempt {attempt + 1} failed: {e}. Retrying in {current_delay} seconds...")
                        time.sleep(current_delay)
                        current_delay *= backoff
                    else:
                        print(f"All {max_attempts} attempts failed. Last error: {e}")
            
            # Re-raise the last exception if all attempts failed
            raise last_exception
        return wrapper
    return decorator


market_start_time = datetime.time(9, 15)
market_close_time = datetime.time(15, 30)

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

                datetime.date(2025, 2, 26)  :   'Mahaveer Jayanti', # ( Wednesday holiday, market opened Thursday -> Thursday positional closing 4763.08 )
                datetime.date(2025, 3, 14)	:	'Holi', # ( Friday holiday, market opened Monday -> Monday positional closing -76394.02 )
                datetime.date(2025, 3, 31)	:	'Id-Ul-Fitr datetime.date(Ramadan Eid)', # ( Monday holiday, market opened Tuesday -> Tuesday positional closing -76008.1 ) 
                datetime.date(2025, 4, 10)	:	'Shri Mahavir Jayanti', # ( Thursday holiday, market opened Friday -> Friday positional closing -90838.15 )
                datetime.date(2025, 4, 14)	:	'Dr. Baba Saheb Ambedkar Jayanti', # ( Monday holiday, market opened Tuesday -> Tuesday positional closing 64875.34 )
                datetime.date(2025, 4, 18)	:	'Good Friday', # ( Friday holiday, market opened Monday -> Monday positional closing 84702.48 )
                datetime.date(2025, 5, 1)	:	'Maharashtra Day', # ( Monday holiday, market opened Tuesday -> Tuesday positional closing -14241.02 )
                datetime.date(2025, 8, 15)	:	'Independence Day', # ( Friday holiday, market opened Monday -> Monday positional closing -82252.93 )
                datetime.date(2025, 8, 27)	:	'Ganesh Chaturthi', # ( Wednesday holiday, market opened Thursday -> Thursday positional closing 87680.39 )
                datetime.date(2025, 10, 2)	:	'Mahatma Gandhi Jayanti/Dussehra', # ( Thursday holiday, market opened Friday -> Friday positional closing -42545.65 )
                datetime.date(2025, 10, 21)	:	'Diwali Laxmi Pujan', 
                datetime.date(2025, 10, 22)	:	'Balipratipada', # ( Wednesday holiday, market opened Thursday -> Thursday positional closing 10587.97 )
                datetime.date(2025, 11, 5)	:	'Prakash Gurpurb Sri Guru Nanak Dev', # ( Wednesday holiday, market opened Thursday -> Thursday positional closing -70999.45 )
                datetime.date(2025, 12, 25)	:	'Christmas', # ( Thursday holiday, market opened Friday -> Friday positional closing 9964.11 )
                
                datetime.date(2026, 1, 15): "Municipal Corporation Election - Maharashtra",
                datetime.date(2026, 1, 26): "Republic Day",
                datetime.date(2026, 3, 3): "Holi",
                datetime.date(2026, 3, 26): "Shri Ram Navami",
                datetime.date(2026, 3, 31): "Shri Mahavir Jayanti",
                datetime.date(2026, 4, 3): "Good Friday",
                datetime.date(2026, 4, 14): "Dr. Baba Saheb Ambedkar Jayanti",
                datetime.date(2026, 5, 1): "Maharashtra Day",
                datetime.date(2026, 5, 28): "Bakri Id",
                datetime.date(2026, 6, 26): "Muharram",
                datetime.date(2026, 9, 14): "Ganesh Chaturthi",
                datetime.date(2026, 10, 2): "Mahatma Gandhi Jayanti",
                datetime.date(2026, 10, 20): "Dussehra",
                datetime.date(2026, 11, 10): "Diwali-Balipratipada",
                datetime.date(2026, 11, 24): "Prakash Gurpurb Sri Guru Nanak Dev",
                datetime.date(2026, 12, 25): "Christmas",
                }

def get_holidays(start_date, end_date):
    return [date for date in holidays.keys() if start_date <= date <= end_date]

def get_nse_working_days(start_date, end_date, working_saturdays=[]):
    date_range = pd.date_range(start=start_date, end=end_date, freq='B')
    working_days = [date for date in date_range if date.date() not in holidays]
    working_days.extend([date for date in working_saturdays if start_date <= date <= end_date])
    return sorted(set(working_days))

def is_working_day(date, working_saturdays=[]):
    # print('date : ', date)
    if isinstance(date, datetime.datetime):
        date = date.date()
    if date in holidays:
        # print('date is in holidays')
        return False
    if date.weekday() >= 5 and date not in working_saturdays:
        # print('date is not a working day')
        return False
    # print('date is a working day')
    return True

def get_previous_working_day(date, working_saturdays=[]):
    # print('date2 : ', date)
    if isinstance(date, datetime.datetime):
        date = date.date()
    current_date = date - datetime.timedelta(days=1)
    while not is_working_day(current_date, working_saturdays):
        current_date -= datetime.timedelta(days=1)
    # print('current_date : ', current_date)
    return current_date

def get_last_trading_day_ts(system_timestamp=datetime.datetime.now().replace(hour=15, minute=29, second=0, microsecond=0)):
    for i in range(1, 10):
        if is_working_day(system_timestamp - datetime.timedelta(days=i)):
            yesterday = system_timestamp - datetime.timedelta(days=i)
            return yesterday.replace(hour=15, minute=29, second=0, microsecond=0)
    return None  # In case no working day is found (unlikely)

def get_next_trading_day_ts(system_timestamp=datetime.datetime.now().replace(hour=9, minute=15, second=0, microsecond=0)):
    for i in range(1, 10):
        if is_working_day(system_timestamp + datetime.timedelta(days=i)):
            next_day = system_timestamp + datetime.timedelta(days=i)
            return next_day.replace(hour=9, minute=15, second=0, microsecond=0)
    return None  # In case no working day is found (unlikely)


                
def time_now():return datetime.datetime.fromtimestamp(time.time()).strftime('%H:%M:%S')

def market_hours(open_time = datetime.time(9, 0, 0), close_time= datetime.time(15, 29, 59)):
    date_today = datetime.datetime.today().date()
    day_today = time.strftime("%A", time.localtime())
    if date_today in holidays or (day_today in ['Saturday', 'Sunday'] and date_today != datetime.date(2026, 2, 1)) :
        return 60*60*8
    
    market_time_open1 = datetime.datetime.today().time() > open_time
    market_time_open2 = datetime.datetime.today().time() < close_time
    if market_time_open1 and market_time_open2:
        return 'OPEN'

    current = datetime.datetime.time(datetime.datetime.now())
    diff = datetime.datetime.combine(datetime.date.today(), open_time) - datetime.datetime.combine(datetime.date.today(), current)
    sleep_secs = diff.seconds + 5
    get_up_time=datetime.datetime.fromtimestamp(sleep_secs+time.time()).strftime('%Y-%m-%d %H:%M:%S %A')
    print('System at sleep :), will wake up again @ ',get_up_time)
    return sleep_secs

def wake_up_time(wakeup_at = datetime.time(9, 15, 0)):
    current = datetime.datetime.time(datetime.datetime.now())
    if datetime.datetime.combine(datetime.date.today(), wakeup_at) > datetime.datetime.combine(datetime.date.today(), current):
        diff = datetime.datetime.combine(datetime.date.today(), wakeup_at) - datetime.datetime.combine(datetime.date.today(), current)
    else:
        diff = datetime.datetime.combine(datetime.date.today(), wakeup_at) - datetime.datetime.combine(datetime.date.today(), current) + datetime.timedelta(days=1)
    sleep_secs = diff.seconds + .51
    get_up_time=datetime.datetime.fromtimestamp(sleep_secs+time.time()).strftime('%Y-%m-%d %H:%M:%S %A')
    print('System at sleep :), will wake up again @ ',get_up_time)
    return sleep_secs

nifty_tickers = ['ADANIENT',  'ADANIPORTS', 'APOLLOHOSP', 'ASIANPAINT', 'AXISBANK', 'BAJAJ-AUTO', 'BAJFINANCE',
                'BAJAJFINSV',  'BEL', 'BPCL', 'BHARTIARTL', 'BRITANNIA', 'CIPLA', 'COALINDIA', 'DRREDDY', 'EICHERMOT', 'GRASIM',
                'HCLTECH',  'HDFCBANK', 'HDFCLIFE', 'HEROMOTOCO', 'HINDALCO', 'HINDUNILVR', 'ICICIBANK', 'ITC', 'INDUSINDBK',
                'INFY', 'JSWSTEEL', 'KOTAKBANK', 'LT', 'M&M', 'MARUTI', 'NTPC', 'NESTLEIND', 'ONGC', 'POWERGRID', 'RELIANCE',
                'SBILIFE',  'SHRIRAMFIN', 'SBIN', 'SUNPHARMA',  'TCS', 'TATACONSUM', 'TATAMOTORS', 'TATASTEEL', 'TECHM', 'TITAN',
                'TRENT', 'ULTRACEMCO', 'WIPRO']

banknifty_tickers = ['AUBANK',
                    'AXISBANK',
                    'BANKBARODA',
                    'CANBK',
                    'FEDERALBNK',
                    'HDFCBANK',
                    'ICICIBANK',
                    'IDFCFIRSTB',
                    'INDUSINDBK',
                    'KOTAKBANK',
                    'PNB',
                    'SBIN']


finnifty_tickers = ['AXISBANK',
                    'BAJFINANCE',
                    'BAJAJFINSV',
                    'CHOLAFIN',
                    'HDFCAMC',
                    'HDFCBANK',
                    'HDFCLIFE',
                    'ICICIBANK',
                    'ICICIGI',
                    'ICICIPRULI',
                    'KOTAKBANK',
                    'LICHSGFIN',
                    'MCX',
                    'MUTHOOTFIN',
                    'PFC',
                    'RECLTD',
                    'SBICARD',
                    'SBILIFE',
                    'SHRIRAMFIN',
                    'SBIN']

midcap_tickers = ['AUBANK',
                'ASHOKLEY',
                'AUROPHARMA',
                'BHARATFORG',
                'COFORGE',
                'COLPAL',
                'CONCOR',
                'CUMMINSIND',
                'DIXON',
                'FEDERALBNK',
                'GODREJPROP',
                'HDFCAMC',
                'HINDPETRO',
                'IDFCFIRSTB',
                'INDHOTEL',
                'INDUSTOWER',
                'LUPIN',
                'MRF',
                'MPHASIS',
                'PIIND',
                'PERSISTENT',
                'POLYCAB',
                'SRF',
                'IDEA',
                'VOLTAS']

stock_tickers = nifty_tickers #+ banknifty_tickers + finnifty_tickers + midcap_tickers


