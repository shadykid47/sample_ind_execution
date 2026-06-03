import pandas as pd
import direct_redis
import multiprocessing
from multiprocessing import Process, Queue, Pool
from itertools import repeat
import time, datetime
import traceback
from xxx.research_ems import EventInterface as ei

r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')

data = ei()
fut_data = data.get_all_ticks_by_symbol('NIFTYSPOT')
fut_data['date'] = fut_data.timestamp.dt.date
fut_data = fut_data[(fut_data.timestamp.dt.time >= datetime.time(9, 15)) & (fut_data.timestamp.dt.time <= datetime.time(15, 30))].reset_index(drop=True)

# ...
def sim_for_strat(strat, start_date, end_date, sim_uid, max_threads=5, timeout=60): 
    """
    Pass strategy 
    """
    if type(start_date) is str:
        start_date = pd.to_datetime(start_date).date()
    if type(end_date) is str:
        end_date = pd.to_datetime(end_date).date()
    # dates = fut_data.index.date

    # print(dates)
    # time.sleep(5)

    dates = list(pd.Series(fut_data[(fut_data.date >= start_date) & (fut_data.date <= end_date)].date).unique())
    
    # print(dates)
    # time.sleep(2)
    
    # pool = Pool(max_threads)
    uid = sim_uid

    r.delete(f'sims_started_{uid}')
    r.delete(f'sims_ended_{uid}')
    r.incr(f'sims_started_{uid}')
    r.incr(f'sims_ended_{uid}')
    r.delete(f'num_of_trades_{uid}')
    r.delete(f'errors_{uid}')
    r.delete(f'trades_{uid}')
    # ...
    all_trades = []
    # ...
    
    # pool.starmap(sim_for_date, zip(repeat(strat), dates, repeat(uid)))
    # data = im.get_data_for_instrument('NIFTY')
# print()
    # dates = list(pd.Series(fut_data.index).apply(lambda x : x.date()).unique())

    print('NUM OF DATES:', len(dates))

    with multiprocessing.Pool(processes=max_threads) as pool:
        pool.starmap(sim_for_date, zip(repeat(strat), dates, repeat(uid)))
    pool.close()
    pool.join()
    # ...
    # while r.get(f'sims_started_{uid}') != r.get(f'sims_ended_{uid}'):
    #     print('waiting for all sims to end...')
    #     time.sleep(0.1)
    # # ...
    all_errors = r.hgetall(f'errors_{uid}')
    print('LIST OF ERRORS')
    for key, e in all_errors.items():
        print(key, e)
    # ...
    all_bt_trades = r.hgetall(f'trades_{uid}')
    all_trades = []
    for key, val in all_bt_trades.items():
        all_trades.append(pd.DataFrame(val))
    if len(all_trades) > 0:
        tb = pd.concat(all_trades, axis=0).reset_index(drop=True).sort_values('timestamp')
    else:
        tb = pd.DataFrame()
    return tb

# ...
def sim_for_date(strat, date, uid=''):
    # print(len(strat.all_trades))
    try:
        fut_data_of_date = fut_data[fut_data.date==date].copy()
        ########################
        for i, d in fut_data_of_date.iterrows():
            
            d['bar_complete'] = True
            d['timestamp_now'] = d['timestamp']
            # print(d)
            strat.process_event(event=d)
        strat.all_trades += strat.trades

        r.hset(f'trades_{uid}', str(date), strat.trades)

        r.incr(f'sims_ended_{uid}')
        return 
    except Exception as e:
        print(f'ERROR for {uid} on {date}', '\n', traceback.format_exc())

        err = traceback.format_exc()
        r.hset(f'errors_{uid}', str(date), err)
        r.incr(f'sims_ended_{uid}')

        return 
    
    

def sim_pos_for_period(strat, start_date, end_date, uid=''):
    """
    Run positional simulation for a full date range (not per day).
    """
    
    fut_data_of_date = fut_data[(fut_data.date>=start_date) & (fut_data.date<=end_date)].copy()
    fut_data_of_date = fut_data_of_date.sort_values('timestamp').reset_index(drop=True)
    
    try:
        ########################
        dates = []
        for i, d in fut_data_of_date.iterrows():
            if d['timestamp'].weekday() in [5, 6]:
                print('WEEKEND')
                continue
            
            d['bar_complete'] = True
            d['timestamp_now'] = d['timestamp']
            # print(d)
            strat.process_event(event=d)
        # print(date, pd.DataFrame([x for x in strat.all_trades if x['timestamp'].date() == date]))
        r.set(f'trades_{uid}', strat.all_trades)
        # r.set(f'meta_data_{uid}', strat.meta_data )
        
        # r.hset(f'trades_{uid}', str(date), [x for x in strat.all_trades if x['timestamp'].date() == date])
       
        r.incr(f'sims_ended_{uid}')
        return 
    except Exception as e:
        print(f'ERROR for {uid}', '\n', traceback.format_exc())

        err = traceback.format_exc()
        # r.hset(f'errors_{uid}', err)
        
            
        r.incr(f'sims_ended_{uid}')

        return 
    