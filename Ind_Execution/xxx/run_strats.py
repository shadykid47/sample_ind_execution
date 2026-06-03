print("#####------------------------------#####")
print("STARTING STRAT RUNNER")
print("#####------------------------------#####")

import time, datetime, traceback
import direct_redis, sys, os
from xxx.utility import *
from xxx.comms import Comms
from copy import copy
from xxx.data_classes import *
import logging, gzip, pickle
import pandas as pd

logging.basicConfig(filename='logs/run_strats.log', filemode='w', format='%(name)s - %(levelname)s - %(message)s')

r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')
tg = Comms()
market_start_time = datetime.time(9, 15)
market_close_time = datetime.time(15, 30)

# if datetime.datetime.now().time() > market_close_time or datetime.datetime.now().time() < market_start_time:
#     off_hours = True
#     from xxx.ems import EventInterface
#     from xxx.strat import *
# else:
off_hours = False
from xxx.live_ems import EventInterface
from xxx.strat_live import *

ei = EventInterface()

def calc_meta_data(strat, event):
    error_uids = r.get('l.error_uids')
    if strat is None:
        print(f"STRAT IS NONE : {strat}")
        return
    try:
        if strat.uid not in error_uids : error_uids[strat.uid] = 0
        if error_uids[strat.uid] > 5:
            print(f"ERROR UID : {strat.uid} - {error_uids[strat.uid]}")
            return
        strat.calc_meta_data()
        return {strat.uid : strat}
 
    except Exception as e:
        traceback.print_exc()
        error_uids[strat.uid] += 1
        # print(f'{e}, uid : {strat.uid} , count {error_uids[strat.uid]}, event {event}'); tg.ping(f'{e}, uid : {strat.uid}, event {event}')
    r.set('l.error_uids', error_uids)

# @timeit
def process_event(strat, event):
    error_uids = r.get('l.error_uids')
    if strat is None:
        print(f"STRAT IS NONE : {strat}")
        return
    try:
        if strat.uid not in error_uids : error_uids[strat.uid] = 0
        if error_uids[strat.uid] > 5:
            print(f"ERROR UID : {strat.uid} - {error_uids[strat.uid]}")
            return
        strat.process_event(event)
        return {strat.uid : strat}
        
    except Exception as e:
        traceback.print_exc()
        error_uids[strat.uid] += 1
        # print(f'{e}, uid : {strat.uid} , count {error_uids[strat.uid]}, event {event}'); tg.ping(f'{e}, uid : {strat.uid}, event {event}')
    # r.set('l.error_uids', error_uids)

try:
    sim = sys.argv[1] == 'True'
except:
    sim = False

##########################################################################################
    
if __name__ == '__main__':

    # old_pid = r.get('run_strats_pid')
    # if old_pid is None:
    #     pass
    # else:
    #     try:
    #         os.kill(int(old_pid), 0)
    #         print('RUN STRATS ALREADY RUNNING')
    #         tg.ping('RUN STRATS ALREADY RUNNING, NOT STARTING AGAIN')
    #         sys.exit(1)

    #     except OSError:
    #         r.delete('run_strats_pid')
    
    pid = os.getpid()
    print(f"PID : {pid}")
    r.set('run_strats_pid', pid)

    ###### WAITING LOGIC TILL MARKET OPENS
    if not sim:
        while True:
            decision = market_hours(open_time=datetime.time(9, 14))
            if decision=='OPEN':
                print('##### MARKET OPEN :: Starting Strat Runner')
                # telegram_msg("MARKET OPEN :: Logging in to Zerodha")
                tg.ping("MARKET OPEN :: Starting Strat Runner")
                break
            get_up_time=datetime.datetime.fromtimestamp(decision+time.time()).strftime('%H:%M:%S %A, %d-%b-%Y')
            print(f"{sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
            tg.ping(f"{sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
            time.sleep(decision)

    manager = multiprocessing.Manager()
    r.set('l.error_uids', {})
    
    live_weights = {}
    live_baskets = {}
    iter_count = 0

    if sim :
        
        try:
            sim_date = sys.argv[2]
            sim_date = datetime.datetime.strptime(sim_date, '%Y-%m-%d').date()
        except:
            sim_date = datetime.datetime.now().date()
        print(f'SIMULATION MODE : ,{sim} SIM DATE {sim_date}')
        
        for k in r.keys('live_mtm.*'):
            r.delete(k)
        for k in r.keys('live_client_mtm*'):
            r.delete(k)
        for k in r.keys('test_mtm*'):
            r.delete(k)
            
        print('SIM DATE : ', sim_date)
        time.sleep(1)
        data = ei.get_all_ticks_by_symbol('NIFTYSPOT')
        events = list(data[data.timestamp.dt.date == sim_date].timestamp)
        events.sort()
        # print(events)
        # time.sleep(5)
        r.delete('EVENTS')
        r.delete('COMPLETED_EVENTS')
        for event in events:
            # print('PUSHING EVENT : ', event)
            r.lpush('EVENTS', {'timestamp': event, 'bar_complete': True})
        
    else: 
        # time.sleep(2)
        sim_date = datetime.datetime.now().date()
        r.delete('EVENTS')
        r.delete('COMPLETED_EVENTS')

    active_weekday = sim_date.weekday()
    # active_weekday = 1
    expiries = r.hgetall('list_of_expiries')
    
    nearest_expiries = {}
    for index in ['NIFTY', 'SENSEX', 'BANKNIFTY']:
        exps = [x for x in expiries[index] if x >= sim_date]
        exps.sort()
        nearest_expiries[index] = exps[0]
    
    expiry_date = nearest_expiries['NIFTY']
    start_date = sim_date
    days_list = [
        start_date + datetime.timedelta(days=i)
        for i in range((expiry_date - start_date).days)
        if (start_date + datetime.timedelta(days=i)).weekday() < 5
        and (start_date + datetime.timedelta(days=i)) not in holidays
    ]
    ndte = len(days_list)
    # ndte = 0
    
    expiry_date = nearest_expiries['SENSEX']
    start_date = sim_date
    days_list = [
        start_date + datetime.timedelta(days=i)
        for i in range((expiry_date - start_date).days)
        if (start_date + datetime.timedelta(days=i)).weekday() < 5
        and (start_date + datetime.timedelta(days=i)) not in holidays
    ]
    sdte = len(days_list)
    if sdte >= 5 :
        sdte = 4
    # sdte = 2
    
    expiry_date = nearest_expiries['BANKNIFTY']
    start_date = sim_date
    days_list = [
        start_date + datetime.timedelta(days=i)
        for i in range((expiry_date - start_date).days)
        if (start_date + datetime.timedelta(days=i)).weekday() < 5
        and (start_date + datetime.timedelta(days=i)) not in holidays
    ]
    bndte = len(days_list)
    
    ### READ ALL WEIGHTS IN MEMORY

    # thetaX = pd.read_pickle('xxx/weights/theta_x_weekday_weights.pkl')
    # thetaX = thetaX[active_weekday]
    # if len(thetaX[thetaX!=0]) != 0:
    #     live_weights['thetaX'] = thetaX[thetaX!=0]
    #     print('THETA-X WEIGHTS : ', live_weights['thetaX'].shape)
    #     {live_baskets.setdefault(index, []).append('thetaX') for index in thetaX[thetaX != 0].index}
    
    # lrs = pd.read_pickle('xxx/weights/lrs_weekday_weights.pkl') 
    # lrs = lrs[active_weekday]
    # live_weights['lrs'] = lrs[lrs!=0]
    # print('LRS WEIGHTS : ', live_weights['lrs'].shape)
    # {live_baskets.setdefault(index, []).append('lrs') for index in lrs[lrs != 0].index}    


    # if ndte == 0 :
    #     # fntheta = pd.read_pickle('xxx/weights/fntheta_weekday_weights.pkl')
    #     # fntheta = fntheta[active_weekday]
    #     # live_weights['fntheta'] = fntheta[fntheta!=0]
    #     # print('F-N-THETA WEIGHTS : ', live_weights['fntheta'].shape)
    #     # {live_baskets.setdefault(index, []).append('fntheta') for index in fntheta[fntheta != 0].index}

    #     n0theta = pd.read_pickle('xxx/weights/theta_n0_weekday_weights.pkl')
    #     n0theta = n0theta[active_weekday]
    #     if len(n0theta[n0theta!=0]) != 0:
    #         live_weights['n0theta'] = n0theta[n0theta!=0]
    #         print('N-0-THETA WEIGHTS : ', live_weights['n0theta'].shape)
    #         {live_baskets.setdefault(index, []).append('n0theta') for index in n0theta[n0theta != 0].index}

    if sdte == 0 :
        # fstheta = pd.read_pickle('xxx/weights/fstheta_weekday_weights.pkl')
        # fstheta = fstheta[active_weekday]
        # live_weights['fstheta'] = fstheta[fstheta!=0]
        # print('F-S-THETA WEIGHTS : ', live_weights['fstheta'].shape)
        # {live_baskets.setdefault(index, []).append('fstheta') for index in fstheta[fstheta != 0].index}

        s0theta = pd.read_pickle('xxx/weights/theta_s0_weekday_weights.pkl')
        s0theta = s0theta[active_weekday]
        if len(s0theta[s0theta!=0]) != 0:
            live_weights['s0theta'] = s0theta[s0theta!=0]
            print('S-0-THETA WEIGHTS : ', live_weights['s0theta'].shape)
            {live_baskets.setdefault(index, []).append('s0theta') for index in s0theta[s0theta != 0].index}

    # if sdte == 1 :
    #     stheta_n = pd.read_pickle('xxx/weights/stheta_n_weekday_weights.pkl')
    #     stheta_n = stheta_n[active_weekday]
    #     if len(stheta_n[stheta_n!=0]) != 0:
    #         live_weights['stheta_n'] = stheta_n[stheta_n!=0]
    #         print('S-THETAN WEIGHTS : ', live_weights['stheta_n'].shape)
    #         {live_baskets.setdefault(index, []).append('stheta_n') for index in stheta_n[stheta_n != 0].index}
    
    # if ndte in [0, 1] or sdte in [0, 1]:
    #     thetaN = pd.read_pickle('xxx/weights/thetaN_weekday_weights.pkl')
    #     thetaN = thetaN[active_weekday]
    #     live_weights['thetaN'] = thetaN[thetaN!=0]
    #     print('THETA-N WEIGHTS : ', live_weights['thetaN'].shape)
    #     {live_baskets.setdefault(index, []).append('thetaN') for index in thetaN[thetaN != 0].index}

    # delta = pd.read_pickle('xxx/weights/delta_trail_weekday_weights.pkl') 
    # delta = delta[active_weekday]
    # live_weights['delta'] = delta[delta!=0]
    # print('DELTA WEIGHTS : ', live_weights['delta'].shape)
    # {live_baskets.setdefault(index, []).append('delta') for index in delta[delta != 0].index}
    
    # if sdte in [ 0 ] or ndte in [ 0 ]:
    #     atbs_lite = pd.read_pickle('xxx/weights/atbs_lite_weekday_weights.pkl')
    #     atbs_lite = atbs_lite[active_weekday]
    #     if len(atbs_lite[atbs_lite!=0]) != 0:
    #         live_weights['atbs_lite'] = atbs_lite[atbs_lite!=0]
    #         print('ATBS LITE WEIGHTS : ', live_weights['atbs_lite'].shape)
    #         {live_baskets.setdefault(index, []).append('atbs_lite') for index in atbs_lite[atbs_lite != 0].index}

    #     atbs_mr = pd.read_pickle('xxx/weights/atbsmr_weekday_weights.pkl')
    #     atbs_mr = atbs_mr[active_weekday]
    #     if len(atbs_mr[atbs_mr!=0]) != 0:
    #         live_weights['atbs_mr'] = atbs_mr[atbs_mr!=0]
    #         print('ATBS MR WEIGHTS : ', live_weights['atbs_mr'].shape)
    #         {live_baskets.setdefault(index, []).append('atbs_mr') for index in atbs_mr[atbs_mr != 0].index}

    # ratio_n = pd.read_pickle('xxx/weights/ratios_weekday_weights.pkl')
    # ratio_n = ratio_n[active_weekday]
    # if len(ratio_n[ratio_n!=0]) != 0:
    #     live_weights['ratio_n'] = ratio_n[ratio_n!=0]
    #     print('RATIO N WEIGHTS : ', live_weights['ratio_n'].shape)
    #     {live_baskets.setdefault(index, []).append('ratio_n') for index in ratio_n[ratio_n != 0].index}

    # overnight = pd.read_pickle('xxx/weights/overnight_sl_weekday_weights.pkl')
    # overnight = overnight[overnight.index.str.contains('stbt')]
    # overnight = overnight[active_weekday]
    # live_weights['overnight'] = overnight[overnight!=0]
    # print('OVERNIGHT WEIGHTS : ', live_weights['overnight'].shape)
    # {live_baskets.setdefault(index, []).append('overnight') for index in overnight[overnight != 0].index}

    if sdte in [0, 1, 2] or ndte in [0, 1, 2]:
        atbsdir2pos = pd.read_pickle('xxx/weights/pos_atbsdir2_750_weekday_weights.pkl')
        atbsdir2pos = atbsdir2pos[active_weekday]
        if len(atbsdir2pos[atbsdir2pos!=0]) != 0:
            live_weights['atbsdir2pos'] = atbsdir2pos[atbsdir2pos!=0]
            print('ATBSDIR2POS WEIGHTS : ', live_weights['atbsdir2pos'].shape)
            {live_baskets.setdefault(index, []).append('atbsdir2pos') for index in atbsdir2pos[atbsdir2pos != 0].index}

        atbsnondirpos = pd.read_pickle('xxx/weights/pos_atbsnondir_weekday_weights.pkl')
        atbsnondirpos = atbsnondirpos[active_weekday]
        if len(atbsnondirpos[atbsnondirpos!=0]) != 0:
            live_weights['atbsnondirpos'] = atbsnondirpos[atbsnondirpos!=0]
            print('ATBSNONDIRPOS WEIGHTS : ', live_weights['atbsnondirpos'].shape)
            {live_baskets.setdefault(index, []).append('atbsnondirpos') for index in atbsnondirpos[atbsnondirpos != 0].index}

# if ndte in [0, 1, 2] :
    vk_short_nse = pd.read_pickle('xxx/weights/vk_short_nse_weekday_weights.pkl')
    vk_short_nse = vk_short_nse[active_weekday]
    if len(vk_short_nse[vk_short_nse!=0]) != 0:
        live_weights['vk_short_nse'] = vk_short_nse[vk_short_nse!=0]
        print('V K SHORT NSE WEIGHTS : ', live_weights['vk_short_nse'].shape)
        {live_baskets.setdefault(index, []).append('vk_short_nse') for index in vk_short_nse[vk_short_nse != 0].index}

    if bndte in [0, 1, 2] :
        vk_short_bn = pd.read_pickle('xxx/weights/vk_short_bn_weekday_weights.pkl')
        vk_short_bn = vk_short_bn[active_weekday]
        if len(vk_short_bn[vk_short_bn!=0]) != 0:
            live_weights['vk_short_bn'] = vk_short_bn[vk_short_bn!=0]
            print('V K SHORT BN WEIGHTS : ', live_weights['vk_short_bn'].shape)
            {live_baskets.setdefault(index, []).append('vk_short_bn') for index in vk_short_bn[vk_short_bn != 0].index}
    
    trailbus = pd.read_pickle('xxx/weights/trailbus_weekday_weights.pkl')
    trailbus = trailbus[active_weekday]
    if len(trailbus[trailbus!=0]) != 0:
        live_weights['trailbus'] = trailbus[trailbus!=0]
        print('TRAILBUS WEIGHTS : ', live_weights['trailbus'].shape)
        {live_baskets.setdefault(index, []).append('trailbus') for index in trailbus[trailbus != 0].index}

    # if sdte in [0, 1, 2] :
    vk_short_bsx = pd.read_pickle('xxx/weights/vk_short_bsx_weekday_weights.pkl')
    vk_short_bsx = vk_short_bsx[active_weekday]
    if len(vk_short_bsx[vk_short_bsx!=0]) != 0:
        live_weights['vk_short_bsx'] = vk_short_bsx[vk_short_bsx!=0]
        print('V K SHORT BSX WEIGHTS : ', live_weights['vk_short_bsx'].shape)
        {live_baskets.setdefault(index, []).append('vk_short_bsx') for index in vk_short_bsx[vk_short_bsx != 0].index}

    vk_short_h = pd.read_pickle('xxx/weights/vk_short_hedge_weekday_weights.pkl')
    vk_short_h = vk_short_h[active_weekday]
    if len(vk_short_h[vk_short_h!=0]) != 0:
        live_weights['vk_short_h'] = vk_short_h[vk_short_h!=0]
        print('V K SHORT HEDGE WEIGHTS : ', live_weights['vk_short_h'].shape)
        {live_baskets.setdefault(index, []).append('vk_short_h') for index in vk_short_h[vk_short_h != 0].index}

    # btstexp = pd.read_pickle('xxx/weights/btstexp_lite_weekday_weights.pkl')
    # btstexp = btstexp[active_weekday]
    # live_weights['btstexp'] = btstexp[btstexp!=0]
    # print('BTSTEXP WEIGHTS : ', live_weights['btstexp'].shape)
    # {live_baskets.setdefault(index, []).append('btstexp') for index in btstexp[btstexp != 0].index}
    
    mover_nf = pd.read_pickle('xxx/weights/mover_nf_weekday_weights.pkl')
    mover_nf = mover_nf[active_weekday]
    live_weights['mover_nf'] = mover_nf[mover_nf!=0]
    print('MOVER NF WEIGHTS : ', live_weights['mover_nf'].shape)
    {live_baskets.setdefault(index, []).append('mover_nf') for index in mover_nf[mover_nf != 0].index}

    mover_sx = pd.read_pickle('xxx/weights/sx_mover_weekday_weights.pkl')
    mover_sx = mover_sx[active_weekday]
    live_weights['mover_sx'] = mover_sx[mover_sx!=0]
    print('MOVER SX WEIGHTS : ', live_weights['mover_sx'].shape)
    {live_baskets.setdefault(index, []).append('mover_sx') for index in mover_sx[mover_sx != 0].index}

    sr_nf = pd.read_pickle('xxx/weights/sr_nf_weekday_weights.pkl')
    sr_nf = sr_nf[active_weekday]
    live_weights['sr_nf'] = sr_nf[sr_nf!=0]
    print('STEADY RUNNER NF WEIGHTS : ', live_weights['sr_nf'].shape)
    {live_baskets.setdefault(index, []).append('sr_nf') for index in sr_nf[sr_nf != 0].index}

    sm_nf = pd.read_pickle('xxx/weights/sm_nf_weekday_weights.pkl')
    sm_nf = sm_nf[active_weekday]
    live_weights['sm_nf'] = sm_nf[sm_nf!=0]
    print('SHIFTING MASTER NF WEIGHTS : ', live_weights['sm_nf'].shape)
    {live_baskets.setdefault(index, []).append('sm_nf') for index in sm_nf[sm_nf != 0].index}

    positional_n = pd.read_pickle('xxx/weights/psar_nifty_weekday_weights.pkl')
    positional_n = positional_n[active_weekday]
    live_weights['positional_n'] = positional_n[positional_n!=0]
    print('PERPETUAL NIFTY WEIGHTS : ', live_weights['positional_n'].shape)
    {live_baskets.setdefault(index, []).append('positional_n') for index in positional_n[positional_n != 0].index}

    positional_s = pd.read_pickle('xxx/weights/psar_sensex_weekday_weights.pkl')
    positional_s = positional_s[active_weekday]
    live_weights['positional_s'] = positional_s[positional_s!=0]
    print('PERPETUAL SENSEX WEIGHTS : ', live_weights['positional_s'].shape)
    {live_baskets.setdefault(index, []).append('positional_s') for index in positional_s[positional_s != 0].index}

    # vk_dir_bsx = pd.read_pickle('xxx/weights/vk_dir_bsx_weekday_weights.pkl')
    # vk_dir_bsx = vk_dir_bsx[active_weekday]
    # live_weights['vk_dir_bsx'] = vk_dir_bsx[vk_dir_bsx!=0]
    # print('VK DIR BSX WEIGHTS : ', live_weights['vk_dir_bsx'].shape)
    # {live_baskets.setdefault(index, []).append('vk_dir_bsx') for index in vk_dir_bsx[vk_dir_bsx != 0].index}

    vk_dir_nse = pd.read_pickle('xxx/weights/vk_dir_nse_weekday_weights.pkl')
    vk_dir_nse = vk_dir_nse[active_weekday]
    live_weights['vk_dir_nse'] = vk_dir_nse[vk_dir_nse!=0]
    print('VK DIR NSE WEIGHTS : ', live_weights['vk_dir_nse'].shape)
    {live_baskets.setdefault(index, []).append('vk_dir_nse') for index in vk_dir_nse[vk_dir_nse != 0].index}

    # sell_spike = pd.read_pickle('xxx/weights/sell_spike_weekday_weights.pkl')
    # sell_spike = sell_spike[active_weekday]
    # if len(sell_spike[sell_spike!=0]) != 0:
    #     live_weights['sell_spike'] = sell_spike[sell_spike!=0]
    #     print('SPIKE SELL WEIGHTS : ', live_weights['sell_spike'].shape)
    #     {live_baskets.setdefault(index, []).append('sell_spike') for index in sell_spike[sell_spike != 0].index}
    
    evrs_s = pd.read_pickle('xxx/weights/evrs_sensex_dte_weights_18.pkl')
    evrs_s = evrs_s[sdte]
    if len(evrs_s[evrs_s!=0]) != 0:
        live_weights['evrs_s'] = evrs_s[evrs_s!=0]
        print('EVRS SENSEX PFOLO WEIGHTS : ', live_weights['evrs_s'].shape)
        {live_baskets.setdefault(index, []).append('evrs_s') for index in evrs_s[evrs_s != 0].index}
    
    evrs_n = pd.read_pickle('xxx/weights/evrs_nifty_dte_weights_10.pkl')
    evrs_n = evrs_n[ndte]
    if len(evrs_n[evrs_n!=0]) != 0:
        live_weights['evrs_n'] = evrs_n[evrs_n!=0]
        print('EVRS NIFTY PFOLO WEIGHTS : ', live_weights['evrs_n'].shape)
        {live_baskets.setdefault(index, []).append('evrs_n') for index in evrs_n[evrs_n != 0].index}
    
    evrli = pd.read_pickle('xxx/weights/evrli_weekday_weights.pkl')
    evrli = evrli[active_weekday]
    if len(evrli[evrli!=0]) != 0:
        live_weights['evrli'] = evrli[evrli!=0]
        print('EVRLIND PFOLO WEIGHTS : ', live_weights['evrli'].shape)
        {live_baskets.setdefault(index, []).append('evrli') for index in evrli[evrli != 0].index}
    
    evrlp = pd.read_pickle('xxx/weights/evrlp_weekday_weights.pkl')
    evrlp = evrlp[active_weekday]
    live_weights['evrlp'] = evrlp[evrlp!=0]
    print('EVRLBTST PFOLO WEIGHTS : ', live_weights['evrlp'].shape)
    {live_baskets.setdefault(index, []).append('evrlp') for index in evrlp[evrlp != 0].index}
    
    nf_slice = pd.read_pickle('xxx/weights/slice_weekday_weights.pkl')
    nf_slice = nf_slice[active_weekday]
    live_weights['nf_slice'] = nf_slice[nf_slice!=0]
    print('NF SLICE PFOLO WEIGHTS : ', live_weights['nf_slice'].shape)
    {live_baskets.setdefault(index, []).append('nf_slice') for index in nf_slice[nf_slice != 0].index}
    
    
    # renko_s = pd.read_pickle('xxx/weights/renko_s_dte_weights.pkl')
    # renko_s = renko_s[sdte]
    # if len(renko_s[renko_s!=0]) != 0:
    #     live_weights['renko_s'] = renko_s[renko_s!=0]
    #     print('RENKO SENSEX PFOLO WEIGHTS : ', live_weights['renko_s'].shape)
    #     {live_baskets.setdefault(index, []).append('renko_s') for index in renko_s[renko_s != 0].index}
    
    # renko_n = pd.read_pickle('xxx/weights/renko_n_dte_weights.pkl')
    # renko_n = renko_n[ndte]
    # if len(renko_n[renko_n!=0]) != 0:
    #     live_weights['renko_n'] = renko_n[renko_n!=0]
    #     print('RENKO NIFTY PFOLO WEIGHTS : ', live_weights['renko_n'].shape)
    #     {live_baskets.setdefault(index, []).append('renko_n') for index in renko_n[renko_n != 0].index}
    
    weights = pd.concat(live_weights.values())
    weights = weights[~weights.index.duplicated(keep='first')]
    
    print('TOTAL STRATEGIES TO BE SIMULATED')
    print(len(weights))

    r.delete('live_trades')
    r.delete('live_weights')
    r.hmset('live_weights', live_weights)
    r.delete('live_baskets')
    r.hmset('live_baskets', live_baskets)
    r.delete('peak_margin_dict')
    
    
    ind_baskets = []
    pos_baskets = ['overnight', 'positional_n', 'positional_s', 'btstexp', 'atbsdir2pos', 'atbsnondirpos', 'evrlp']
    
    for b, wts in live_weights.items():
        print(f"{b} : {wts.shape[0]}")
        if b not in pos_baskets:
            ind_baskets.append(b)
    #         for uid in wts.index:
    #             r.hdel('live_strats', uid)

    r.set('ind_baskets', ind_baskets)
    r.set('pos_baskets', pos_baskets)
    # DELETING INACTIVE STRATS
    active_uids = []
    for b, wts in live_weights.items():
        for uid, wt in wts.items():
            active_uids.append(uid)

    # DELETE SIGNAL RMS DF
    old_baskets = r.hkeys('live_signal_rms_df')
    for k in old_baskets:
        if k not in live_weights:
            r.hdel('live_signal_rms_df', k)

    all_live_strats = r.hgetall('live_strats')

    for uid, strat in all_live_strats.items():
        if uid not in active_uids:
            r.hdel('live_strats', uid)
            r.delete(f'live_mtm.{uid}')
            # r.hdel('live.uid_trades', uid)
            # r.hdel('live.uid_positions', uid)



    cached_strats = r.hgetall('live_strats')
    strats = manager.dict(cached_strats)
    ### READ ALL UIDS AND LOAD ALL STRATS IN A LIST
    for uid, wt in weights.items():
        wt = int(wt)
        if wt != 0 :
            if uid not in strats:
                strat_id = uid.split('_')[0]
                strat = strats_dict[strat_id]()
                strat.set_params_from_uid(uid)
                strat.weight = wt
                strats[uid] = strat            
                
        elif wt == 0 :
            if uid in strats:
                del strats[uid]
            
            r.hdel('live_strats', uid)
                
            assert strat.uid is not None, f'ERROR IN LOADING STRAT : {uid}' #; tg.ping(f'ERROR IN LOADING STRAT : {uid}')
            r.delete(f'live_mtm.{strat.uid}')
            # print(f'LOADED STRAT : {strat.uid} , WEIGHT : {wt}')
            

    print('TOTAL STRATS : ', len(strats))
    time.sleep(1)
    
    exchangeTOsymbol = r.get('exchangeTOsymbol')
    symbolTOexchange = r.get('symbolTOexchange')
    baskets_to_ignore = []
    baskets_to_trail = []
    sim_switch = False
    deleted = False
    active_clients = r.get('active_clients')
    if active_clients is None:
        active_clients = []

    live_clients = r.hgetall('live_clients')

    ## SLIPPAGE
    plot = False
    slippage = 0.005
    
    # pos_update_process = multiprocessing.Process(target=update_positions(), daemon=True)
    # pos_update_process.start()
    # print('CREATING PROCESS POOL')
    cpu_count = multiprocessing.cpu_count()
    with multiprocessing.Pool(min(cpu_count, len(strats))) as pool:
        print('PROCESS POOL CREATED')
        try:
            while True:
                system_timestamp = datetime.datetime.now()
                
                # MARKET CLOSE THRESHOLD
                if system_timestamp.time() > market_close_time  :    
                    if not sim:
                        print('Market Closed')
                        break

                #### MARKET START THRESHOLD ####
                if system_timestamp.time() < market_start_time and not sim:
                    print(f'MARKET OPENING IN {(datetime.datetime.combine(datetime.date.today(), market_start_time) - datetime.datetime.now()).total_seconds()}', sep='', end='\r', flush=True)
                    time.sleep(.5)
                    continue

                if system_timestamp.strftime('%H:%M') == market_start_time.strftime('%H:%M') and deleted == False :
                    deleted = True
                    for k in r.keys('live_client_mtm*'):
                        r.delete(k)
                    for k in r.keys('live_mtm*'):
                        r.delete(k)
                    for k in r.keys('test_mtm*'):
                        r.delete(k)

                    r.delete('live.curr_mtm')
                    # r.delete('sq_off_baskets')

                    # PUBLISH 9:07 CANDLE
                    _event = {'timestamp':datetime.datetime.combine(system_timestamp.date(), datetime.time(9, 7)), 'bar_complete':True}
                    _zipped_args = list(zip(strats.values(), repeat(_event)))
                    _strats = pool.starmap(process_event, _zipped_args)
                    for d in _strats:
                        for k,v in d.items():
                            strats[k] = v

                    # live_weights = r.hgetall('live_weights')
                    # for b, wts in live_weights.items():
                    #     for uid, wt in wts.items():
                    #         x = r.hget('live_strats', uid)
                    #         process_event(x, {'timestamp':datetime.datetime.combine(system_timestamp.date(), datetime.time(9, 7)), 'bar_complete':True})

                r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}", pickle.dumps(system_timestamp))
                
                if r.llen('EVENTS') == 0 and sim :
                    if sim_date == datetime.datetime.now().date() and system_timestamp.time() > market_close_time :
                        print('SIMULATION DAY OVER')
                        break
                    
                    if sim_date != datetime.datetime.now().date() :
                        print(' EVENTS QUEUE EMPTY')
                        break

                # PROCESSING EVENTS
                event = r.brpop('EVENTS', timeout=0.05)
                # print('reached here - ' , pickle.loads(event[1]), sim_switch, sim_date, r.llen('EVENTS'))
                    
                if event is not None :
                    iter_count += 1
                    event = pickle.loads(event[1])

                    print(f"{datetime.datetime.now().strftime('%H:%M:%S')} EVENT - {event['timestamp']}", sep='', end='\r', flush=True)

                    # if event['timestamp'].time() < datetime.time(9, 15) : 
                    #     continue
                    
                    if event['timestamp'].date() != sim_date:
                        print('EVENT DATE NOT MATCHING SIM DATE, NOT PROCESSING EVENT')
                        continue

                    # if event['timestamp'].time() == datetime.time(15, 29) : sim_switch = True
                    if event['timestamp'].date() != datetime.datetime.now().date() and not sim : 
                        print('PREVIOUS DAY TICK', event['timestamp'])
                        continue

                    if event['bar_complete']:
                        if event['timestamp'].time() == datetime.time(15, 29) : sim_switch = True

                        print(f" {system_timestamp}, PROCESSING EVENT : {event['timestamp']} ", sep='', end='\r', flush=True)
                        
                        zipped_args = list(zip(strats.values(), repeat(event)))
                        _strats = pool.starmap(process_event, zipped_args)
                        for d in _strats:
                            for k,v in d.items():
                                strats[k] = v
                        print(f"PROCESSED EVENT - {event['timestamp']} , SYSTEM TS - {system_timestamp}")

                        for basket, wts in live_weights.items():
                            # print('reached here - 2', basket, wts)
                            temp_strats = [strats[uid] for uid in wts.index]
                            if temp_strats is not None:
                                total_mtm = 0
                                basket_positions = {}
                                all_trades = sum([x.trades for x in temp_strats if x is not None], [])

                                # GET LIVE BASKET WISE POSITIONS
                                try:
                                    for dictionary in [x.positions for x in temp_strats if x is not None and len(x.positions) != 0]:
                                        for key, value in dictionary.items():
                                            if key in basket_positions:
                                                basket_positions[key] += value
                                            else:
                                                basket_positions[key] = value
                                                
                                            if basket_positions[key] == 0:
                                                del basket_positions[key]    
                                    
                                except Exception as e:
                                    print(f"ERROR IN LIVE POSITION AGGREGATION {event['timestamp']}",e)
                                    # logging.error(f"ERROR IN LIVE POSITION AGGREGATION {event['timestamp']} {e}")
                                    traceback.print_exc()
                                    basket_positions = {}

                                # if basket in baskets_to_ignore:
                                #     print(f"IGNORING BASKET : {basket}")
                                #     basket_positions = {}

                                r.hset(f'live_positions', basket, basket_positions)
                                r.hset('live_trades', basket, all_trades)
                                
                                if plot :
                                    if all_trades is not None and len(all_trades) != 0:
                                        unique_symbols = pd.Series([x['symbol'] for x in all_trades]).unique()
                                        rms_df = []
                                        day_contract_notes = []
                                        pnls = []
                                        day_pnl = []
                                        for s in unique_symbols:
                                            expiry = ei.parse_date_from_symbol(s)
                                            if expiry < event['timestamp'].date() :
                                                continue
                                            symbol_trades = [x for x in all_trades if x['symbol'] == s]
                                            
                                            buy_trades = [x for x in symbol_trades if x['qty_dir'] > 0]
                                            buy_qty = sum([x['qty_dir'] for x in buy_trades])
                                            buy_value = sum([x['value'] for x in buy_trades])
                                            buy_price = buy_value/buy_qty if buy_qty != 0 else 0

                                            sell_trades = [x for x in symbol_trades if x['qty_dir'] < 0]
                                            sell_qty = sum([x['qty_dir'] for x in sell_trades])
                                            sell_value = sum([x['value'] for x in sell_trades])
                                            sell_price = sell_value/sell_qty if sell_qty != 0 else 0

                                            net_qty = buy_qty + sell_qty
                                            net_value = buy_value + sell_value
                                            net_price = net_value/net_qty if net_qty != 0 else 0

                                            turnover = abs(buy_value) + abs(sell_value)
                                            turnover = round(turnover, 2)

                                            tick = ei.get_tick(event['timestamp'], s)
                                            ltp = tick['c']
                                            # ltp = r.get(f'ltp.{s}')
                                            theta = tick['theta'] * net_qty
                                            delta = tick['delta'] * net_qty
                                            gamma = tick['gamma'] * net_qty
                                            vega = tick['vega'] * net_qty

                                            pnl = net_value + (net_qty*ltp)
                                            pnls.append(pnl)
                                            friction = turnover *  slippage
                                    
                                            rms_df.append({'symbol': s, 'ltp': ltp, 'pnl': pnl - friction, 'turnover': turnover, 
                                                        'theta':theta ,'delta': delta, 
                                                        'net_qty': net_qty, 'net_price': net_price, 'net_value': net_value, 
                                                        'buy_qty': buy_qty, 'buy_price': buy_price, 'buy_value': buy_value, 
                                                        'sell_qty': sell_qty, 'sell_price': sell_price, 'sell_value': sell_value, 
                                                            'gamma': gamma, 'vega': vega
                                                        })     
                                        total_mtm = sum(pnls)
                                        r.hset('live_signal_rms_df', basket, rms_df)
                                        r.hset(f'live_mtm.{basket}', str(event['timestamp'].strftime('%d-%m-%Y %H:%M')), total_mtm)
                                        r.hset(f'curr_mtm', basket, total_mtm)   

                                # active_trades = sum([x.active_trades for x in temp_strats if x is not None], [])
                                # r.hset('live_active_trades', basket, active_trades)
                        
                        # print('reached here - 3', event)
                        zipped_args = list(zip(strats.values(), repeat(event)))
                        _strats = pool.starmap(calc_meta_data, zipped_args)
                        for d in _strats:
                            for k,v in d.items():
                                strats[k] = v

                        if plot :
                            for client in active_clients:
                                client_multiplier = live_clients[client]['client_multiplier'][0]
                                mtm = 0
                                for b, wt in client_multiplier.items():
                                    m = r.hget(f'live_mtm.{b}', str(event['timestamp'].strftime('%d-%m-%Y %H:%M')))
                                    if m is not None:
                                        mtm += m * wt
                                r.hset(f'test_mtm.{client}', event['timestamp'].strftime('%Y-%m-%d %H:%M'), mtm)
                        
                        r.set('CURRENT_EVENT', str(event['timestamp']))

                    r.lpush('COMPLETED_EVENTS', event)
                    r.hmset('live_strats', dict(strats))
                    # r.lpush('COMPLETED_EVENTS', event)
                    if sim_switch : sim = False

                # print('reached here - 4', event)
                    

        except KeyboardInterrupt:
            print('KEYBOARD INTERRUPT')
            pool.terminate()
            pool.join()    
            pool.close()
            
        except Exception as e:
            print(e)
            traceback.print_exc()
        
        finally: 
            r.delete('run_strats_pid')
        #     r.close()
            print('CLEANUP COMPLETE')
            sys.exit(0)    

                

                
                
    

