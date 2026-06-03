import pandas as pd, os, glob, sys, cProfile, threading
from xxx.live_ems import EventInterface
try:
    from xxx.brokers import XTS_Agent, XTS_AgentOld
except ImportError:
    from xxx.brokers import XTS_AgentOld
    XTS_Agent = None
from xxx.utility import *
from xxx.comms import Comms
from xxx.position_projector import PositionProjector
import direct_redis, traceback
import logging, hashlib
from dateutil import parser
import multiprocessing, pickle, numpy as np
from concurrent.futures import ThreadPoolExecutor



r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')
tg = Comms()
ei = EventInterface()
debug = True
MAX_THREADS = 8

pfolio_rms_mtms = {
    # 'btstexp' : -7e4, 
    # 'thetaN' : -7e4,
    'n0theta' : -4e4
    
}


def place_order_threadsafe(client, order_details):
    """ Wrapper function to place an order safely in a thread """
    try:
        return client.place_limit_order(order_details)
    except Exception as e:
        print("An error occurred while placing new order", str(e))
        return None

def modify_order_threadsafe(client, order_details):
    try:
        return client.modify_order(order_details)
    except Exception as e:
        print(f"An error occurred while modifying order {order_details['order_id']}", str(e))
        return None
    
def cancel_order_threadsafe(client, order_id):
    try:
        return client.cancel_order(order_id)
    except Exception as e:
        print(f"An error occurred while cancelling order for id: {order_id}", str(e))
        return None
    

def get_underlying(contract):
    if contract.startswith('NIFTY'):
        return 'NIFTY'
    elif contract.startswith('BANKNIFTY'):
        return 'BANKNIFTY'
    elif contract.startswith('FINNIFTY'):
        return 'FINNIFTY'
    elif contract.startswith('MIDCPNIFTY'):
        return 'MIDCPNIFTY'
    elif contract.startswith('SENSEX'):
        return 'SENSEX'
    else:
        raise ValueError(f'Unrecognized contract {contract}')
    
req_cols = ['TradingSymbol', 'TotalMTM', 'UnrealizedMTM', 'RealizedMTM', 'BuyAveragePrice', 'SellAveragePrice', 'OpenBuyQuantity', 'OpenSellQuantity', 'Quantity', 'BuyAmount', 'SellAmount', 'NetAmount', 'LTP', 'ExchangeInstrumentId']

from xxx.live_ems import freeze_qty_dict

##############################################################################################
INITIAL_PRICE_BUFFER = 0.1
MODIFY_WAIT_IN_SECS = 1
MODIFY_WAIT_IN_SECS_BSEFO = 1
CANCEL_THRESH_IN_SECS = 20
MODIFY_PRICE_BUFFER = 0.05
IMMEDIATE_FILL_THRESHOLD = 3

# sqoff_baskets = [
#     'ikigai',
#     'amogh',
#     'positional'
# ]

remove_frm_diff = ['NIFTY25021322650PE',
                    'NIFTY25021323200CE',
                    'NIFTY25021322700PE',
                    'NIFTY25021323450CE',
                    'NIFTY25021323550CE',
                    'NIFTY25021322800PE',
                    'NIFTY25021323300CE',
                    'NIFTY25021322750PE']

def launch_trading_agent(user=None):

    try:
        # if user == 'PAPER TRADING':            
        #     client_info = {'name':'PAPER TRADING', 'api_key':'82b577cceebf1c98c6c227', 'api_secret':'Ogoi232@Zf', 'client_id':'*****', 'xts_end_point':'https://developers.symphonyfintech.in/', 'client_multiplier':{'ikigai':1}}
        # else:
        client_info = r.hget('live_clients', user)
        if client_info is None:
            raise ValueError(f'Client {user} not found in live_clients')
            
        print(f"Launching Trading Agent for {user}")
        logging.basicConfig(filename=f'logs/clients/{user}.log', level=logging.INFO, format='%(asctime)s - %(message)s')
        logger = logging.getLogger(__name__)
        old_pid = r.hget('live_client_trader_pid', user)
        if old_pid is not None :
            try:
                os.kill(int(old_pid), 9)
                logger.info(f'Killed old PID {old_pid}')
            except ProcessLookupError :
                logger.info(f'Process {old_pid} not found, already dead, Starting new one')
            except Exception as e:
                logger.info(f'Error in killing old PID {old_pid} - {e}')
                print(f'Error in killing old PID {old_pid} - {e}')
                r.lpush('critical_tg', f'Error in killing old PID of client {user} {old_pid} - {e}')
                sys.exit(1)
                return
            
        pid = os.getpid()
        logger.info(f'PID : {pid}')
        r.hset('live_client_trader_pid', user, pid)

        while True:
            decision = market_hours(open_time=datetime.time(9, 15))
            if decision=='OPEN':
                print(f"##### MARKET OPEN :: Starting {user} {sys.argv[0].split('/')[-1][:-3].upper()}")
                r.lpush('critical_tg', f"##### MARKET OPEN :: Starting {user} {sys.argv[0].split('/')[-1][:-3].upper()}")
                # tg.ping(f"##### MARKET OPEN :: Starting {sys.argv[0].split('/')[-1][:-3].upper()}")
                break
            get_up_time=datetime.datetime.fromtimestamp(decision+time.time()).strftime('%H:%M:%S %A, %d-%b-%Y')
            print(f"{sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
            # tg.ping(f"{user} - {sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
            r.lpush('critical_tg', f"{user} - {sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
            time.sleep(decision)
        
        
        if user in ['SAMIR DOSHI', 'Maverick Fund', 'RISHABH CLI', 'PSJ']:
            client = XTS_Agent(client_info)
        else:
            client = XTS_AgentOld(client_info)            

        print('LOGGED IN')
        client.start_websocket()

        projector = PositionProjector(client.name)
        projector.load_overnight()
        last_mismatch_alert_ts = 0.0

        last_signal_book_len = None #len(sum(r.hgetall('live_trades').values(), []))
        r.hdel('pending_orders', client.name)
        r.hdel('rejected_orders', client.name)
        mtms = r.hgetall(f'live_client_ideal_mtm.{client.name}')
        for ts, mtm in mtms.items():
            if pd.to_datetime(ts).date() != datetime.datetime.now().date():
                r.hdel(f'live_client_ideal_mtm.{client.name}', ts)

        symbolTOexchange = r.get('symbolTOexchange')
        exchangeTOsymbol = r.get('exchangeTOsymbol')
        ind_baskets = r.get('ind_baskets')
        pos_baskets = r.get('pos_baskets')

        fresh_orders = []
        reject_orders = []
        orders_to_ignore = {}
        last_modified_dict = {}
        actual_mtm = 0
        iter_count = 0
        curr_active_tb = pd.DataFrame()
        
        last_second = None
        rms_hit = False
        ind_sq_off = False
        complete_sq_off = False
        init_time = time.time()
        client_multiplier_master = client_info['client_multiplier']

        drop_cols = ['MessageCode', 'childPositions', 'MessageVersion', 'TokenID', 
                    'IsInterOpPosition', 'StatisticsLevel', 'ApplicationType', 'SequenceNumber', 
                    'Marketlot', 'Multiplier', 'ProductType', 'ExchangeInstrumentID', 'ExchangeSegment','AccountID']

        tb_cols = ['LoginID', 'ClientID', 'AppOrderID', 'OrderReferenceID', 'GeneratedBy',
                    'ExchangeOrderID', 'OrderCategoryType', 'ExchangeSegment',
                    'ExchangeInstrumentID', 'OrderSide', 'OrderType', 'ProductType',
                    'TimeInForce', 'OrderPrice', 'OrderQuantity', 'OrderStopPrice',
                    'OrderStatus', 'OrderAverageTradedPrice', 'LeavesQuantity',
                    'CumulativeQuantity', 'OrderDisclosedQuantity',
                    'OrderGeneratedDateTime', 'ExchangeTransactTime', 'LastUpdateDateTime',
                    'OrderUniqueIdentifier', 'OrderLegStatus', 'LastTradedPrice',
                    'LastTradedQuantity', 'LastExecutionTransactTime', 'ExecutionID',
                    'TradingSymbol', 'ExecutionReportIndex', 'ApiOrderSource', 'IsSpread',
                    'MessageCode', 'MessageVersion', 'TokenID', 'ApplicationType',
                    'SequenceNumber']
        
        api_error_count = 0
        master_error_count = 0
        master_reset_count = 0
        r.hset('trader_error_count', client.name, master_error_count)
        mtm = 0
        last_timestamp = time.time() - 2
        delay_secs = 2
        # wall-clock cadence for REST polls (positions/order book authoritatively
        # re-sync the websocket-driven projector every ~12s; trade book and
        # balance keep their rarer cadence)
        POS_POLL_INTERVAL = 12.0
        OB_POLL_INTERVAL = 12.0
        TB_POLL_INTERVAL = 30.0
        BALANCE_POLL_INTERVAL = 138.0
        last_pos_fetch_ts = 0.0
        last_ob_fetch_ts = 0.0
        last_tb_fetch_ts = 0.0
        last_balance_fetch_ts = 0.0
        client_pos = None
        ob = []
        client_trade_book = []
        client_positions = []
        weekday = datetime.datetime.now().weekday()
        # weekday = 1
        
        sq_off_baskets = r.get('sq_off_baskets')
        if sq_off_baskets is None:
            sq_off_baskets = []
            
        
        executor = ThreadPoolExecutor()

        while True:            
            system_ts = datetime.datetime.now()
            tik = time.time()
            
            # FETCHING BASKET POSITIONS AND TRADES
            positions = {}
            all_trades = []
            rms_df = r.hget('live_client_rms_df', client.name)

            # weekday = r.get('weekday')
            # if weekday is None: weekday = 0
            client_multiplier = client_multiplier_master[weekday]
            
            if rms_df is not None:
                mtm = sum([x['TotalMTM'] for x in rms_df])

            sq_off_flag = r.hget('live_sq_off', client.name)
            ind_sq_off_flag = r.hget('live_ind_sq_off', client.name)
            
            if sq_off_flag == 1 or sq_off_flag == '1' or complete_sq_off:
                pass
            else:
                if not rms_hit:
                    if ind_sq_off_flag == 0 or ind_sq_off_flag == '0':
                        ind_sq_off = False
                    
                for basket, multiplier in client_multiplier.items():
                    basket_positions = r.hget('live_positions', basket)
                    if basket in sq_off_baskets:
                        continue    
                    
                    elif basket in pfolio_rms_mtms :
                        b_mtm = r.hget('curr_mtm', basket)
                        if b_mtm is None:
                            # print(f'{basket} - MTM NOT FOUND')
                            continue
                        if b_mtm < pfolio_rms_mtms[basket]:
                            print(f'{basket} - RMS HIT {b_mtm} < {pfolio_rms_mtms[basket]}')
                            logger.info(f'{basket} - RMS HIT {b_mtm} < {pfolio_rms_mtms[basket]}')
                            sq_off_baskets.append(basket)
                            r.set('sq_off_baskets', sq_off_baskets)
                            continue
                                
                    if ind_sq_off_flag == 1 or ind_sq_off_flag == '1':
                        ind_sq_off = True

                    ### IND RMS SQ OFF ###
                    if ind_sq_off and basket in ind_baskets:
                        continue

                    if 'rms_limit' in client_info:
                        if mtm < client_info['rms_limit'] :
                            rms_hit = True
                            complete_sq_off = True
                            continue

                        # if mtm < client_info['rms_limit'] and basket in ind_baskets:
                        #     ind_sq_off = True
                        #     rms_hit = True
                        #     continue

                    if basket_positions is not None :
                        for contract, qty in basket_positions.items():  
                            # REMOVING HEDGE FROM PSAR POSITIONS ( FOR SELECTED CLIENTS ) 
                            # if basket in ['positional_h'] and client.name not in ['SHAREINDIA', 'SRE', 'SAMIR DOSHI', 'PS']:
                            #     if qty > 0 :
                            #         continue

                            # if 'BANKNIFTY' in contract or 'FINNIFTY' in contract:
                            #     continue
                            if contract not in symbolTOexchange:
                                continue
                            
                            if symbolTOexchange[contract] not in positions:
                                positions[symbolTOexchange[contract]] = qty*multiplier
                            else:
                                positions[symbolTOexchange[contract]] += qty*multiplier

                            if positions[symbolTOexchange[contract]] == 0:
                                del positions[symbolTOexchange[contract]]

                ## REMOVE PATTERN FROM SIGNAL POSITIONS BLOCK
                if client.name in r.hkeys('remove_pattern_from_positions'):
                    pattern = r.hget('remove_pattern_from_positions', client.name)
                    if pattern is not None:
                        for contract, qty in positions.copy().items():
                            if pattern in exchangeTOsymbol[contract]:
                                positions.pop(contract)

                ## REMOVE SYMBOLS FROM SIGNAL POSITIONS BLOCK
                if client.name in r.hkeys('remove_symbols_from_positions'):
                    symbols = r.hget('remove_symbols_from_positions', client.name)
                    if symbols is not None and len(symbols) > 0:
                        for contract, qty in positions.copy().items():
                            if exchangeTOsymbol[contract] in symbols:
                                positions.pop(contract)

            ## FETCHING CLIENT POSITIONS (wall-clock paced; positions / OB ~12s,
            ## trade book ~30s, balance ~138s). Error codes are kept separate from
            ## the working list/dict references so a transient REST failure doesn't
            ## clobber the last good payload.
            pos_err_code = None
            ob_err_code = None
            tb_err_code = None
            if tik - last_timestamp > delay_secs:
                last_timestamp = tik
                iter_count += 1

                if iter_count == 1 or tik - last_pos_fetch_ts > POS_POLL_INTERVAL:
                    last_pos_fetch_ts = tik
                    _res = client.get_positions()
                    if isinstance(_res, int):
                        pos_err_code = _res
                    else:
                        client_pos = _res
                        if iter_count == 1:
                            r.hset('first_pos', client.name, client_pos)

                if iter_count == 1 or tik - last_ob_fetch_ts > OB_POLL_INTERVAL:
                    last_ob_fetch_ts = tik
                    _res = client.get_order_book()
                    if isinstance(_res, int):
                        ob_err_code = _res
                    else:
                        ob = _res
                        r.hset('live_user_ob', client.name, ob)

                if iter_count == 1 or tik - last_tb_fetch_ts > TB_POLL_INTERVAL:
                    last_tb_fetch_ts = tik
                    _res = client.get_trade_book()
                    if isinstance(_res, int):
                        tb_err_code = _res
                    else:
                        client_trade_book = _res
                        r.hset('live_user_tb', client.name, client_trade_book)

                if iter_count == 1 or tik - last_balance_fetch_ts > BALANCE_POLL_INTERVAL:
                    last_balance_fetch_ts = tik
                    mar = client.get_balance()
                    if type(mar) != int:
                        r.hset(f'live_rms_limits{client.name}', system_ts.strftime('%Y-%m-%d %H:%M')+':00' , round(float(mar['BalanceList'][0]['limitObject']['RMSSubLimits']['marginUtilized'])))
                        r.hset('curr_rms_limits', client.name, {'marginUtilized': round(float(mar['BalanceList'][0]['limitObject']['RMSSubLimits']['marginUtilized']))})

                if client.name in ['MARWADI']:
                    time.sleep(1)
                else:
                    time.sleep(0.2)
                
                if system_ts.time() > datetime.time(15, 21):
                    time.sleep(1)

            # Drain websocket order_updates into the projector every iter
            # (idempotent: cum_qty_seen per AppOrderID dedupes replays).
            projector.apply_orders(client.order_updates)

            if master_reset_count > 15:
                print(f'MASTER RESET COUNT EXCEEDED 15 FOR {client.name} ! Exiting Trader')
                r.lpush('critical_tg', f'FRESH ORDERS NOT EMPTY FOR {client.name} ! Exiting Trader')
                raise ValueError(f'MASTER RESET COUNT EXCEEDED 15 FOR {client.name} ! Exiting Trader')

            if pos_err_code == -2 or ob_err_code == -2 or tb_err_code == -2:
                print(f'{client.name} - RATE LIMITED, BACKING OFF 3 SEC (no relogin)')
                time.sleep(3)
                continue

            if pos_err_code in [0, -1] or ob_err_code in [0, -1] or tb_err_code in [0, -1]:
                print(f'{client.name} - API ERROR SLEEPING FOR 2 SEC')
                if ob_err_code in [0, -1]:
                    print(f'{client.name} - OB ERROR SLEEPING FOR 2 SEC')

                if pos_err_code in [0, -1]:
                    print(f'{client.name} - CLIENT POS ERROR SLEEPING FOR 2 SEC')

                if tb_err_code in [0, -1]:
                    print(f'{client.name} - CLIENT TRADE BOOK ERROR SLEEPING FOR 2 SEC')

                master_error_count += 1
                if api_error_count > 50 :
                    print(f'API ERROR COUNT EXCEEDED 5 FOR {client.name} ! Sleeping for 2sec')
                    logger.info(f'API ERROR COUNT EXCEEDED 5 FOR {client.name} ! Sleeping for 2sec')
                    # tg.ping(f'API ERROR COUNT EXCEEDED 5 FOR {client.name} ! Sleeping for 2sec')
                    # r.lpush('critical_tg', f'API ERROR COUNT EXCEEDED 5 FOR {client.name} ! Sleeping for 2sec')
                    time.sleep(2)
                    api_error_count = 0
                r.hset('trader_error_count', client.name, api_error_count)

                if master_error_count > 500 :
                    print(f'MASTER ERROR COUNT EXCEEDED 500 FOR {client.name} ! Exiting Trader')
                    r.lpush('critical_tg', f'MASTER ERROR COUNT EXCEEDED 500 FOR {client.name} ! Exiting Trader')
                    raise ValueError(f'MASTER ERROR COUNT EXCEEDED 500 FOR {client.name} ! Exiting Trader')
            
                if client.name in ['SAMIR DOSHI', 'Maverick Fund', 'RISHABH CLI', 'PSJ']:
                    client.hostlookup_relogin()
                else:
                    client.session_token = client.login_client_interactive()
                api_error_count += 1
                            
                time.sleep(2)
                logger.info(f'ERROR IN FETCHING OB/POS/TB LOGGING IN AGAIN {system_ts.strftime("%H:%M:%S")}')
                continue

            # If a fresh REST positions snapshot was taken this iter, snap the
            # projector to it (REST is authoritative) and log any mismatches that
            # existed between the projection and REST just before the overwrite.
            if pos_err_code is None and last_pos_fetch_ts == tik and isinstance(client_pos, dict) and 'positionList' in client_pos:
                client_positions = client_pos['positionList']
                mismatches = projector.snap_to_rest(client_positions)
                r.hset('live_user_positions_list', client.name, client_positions)
                if mismatches and tik - last_mismatch_alert_ts > 60:
                    last_mismatch_alert_ts = tik
                    preview = dict(list(mismatches.items())[:8])
                    logger.info(f'POSITION MISMATCH {client.name} preview={preview} total_diffs={len(mismatches)}')
                    r.lpush('dashboard_errors', f'{client.name} - POSITION MISMATCH (projected vs REST) preview={preview} total_diffs={len(mismatches)}')

            # If a fresh order book was fetched this iter, layer it on top of the
            # projector (idempotent; picks up any fills that hit OB after the REST
            # positions query was issued).
            if ob_err_code is None and last_ob_fetch_ts == tik and not isinstance(ob, int):
                projector.apply_orders(ob)

            # Use the projection as the source of truth for the diff vs signal positions.
            current_positions = projector.positions()
            r.hset('live_user_positions', client.name, current_positions)

            # logger.info('FETCHED CLIENT POSITIONS')

            ### EXIT CONDITION ###
            if system_ts.time() > market_close_time:
                print('MARKET CLOSED')
                logger.info('MARKET CLOSED')
                if os.path.exists(f'storage/backoffice/{system_ts.date()}/{client.name}') == False:
                    os.makedirs(f'storage/backoffice/{system_ts.date()}/{client.name}/')
                if os.path.exists(f'storage/backoffice/{system_ts.date()}/{client.name}/ob.csv') == False:
                    pd.DataFrame(ob).to_csv(f'storage/backoffice/{system_ts.date()}/{client.name}/ob.csv', index=False)
                    print('OB SAVED FOR ', client.name)
                if os.path.exists(f'storage/backoffice/{system_ts.date()}/{client.name}/net_positions.pkl.gz') == False:
                    pd.DataFrame(client_positions).to_pickle(f'storage/backoffice/{system_ts.date()}/{client.name}/net_positions.pkl.gz')
                    print('NET POSITIONS SAVED FOR ', client.name)
                if os.path.exists(f'storage/backoffice/{system_ts.date()}/{client.name}/trade_book.csv') == False:
                    client_trade_book = pd.DataFrame(client_trade_book)
                    client_trade_book.to_csv(f'storage/backoffice/{system_ts.date()}/{client.name}/trade_book.csv', index=False)
                    print('TRADE BOOK SAVED FOR ', client.name)
                if os.path.exists(f'storage/backoffice/{system_ts.date()}/{client.name}/rms_df.pkl') == False:
                    rms_df = r.hget('live_client_rms_df', client.name)
                    pd.DataFrame(rms_df).to_pickle(f'storage/backoffice/{system_ts.date()}/{client.name}/rms_df.pkl')
                    print('RMS DF SAVED FOR ', client.name)

                # SAVING OPEN TRADES
                open_trades = []
                # rms_df = r.hget('live_client_rms_df', client.name)
                # if rms_df is not None:
                #     pass

                for p, q in current_positions.items():
                    symbol_ = exchangeTOsymbol[p]
                    expiry = ei.parse_date_from_symbol(symbol_)
                    if expiry <= system_ts.date():
                        print(f'Expired Symbol {symbol_}, not adding it to open trades')
                        continue
                    
                    expiry_str = expiry.strftime('%d%b%Y').upper()
                    underlying = ei.get_underlying(symbol_)
                    strike = ei.parse_strike_from_symbol(symbol_)

                    symbol = underlying + ' ' + expiry_str + ' ' + symbol_[-2:] + ' ' + str(strike)
                    if q < 0:
                        action = 'SELL'
                    if q > 0:
                        action = 'BUY'

                    ltp = r.get(f'ltp.{symbol_}')

                    order_details = {"TradingSymbol": symbol, "ExchangeInstrumentID":p, 'OrderSide':action, 'OrderQuantity':abs(q), 'OrderAverageTradedPrice':ltp }
                    open_trades.append(order_details)
                
                if os.path.exists(f'storage/backoffice/{system_ts.date()}/{client.name}/open_trades.pkl') == False:
                    r.hset('prev_open_trades', client.name, open_trades)  
                    pd.DataFrame(open_trades).to_pickle(f'storage/backoffice/{system_ts.date()}/{client.name}/open_trades.pkl')
                    print('OPEN TRADES SAVED FOR ', client.name)

                # SAVING FRICTION DATA
                all_trades = []
                for basket, wt in client_multiplier.items():
                    basket_trades = r.hget('live_trades', basket)
                    bt_tb = pd.DataFrame(basket_trades)
                    if len(bt_tb) == 0:
                        continue
                    bt_tb['value'] = bt_tb['value'] * wt
                    bt_tb['qty_dir'] = bt_tb['qty_dir'] * wt
                    all_trades.extend(bt_tb.to_dict('records'))

                if all_trades is not None and len(all_trades) != 0:
                    unique_symbols = pd.Series([x['symbol'] for x in all_trades]).unique()
                    rms_df = []
                    pnls = []

                    for s in unique_symbols:

                        expiry = ei.parse_date_from_symbol(s)
                        if expiry <  datetime.datetime.now().date() :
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

                        ltp = r.get(f'ltp.{s}')
                        pnl = net_value + (net_qty*ltp)

                        pnls.append(pnl)
                        rms_df.append({'symbol': s, 'ltp': ltp, 'pnl': pnl, 'net_qty': net_qty, 'net_price': net_price, 'net_value': net_value, 'buy_qty': buy_qty, 'buy_price': buy_price, 'buy_value': buy_value, 'sell_qty': sell_qty, 'sell_price': sell_price, 'sell_value': sell_value})
                                
                if len(rms_df) > 0:
                    rms_df = pd.DataFrame(rms_df)
                    rms_df = rms_df.sort_values('symbol').reset_index(drop=True)
                    act_rms_df = r.hget('test_contract_notes', client.name)
                    act_rms_df = pd.DataFrame(act_rms_df)
                    act_rms_df = act_rms_df.sort_values('symbol').reset_index(drop=True)
                    final_rms = act_rms_df.merge(rms_df, on='symbol', suffixes=('_act', '_sig'), how='outer')
                    final_rms = final_rms.dropna()
                    final_rms = final_rms.set_index('symbol').astype(float)
                    
                    sorted_cols = final_rms.columns.tolist()
                    sorted_cols.sort()
                    sorted_cols.extend(['net_value_diff', 'buy_value_diff', 'sell_value_diff'])
                    final_rms['net_value_diff'] = final_rms['net_value_act'] - final_rms['net_value_sig']
                    final_rms['buy_value_diff'] = final_rms['buy_value_act'] - final_rms['buy_value_sig']
                    final_rms['sell_value_diff'] = final_rms['sell_value_act'] - final_rms['sell_value_sig']
                    final_rms = final_rms.sort_index()[sorted_cols]
                    r.hset(f'friction_analysis:{client.name}', system_ts.strftime('%Y-%m-%d'), final_rms)

                break
    
            ## CALCULATE DIFF
            diff = {}
            for contract, qty in positions.items():
                if int(contract) in current_positions:
                    diff[int(contract)] = qty - int(current_positions[int(contract)])
                else:
                    diff[int(contract)] = qty

                if diff[int(contract)] == 0:
                    del diff[int(contract)]

            for contract, qty in current_positions.items():
                if int(contract) not in positions:
                    diff[int(contract)] = -int(qty)

            ## REMOVE PATTERN FROM DIFF BLOCK
            if client.name in r.hkeys('remove_pattern_from_diff'):
                pattern = r.hget('remove_pattern_from_diff', client.name)
                if pattern is not None:
                    for contract, qty in diff.copy().items():
                        if pattern in exchangeTOsymbol[contract]:
                            diff.pop(contract)

            ## REMOVE SYMBOLS FROM DIFF BLOCK
            if client.name in r.hkeys('remove_symbols_from_diff'):
                symbols = r.hget('remove_symbols_from_diff', client.name)
                if symbols is not None and len(symbols) > 0:
                    for contract, qty in diff.copy().items():
                        if exchangeTOsymbol[contract] in symbols:
                            diff.pop(contract)

            diff_sorted = dict(sorted(diff.items(), key=lambda x: x[1], reverse=True))

            ##############################################################################################

            ob = ob + client.order_updates
            ob = list({(d['AppOrderID'], d['OrderStatus']): d for d in ob}.values())

            # SANITY CHECKS
            if len(ob) > 0:
                filled_order_ids = [x['AppOrderID'] for x in ob if x['OrderStatus'] in ['Filled'] and x['ExchangeSegment'] in ['NSEFO', 'BSEFO']] 
                cancelled_order_ids = [x['AppOrderID'] for x in ob if x['OrderStatus'] in ['Cancelled'] and x['ExchangeSegment'] in ['NSEFO', 'BSEFO']]
                reject_order_ids = [x['AppOrderID'] for x in ob if x['OrderStatus'] in ['Rejected']and x['ExchangeSegment'] in ['NSEFO', 'BSEFO']]
                replaced_order_ids = [x['AppOrderID'] for x in ob if x['OrderStatus'] in ['Replaced']and x['ExchangeSegment'] in ['NSEFO', 'BSEFO']]
                
                for order_id in fresh_orders:
                    if order_id in filled_order_ids:
                        print(f"Removing FILLED order {client.name} {order_id} {system_ts.strftime('%Y-%m-%d %H:%M:%S')}")
                        logger.info(f'Removing FILLED order {order_id}')
                        fresh_orders.remove(order_id)
                    elif order_id in cancelled_order_ids:
                        print(f"REMOVING CANCELLED order {client.name} {order_id} {system_ts.strftime('%Y-%m-%d %H:%M:%S')}")
                        logger.info(f'Removing CANCELLED order {order_id}')
                        can_reason = [x['CancelRejectReason'] for x in ob if x['AppOrderID'] == order_id][0]
                        symbol = [x['TradingSymbol'] for x in ob if x['AppOrderID'] == order_id][0]
                        qty = [x['OrderQuantity'] for x in ob if x['AppOrderID'] == order_id][0]
                        orderside = [x['OrderSide'] for x in ob if x['AppOrderID'] == order_id][0]
                        if can_reason != '' and 'Order Replaced' not in can_reason:
                            print(f'CANCELLED ORDER - {client.name} - {can_reason} {symbol} {qty} {orderside} {system_ts.strftime("%Y-%m-%d %H:%M:%S")}')
                            # logger.info(f'CANCELLED ORDER - {can_reason} {symbol} {qty} {orderside} {system_ts.strftime("%Y-%m-%d %H:%M:%S")}')
                            # r.lpush('critical_tg', f'CANCELLED ORDER - {client.name} - {can_reason} {symbol} {qty} {orderside} {system_ts.strftime("%Y-%m-%d %H:%M:%S")}')
                            # r.lpush('dashboard_errors', f'{client.name} - {can_reason} {symbol} {qty} {orderside} {system_ts.strftime("%Y-%m-%d %H:%M:%S")}')
                            
                        fresh_orders.remove(order_id)
                    elif order_id in reject_order_ids:
                        print(f"REJECTED order {client.name} {order_id} {system_ts.strftime('%Y-%m-%d %H:%M:%S')}")
                        logger.info(f'Removing REJECTED order {order_id}')
                        reject_reason = [x['CancelRejectReason'] for x in ob if x['AppOrderID'] == order_id][0]
                        r.lpush('critical_tg', f'REJECTED ORDER - {client.name} - {reject_reason} {system_ts.strftime("%Y-%m-%d %H:%M:%S")}')
                        r.lpush('dashboard_errors', f'{client.name} - {reject_reason} {system_ts.strftime("%Y-%m-%d %H:%M:%S")}')
                        reject_orders.append(order_id)

                        fresh_orders.remove(order_id)
                        r.hset('rejected_orders', client.name, len(reject_orders))
                    elif order_id in [y['order_id'] for x,y in orders_to_ignore.items()]:
                        print(f"IGNORING ORDER {client.name} {order_id} {system_ts.strftime('%Y-%m-%d %H:%M:%S')}")
                        logger.info(f'IGNORING ORDER {order_id}')
                        fresh_orders.remove(order_id)
                    # elif order_id in replaced_order_ids:
                    #     print(f"REMOVING REPLACED order {client.name} {order_id} {system_ts.strftime('%Y-%m-%d %H:%M:%S')}")
                    #     logger.info(f'Removing REPLACED order {order_id}')
                    #     fresh_orders.remove(order_id)

                    else:
                        if order_id not in [x['AppOrderID'] for x in ob]:
                            pass

            if len(reject_orders) > 15 :
                # tg.ping(f'Too many rejected ordersfor {client.name} ! Exiting Trader')
                r.lpush('critical_tg', f'rejected orders > 15 for {client.name} ! Exiting Trader')
                raise ValueError(' > 15 rejected orders!')
                
            # ...
            if len(ob) > 0:
                nonterminal_ob = [x for x in ob if x['OrderStatus'] not in ['Filled', 'Rejected', 'Cancelled',] and x['ExchangeSegment'] in ['NSEFO', 'BSEFO']]
                nonterminal_ob = [x for x in nonterminal_ob if x['AppOrderID'] not in filled_order_ids and x['AppOrderID'] not in cancelled_order_ids and x['AppOrderID'] not in reject_order_ids and x['LeavesQuantity'] != 0]
            else:
                nonterminal_ob = []
            
            r.hset('pending_orders', client.name, len(nonterminal_ob))
            # logger.info('SANITY CHECKS DONE')
            
            ### ORDER MGMT LOOP ###
            for order in nonterminal_ob :
                try:
                    # ...
                    order_id = order['AppOrderID']
                    status = order['OrderStatus']
                    action = order['OrderSide']
                    contract = order['ExchangeInstrumentID']
                    symbol = exchangeTOsymbol[contract]
                    order_status = order['OrderStatus']
                    old_limit_price = order['OrderPrice']
                    order_generated_time_str = order['OrderGeneratedDateTime']
                    qty = order['LeavesQuantity']
                    # order_generated_time = datetime.datetime.strptime(order_generated_time_str, "%d-%m-%Y %H:%M:%S")
                    
                    try:
                        # This will handle the 7-digit precision and the 'T' separator automatically
                        order_generated_time = parser.parse(order_generated_time_str)
                    except (ValueError, OverflowError):
                        # Fallback only if it's a very specific non-standard format
                        try:
                            order_generated_time = datetime.strptime(order_generated_time_str, "%d-%m-%Y %H:%M:%S")
                        except ValueError:
                            # Truncate to 26 chars: 'YYYY-MM-DDTHH:MM:SS.ffffff'
                            clean_str = order_generated_time_str[:26]
                            order_generated_time = datetime.strptime(clean_str, "%Y-%m-%dT%H:%M:%S.%f")
                    
                    
                    if qty == 0 and order_status == 'Replaced' :
                        print(f'ZERO QTY {client.name} {order_id} {symbol} {order_status} {old_limit_price}')
                        if order_id in fresh_orders:
                            fresh_orders.remove(order_id)
                        continue
                    #     client.cancel_order(order_id)
                    # check if recently modified --- if yes, continue
                    if 'SENSEX' in symbol:
                        MODIFY_WAIT = MODIFY_WAIT_IN_SECS_BSEFO
                    else:
                        MODIFY_WAIT = MODIFY_WAIT_IN_SECS

                    if order_id not in last_modified_dict:
                        last_modified_dict[order_id] = datetime.datetime.now() + datetime.timedelta(seconds=MODIFY_WAIT)
                    else:
                        if datetime.datetime.now() < last_modified_dict[order_id]:
                            print(f'WAITING FOR MODIFICATION {client.name} {system_ts} {action} {symbol} {qty} {old_limit_price} {status}')
                            continue
                        else:
                            last_modified_dict[order_id] = datetime.datetime.now() + datetime.timedelta(seconds=MODIFY_WAIT)
                    time_now = datetime.datetime.now()

                    # CANCLE THRESHOLD
                    if (time_now-order_generated_time).seconds >= CANCEL_THRESH_IN_SECS and time_now > order_generated_time:
                        print(f'cancling order {client.name} {system_ts}')
                        logger.info(f'Cancelling order {order_id}')
                        client.cancel_order(order_id)

                    # MODIFICATION LOOP
                    else:
                        ltp = r.get(f'ltp.{exchangeTOsymbol[contract]}')
                        if (time_now-order_generated_time).seconds < IMMEDIATE_FILL_THRESHOLD:
                            if action in ['BUY', 'Buy']:
                                new_limit_price = round(ltp*(1+MODIFY_PRICE_BUFFER), 1) #+ 0.05
                            elif action in ['SELL', 'Sell']:
                                new_limit_price = round(ltp*(1-MODIFY_PRICE_BUFFER), 1) #+ 0.05
                            else:
                                raise ValueError(f'Unrecognized action {action}')
                            
                        else:
                            new_limit_price = ltp
                            
                        if new_limit_price == 0:
                            new_limit_price = 0.05
                        
                        if new_limit_price == 0.05:
                            print(f'ZERO LTP {client.name} {exchangeTOsymbol[contract]} {qty} {ltp} {new_limit_price} {old_limit_price}')
                            continue

                        # ...
                        if new_limit_price == old_limit_price and order_status in ['New', 'Replaced']:
                            print(f'NO MODIFICATION REQUIRED {client.name} {order_id} {exchangeTOsymbol[contract]} {qty} {ltp} {new_limit_price} {old_limit_price}')
                            logger.info(f'NO MODIFICATION REQUIRED {order_id} {exchangeTOsymbol[contract]} {qty} {ltp} {new_limit_price} {old_limit_price}')
                            continue

                        if new_limit_price - old_limit_price > 0:
                            print(f'MODIFYING ORDER PRICE DIFF {client.name} - {action} {order_id} {exchangeTOsymbol[contract]} {qty} {ltp} {new_limit_price} {old_limit_price}')
                        
                        # print(f'ORDER MODIFICATION {client.name} {action} {order_id} {exchangeTOsymbol[contract]} QTY {qty} LTP {ltp} NEW LIMIT PRICE {new_limit_price} OLD LIMIT PRICE {old_limit_price}') 
                        logger.info(f'ORDER MODIFICATION {action} {ltp} {new_limit_price} {old_limit_price}')
                        # ...
                        if new_limit_price != old_limit_price:
                            order_details = {"appOrderID": order_id, 'modifiedProductType':'NRML',
                                            "modifiedOrderQuantity": qty, 'modifiedLimitPrice':new_limit_price,
                                            }
                            res = client.modify_order(order_details)
                            logger.info(f'ORDER MODIFICATION RESULT , {res}')

                        else:
                            logger.info(f'NO MODIFICATION REQUIRED new limit price = old limit price {order_id} {exchangeTOsymbol[contract]} {qty} {ltp} {new_limit_price} {old_limit_price}')
                except Exception as e:
                    print('ERROR IN MODIFYING ORDER - ', e)
                    traceback.print_exc()
                    print(order)
                    logger.info(order)
                    print(diff_sorted)
                    print(fresh_orders)
                    # tg.ping(f'ERROR IN MODIFYING ORDER {client.name} TRADER - {e} {order} {diff_sorted} {fresh_orders}')
                    r.lpush('critical_tg', f'ERROR IN MODIFYING ORDER {client.name} TRADER - {e} {order} {diff_sorted} {fresh_orders}')
            
            # logger.info('ORDER MGMT LOOP DONE')
            
            ### FRESH ORDER FIRING LOOP ###
            if len(fresh_orders) == 0 :
                init_time = time.time()

                for contract, qty in diff_sorted.items():
                    symbol_ = exchangeTOsymbol[contract]                            

                    if qty > 0:
                        action = 'BUY'
                    elif qty < 0:
                        action = 'SELL'
                    else:
                        logger.info(f'ZERO QTY {contract}')
                        print(f'ZERO QTY {client.name} {contract} {qty}')
                        continue
                    original_qty = abs(qty)
                    qty = abs(qty)

                    if 'SENSEX' in symbol_:
                        segment = 'BSEFO'
                    else:
                        segment = 'NSEFO'

                    underlying = ei.get_underlying(symbol_)
                    freeze_qty = freeze_qty_dict[underlying]
                    
                    qtys = []
                    while qty > freeze_qty:
                        qtys.append(freeze_qty)
                        qty -= freeze_qty
                    qtys.append(qty)

                    ltp = r.get(f'ltp.{symbol_}')
                    
                    if action == 'BUY':
                        limit_price = round(ltp*(1+INITIAL_PRICE_BUFFER), 1)
                    elif action == 'SELL':
                        limit_price = round(ltp*(1-INITIAL_PRICE_BUFFER), 1)
                    if limit_price == 0:
                        limit_price = 0.05

                    for qty in qtys:
                        # SANITY CHECKS
                        try:
                            assert abs(qty) <= abs(original_qty)
                        except AssertionError:
                            raise AssertionError(f'Order qty {abs(qty)} is NOT <= original qty {abs(original_qty)}')
                        
                        try:
                            assert abs(qty) > 0 
                        except AssertionError:
                            raise AssertionError(f'Order qty {abs(qty)} is NOT > 0')                       
                        
                        order_details = {"productType": 'NRML', "exchangeInstrumentID":contract, 'exchangeSegment':segment,
                                        "orderSide": action, "orderQuantity": qty, 'limitPrice':limit_price,
                                        "orderUniqueIdentifier": f'{system_ts.strftime("%Y-%m-%d %H:%M:%S")}'}
                        
                        a = client.place_limit_order(order_details) 

                        if a in [0, -1]:
                            print(f'ERROR IN PLACING ORDER {a}')
                            continue
                        
                        # Add new order ID to fresh orders
                        try:
                            order_id = a['AppOrderID']
                            print(client.name, action, abs(qty), 'NRML', symbol_, contract, segment, order_id, datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
                            logger.info(f"{action} {abs(qty)} NRML {symbol_} {contract} {order_id} {segment}")

                        except Exception as e:
                            print(a)
                            logger.info(a)
                            # print(a.json())
                            raise ValueError(f'ERR: {e} // {a} ')

                        if a == -1:
                            print('ERROR IN PLACING ORDER')

                            if client.name in ['Maverick Fund', 'SAMIR DOSHI', 'RISHABH CLI', 'PSJ']:
                                client.hostlookup_relogin()
                            else:
                                client.session_token = client.login_client_interactive()
                                
                        if 'SENSEX' in symbol_:
                            MODIFY_WAIT = MODIFY_WAIT_IN_SECS_BSEFO
                        else:
                            MODIFY_WAIT = MODIFY_WAIT_IN_SECS
                    
                        last_modified_dict[order_id] = datetime.datetime.now() + datetime.timedelta(seconds=MODIFY_WAIT)
                        fresh_orders.append(order_id)
                        logger.info(f'ORDER PLACED {order_id} {symbol_} {qty} {action} {limit_price} {ltp}')
                
            elif len(diff_sorted) > 0:
                # print(f'FRESH ORDERS NOT EMPTY {client.name} {system_ts} {init_time - time.time()}')
                if init_time - time.time() > CANCEL_THRESH_IN_SECS:
                    master_reset_count += 1
                    logger.info(f'RESETING FRESH ORDERS, INIT TIME EXCEEDED 100 SECS, OLD FRESH ORDERS - {fresh_orders}')
                    fresh_orders = []
                    init_time = time.time()
                    r.lpush('critical_tg', f'FRESH ORDERS NOT EMPTY, INIT TIME EXCEEDED 100 SECS, OLD FRESH ORDERS - {fresh_orders}')
                    raise ValueError(f'FRESH ORDERS NOT EMPTY, INIT TIME EXCEEDED 100 SECS, OLD FRESH ORDERS - {fresh_orders}')
                    

                # logger.info('FRESH ORDER FIRING LOOP DONE')
            print(f"{system_ts.strftime('%H:%M:%S %A, %d-%b-%Y')} ", sep='', end='\r', flush=True)
            r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}:{client.name}", pickle.dumps(system_ts))
            

    except KeyboardInterrupt:
        print('Keyboard Interrupt')
        # logger.info('Keyboard Interrupt')
        r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}:{user}", pickle.dumps('Keyboard Interrupt'))
        # tg.ping(f'Keyboard Interrupt in {user} Trader! Exiting Trader')
        r.lpush('critical_tg', f'Keyboard Interrupt in {user} Trader! Exiting Trader')
        # r.hdel('live_client_trader_pid', user)

    except Exception as e:
        print(e)   
        traceback.print_exc()
        # logger.info(f'ERROR {e} in {user} Trader! Exiting Trader {traceback.print_exc()}')
        # traceback.print_exc()
        # tg.ping(f'ERROR {e} in {user} Trader! Exiting Trader')
        r.lpush('critical_tg', f'ERROR {e} in {user} Trader! Exiting Trader')
        r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}:{user}", pickle.dumps(f'ERROR - {e} {system_ts}'))
        # r.hdel('live_client_trader_pid', user)
    
    finally:
        r.hdel('live_client_trader_pid', user)
        print(f'EXITING TRADER FOR {user}')
        # logger.info(f'EXITING TRADER FOR {user}')
        r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}:{user}", pickle.dumps('EXITING TRADER'))
        # tg.ping(f'EXITING TRADER FOR {user}')
        r.lpush('critical_tg', f'EXITING TRADER FOR {user}')
        sys.exit(0)
        
        
if __name__ == '__main__' :
    
    client = sys.argv[1]

    # SET CLIENTS FOR DAY)
    # clients = [
    #     'Maverick Fund', 
    #     'TORAS PRO', 
    #     'SHAREINDIA',
    #     #   'KARNA', 
    #     'PASHUPATI', 
    #     'MIHIR', 'MARWADI', 
    #     'AUREUM', 
    #     'SAMIR DOSHI', 
    #     'CROSSEAS',
    #      'SRE', 
    #     'SMC',
    #         #    'Amogh'
    #            ] # 
    # r.set('active_clients', clients)

    # profiler = cProfile.Profile()

    # def save_profile(profiler, client):
    #     """Periodically save profiling data."""
    #     while True:
    #         time.sleep(60*5)  # Save every 10 minutes
    #         profiler.dump_stats(f"{client}.prof")  # Save with timestamp
    #         print(f"Profile saved: {client}.prof")
    
    # if client == 'PS':
    #     print('launching PS profiler')
    #     try:
    #         profiler.enable()
            
    #         # Start a background thread to save profiles periodically
    #         saver_thread = threading.Thread(target=save_profile, args=(profiler, client), daemon=True)
    #         saver_thread.start()

    #         # Run the main function
    #         launch_trading_agent(client)

    #     finally:
    #         profiler.disable()
    #         profiler.dump_stats(f"{client}_final.prof")  # Save final profile
    #         print(f"Final profile saved: {client}_final.prof")

    # else:
    
    launch_trading_agent(client)

    # clients = ['Amogh']
    # clients = ['Maverick Fund']

    # with multiprocessing.Pool(len(clients)) as pool:
    #     pool.map(launch_trading_agent, clients)
    #     pool.close()
    #     pool.join()




    
