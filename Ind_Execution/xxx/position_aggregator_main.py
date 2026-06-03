import pandas as pd, numpy as np
import direct_redis, os, glob, sys, hashlib
import datetime, time, multiprocessing
import logging, traceback, pickle, math, gzip
import xxx.definitions as defs
from xxx.comms import Comms
from xxx.utility import *
from xxx.live_ems import *

tg = Comms()
di = DataInterface()
ei = EventInterface()

r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')
logging.basicConfig(filename='logs/position_aggregator.log', filemode='w', format='%(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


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
        x = r.hget('live_strats', strat.uid)
        if x is None : x = strat
        x.process_event(event)
        r.hset('live_strats', strat.uid, x)
    except Exception as e:
        traceback.print_exc()
        error_uids[strat.uid] += 1
        print(f'{e}, uid : {strat.uid} , count {error_uids[strat.uid]}, event {event}') #; tg.ping(f'{e}, uid : {strat.uid}, event {event}')
    r.set('l.error_uids', error_uids)

req_cols = ['TradingSymbol', 'TotalMTM', 'UnrealizedMTM', 'RealizedMTM', 'BuyAveragePrice', 'SellAveragePrice', 'OpenBuyQuantity', 'OpenSellQuantity', 'Quantity', 'BuyAmount', 'SellAmount', 'NetAmount', 'LTP', 'ExchangeInstrumentId']

if __name__ == '__main__':
    pid = os.getpid()
    r.set('position_aggregator_pid', pid)
    ### WAITING LOGIC TILL MARKET OPENS ###
    while True:
        decision = market_hours(open_time=datetime.time(9, 15, 5))
        if decision=='OPEN':
            print('##### MARKET OPEN :: Starting Position Aggregator #####')
            # tg.ping("MARKET OPEN :: Starting Position Aggregator #####")
            break
        get_up_time=datetime.datetime.fromtimestamp(decision+time.time()).strftime('%H:%M:%S %A, %d-%b-%Y')
        print(f"{sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
        # tg.ping(f"{sys.argv[0].split('/')[-1][:-3].upper()} - Login Credentials will be updated again @ {get_up_time}")
        time.sleep(decision)

    baskets_to_ignore = []
    baskets_to_trail = []
    exchangeTOsymbol = r.get('exchangeTOsymbol')
    symbolTOexchange = r.get('symbolTOexchange')
    clients = r.hgetall('live_clients')
    # print(clients)
    iter_count = 0
    prediction_done = False
    corporate_actions = False
    prediction = r.get('prediction')
    # weekday = 1 #
    weekday = datetime.datetime.now().weekday()

    while True:
        iter_count += 1
        system_timestamp = datetime.datetime.now()
        timestamp = datetime.datetime(system_timestamp.year, system_timestamp.month, system_timestamp.day, system_timestamp.hour, system_timestamp.minute, 0)
        curr_tick_ts = r.get('CURRENT_EVENT')
        curr_tick_ts = pd.to_datetime(curr_tick_ts)
        
        ### MARKET CLOSE THRESHOLD ##
        if system_timestamp.time() > market_close_time :
            print('Market Closed')
            time.sleep(3)
            # SAVING BLACKBOX FOR THE DAY
            print('SAVING BLACKBOX FOR THE DAY')
            if str(system_timestamp.date()) not in r.lrange('IND_BLACKBOX', 0, -1) :
                blackbox = {}
                live_weights = r.hgetall('live_weights')
                blackbox['weights'] = live_weights
                # PROCESSING LAST TIMESTAMP
                for b, wts in live_weights.items():
                    for uid, wt in wts.items():
                        x = r.hget('live_strats', uid)
                        process_event(x, {'timestamp':datetime.datetime.combine(system_timestamp.date(), datetime.time(15, 29)), 'bar_complete':True})

                strats_fr_day = r.hgetall('live_strats')
                blackbox['strats'] = strats_fr_day
                
                mtm_keys = r.keys('live_mtm.*')
                mtm_dict = {}
                for key in mtm_keys:
                    name = key.split('.')[-1]
                    mtm = r.hgetall(key)
                    mtm = {datetime.datetime.strptime(k, '%d-%m-%Y %H:%M'): float(v) for k,v in mtm.items()}
                    mtm = pd.Series(mtm)
                    mtm_dict[name] = mtm
                blackbox['mtm'] = mtm_dict

                pos_dict = r.hgetall('live_positions')
                blackbox['positions'] = pos_dict

                if not os.path.exists(defs.BLACKBOX_PATH):
                    os.makedirs(defs.BLACKBOX_PATH)

                with gzip.open(defs.BLACKBOX_PATH + f"{system_timestamp.date()}.pkl.gz", 'wb') as file:
                    pickle.dump(blackbox, file)
                    r.lpush('IND_BLACKBOX', str(system_timestamp.date()))

            # SAVING ORDER BOOKS
            for c, ob in r.hgetall('live_user_ob').items():
                if os.path.exists(f'storage/backoffice/{system_timestamp.date()}/{c}') == False:
                    os.makedirs(f'storage/backoffice/{system_timestamp.date()}/{c}', exist_ok=True)
                
                if os.path.exists(f'storage/backoffice/{system_timestamp.date()}/{c}/ob.csv') == False:
                    ob = pd.DataFrame(ob)
                    ob.to_csv(f'storage/backoffice/{system_timestamp.date()}/{c}/ob.csv', index=False)
                
                if os.path.exists(f'storage/backoffice/{system_timestamp.date()}/{c}/net_positions.pkl.gz') == False:
                    client_positions = r.hget('live_user_positions_list', c)
                    pd.DataFrame(client_positions).to_pickle(f'storage/backoffice/{system_timestamp.date()}/{c}/net_positions.pkl.gz')
                    print('ORDER BOOKS SAVED FOR ', c)

            # SAVING TRADE BOOKS
            for c, ob in r.hgetall('live_user_tb').items():
                if os.path.exists(f'storage/backoffice/{system_timestamp.date()}/{c}/trade_book.csv') == False:
                    ob = pd.DataFrame(ob)
                    ob.to_csv(f'storage/backoffice/{system_timestamp.date()}/{c}/trade_book.csv', index=False)
                    print('TRADE BOOKS SAVED FOR ', c)

            # SAVING CLIENT MTMS
            for c in clients:
                last_ts = datetime.datetime.combine(system_timestamp.date(), datetime.time(15, 29))
                pnl_fr_day = r.hget(f'test_mtm.{c}', str(last_ts))
                r.hset(f'daywise_client_pnl.{c}', str(system_timestamp.date()), pnl_fr_day)

            # SAVING OPEN POSITIONS
            for c, current_positions in r.hgetall('live_user_positions').items():
                open_trades = []
                for p, q in current_positions.items():
                    if p not in exchangeTOsymbol:
                        continue
                    symbol_ = exchangeTOsymbol[p]
                    expiry = ei.parse_date_from_symbol(symbol_)
                    if expiry <= system_timestamp.date():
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

                    order_details = {"TradingSymbol": symbol, "ExchangeInstrumentID":p, 'OrderSide':action, 'OrderQuantity':abs(q), 'OrderAverageTradedPrice':ltp}
                    open_trades.append(order_details)
                
                if os.path.exists(f'storage/backoffice/{system_timestamp.date()}/{c}/open_trades.pkl') == False:
                    r.hset('prev_open_trades', c, open_trades) 
                    pd.DataFrame(open_trades).to_pickle(f'storage/backoffice/{system_timestamp.date()}/{c}/open_trades.pkl')
                    print('OPEN POSITIONS SAVED FOR ', c)

            print('BLACKBOX CLOSED')
            break
        
        ### MARKET START THRESHOLD ###
        if system_timestamp.time() < market_start_time :
            time.sleep(.5)
            continue

        ### CALCULATE PREDICTION ###
        # SENSEX
        # if system_timestamp.time() >= datetime.time(11, 15) and not prediction_done and pd.to_datetime(r.hget('nearest_expiries', 'SENSEX'), format='%y%m%d').date() == system_timestamp.date():
        #     prediction_done = True
        #     straddle_data = ei.get_all_ticks_by_symbol('SENSEXSTRADDLE')
        #     straddle_data = straddle_data[straddle_data['timestamp'].dt.date == system_timestamp.date()]
        #     straddle_data = straddle_data[straddle_data['timestamp'].dt.time <= datetime.time(11, 15)]
        #     straddle_data = straddle_data.resample('10min', on='timestamp').agg({'o':'first', 'h':'max', 'l':'min', 'c':'last', }).between_time('09:15', '11:15').sort_values('timestamp').dropna()
        #     change = (straddle_data['c'] - straddle_data['c'].shift(1)).dropna()
        #     mean = change.mean()
        #     var = change.var()
        #     diff = straddle_data.iloc[0]['c'] - straddle_data.iloc[-1]['c']
        #     if mean < -3.191667 and diff < -38.3000:
        #         prediction = 1
        #     elif mean > -1.13 and diff > -13.60 :
        #         prediction = -1
        #     else:
        #         prediction = 0
        #     # r.set('prediction', prediction)
        #     print(f'Prediction for the day is {prediction}')
        #     tg.ping(f'Prediction for the day is {prediction}')

        ### SET PULSE ###
        r.set(f"pulse_{sys.argv[0].split('/')[-1][:-3]}", pickle.dumps(system_timestamp))
        
        live_weights = r.hgetall('live_weights')
        curr_mtms = {}
        greeks_df = []
        pos_greeks_dict = {}
        
        ### CALCULATING TRADE BUILDER MTMS & GREEKS ###
        trade_builder_trades = r.hget('live_trades', 'trade_builder')
        if trade_builder_trades is not None and len(trade_builder_trades) != 0:
            unique_symbols = pd.Series([x['symbol'] for x in trade_builder_trades]).unique()
            rms_df = []
            for s in unique_symbols:
                symbol_trades = [x for x in trade_builder_trades if x['symbol'] == s]
                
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
                
                tick = di.get_tick(timestamp, s)
                ltp = tick['c']
                theta = tick['theta'] * net_qty
                delta = tick['delta'] * net_qty
                gamma = tick['gamma'] * net_qty
                vega = tick['vega'] * net_qty
                
                pnl = net_value + (net_qty*ltp)
                rms_df.append({'symbol': s, 'ltp': ltp, 'pnl': pnl, 
                               'theta':theta ,'delta': delta, 
                               'net_qty': net_qty, 'net_price': net_price, 'net_value': net_value, 
                               'buy_qty': buy_qty, 'buy_price': buy_price, 'buy_value': buy_value, 
                               'sell_qty': sell_qty, 'sell_price': sell_price, 'sell_value': sell_value, 
                               'gamma': gamma, 'vega': vega
                               })     
            r.hset('live_signal_rms_df', 'trade_builder', rms_df)
            r.hset('live_mtm.trade_builder', str(system_timestamp.strftime('%d-%m-%Y %H:%M')), sum([x['pnl'] for x in rms_df]))
            r.set('curr_mtm.trade_builder', sum([x['pnl'] for x in rms_df]))
            curr_mtms['trade_builder'] = sum([x['pnl'] for x in rms_df])
            
        trade_builder_positions = r.hget('live_positions', 'trade_builder')
        if trade_builder_positions is not None and len(trade_builder_positions) != 0:
            try:
                delta = 0
                gamma = 0
                theta = 0
                vega = 0
                trade_builder_positions = pd.Series(trade_builder_positions)
                trade_builder_positions = trade_builder_positions[trade_builder_positions != 0]
                pos_greeks_df = {}
                for s, q in trade_builder_positions.items():
                    tick = ei.get_tick(curr_tick_ts, s)
                    delta += tick['delta'] * q
                    gamma += tick['gamma'] * q
                    theta += tick['theta'] * q
                    vega += tick['vega'] * q
                    pos_greeks_df[s] = {'delta': tick['delta']*q, 'gamma': tick['gamma']*q, 'theta': tick['theta']*q, 'vega': tick['vega']*q}
                pos_greeks_dict[basket] = pos_greeks_df
                greeks_df.append({'pfolio': 'trade_builder', 'delta': delta, 'gamma': gamma, 'theta': theta, 'vega': vega})
            except Exception as e:  
                traceback.print_exc()
        
                

        ### CALCULATING BASKETWISE MTMS & GREEKS ###
        for basket, wts in live_weights.items():
            # CALCULATE LIVE MTM
            try:
                all_trades = r.hget('live_trades', basket)
                if all_trades is not None and len(all_trades) != 0:
                    unique_symbols = pd.Series([x['symbol'] for x in all_trades]).unique()
                    rms_df = []
                    day_contract_notes = []
                    pnls = []
                    day_pnl = []
                    for s in unique_symbols:
                        expiry = di.parse_date_from_symbol(s)
                        if expiry < datetime.datetime.now().date() :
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

                        tick = di.get_tick(timestamp, s)
                        ltp = tick['c']
                        # ltp = r.get(f'ltp.{s}')
                        theta = tick['theta'] * net_qty
                        delta = tick['delta'] * net_qty
                        gamma = tick['gamma'] * net_qty
                        vega = tick['vega'] * net_qty

                        pnl = net_value + (net_qty*ltp)
                        pnls.append(pnl)
                        rms_df.append({'symbol': s, 'ltp': ltp, 'pnl': pnl, 
                                       'theta':theta ,'delta': delta, 
                                       'net_qty': net_qty, 'net_price': net_price, 'net_value': net_value, 
                                       'buy_qty': buy_qty, 'buy_price': buy_price, 'buy_value': buy_value, 
                                       'sell_qty': sell_qty, 'sell_price': sell_price, 'sell_value': sell_value, 
                                        'gamma': gamma, 'vega': vega
                                       })     
                    total_mtm = sum(pnls)
                    r.hset('live_signal_rms_df', basket, rms_df)
                else:
                    total_mtm = 0

            except Exception as e:
                # print(f"ERROR IN LIVE MTM CALCULATION {event['timestamp']}",e)
                # logging.error(f"ERROR IN LIVE MTM CALCULATION {event['timestamp']} {e}")
                traceback.print_exc()
                total_mtm = 0

            r.hset(f'live_mtm.{basket}', str(system_timestamp.strftime('%d-%m-%Y %H:%M')), total_mtm)
            curr_mtms[basket] = total_mtm
            r.hset(f'curr_mtm', basket, total_mtm)            

            # CALCULATE GREEKS
            try:
                delta = 0
                gamma = 0
                theta = 0
                vega = 0
                positions = r.hget('live_positions', basket)
                positions = pd.Series(positions)
                positions = positions[positions != 0]
                pos_greeks_df = {}
                for s, q in positions.items():
                    tick = ei.get_tick(curr_tick_ts, s)
                    delta += tick['delta'] * q
                    gamma += tick['gamma'] * q
                    theta += tick['theta'] * q
                    vega += tick['vega'] * q
                    pos_greeks_df[s] = {'delta': tick['delta']*q, 'gamma': tick['gamma']*q, 'theta': tick['theta']*q, 'vega': tick['vega']*q}
                pos_greeks_dict[basket] = pos_greeks_df
                greeks_df.append({'pfolio': basket, 'delta': delta, 'gamma': gamma, 'theta': theta, 'vega': vega})
            except Exception as e:  
                traceback.print_exc()
        
        r.set('curr_greeks', greeks_df)
                    
        ### CALCULATING CLIENTWISE MTMS ###
        active_clients = r.get('active_clients')
        if active_clients is None:
            active_clients = []
        client_greeks = []
        for client in clients.values():
            # print('CLIENT : ', client)
            if client['name'] not in active_clients:
                continue
            # 1ST METHOD ( USING XTS MTM FORMULA )
            rms_df = []
            pnls = []
            client_multiplier = client['client_multiplier'][weekday]
            pos = r.hget('live_user_positions_list', client["name"])
            if pos is None :
                continue
            for x in pos:
                symbol = x['TradingSymbol']
                expiry = datetime.datetime.strptime(symbol.split(' ')[1], '%d%b%Y').date()
                if expiry < datetime.datetime.now().date() :
                    # print('EXPIRED SYMBOL IN LIVE MTM CALCN - ', symbol)
                    continue                
                if float(x['OpenSellQuantity']) == 0:
                    realizedMTM = 0.0
                else:
                    totalSquaredOffQuantity = min(float(x['OpenBuyQuantity']), float(x['OpenSellQuantity']))
                    sellWeightedAvgPrice = float(x['SumOfTradedQuantityAndPriceSell']) / float(float(x['OpenSellQuantity']))
                    buyWeightedAvgPrice = float(x['SumOfTradedQuantityAndPriceBuy']) / float(x['OpenBuyQuantity']) if float(x['OpenBuyQuantity']) != 0 else 0.0
                    if math.isnan(buyWeightedAvgPrice):
                        buyWeightedAvgPrice = 0.0
                    if math.isnan(sellWeightedAvgPrice):
                        sellWeightedAvgPrice = 0.0
                    realizedMTM = totalSquaredOffQuantity * (sellWeightedAvgPrice - buyWeightedAvgPrice)
                # UnRealized MTM calculation
                if float(x['Quantity']) > 0:
                    squareOfPrice = r.get(f'ltp.{exchangeTOsymbol[int(x["ExchangeInstrumentId"])]}')
                    if squareOfPrice == 0.0:
                        unRealizedMTM = 0.0
                    else:
                        buyWeightedAvgPrice = float(x['SumOfTradedQuantityAndPriceBuy']) / float(x['OpenBuyQuantity'])
                        unRealizedMTM = abs(float(x['Quantity'])) * (squareOfPrice - buyWeightedAvgPrice) 
                else:
                    squareOfPrice = r.get(f'ltp.{exchangeTOsymbol[int(x["ExchangeInstrumentId"])]}')
                    if squareOfPrice == 0.0:
                        unRealizedMTM = 0.0
                    else:
                        sellWeightedAvgPrice = float(x['SumOfTradedQuantityAndPriceSell']) / float(x['OpenSellQuantity'])
                        if math.isnan(sellWeightedAvgPrice):
                            sellWeightedAvgPrice = 0.0
                        unRealizedMTM = abs(float(x['Quantity'])) * (sellWeightedAvgPrice - squareOfPrice) 
                # Total MTM calculation
                TotalMTM = realizedMTM + unRealizedMTM
                pnls.append(TotalMTM)
                x['LTP'] = squareOfPrice
                x['TotalMTM'] = TotalMTM
                x['RealizedMTM'] = realizedMTM
                x['UnrealizedMTM'] = unRealizedMTM
                rms_df.append({k: v for k, v in x.items() if k in req_cols})
            actual_mtm = sum(pnls)
            r.hset('live_client_rms_df', client["name"], rms_df)
            r.hset(f'live_client_mtm.{client["name"]}', system_timestamp.strftime('%Y-%m-%d %H:%M')+':00', sum(pnls))
            
            # 2ND METHOD ( USING TRADE BOOK )
            client_trade_book = r.hget('live_user_ob', client['name'])
            if client_trade_book in [0, -1, 1, None]:
                client_trade_book = []
            final_open_pos = r.hget('prev_open_trades', client['name'])
            
            tb = [x for x in client_trade_book if x['CumulativeQuantity'] != 0]
            extended_tb = tb + final_open_pos if final_open_pos is not None else tb
            xtsTOexchange = {x['TradingSymbol']: x['ExchangeInstrumentID'] for x in extended_tb}
            unique_symbols = pd.Series([x['TradingSymbol'] for x in  extended_tb]).unique()
            actual_contract_notes = []
            pnls_ = []
            for s in unique_symbols: 
                expiry = datetime.datetime.strptime(s.split(' ')[1], '%d%b%Y').date()
                if expiry < datetime.datetime.now().date() :
                    # print('EXPIRED SYMBOL IN LIVE MTM CALCN - ', s)
                    continue   
                symbol_trades = [x for x in extended_tb if x['TradingSymbol'] == s]
                exchange_instrument_id = symbol_trades[0]['ExchangeInstrumentID']

                buy_trades = [x for x in symbol_trades if x['OrderSide'] == 'BUY']
                buy_qty = sum([int(x['OrderQuantity']) for x in buy_trades])
                buy_value = sum([-1*int(x['OrderQuantity'])*float(x['OrderAverageTradedPrice']) for x in buy_trades])
                buy_price = -1*buy_value/buy_qty if buy_qty != 0 else 0

                sell_trades = [x for x in symbol_trades if x['OrderSide'] == 'SELL']
                sell_qty = sum([-1*int(x['OrderQuantity']) for x in sell_trades])
                sell_value = sum([int(x['OrderQuantity'])*float(x['OrderAverageTradedPrice']) for x in sell_trades])
                sell_price = -1*sell_value/sell_qty if sell_qty != 0 else 0

                net_qty = buy_qty + sell_qty
                net_value = buy_value + sell_value
                net_price = net_value/net_qty if net_qty != 0 else 0
                turnover = abs(buy_value) + abs(sell_value)

                ltp = r.get(f'ltp.{exchangeTOsymbol[exchange_instrument_id]}')
                pnl = net_value + (net_qty*ltp)
                pnls_.append(pnl)
                actual_contract_notes.append({'symbol': exchangeTOsymbol[xtsTOexchange[s]], 'ltp': ltp, 'pnl': round(pnl, 2), 'net_qty': net_qty, 'net_price': round(net_price, 2), 'net_value': net_value, 'buy_qty': buy_qty, 'buy_price': round(buy_price, 2), 'buy_value': buy_value, 'sell_qty': sell_qty, 'sell_price': round(sell_price, 2), 'sell_value': sell_value, 'turnover': turnover})
            r.hset('test_contract_notes', client["name"], actual_contract_notes)
            r.hset(f'test_mtm.{client["name"]}', system_timestamp.strftime('%Y-%m-%d %H:%M')+':00', sum(pnls_))

            ### CALCULATE IDEAL MTM ###
            ideal_mtm = 0
            basket_dist = {}
            for basket, multiplier in client_multiplier.items():
                if basket not in live_weights:
                    continue
                mtm = r.hget('curr_mtm', basket)
                ideal_mtm += mtm*multiplier
                basket_dist[basket] = mtm*multiplier
            r.hset('curr_client_basket_dist', client["name"], basket_dist)
            r.hset('curr_client_ideal_mtm', client["name"], ideal_mtm)
            r.hset(f'live_client_ideal_mtm.{client["name"]}', system_timestamp.strftime('%Y-%m-%d %H:%M')+':00', ideal_mtm)
            
            ### CALCULATE MARGIN ###
            total_margin = {}
            total_var = {}
            for basket in client_multiplier.keys():
                if basket not in live_weights:
                    # print('BASKET NOT FOUND IN LIVE WEIGHTS', basket)
                    continue
                margins = r.hmget('live.curr_margin', list(live_weights[basket].index))
                margins = [float(x)*client_multiplier[basket] for x in margins if x is not None]
                total_margin[basket] = sum(margins)
                var = r.hmget('live.curr_var', list(live_weights[basket].index))
                var = [float(x)*client_multiplier[basket] for x in var if x is not None]
                total_var[basket] = sum(var)
            curr_margin = sum([x for x in total_margin.values() if x is not None ])
            curr_var = sum([x for x in total_var.values() if x is not None ])
            r.hset('curr_client_margin', client["name"], curr_margin)
            r.hset('curr_client_var', client["name"], curr_var)
            r.hset('curr_client_vars', client["name"], total_var)
            r.hset(f'live_client_var.{client["name"]}', system_timestamp.strftime('%Y-%m-%d %H:%M')+':00', curr_var)
            r.hset(f'live_client_margin.{client["name"]}', system_timestamp.strftime('%Y-%m-%d %H:%M')+':00', curr_margin)

            ### CALCULATE GREEKS ###
            delta = 0
            gamma = 0
            theta = 0
            vega = 0
            positions = r.hget('live_user_positions', client["name"])
            if positions is not None:
                try:
                    positions = {exchangeTOsymbol[x]:y for x, y in positions.items() if y != 0 }
                    client_greeks_df = pd.Series()
                    for s, q in positions.items():
                        tick = ei.get_tick(timestamp, s)
                        delta += tick['delta'] * q
                        gamma += tick['gamma'] * q
                        theta += tick['theta'] * q
                        vega += tick['vega'] * q
                        # client_greeks_df.loc[s] = 
                    client_greeks.append({'Client': client["name"], 'delta': delta, 'gamma': gamma, 'theta': theta, 'vega': vega})
                except Exception as e:
                    print(f"ERROR IN CLIENT GREEKS CALCULATION {client['name']} {system_timestamp}",e)
                    traceback.print_exc()
            else: 
                pass
                # print(f"NO POSITIONS FOR {client['name']}")
        
        r.set('curr_client_greeks', client_greeks)
        mtm_string = ""
        for key, value in curr_mtms.items():
            mtm_string += f"{key}: {round(value)}, "
        mtm_string = mtm_string.rstrip(", ")
        print(f"{datetime.datetime.now().strftime('%H:%M:%S')}", sep='', end='\r', flush=True)

        time.sleep(1)




