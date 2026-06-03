import os,sys, pickle, redis, random
import requests, json, time, datetime, os, math
import pandas as pd, numpy as np
from kiteconnect import KiteConnect
from xxx.InteractiveSocketClient import OrderSocket_io
import direct_redis, traceback
import socketio
import threading

def _install_xts_read_loop(sid_client):
    """Workaround for XTS engine.io v4 server that never sends PING packets.

    Replaces engineio.Client._read_loop_websocket with one that:
      1. Calls ws.settimeout(None) at the top so recv() blocks indefinitely instead of timing out at 45s.
      2. Treats WebSocketTimeoutException as a retry (defense in depth).
      3. Still breaks on WebSocketConnectionClosedException (real TCP close) so legit disconnects trigger reconnect.
    Combined with the client-side keepalive emit, this keeps the connection alive for hours instead of 45s.
    """
    try:
        import websocket as _ws_lib
        from engineio import packet as _ep, base_client as _bc
        _eio = sid_client.eio
        if getattr(_eio, '__xts_readloop_patched__', False):
            return

        def _xts_read_loop_websocket():
            try:
                if _eio.ws is not None:
                    _eio.ws.settimeout(None)
            except Exception:
                pass

            while _eio.state == 'connected':
                p = None
                try:
                    p = _eio.ws.recv()
                    if len(p) == 0 and not _eio.ws.connected:
                        raise _ws_lib.WebSocketConnectionClosedException()
                except _ws_lib.WebSocketTimeoutException:
                    continue
                except _ws_lib.WebSocketConnectionClosedException:
                    _eio.logger.warning('WebSocket connection was closed, aborting')
                    _eio.queue.put(None)
                    break
                except Exception as _e:
                    if type(_e) is OSError and getattr(_e, 'errno', None) == 9:
                        _eio.logger.info('WebSocket connection is closing, aborting')
                    else:
                        _eio.logger.info(
                            'Unexpected error receiving packet: "%s", aborting', str(_e))
                    _eio.queue.put(None)
                    break
                try:
                    pkt = _ep.Packet(encoded_packet=p)
                except Exception as _e:
                    _eio.logger.info(
                        'Unexpected error decoding packet: "%s", aborting', str(_e))
                    _eio.queue.put(None)
                    break
                _eio._receive_packet(pkt)

            if _eio.write_loop_task:
                _eio.logger.info('Waiting for write loop task to end')
                _eio.write_loop_task.join()
            if _eio.state == 'connected':
                _eio._trigger_event('disconnect', _eio.reason.TRANSPORT_ERROR, run_async=False)
                try:
                    _bc.connected_clients.remove(_eio)
                except ValueError:
                    pass
                _eio._reset()
            _eio.logger.info('Exiting read loop task')

        _eio._read_loop_websocket = _xts_read_loop_websocket
        _eio.__xts_readloop_patched__ = True
    except Exception:
        pass

r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')
#---------------

dealer_client_ids = ['P01606', 'P01602', 'D003', 'DT118', 'PR307', 'P01557', 'P01581H', 'P01581I', 'ZZJ16105', 'P01581B']
paper_trading_client = {'name':'PAPER TRADING', 'api_key':'82b577cceebf1c98c6c227', 'api_secret':'Ogoi232@Zf', 'client_id':'*****', 'xts_end_point':'https://developers.symphonyfintech.in/'}

class XTS_AgentOld(socketio.Client):
    """
        client_info = {'api_key':'82b577cceebf1c98c6c227', 'api_secret':'Ogoi232@Zf', 'client_id':'asddasd', 'xts_end_point':'https://developers.symphonyfintech.in/'}
    """

    def __init__(self, client_info = paper_trading_client) -> None:
        self.name = client_info['name']
        self.xts_end_point = client_info['xts_end_point']
        self.client_id = client_info['client_id']
        self.api_key = client_info['api_key']
        self.api_secret = client_info['api_secret']
        self.session_token = self.login_client_interactive()
        print('LOG IN IN CLASS XTS_AgentOld')
        self.order_updates = []
        self.trades = []
        self.positions = []

        # WebSocket

        self.sid = socketio.Client(logger=True, engineio_logger=True)
        _install_xts_read_loop(self.sid)
        self.eventlistener = self.sid
        self.sid.on('connect', self.on_connect)
        self.sid.on('message', self.on_message)
        self.sid.on('joined', self.on_joined)
        self.sid.on('error', self.on_error)
        self.sid.on('order', self.on_order)
        self.sid.on('trade', self.on_trade)
        self.sid.on('position', self.on_position)
        self.sid.on('tradeConversion', self.on_tradeconversion)
        self.sid.on('logout', self.on_messagelogout)
        self.sid.on('disconnect', self.on_disconnect)
        
        self.port = self.xts_end_point 

        port = f'{self.port}/?token='

        # print(port, self.session_token, self.userID)

        self.connection_url = port + self.session_token + '&userID=' + self.userID + "&apiType=INTERACTIVE"

    
    def login_client_interactive(self):
        try:
            URL = self.xts_end_point + "interactive/user/session"
            Header = {'Content-Type': 'application/json'}
            data = {"secretKey": self.api_secret,
                    "appKey": self.api_key,
                    "source": "WEBAPI"}
            print(URL)
            response = requests.post(URL, data=json.dumps(data), headers=Header)
            print(response.text)
            if response.json()['type']=='success':
                self.user_id = self.userID = response.json()['result']['userID']
                return response.json()['result']['token']
            else:
                print(response.text)
                time.sleep(1)
                return 0
        except Exception as e:
            print(str(e))
            time.sleep(1)
            return 0


    def connect(self, headers={}, transports='websocket', namespaces=None, socketio_path='/interactive/socket.io',
                verify=False):
        """Connect to a Socket.IO server.
        :param url: The URL of the Socket.IO server. It can include custom
                    query string parameters if required by the server.
        :param headers: A dictionary with custom headers to send with the
                        connection request.
        :param transports: The list of allowed transports. Valid transports
                           are 'polling' and 'websocket'. If not
                           given, the polling transport is connected first,
                           then an upgrade to websocket is attempted.
        :param namespaces: The list of custom namespaces to connect, in
                           addition to the default namespace. If not given,
                           the namespace list is obtained from the registered
                           event handlers.
        :param socketio_path: The endpoint where the Socket.IO server is
                              installed. The default value is appropriate for
                              most cases.

        """
        """Connect to the socket."""
        url = self.connection_url

        """Connected to the socket."""
        self.sid.connect(
            url,
            headers=headers,
            transports=transports,
            namespaces=namespaces,
            socketio_path=socketio_path,
        )
        self.sid.wait()
        """Disconnect from the socket."""
        # self.sid.disconnect()

    def on_connect(self):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_connect', 'data':'Interactive socket connected successfully!'})
        """Connect from the socket"""
        print('Interactive socket connected successfully! YAAAAAY')

    def on_message(self):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_message', 'data':'I received a message!'})
        """On message from socket"""
        print('I received a message!')

    def on_joined(self, data):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_joined', 'data':data})
        """On socket joined"""
        print('Interactive socket joined successfully! FTWWWW ' + data)

    def on_error(self, data):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_error', 'data':data})
        """On receiving error from socket"""
        print('Interactive socket error!' + data)

    def on_order(self, data):
        self.order_updates.append(json.loads(data))
        # r.hset('order_updates', self.name, self.order_updates)
        
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_order', 'data':data})
        """On receiving order placed data from socket"""
        # print("Order placed!" + data)

    def on_trade(self, data):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_trade', 'data':data})
        """On receiving trade data from socket"""
        # print("Trade Received!" + data)

    def on_position(self, data):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_position', 'data':data})
        """On receiving position data from socket"""
        # print("Position Retrieved!" + data)

    def on_tradeconversion(self, data):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_tradeconversion', 'data':data})
        """On receiving trade conversion data from socket"""
        # print("Trade Conversion Received!" + data)

    def on_messagelogout(self, data):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_messagelogout', 'data':data})
        """On receiving user logout message"""
        print("User logged out!" + data)

    def on_disconnect(self):
        # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_disconnect', 'data':'Interactive Socket disconnected!'})
        """On receiving disconnection from socket"""
        print('Interactive Socket disconnected!')

    def get_emitter(self):
        """For getting event listener"""
        return self.eventlistener


    def start_websocket(self):
        ws_thread = threading.Thread(target=self.connect)
        ws_thread.daemon = True
        ws_thread.start()
        ka_thread = threading.Thread(target=self._keepalive_loop)
        ka_thread.daemon = True
        ka_thread.start()

    def _keepalive_loop(self):
        """Workaround for XTS engine.io v4 server that never sends PING packets.
        Emits a no-op socket.io event every ~20s while connected to keep the
        engineio write-loop queue non-empty and to provoke any server-side
        response that resets the read-loop 45s timeout."""
        while True:
            try:
                time.sleep(20)
                if not bool(getattr(self.sid, 'connected', False)):
                    continue
                self.sid.emit('ping', '')
            except Exception:
                time.sleep(5)

    def login_client_market(self):
        try:
            URL = self.xts_end_point + "marketdata/auth/login"
            Header = {'Content-Type': 'application/json'}
            data = {"secretKey": self.api_secret,
                    "appKey": self.api_key,
                    "source": "WEBAPI"}
            response = requests.post(URL, data=json.dumps(data), headers=Header)
            if response.json()['type']=='success':
                return response.json()['result']['token']
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def get_master_scripts(self):
        try:
            URL = self.xts_end_point + 'marketdata/instruments/master'
            params = {"exchangeSegmentList": ["NSEFO"]}
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.post(URL, data=json.dumps(params), headers=Header)
            if response.json()['type']=='success':
                return [r.split('|') for r in response.json()['result'].split('\n')]
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def XTS_QUOTE_MARKET(self, instrument_id):
        try:
            URL = self.xts_end_point + "marketdata/instruments/quotes"
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            data = {"instruments": [{"exchangeSegment": 2, "exchangeInstrumentID": instrument_id}],
                    "xtsMessageCode": 1512, "publishFormat": "JSON"}
            response = requests.post(URL, data=json.dumps(data), headers=Header)
            if response.json()['type']=='success':
                return json.loads(response.json()['result']['listQuotes'][0])['LastTradedPrice']
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def get_profile(self):
        try:
            URL = self.xts_end_point + 'interactive/user/profile?clientID=' + self.client_id
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.get(URL,headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text);return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def get_balance(self):
        try:
            URL = self.xts_end_point + 'interactive/user/balance?clientID=' + self.client_id
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.get(URL,headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text);return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def get_order_book(self):
        try:
            if self.client_id in dealer_client_ids:
                URL = self.xts_end_point + f'interactive/orders/dealerorderbook?clientID={self.client_id}' #+ self.client_id
            else:
                URL = self.xts_end_point + f'interactive/orders?clientID={self.client_id}' #+ self.client_id
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.get(URL,headers=Header)
            try:
                data = response.json()
            except Exception:
                print(response.text); return 0
            if isinstance(data, dict) and data.get('err') is True:
                inner = data.get('data') if isinstance(data.get('data'), dict) else {}
                code = (inner or {}).get('code') or data.get('code')
                print(response.text)
                if code == 'e-apirl-0004' or response.status_code == 429:
                    time.sleep(2)
                    return -2
                return 0
            if data.get('type')=='error' and data.get('code')=="e-session-0005":
                print(response.text);return -1
            if data.get('type')=='success':
                return data.get('result')
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0
            traceback.print_exc()

    def get_order_details(self, order_id):
        try:
            URL = self.xts_end_point + 'interactive/orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.get(URL,headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text); return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text); return 0
        except Exception as e:
            print(str(e)); return 0

    def get_trade_book(self):
        try:
            if self.client_id in dealer_client_ids:
                URL = self.xts_end_point + f'interactive/orders/dealertradebook?clientID={self.client_id}'
            else:
                URL = self.xts_end_point + f'interactive/orders/trades?clientID={self.client_id}' #+ self.client_id
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.get(URL,headers=Header)
            try:
                data = response.json()
            except Exception:
                print(response.text); return 0
            if isinstance(data, dict) and data.get('err') is True:
                inner = data.get('data') if isinstance(data.get('data'), dict) else {}
                code = (inner or {}).get('code') or data.get('code')
                print(response.text)
                if code == 'e-apirl-0004' or response.status_code == 429:
                    time.sleep(2)
                    return -2
                return 0
            if data.get('type')=='error' and data.get('code')=="e-session-0005":
                print(response.text);return -1
            if data.get('type')=='success':
                return data.get('result')
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def get_positions(self):
        try:
            if self.client_id in dealer_client_ids:
                URL = self.xts_end_point + f'interactive/portfolio/dealerpositions?dayOrNet=NetWise&clientID={self.client_id}'
            else:
                URL = self.xts_end_point + 'interactive/portfolio/positions?dayOrNet=NetWise&clientID=%s'%(self.client_id)
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.get(URL,headers=Header)
            try:
                data = response.json()
            except Exception:
                print(response.text); return 0
            if isinstance(data, dict) and data.get('err') is True:
                inner = data.get('data') if isinstance(data.get('data'), dict) else {}
                code = (inner or {}).get('code') or data.get('code')
                print(response.text)
                if code == 'e-apirl-0004' or response.status_code == 429:
                    time.sleep(2)
                    return -2
                return 0
            if data.get('type')=='error' and data.get('code')=="e-session-0005":
                print(response.text);return -1
            if data.get('type')=='success':
                return data.get('result')
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def get_day_positions(self):
        try:
            if self.client_id in dealer_client_ids or self.name in ['KARNA']:
                URL = self.xts_end_point + f'interactive/portfolio/dealerpositions?dayOrNet=DayWise&clientID={self.client_id}'
            else:
                URL = self.xts_end_point + 'interactive/portfolio/positions?dayOrNet=DayWise&clientID=%s'%(self.client_id)
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.get(URL,headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text);return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0

    def place_order(self, order_details):
        try:
            URL = self.xts_end_point + 'interactive/orders'
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            order_details.update({"exchangeSegment":"NSEFO", "timeInForce":"DAY",
                                        "disclosedQuantity":0,"limitPrice":0, "stopPrice":0})
            order_details['clientID'] = '*****'
            response = requests.post(URL, data=json.dumps(order_details), headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text);return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text);return 0
        except Exception as e:
            print('Exception -' + str(e)); return 0

    def place_order_SL(self, order_details, sl_price):
        try:
            URL = self.xts_end_point + 'interactive/orders'
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            order_details.update({"exchangeSegment":"NSEFO", "timeInForce":"DAY",
                                "disclosedQuantity":0,"limitPrice":int(sl_price*1.5),
                                "stopPrice":int(sl_price)})
            order_details['clientID'] = self.client_id
            response = requests.post(URL, data=json.dumps(order_details), headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text);return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text);return 0
        except Exception as e:
            print(str(e)); return 0
        
    # order_details = {"exchangeSegment": "NSEFO", "exchangeInstrumentID": 49477,
    #    "productType": "MIS",    "orderSide": "BUY",   "orderQuantity": 300,   "limitPrice": 294.55,  }
    def place_limit_order(self, order_details):
        try:
            URL = self.xts_end_point + 'interactive/orders'
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            
            order_details.update({"stopPrice": 0, "timeInForce": "DAY",
                                "orderType": "LIMIT", "disclosedQuantity": 0,})
            order_details['clientID'] = '*****'
            response = requests.post(URL, data=json.dumps(order_details), headers=Header)
            # return response.json()
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text); return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text); return 0
        except Exception as e:
            print(str(e)); return 0


    # order_details = { "appOrderID": 1100031806, "modifiedProductType": "MIS", "modifiedOrderQuantity": 1200, "modifiedLimitPrice": 470, }
    def modify_order(self, order_details):
        try:
            URL = self.xts_end_point + 'interactive/orders'
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            
            order_details = {k: int(v) if isinstance(v, np.int64) else v for k, v in order_details.items()}
            
            order_details.update({"modifiedStopPrice": 0, "modifiedTimeInForce": "DAY",
                                "modifiedOrderType": "LIMIT", "modifiedDisclosedQuantity": 0,})
            order_details['clientID'] = '*****'
            response = requests.put(URL, data=json.dumps(order_details), headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text); return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text); return 0
                # print(response.text); telegram_msg(str(response.text)); return 0
        except Exception as e:
            print(str(e)); return 0

    def cancel_order(self, order_id):
        try:
            URL = self.xts_end_point + 'interactive/orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            response = requests.delete(URL, headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text); return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text); return 0
        except Exception as e:
            print(str(e)); return 0
    
    def place_cover_order(self, order_details):
        try:
            URL = self.xts_end_point + 'interactive/orders/cover'
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            
            order_details.update({"timeInForce": "DAY",
                                "orderType": "LIMIT", "disclosedQuantity": 0,})
            order_details['clientID'] = self.client_id
            response = requests.post(URL, data=json.dumps(order_details), headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text); return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text); return 0
                # print(response.text); telegram_msg(str(response.text)); return 0
        except Exception as e:
            print(str(e)); return 0
        
    def exit_cover_order(self, order_id):
        try:
            URL = self.xts_end_point + 'interactive/orders/cover'
            Header = {'Content-Type': 'application/json',
                    'authorization':self.session_token}
            
            order_details = {"appOrderID": order_id }
            
            response = requests.put(URL, data=json.dumps(order_details), headers=Header)
            if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
                print(response.text); return -1
            if response.json()['type']=='success':
                return response.json()['result']
            else:
                print(response.text); return 0
                # print(response.text); telegram_msg(str(response.text)); return 0
        except Exception as e:
            print(str(e)); return 0
        

# class XTS_Agent:
#     """
#         client_info = {'api_key':'82b577cceebf1c98c6c227', 'api_secret':'Ogoi232@Zf', 'client_id':'asddasd', 'xts_end_point':'https://developers.symphonyfintech.in/'}
#     """

#     def __init__(self, client_info = paper_trading_client) -> None:
#         self.user_id = client_info['user_id']
#         self.name = client_info['name']
#         self.xts_end_point_interactive = client_info['xts_end_point_interactive']
#         self.client_id = client_info['client_id']
#         self.api_key = client_info['api_key']
#         self.api_secret = client_info['api_secret']
#         # self.session_token = self.login_client_interactive()
#         self.xts_end_point_host = client_info['xts_end_point']
#         hostlookup_result = self.hostlookup_url()
#         self.xts_end_point = hostlookup_result["connectionString"] + '/'
#         self.unique_key = hostlookup_result["uniqueKey"]
#         self.session_token = self.login_client_hostlookup()
#         print(f'Host login url for user : {self.name} : {self.xts_end_point}')
#         # r.hset('xts_session_token', self.name, self.session_token)

#     def hostlookup_relogin(self):
#         hostlookup_result = self.hostlookup_url()
#         self.xts_end_point = hostlookup_result["connectionString"] + '/'
#         self.unique_key = hostlookup_result["uniqueKey"]
#         self.session_token = self.login_client_hostlookup()

#     def hostlookup_url(self):
#         try:
#             URL = self.xts_end_point_host + "hostlookup"
#             Header = {'Content-Type': 'application/json'}
#             data = {
#                     "AccessPassword": "2021HostLookUpAccess",
#                     "version": "interactive_1.0.1"
#                     }
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             # print(response.text)
#             if response.json()['type']==True:
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     def login_client_hostlookup(self):
#         try:
#             URL = self.xts_end_point + "user/session"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "uniqueKey": self.unique_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             # print(response.text)
#             if response.json()['type']=='success':
#                 return response.json()['result']['token']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def login_client_interactive(self):
#         try:
#             URL = self.xts_end_point_interactive + "interactive/user/session"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             # print(response.text)
#             self.user_id_xts = self.userID = response.json()['result']['userID']
#             r.hset('xts_userId', self.name, self.user_id_xts)
#             print(f'user_id : {self.user_id_xts}')
#             if response.json()['type']=='success':
#                 return response.json()['result']['token']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def login_client_market(self):
#         try:
#             URL = self.xts_end_point + "marketdata/auth/login"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             if response.json()['type']=='success':
#                 return response.json()['result']['token']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_master_scripts(self):
#         try:
#             URL = self.xts_end_point + 'marketdata/instruments/master'
#             params = {"exchangeSegmentList": ["NSEFO"]}
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.post(URL, data=json.dumps(params), headers=Header)
#             if response.json()['type']=='success':
#                 return [r.split('|') for r in response.json()['result'].split('\n')]
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def XTS_QUOTE_MARKET(self, instrument_id):
#         try:
#             URL = self.xts_end_point + "marketdata/instruments/quotes"
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             data = {"instruments": [{"exchangeSegment": 2, "exchangeInstrumentID": instrument_id}],
#                     "xtsMessageCode": 1512, "publishFormat": "JSON"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             if response.json()['type']=='success':
#                 return json.loads(response.json()['result']['listQuotes'][0])['LastTradedPrice']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     def place_order_PSL(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             order_details.update({"orderType": "StopLimit","exchangeSegment":"NSEFO", "timeInForce":"DAY",
#                                 "disclosedQuantity":0})
#             order_details['clientID'] = self.client_id
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(f"Error while placing psl order {e}"); return 0

#     def get_profile(self):
#         try:
#             URL = self.xts_end_point + 'user/profile?clientID=' + self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_balance(self):
#         try:
#             URL = self.xts_end_point + 'user/balance?clientID=' + self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(f'Exception in get balance : {str(e)}'); return 0

#     def get_order_book(self):
#         try:
#             URL = self.xts_end_point + f'orders?clientID={self.client_id}' #+ self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(f'Order book error : {str(e)}'); return 0
#             traceback.print_exc()

#     def get_order_details(self, order_id):
#         try:
#             URL = self.xts_end_point + 'orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_trade_book(self):
#         try:
#             URL = self.xts_end_point + f'orders/trades?clientID={self.client_id}' #+ self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(f'Trade book error : {str(e)}'); return 0

#     def get_positions(self):
#         try:
#             URL = self.xts_end_point + 'portfolio/positions?dayOrNet=NetWise&clientID=%s'%(self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(f'Positions get error : {str(e)}, time : {datetime.datetime.now().time()}'); return 0

#     def place_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             order_details.update({"timeInForce":"DAY", "orderType": "MARKET",
#                                         "disclosedQuantity":0,"limitPrice":0, "stopPrice":0})
#             order_details['clientID'] = self.client_id
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(f'Place Order Error : {str(e)}'); return 0

#     def place_order_SL(self, order_details, sl_price):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             order_details.update({"exchangeSegment":"NSEFO", "timeInForce":"DAY",
#                                 "disclosedQuantity":0,"limitPrice":int(sl_price*1.5),
#                                 "stopPrice":int(sl_price)})
#             order_details['clientID'] = self.client_id
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     # order_details = {"exchangeSegment": "NSEFO", "exchangeInstrumentID": 49477,
#     #    "productType": "MIS",    "orderSide": "BUY",   "orderQuantity": 300,   "limitPrice": 294.55,  }
#     def place_limit_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
            
#             order_details.update({"stopPrice": 0, "timeInForce": "DAY",
#                                 "orderType": "LIMIT", "disclosedQuantity": 0,})
#             order_details['clientID'] = self.client_id
#             # print(f'Order details : {order_details}')
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             # return response.json()
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(f'Place limit order error : {str(e)}'); return 0

#     # order_details = { "appOrderID": 1100031806, "modifiedProductType": "MIS", "modifiedOrderQuantity": 1200, "modifiedLimitPrice": 470, }
#     def modify_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
            
#             order_details = {k: int(v) if isinstance(v, np.int64) else v for k, v in order_details.items()}
            
#             order_details.update({"modifiedStopPrice": 0, "modifiedTimeInForce": "DAY",
#                                 "modifiedOrderType": "LIMIT", "modifiedDisclosedQuantity": 0,})
#             order_details['clientID'] = self.client_id
#             response = requests.put(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#                 # print(response.text); telegram_msg(str(response.text)); return 0
#         except Exception as e:
#             print(f'Modify Order error : {str(e)}'); return 0

#     def cancel_order(self, order_id):
#         try:
#             URL = self.xts_end_point + 'orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.session_token}
#             response = requests.delete(URL, headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(f'Cancel Order error : {str(e)}'); return 0


# class XTS_AgentWS(socketio.Client):
#     """
#         client_info = {'api_key':'82b577cceebf1c98c6c227', 'api_secret':'Ogoi232@Zf', 'client_id':'asddasd', 'xts_end_point':'https://developers.symphonyfintech.in/'}
#     """

#     def __init__(self, client_info = paper_trading_client) -> None:
#         self.name = client_info['name']
#         self.xts_end_point = client_info['xts_end_point']
#         self.xts_end_point_interactive = client_info['xts_end_point_interactive']
#         self.client_id = client_info['client_id']
#         self.api_key = client_info['api_key']
#         self.api_secret = client_info['api_secret']

#         if self.name in ['SRE', 'Amogh']:
#             self.token = self.login_client_interactive()
#         else:
#             hostlookup_result = self.hostlookup_url()
#             self.xts_end_point = hostlookup_result["connectionString"] + '/'
#             self.unique_key = hostlookup_result["uniqueKey"]
#             self.token = self.login_client_hostlookup()
#         print(f'Host login url for user : {self.name} : {self.xts_end_point}')
        
#         self.order_updates = []
#         self.trades = []
#         self.positions = []

#         # WebSocket
#         self.sid = socketio.Client(logger=True, engineio_logger=True)
#         self.eventlistener = self.sid
#         self.sid.on('connect', self.on_connect)
#         self.sid.on('message', self.on_message)
#         self.sid.on('joined', self.on_joined)
#         self.sid.on('error', self.on_error)
#         self.sid.on('order', self.on_order)
#         self.sid.on('trade', self.on_trade)
#         self.sid.on('position', self.on_position)
#         self.sid.on('tradeConversion', self.on_tradeconversion)
#         self.sid.on('logout', self.on_messagelogout)
#         self.sid.on('disconnect', self.on_disconnect)
        
#         self.port = self.xts_end_point_interactive

#         port = f'{self.port}/?token='

#         self.connection_url = port + self.token + '&userID=' + self.userID + "&apiType=INTERACTIVE"

#     def hostlookup_url(self):
#         try:
#             URL = self.xts_end_point + "hostlookup"
#             Header = {'Content-Type': 'application/json'}
#             data = {
#                     "AccessPassword": "2021HostLookUpAccess",
#                     "version": "interactive_1.0.1"
#                     }
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             # print(response.text)
#             if response.json()['type']==True:
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     def hostlookup_relogin(self):
#         hostlookup_result = self.hostlookup_url()
#         self.xts_end_point = hostlookup_result["connectionString"] + '/'
#         self.unique_key = hostlookup_result["uniqueKey"]
#         self.token = self.login_client_hostlookup()

#     def login_client_hostlookup(self):
#         try:
#             URL = self.xts_end_point + "user/session"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "uniqueKey": self.unique_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             # print(response.text)
#             if response.json()['type']=='success':
#                 self.user_id = self.userID = response.json()['result']['userID']
#                 return response.json()['result']['token']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def login_client_interactive(self):
#         try:
#             URL = self.xts_end_point_interactive + "user/session"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             print(response.text)
#             if response.json()['type']=='success':
#                 self.user_id = self.userID = response.json()['result']['userID']
#                 return response.json()['result']['token']
#             else:
#                 print(response.text)
#                 time.sleep(1)
#                 return 0
#         except Exception as e:
#             print(str(e))
#             time.sleep(1)
#             return 0


#     def connect(self, headers={}, transports='websocket', namespaces=None, socketio_path='/socket.io',
#                 verify=False):
#         """Connect to a Socket.IO server.
#         :param url: The URL of the Socket.IO server. It can include custom
#                     query string parameters if required by the server.
#         :param headers: A dictionary with custom headers to send with the
#                         connection request.
#         :param transports: The list of allowed transports. Valid transports
#                            are 'polling' and 'websocket'. If not
#                            given, the polling transport is connected first,
#                            then an upgrade to websocket is attempted.
#         :param namespaces: The list of custom namespaces to connect, in
#                            addition to the default namespace. If not given,
#                            the namespace list is obtained from the registered
#                            event handlers.
#         :param socketio_path: The endpoint where the Socket.IO server is
#                               installed. The default value is appropriate for
#                               most cases.

#         """
#         """Connect to the socket."""
#         url = self.connection_url

#         """Connected to the socket."""
#         self.sid.connect(
#             url,
#             headers=headers,
#             transports=transports,
#             namespaces=namespaces,
#             socketio_path=socketio_path,
#         )
#         self.sid.wait()
#         """Disconnect from the socket."""
#         # self.sid.disconnect()

#     def on_connect(self):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_connect', 'data':'Interactive socket connected successfully!'})
#         """Connect from the socket"""
#         print('Interactive socket connected successfully! YAAAAAY')

#     def on_message(self):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_message', 'data':'I received a message!'})
#         """On message from socket"""
#         print('I received a message!')

#     def on_joined(self, data):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_joined', 'data':data})
#         """On socket joined"""
#         print('Interactive socket joined successfully! FTWWWW ' + data)

#     def on_error(self, data):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_error', 'data':data})
#         """On receiving error from socket"""
#         print('Interactive socket error!' + data)

#     def on_order(self, data):
#         self.order_updates.append(json.loads(data))
#         r.hset('order_updates', self.name, self.order_updates)
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_order', 'data':data})
#         """On receiving order placed data from socket"""
#         # print("Order placed!" + data)

#     def on_trade(self, data):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_trade', 'data':data})
#         """On receiving trade data from socket"""
#         # print("Trade Received!" + data)

#     def on_position(self, data):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_position', 'data':data})
#         """On receiving position data from socket"""
#         # print("Position Retrieved!" + data)

#     def on_tradeconversion(self, data):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_tradeconversion', 'data':data})
#         """On receiving trade conversion data from socket"""
#         # print("Trade Conversion Received!" + data)

#     def on_messagelogout(self, data):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_messagelogout', 'data':data})
#         """On receiving user logout message"""
#         print("User logged out!" + data)

#     def on_disconnect(self):
#         # r.lpush('test_xts_agent:%s'%self.name, {'event':'on_disconnect', 'data':'Interactive Socket disconnected!'})
#         """On receiving disconnection from socket"""
#         print('Interactive Socket disconnected!')

#     def get_emitter(self):
#         """For getting event listener"""
#         return self.eventlistener


#     def start_websocket(self):
#         ws_thread = threading.Thread(target=self.connect)
#         ws_thread.daemon = True
#         ws_thread.start()

#     def login_client_market(self):
#         try:
#             URL = self.xts_end_point + "marketdata/auth/login"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             if response.json()['type']=='success':
#                 return response.json()['result']['token']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_master_scripts(self):
#         try:
#             URL = self.xts_end_point + 'marketdata/instruments/master'
#             params = {"exchangeSegmentList": ["NSEFO"]}
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.post(URL, data=json.dumps(params), headers=Header)
#             if response.json()['type']=='success':
#                 return [r.split('|') for r in response.json()['result'].split('\n')]
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def XTS_QUOTE_MARKET(self, instrument_id):
#         try:
#             URL = self.xts_end_point + "marketdata/instruments/quotes"
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             data = {"instruments": [{"exchangeSegment": 2, "exchangeInstrumentID": instrument_id}],
#                     "xtsMessageCode": 1512, "publishFormat": "JSON"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             if response.json()['type']=='success':
#                 return json.loads(response.json()['result']['listQuotes'][0])['LastTradedPrice']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_profile(self):
#         try:
#             URL = self.xts_end_point + 'user/profile?clientID=' + self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_balance(self):
#         try:
#             URL = self.xts_end_point + 'user/balance?clientID=' + self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_order_book(self):
#         try:
#             if self.client_id in dealer_client_ids:
#                 URL = self.xts_end_point_interactive + f'orders/dealerorderbook?clientID={self.client_id}' #+ self.client_id
#             else:
#                 URL = self.xts_end_point + f'orders?clientID={self.client_id}' #+ self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
#             traceback.print_exc()

#     def get_order_details(self, order_id):
#         try:
#             URL = self.xts_end_point + 'orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_trade_book(self):
#         try:
#             if self.client_id in dealer_client_ids:
#                 URL = self.xts_end_point + f'orders/dealertradebook?clientID={self.client_id}'
#             else:
#                 URL = self.xts_end_point + f'orders/trades?clientID={self.client_id}' #+ self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_positions(self):
#         try:
#             if self.client_id in dealer_client_ids:
#                 URL = self.xts_end_point + f'portfolio/dealerpositions?dayOrNet=NetWise&clientID={self.client_id}'
#             else:
#                 URL = self.xts_end_point + 'portfolio/positions?dayOrNet=NetWise&clientID=%s'%(self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_day_positions(self):
#         try:
#             if self.client_id in dealer_client_ids:
#                 URL = self.xts_end_point + f'portfolio/dealerpositions?dayOrNet=DayWise&clientID={self.client_id}'
#             else:
#                 URL = self.xts_end_point + 'portfolio/positions?dayOrNet=DayWise&clientID=%s'%(self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def place_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             order_details.update({"exchangeSegment":"NSEFO", "timeInForce":"DAY",
#                                         "disclosedQuantity":0,"limitPrice":0, "stopPrice":0})
#             order_details['clientID'] = self.client_id
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print('Exception -' + str(e)); return 0

#     def place_order_SL(self, order_details, sl_price):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             order_details.update({"exchangeSegment":"NSEFO", "timeInForce":"DAY",
#                                 "disclosedQuantity":0,"limitPrice":int(sl_price*1.5),
#                                 "stopPrice":int(sl_price)})
#             order_details['clientID'] = self.client_id
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     # order_details = {"exchangeSegment": "NSEFO", "exchangeInstrumentID": 49477,
#     #    "productType": "MIS",    "orderSide": "BUY",   "orderQuantity": 300,   "limitPrice": 294.55,  }
#     def place_limit_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details.update({"stopPrice": 0, "timeInForce": "DAY",
#                                 "orderType": "LIMIT", "disclosedQuantity": 0,})
#             order_details['clientID'] = "*****"
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             # return response.json()
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(str(e)); return 0


#     # order_details = { "appOrderID": 1100031806, "modifiedProductType": "MIS", "modifiedOrderQuantity": 1200, "modifiedLimitPrice": 470, }
#     def modify_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details = {k: int(v) if isinstance(v, np.int64) else v for k, v in order_details.items()}
            
#             order_details.update({"modifiedStopPrice": 0, "modifiedTimeInForce": "DAY",
#                                 "modifiedOrderType": "LIMIT", "modifiedDisclosedQuantity": 0,})
#             order_details['clientID'] = "*****"
#             response = requests.put(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#                 # print(response.text); telegram_msg(str(response.text)); return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def cancel_order(self, order_id):
#         try:
#             URL = self.xts_end_point + 'orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.delete(URL, headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(str(e)); return 0
    
#     def place_cover_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'orders/cover'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details.update({"timeInForce": "DAY",
#                                 "orderType": "LIMIT", "disclosedQuantity": 0,})
#             order_details['clientID'] = "*****"
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#                 # print(response.text); telegram_msg(str(response.text)); return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     def exit_cover_order(self, order_id):
#         try:
#             URL = self.xts_end_point + 'orders/cover'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details = {"appOrderID": order_id }
            
#             response = requests.put(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#                 # print(response.text); telegram_msg(str(response.text)); return 0
#         except Exception as e:
#             print(str(e)); return 0
     

# class XTS_DealerAgent:
#     """
#         client_info = {'api_key':'82b577cceebf1c98c6c227', 'api_secret':'Ogoi232@Zf', 'client_id':'asddasd', 'xts_end_point':'https://developers.symphonyfintech.in/'}
#     """

#     def __init__(self, client_info = paper_trading_client) -> None:
#         self.name = client_info['name']
#         self.xts_end_point = client_info['xts_end_point']
#         self.client_id = client_info['client_id']
#         self.api_key = client_info['api_key']
#         self.api_secret = client_info['api_secret']
#         self.token = self.login_client_interactive()
        
#     def login_client_interactive(self):
#         try:
#             URL = self.xts_end_point + "interactive/user/session"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             print(response.text)
#             if response.json()['type']=='success':
#                 return response.json()['result']['token']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def login_client_market(self):
#         try:
#             URL = self.xts_end_point + "marketdata/auth/login"
#             Header = {'Content-Type': 'application/json'}
#             data = {"secretKey": self.api_secret,
#                     "appKey": self.api_key,
#                     "source": "WEBAPI"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             if response.json()['type']=='success':
#                 return response.json()['result']['token']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_master_scripts(self):
#         try:
#             URL = self.xts_end_point + 'marketdata/instruments/master'
#             params = {"exchangeSegmentList": ["NSEFO"]}
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.post(URL, data=json.dumps(params), headers=Header)
#             if response.json()['type']=='success':
#                 return [r.split('|') for r in response.json()['result'].split('\n')]
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def XTS_QUOTE_MARKET(self, instrument_id):
#         try:
#             URL = self.xts_end_point + "marketdata/instruments/quotes"
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             data = {"instruments": [{"exchangeSegment": 2, "exchangeInstrumentID": instrument_id}],
#                     "xtsMessageCode": 1512, "publishFormat": "JSON"}
#             response = requests.post(URL, data=json.dumps(data), headers=Header)
#             if response.json()['type']=='success':
#                 return json.loads(response.json()['result']['listQuotes'][0])['LastTradedPrice']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_profile(self):
#         try:
#             URL = self.xts_end_point + 'interactive/user/profile?clientID=' + self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_balance(self):
#         try:
#             URL = self.xts_end_point + 'interactive/user/balance?clientID=' + self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_order_book(self):
#         try:
#             URL = self.xts_end_point + f'interactive/orders/dealerorderbook?clientID={self.client_id}' #+ self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
#             traceback.print_exc()

#     def get_order_details(self, order_id):
#         try:
#             URL = self.xts_end_point + 'interactive/orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_trade_book(self):
#         try:
#             URL = self.xts_end_point + f'interactive/orders/dealertradebook?clientID={self.client_id}' #+ self.client_id
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def get_positions(self):
#         try:
#             URL = self.xts_end_point + 'interactive/portfolio/positions?dayOrNet=NetWise&clientID=%s'%(self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.get(URL,headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def place_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'interactive/orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             order_details.update({"exchangeSegment":"NSEFO", "timeInForce":"DAY",
#                                         "disclosedQuantity":0,"limitPrice":0, "stopPrice":0})
#             order_details['clientID'] = self.client_id
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print('Exception -' + str(e)); return 0

#     def place_order_SL(self, order_details, sl_price):
#         try:
#             URL = self.xts_end_point + 'interactive/orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             order_details.update({"exchangeSegment":"NSEFO", "timeInForce":"DAY",
#                                 "disclosedQuantity":0,"limitPrice":int(sl_price*1.5),
#                                 "stopPrice":int(sl_price)})
#             order_details['clientID'] = self.client_id
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text);return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text);return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     # order_details = {"exchangeSegment": "NSEFO", "exchangeInstrumentID": 49477,
#     #    "productType": "MIS",    "orderSide": "BUY",   "orderQuantity": 300,   "limitPrice": 294.55,  }
#     def place_limit_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'interactive/orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details.update({"stopPrice": 0, "timeInForce": "DAY",
#                                 "orderType": "LIMIT", "disclosedQuantity": 0,})
#             order_details['clientID'] = "*****"
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             # return response.json()
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(str(e)); return 0


#     # order_details = { "appOrderID": 1100031806, "modifiedProductType": "MIS", "modifiedOrderQuantity": 1200, "modifiedLimitPrice": 470, }
#     def modify_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'interactive/orders'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details = {k: int(v) if isinstance(v, np.int64) else v for k, v in order_details.items()}
            
#             order_details.update({"modifiedStopPrice": 0, "modifiedTimeInForce": "DAY",
#                                 "modifiedOrderType": "LIMIT", "modifiedDisclosedQuantity": 0,})
#             order_details['clientID'] = "*****"
#             response = requests.put(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#                 # print(response.text); telegram_msg(str(response.text)); return 0
#         except Exception as e:
#             print(str(e)); return 0

#     def cancel_order(self, order_id):
#         try:
#             URL = self.xts_end_point + 'interactive/orders?appOrderID=%s&clientID=%s'%(str(order_id),self.client_id)
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
#             response = requests.delete(URL, headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#         except Exception as e:
#             print(str(e)); return 0
    
#     def place_cover_order(self, order_details):
#         try:
#             URL = self.xts_end_point + 'interactive/orders/cover'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details.update({"timeInForce": "DAY",
#                                 "orderType": "LIMIT", "disclosedQuantity": 0,})
#             order_details['clientID'] = "*****"
#             response = requests.post(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#                 # print(response.text); telegram_msg(str(response.text)); return 0
#         except Exception as e:
#             print(str(e)); return 0
        
#     def exit_cover_order(self, order_id):
#         try:
#             URL = self.xts_end_point + 'interactive/orders/cover'
#             Header = {'Content-Type': 'application/json',
#                     'authorization':self.token}
            
#             order_details = {"appOrderID": order_id }
            
#             response = requests.put(URL, data=json.dumps(order_details), headers=Header)
#             if response.json()['type']=='error' and response.json()['code']=="e-session-0005":
#                 print(response.text); return -1
#             if response.json()['type']=='success':
#                 return response.json()['result']
#             else:
#                 print(response.text); return 0
#                 # print(response.text); telegram_msg(str(response.text)); return 0
#         except Exception as e:
#             print(str(e)); return 0
        
        
