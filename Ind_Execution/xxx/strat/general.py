"""
Module: general.py

This module serves as a central repository for various constants, configurations,
and utility data structures used across different trading strategies.

It defines:
- Standard market start time.
- A comprehensive dictionary (`sessions_dict`) detailing various trading session
  timings (start, stop, square-off, re-entry limits) for different strategies
  or market segments, identified by unique session codes.
- A dictionary (`hedge_prices_dict`) likely used for parameters related to
  hedging in spread strategies for different underlyings.
- Lists of NSE holidays for multiple years (2021, 2022, 2023, 2024).
- Several lists of predefined values (e.g., `timeframes`, `underlyings`,
  `sl_pcts`, `tgt_pcts`, `selectors`) that are likely used for generating
  random parameters during strategy optimization or backtesting.
"""
import datetime
#import pandas as pd
#import numpy as np
#import matplotlib.pyplot as plt
#plt.style.use('dark_background')

#from xxx.research_ems import EventInterface
#from pyti.relative_strength_index import relative_strength_index as calc_rsi

#################

# SESSIONS DICT
# Commented out lines below appear to be older or alternative session definitions
# bn = [datetime.time(9, 20), datetime.time(10, 30), datetime.time(11, 15), datetime.time(13, 15), datetime.time(14, 15) ]
# n = [datetime.time(9, 20), datetime.time(10, 10), datetime.time(11, 10), datetime.time(12, 10), datetime.time(13, 10)]
# fn = [datetime.time(9, 20), datetime.time(10, 20), datetime.time(11, 20), datetime.time(12, 20), datetime.time(13, 20)]

market_start_time = datetime.time(9, 15) # Standard market opening time

# Defines various trading sessions with their start and stop times.
# Some sessions may include 'sq_off_time' for auto square-off or 'reentry_limit_time'.
sessions_dict = {
        'w0': { # Whole day session (approx)
            'start_time': datetime.time(9,15), 
            'stop_time': datetime.time(15,25),
            },
        'x0': { # Standard full day session
            'start_time': datetime.time(9,15), 
            'stop_time': datetime.time(15,14),
            },
        'x01': { # Post-morning session till EOD
            'start_time': datetime.time(9,15),
            'stop_time': datetime.time(15,20),
            'sq_off_time': datetime.time(9,15)
            },
        'x1': { # Post-morning session till EOD
            'start_time': datetime.time(11,15),
            'stop_time': datetime.time(15,14),
            },
        'x2': { # Morning session till early afternoon
            'start_time': datetime.time(9,15),
            'stop_time': datetime.time(13,15),
            },
        's0': { # Morning session till mid-day
            'start_time': datetime.time(9,15),
            'stop_time': datetime.time(12,15),
            },
        's01':  { # Morning session till mid-day
            'start_time': datetime.time(9,17),
            'stop_time': datetime.time(11,59),
            },
        
        's1': { # Mid-day session
            'start_time': datetime.time(11,15),
            'stop_time': datetime.time(13,15),
            },
        's2': { # Afternoon session
            'start_time': datetime.time(13,15),
            'stop_time': datetime.time(15,14),
            },

        'y0': { # Slightly delayed start till EOD
            'start_time': datetime.time(10,15),
            'stop_time': datetime.time(15,14),
            },
        'z0': { # Afternoon session (later start)
            'start_time': datetime.time(12,15),
            'stop_time': datetime.time(15,14),
            },
        'z01': { 
            'start_time': datetime.time(12,0),
            'stop_time': datetime.time(15,14),
            },
        
        't0': { # Early morning short session
            'start_time': datetime.time(9,15),
            'stop_time': datetime.time(10,15),
            },
        't1': { # Mid-day long session
            'start_time': datetime.time(10,15),
            'stop_time': datetime.time(14,15),
            },
        't2': { # Late afternoon short session
            'start_time': datetime.time(14,15),
            'stop_time': datetime.time(15,14),
            },
        
        # Overnight and BTST/STBT specific sessions
        'o1': { # Overnight Session for STBT (Sell Today Buy Tomorrow)
            'start_time': datetime.time(15,20), # Entry in the evening
            'stop_time': datetime.time(9,20)   # Exit next morning
        },
        'o2': { # BTST (Buy Today Sell Tomorrow) Session with early square-off
            'start_time': datetime.time(9,15),
            'stop_time': datetime.time(15,15), # Intraday stop if not squared off by 'sq_off_time'
            'sq_off_time': datetime.time(9,30) # Target square-off time next day
        },
        'o3': { # BTST variant with later start
            'start_time': datetime.time(12,0),
            'stop_time': datetime.time(15,15),
            'sq_off_time': datetime.time(9,30)
        },
        'o4':{ # STBT variant with specific exit time
            'start_time': datetime.time(15,20),
            'stop_time': datetime.time(9,30)
        },
        'o5':{ # STBT variant with specific exit time
            'start_time': datetime.time(15,20),
            'stop_time': datetime.time(9,45)
        },
        'o6':{ # STBT variant with specific exit time
            'start_time': datetime.time(15,20),
            'stop_time': datetime.time(10,0)
        },


        # NIFTY Time-Based Strategy (TBS) Sessions
        'n0': {
            'start_time': datetime.time(9,20),
            'stop_time': datetime.time(15,15),
            },
        'n1': {
            'start_time': datetime.time(10,30),
            'stop_time': datetime.time(15,15),
            },
        'n2': {
            'start_time': datetime.time(11,15),
            'stop_time': datetime.time(15,15),
            },
        'n3': {
            'start_time': datetime.time(13,15),
            'stop_time': datetime.time(15,15),
            },
        'n4': {
            'start_time': datetime.time(14,15),
            'stop_time': datetime.time(15,15),
            },

        # BANKNIFTY TBS Sessions
        'b0': {
            'start_time': datetime.time(9,20),
            'stop_time': datetime.time(15,15),
            },
        'b1': {
            'start_time': datetime.time(10,10),
            'stop_time': datetime.time(15,15),
            },
        'b2': {
            'start_time': datetime.time(11,10),
            'stop_time': datetime.time(15,15),
            },
        'b3': {
            'start_time': datetime.time(12,10),
            'stop_time': datetime.time(15,15),
            },
        'b4': {
            'start_time': datetime.time(13,10),
            'stop_time': datetime.time(15,15),
            },

        # FINNIFTY TBS Sessions
        'f0': {
            'start_time': datetime.time(9,20),
            'stop_time': datetime.time(15,15),
            },
        'f1': {
            'start_time': datetime.time(10,20),
            'stop_time': datetime.time(15,15),
            },
        'f2': {
            'start_time': datetime.time(11,20),
            'stop_time': datetime.time(15,15),
            },
        'f3': {
            'start_time': datetime.time(12,20),
            'stop_time': datetime.time(15,15),
            },
        'f4': {
            'start_time': datetime.time(13,20),
            'stop_time': datetime.time(15,15),
            },
        
        # ATBS (Automated Trading Bear/Bull Spread) specific sessions
        'a1': { # First half for ATBS
            'start_time': datetime.time(9, 29),
            'stop_time': datetime.time(11, 57),
            },
        'a2': { # Second half for ATBS
            'start_time': datetime.time(11, 59),
            'stop_time': datetime.time(15, 14),
            },
            
        
        
        # Short Options Trading (SOT) System Sessions
        'sot01': { # SOT primary session
            'start_time': datetime.time(9,30),
            'stop_time': datetime.time(15,10),
            'reentry_limit_time': datetime.time(14,30), # Time after which re-entries might be restricted
            },
        'sot02': { # SOT alternative session (later start)
            'start_time': datetime.time(10,30),
            'stop_time': datetime.time(15,11),
            'reentry_limit_time': datetime.time(14,30),
            },
        
}

# Dictionary for parameters possibly related to hedge strike selection or pricing for different underlyings.
hedge_prices_dict = {
    'BANKNIFTY': 2,
    'NIFTY': 2,
    'FINNIFTY': 2,
    'SENSEX': 10
}


# NSE Holiday Lists for various years
nse2022holidays = [datetime.date(2022, 1, 26), # Republic Day
                  datetime.date(2022, 3, 1),  # Mahashivratri
                  datetime.date(2022, 3, 18), # Holi
                  datetime.date(2022, 4, 14), # Mahavir Jayanti / Dr. Ambedkar Jayanti
                  datetime.date(2022, 4, 15), # Good Friday
                  datetime.date(2022, 5, 3),  # Id-Ul-Fitr
                  datetime.date(2022, 8, 9),  # Muharram
                  datetime.date(2022, 8, 15), # Independence Day
                  datetime.date(2022, 8, 31), # Ganesh Chaturthi
                  datetime.date(2022, 10, 5), # Dussehra
                  datetime.date(2022, 10, 24),# Diwali Laxmi Pujan
                  datetime.date(2022, 10, 26),# Diwali Balipratipada
                  datetime.date(2022, 11, 8)] # Gurunanak Jayanti

nse2021holidays = [datetime.date(2021, 1, 26),
                  datetime.date(2021, 3, 11),
                  datetime.date(2021, 3, 29),
                  datetime.date(2021, 4, 2),
                  datetime.date(2021, 4, 14),
                  datetime.date(2021, 4, 21),
                  datetime.date(2021, 5, 13),
                  datetime.date(2021, 7, 21),
                  datetime.date(2021, 8, 19),
                  datetime.date(2021, 9, 10),
                  datetime.date(2021, 10, 15),
                  datetime.date(2021, 11, 4),
                  datetime.date(2021, 11, 5),
                  datetime.date(2021, 11, 19)]

nse2023holidays = [datetime.date(2023, 1, 26),
                    datetime.date(2023, 3, 7),
                    datetime.date(2023, 3, 30),
                    datetime.date(2023, 4, 4),
                    datetime.date(2023, 4, 7),
                    datetime.date(2023, 4, 14),
                    datetime.date(2023, 5, 1),
                    datetime.date(2023, 6, 29),
                    datetime.date(2023, 8, 15),
                    datetime.date(2023, 9, 19),
                    datetime.date(2023, 10, 2),
                    datetime.date(2023, 10, 24),
                    datetime.date(2023, 11, 14),
                    datetime.date(2023, 11, 27),
                    datetime.date(2023, 12, 25)]

nse2024holdiays = [datetime.date(2024, 1, 22), # Typo: Likely nse2024holidays. Ram Mandir Pran Pratistha (Special Holiday)
                    datetime.date(2024, 1, 26), # Republic Day
                    datetime.date(2024, 3, 8),  # Mahashivratri
                    datetime.date(2024, 3, 25), # Holi
                    datetime.date(2024, 3, 29),
                    datetime.date(2024, 4, 11),
                    datetime.date(2024, 4, 17),
                    datetime.date(2024, 5, 1),
                    datetime.date(2024, 6, 17),
                    datetime.date(2024, 7, 17),
                    datetime.date(2024, 8, 15),
                    datetime.date(2024, 10, 2),
                    datetime.date(2024, 11, 1),
                    datetime.date(2024, 11, 15),
                    datetime.date(2024, 12, 25)]

holidays = nse2021holidays+nse2022holidays+nse2023holidays+nse2024holdiays
#############

# GENERAL PARAMS SPACE
weekdays = range(0, 5)
sessions = list(sessions_dict.keys())
timeframes = range(1, 6)
underlyings = ['BANKNIFTY', 'NIFTY', 'FINNIFTY'] # ,'BANKNIFTY', 'FINNIFTY'
selectors = ['P', 'PCT', 'M'] # , 'M'
moneynesses = [-4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8]
seek_prices = [15, 25, 50, 75, 100] #[50,75,100,125,150,175,200,250,300,350,400]
hedge_shifts = [10, 15, 20]
sl_pcts = [0.1,0.2,0.3,0.4,0.5,0.75]
tgt_pcts = [0.3,0.4,0.5,0.6,0.7,0.8,0.9]
resets = [1, 2, 4, 5, 6, 10, 15]
delays = range(30, 300, 30)
# t = [1, 3, 5, 7, 9, 11, 13, 15]
normalizers = [0.0005,0.00075,0.001,0.00]

