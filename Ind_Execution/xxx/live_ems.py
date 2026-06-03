import datetime, re
import direct_redis
import pandas as pd, json
import numpy as np
import traceback
import os, sys
from collections import defaultdict
from typing import Optional, Literal, Union
from xxx.utility import timeit, holidays

sys.path.append("./cython_modules")
from cython_modules.payoff import single_strike_payoff_cal


r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')

SAVE_MTM = True
SAVE_MARGIN = True

lot_size_dict = {
  'BANKNIFTY': 30,
  'NIFTY': 65,
  'FINNIFTY': 65,
  'MIDCPNIFTY': 50,
  'SENSEX': 20
}

freeze_qty_dict = {
  'BANKNIFTY': 900,
  'NIFTY': 1755,
  'FINNIFTY': 1800,
  'MIDCPNIFTY': 2800,
  'SENSEX': 1000
}

strike_diff_dict = {
  'BANKNIFTY': 100 ,
  'NIFTY': 50,
  'FINNIFTY': 50,
  'MIDCPNIFTY': 25,
  'SENSEX': 100,
  'BANKEX': 100
}

indexes = ('BANKNIFTY', 'NIFTY', 'FINNIFTY', 'MIDCPNIFTY', 'SENSEX', 'BANKEX')


#########################

class DataInterface:
    """
    Provides core data access utilities for options trading systems.

    This interface includes helper methods to:
    - Fetch and parse market data from Redis or memory
    - Extract symbol metadata like strike price, expiry date, and underlying asset
    - Generate option symbols dynamically based on criteria like DTE, moneyness, or premium

    """

    def __init__(self):
        pass

    def get_lot_size(self, underlying: str) -> int:
        """
        Returns the lot size for a given underlying symbol.

        Parameters:
            underlying (str): The name of the underlying asset.

        Returns:
            int: Lot size for the given underlying.

        Raises:
            ValueError: If the underlying is not found in the lot size dictionary.
        """
        if underlying in lot_size_dict:
            return lot_size_dict[underlying]
        else:
            raise ValueError(f'Unrecognized Underlying: {underlying}')

    def get_freeze_quantity(self, underlying: str) -> int:
        """
        Returns the freeze quantity for a given underlying symbol.

        Parameters:
            underlying (str): The name of the underlying asset.

        Returns:
            int: Freeze quantity for the given underlying.

        Raises:
            ValueError: If the underlying is not found in the freeze quantity dictionary.
        """
        if underlying in freeze_qty_dict:
            return freeze_qty_dict[underlying]
        else:
            raise ValueError(f'Unrecognized Underlying: {underlying}')

    def get_strike_diff(self, underlying: str) -> int:
        """
        Returns the strike price difference for a given underlying symbol.

        Parameters:
            underlying (str): The name of the underlying asset.

        Returns:
            int: Strike price difference for the given underlying.

        Raises:
            ValueError: If the underlying is not found in the strike difference dictionary.
        """
        if underlying in strike_diff_dict:
            return strike_diff_dict[underlying]
        else:
            raise ValueError(f'Unrecognized Underlying: {underlying}')

    def get_nearest_expiry(self, timestamp: datetime.datetime, underlying: str) -> datetime.date:
        """
        Returns the nearest expiry date for a given timestamp and underlying.

        Parameters:
            timestamp (datetime): The reference timestamp.
            underlying (str): The name of the underlying asset.

        Returns:
            date: Nearest expiry date greater than or equal to the timestamp date.
        """
        list_of_expiries = r.hget('list_of_expiries', underlying)
        list_of_expiries.sort()
        list_of_expiries = np.array(list_of_expiries)
        expiry_date: datetime.date = list_of_expiries[list_of_expiries >= timestamp.date()][0]
        return expiry_date
    
    def get_expiry_code(self, timestamp: datetime.datetime, underlying: str, expiry_idx: int) -> str:
        """
        Returns the expiry code for a specific expiry index relative to a given timestamp and underlying.

        Parameters:
            timestamp (datetime): The reference timestamp.
            underlying (str): The name of the underlying asset.
            expiry_idx (int): Index offset from the current or next expiry.

        Returns:
            str: Formatted expiry code (YYMMDD format).
        """
        list_of_expiries = r.hget('list_of_expiries', underlying)
        list_of_expiries = np.sort(np.array(list_of_expiries))
        expiry_date: datetime.date = list_of_expiries[list_of_expiries >= timestamp.date()][expiry_idx]
        expiry_code: str = str(expiry_date).replace('-', '')[2:]
        return expiry_code
    
    def parse_date_from_symbol(self, symbol: str) -> datetime.date:
        """
        Extracts and returns the expiry date from an option symbol.

        Parameters:
            symbol (str): The option symbol (e.g., 'NIFTY24050916500CE').

        Returns:
            datetime.date: The expiry date extracted from the symbol.

        Raises:
            ValueError: If the underlying is not recognized or the date format is invalid.
        """
        underlying = next((u for u in indexes if symbol.startswith(u)), None)
        if not underlying:
            raise ValueError(f'Unrecognized Underlying: {symbol}')
        match = re.search(r"(\d{6})", symbol[len(underlying):])
        if not match:
            raise ValueError(f'Invalid Date Format in Symbol: {symbol}')
        return datetime.datetime.strptime(match.group(1), "%y%m%d").date()

    def parse_strike_from_symbol(self, symbol: str) -> int:
        """
        Extracts and returns the strike price from an option symbol.

        Parameters:
            symbol (str): The option symbol (e.g., 'NIFTY24050916500CE').

        Returns:
            int: The strike price as an integer.

        Raises:
            ValueError: If the underlying is not recognized.
        """
        underlying_options = indexes
        for underlying in underlying_options:
            if symbol.startswith(underlying):
                break
        else:
            raise ValueError(f'Unrecognized Underlying: {symbol}')
        return int(float(symbol[len(underlying):].strip('CE').strip('PE')[6:]))

    def replace_strike_in_symbol(self, symbol: str, strike: int) -> str:
        """
        Replaces the existing strike price in an option symbol with a new strike.

        Parameters:
            symbol (str): The original option symbol.
            strike (int): The new strike price to insert.

        Returns:
            str: The modified symbol with the updated strike price.
        """
        current_strike = self.parse_strike_from_symbol(symbol)
        new_symbol = symbol.replace(str(current_strike), str(strike))
        return new_symbol

    def shift_strike_in_symbol(self, symbol: str, shift_otm_count: int) -> str:
        """
        Shifts the strike price of an option symbol by a given number of OTM steps.

        Parameters:
            symbol (str): The original option symbol.
            shift_otm_count (int): Number of steps to shift the strike (positive for further OTM, negative for closer).

        Returns:
            str: The modified symbol with the shifted strike price.

        Raises:
            ValueError: If the underlying is not recognized.
        """
        strike = self.parse_strike_from_symbol(symbol)
        underlying_options = indexes 
        for underlying in underlying_options:
            if symbol.startswith(underlying):
                break
        else:
            raise ValueError(f'Unrecognized Underlying: {symbol}')
        strike_diff = strike_diff_dict[underlying]
        shifter = 1 if symbol.endswith('CE') else -1
        new_strike = int(strike + shift_otm_count * shifter * strike_diff)
        new_symbol = symbol.replace(str(strike), str(new_strike))
        return new_symbol
    
    def find_symbol_by_moneyness(
        self,
        timestamp: datetime,
        underlying: str,
        expiry_idx: int,
        opt_type: Literal["CE", "PE"],
        otm_count: int, 
        perform_rms_check: bool = False
    ) -> str:
        """
        Constructs and returns the option symbol based on moneyness (OTM/ITM position).

        Parameters:
            timestamp (datetime): The reference time to fetch spot price and expiry.
            underlying (str): The name of the underlying asset (e.g., 'NIFTY', 'BANKNIFTY').
            expiry_idx (int): Index of the expiry date from the list of available expiries.
            opt_type (str): Type of option ('CE' for Call, 'PE' for Put).
            otm_count (int): Number of steps to shift from ATM (0 = ATM, positive = OTM, negative = ITM).

        Returns:
            str: The generated option symbol (e.g., 'NIFTY24050916500CE').

        Raises:
            AssertionError: If `otm_count` is less than -5 or greater than 15.
        """
        if perform_rms_check:
            assert otm_count >= -5  # Don't go too deep ITM
            assert otm_count <= 15  # Don't go too deep OTM

        expiry_code = self.get_expiry_code(timestamp, underlying, expiry_idx)
        spot_price = float(self.get_tick(timestamp, f"{underlying}SPOT")['c'])
        strike_diff = strike_diff_dict[underlying]

        shifter = 1 if opt_type == 'CE' else -1
        atm_strike = round(spot_price / strike_diff) * strike_diff
        selected_strike = int(atm_strike + otm_count * shifter * strike_diff)

        symbol = f"{underlying}{expiry_code}{selected_strike}{opt_type}"
        return symbol
    
    def find_symbol_by_premium(
        self,
        timestamp: datetime,
        underlying: str,
        expiry_idx: int,
        opt_type: Literal["CE", "PE"],
        seek_price: float,
        seek_type: Optional[Literal["gt", "lt"]] = None,
        premium_rms_thresh: float = 1,
        moneyness_rms_thresh: int = -5,
        oi_thresh: int = 1000,
        perform_rms_checks: bool = True,
        force_atm: bool = True
    ) -> Optional[str]:
        """
        Finds the option symbol that most closely matches a given premium price under various constraints.

        Parameters:
            timestamp (datetime): The reference time for fetching market data.
            underlying (str): The name of the underlying asset (e.g., 'NIFTY', 'BANKNIFTY').
            expiry_idx (int): Index of the expiry date from the list of available expiries.
            opt_type (Literal["CE", "PE"]): Type of option - 'CE' for call, 'PE' for put.
            seek_price (float): The premium price to match as closely as possible.
            seek_type (Optional[str]): 
                - None to consider all premiums > 0,
                - "gt" to filter symbols with premium greater than `seek_price`,
                - "lt" to filter symbols with premium less than `seek_price`.
            premium_rms_thresh (float): Maximum allowed percentage deviation above `seek_price`.
            moneyness_rms_thresh (int): Minimum allowed moneyness in strike distance units.
            oi_thresh (int): Minimum required open interest, in multiples of lot size.
            perform_rms_checks (bool): Whether to perform RMS checks (OI, premium spike, moneyness).
            force_atm (bool): If true, fallback to ATM option if selected symbol is deep ITM.

        Returns:
            Optional[str]: The closest matching option symbol, or None if no valid match is found.
        """
        data = self.get_all_ticks_by_timestamp(timestamp)
        if data is None:
            print(f'No data found for {timestamp}')
            return None
        spot_price = float(self.get_tick(timestamp, f"{underlying}SPOT")['c'])
        strike_diff = strike_diff_dict[underlying]

        shifter = 1 if opt_type == 'CE' else -1
        atm_strike = round(spot_price / strike_diff) * strike_diff
        expiry_code = self.get_expiry_code(timestamp, underlying, expiry_idx)

        subset = data[
            data['symbol'].str.startswith(underlying) &
            data['symbol'].str.contains(expiry_code, regex=False) &
            data['symbol'].str.endswith(opt_type)
        ].copy()

        if seek_type is None:
            subset = subset[subset['c'] > 0]
        elif seek_type == 'gt':
            subset = subset[subset['c'] > seek_price]
        elif seek_type == 'lt':
            subset = subset[subset['c'] < seek_price]

        if len(subset) > 0:
            idx = (subset['c'].astype(float) - seek_price).abs().idxmin()
            symbol = subset.at[idx, 'symbol']
        else:
            symbol = None

        lot_size = self.get_lot_size(underlying)

        if perform_rms_checks:
            if symbol is not None and seek_price > 5:
                temp_symbol = symbol
                tick = self.get_tick(timestamp, symbol)
                prem = tick['c']
                oi = tick['oi']
                curr_strike = int(re.sub(f"{underlying}|{expiry_code}|{opt_type}", "", symbol))
                moneyness = shifter * (curr_strike - atm_strike) / strike_diff

                if prem > seek_price * (1 + premium_rms_thresh) or oi < oi_thresh * lot_size or moneyness < moneyness_rms_thresh:
                    print(self.uid, seek_price, prem, oi, atm_strike, curr_strike, moneyness, strike_diff)
                    print(f'set {symbol} as None')
                    symbol = None

                if force_atm and moneyness <= -1:
                    symbol = self.find_symbol_by_moneyness(timestamp, underlying, expiry_idx, opt_type, 0)

                if symbol is None and oi < oi_thresh * lot_size:
                    symbol = self.shift_strike_in_symbol(temp_symbol, 1)
                    tick = self.get_tick(timestamp, symbol)
                    prem = tick['c']
                    oi = tick['oi']
                    if prem > seek_price * (1 + premium_rms_thresh) or oi < oi_thresh * lot_size:
                        symbol = None

        return symbol
    
    def find_symbol_by_greek(
        self,
        timestamp: datetime.datetime,
        underlying: str,
        expiry_idx: int,
        opt_type: Literal["CE", "PE"],
        greek: Literal["delta", "gamma", "theta", "vega", "rho", 'IV'],
        seek_value: float,
        seek_type: Literal["gt", "lt"] = None
    ) -> Optional[str]:
        """
        Finds the option symbol that most closely matches a given greek value under various constraints.

        Parameters:
            timestamp (datetime.datetime): The reference time for fetching market data.
            underlying (str): The name of the underlying asset (e.g., 'NIFTY', 'BANKNIFTY').
            expiry_idx (int): Index of the expiry date from the list of available expiries.
            opt_type (Literal["CE", "PE"]): Type of option - 'CE' for call, 'PE' for put.
            greek (Literal["delta", "gamma", "theta", "vega", "rho", 'IV']): The greek to seek.
            seek_value (float): The value of the greek to seek.
            seek_type (Literal["gt", "lt"]): The type of comparison to use.

        Returns:
            Optional[str]: The closest matching option symbol, or None if no valid match is found.
        """
        data = self.get_all_ticks_by_timestamp(timestamp)
        expiry_code = self.get_expiry_code(timestamp, underlying, expiry_idx)
        subset = data[
            data['symbol'].str.startswith(underlying) &
            data['symbol'].str.contains(expiry_code, regex=False) &
            data['symbol'].str.endswith(opt_type)
        ].copy()

        if seek_type is None:
            pass
        elif seek_type == 'gt':
            subset = subset[subset[greek] > seek_value]
        elif seek_type == 'lt':
            subset = subset[subset[greek] < seek_value]
        
        if len(subset) > 0:
            idx = (subset[greek].astype(float) - seek_value).abs().idxmin()
            symbol = subset.at[idx, 'symbol']
        else:
            symbol = None

        return symbol
    
    def get_all_ticks_by_timestamp(self, timestamp):
        """
        Retrieves all tick data available at a given timestamp across all symbols.

        Parameters:
            timestamp (str or datetime): The timestamp key to look up in the Redis time-series tick store.

        Returns:
            pd.DataFrame or None: A DataFrame containing all tick data (OHLCV, OI, etc.) for the timestamp, 
                                or None if no data exists for that timestamp.
        """
        list_of_ticks = r.hgetall(f'l.tick_{timestamp}')
        if not list_of_ticks:
            return None
        parsed_data = [json.loads(value) for value in list_of_ticks.values()]
        df = pd.DataFrame(parsed_data)
        df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
        return df.dropna()

    def get_all_ticks_by_symbol(self, symbol: str, columns: str = 'timestamp,o,h,l,c,v,oi') -> pd.DataFrame | None:
        """
        Retrieves historical tick data for a given symbol from Redis.

        Parameters:
            symbol (str): The symbol for which to retrieve tick data.
            columns (str): Comma-separated string of desired columns. Use 'all' for full tick data including Greeks.

        Returns:
            pd.DataFrame or None: DataFrame of tick history sorted by timestamp with requested columns,
                                or None if no data is found.
        """
        if columns == 'all':
            columns = 'timestamp,o,h,l,c,v,oi,IV,delta,gamma,theta,vega,rho'
        ticks = r.hgetall(f'l.{symbol}')
        if not ticks:
            return None
        parsed_data = [json.loads(value) for value in ticks.values()]
        df = pd.DataFrame(parsed_data)
        requested_columns = columns.split(',')
        df = df[[c for c in requested_columns if c in df.columns]]
        df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
        df = df.sort_values('timestamp').dropna().reset_index(drop=True)
        return df
    
    
    def get_multiple_ticks(self, timestamp, symbols: list) -> dict:
        """Returns ticks for multiple symbols"""
        
        ticks = r.hmget(f'l.tick_{timestamp}', symbols)
        if not ticks:
            return None
        return ticks

    def get_tick(self, timestamp, symbol: str) -> dict:
        """
        Retrieves a single tick for a specific symbol at a given timestamp.

        Parameters:
            timestamp (str or datetime): The timestamp for which the tick is requested.
            symbol (str): The symbol whose tick data is to be retrieved.

        Returns:
            dict: A dictionary containing tick data for the symbol. If no data is found, returns an empty tick.
        """
        tick = r.hget(f'l.tick_{timestamp}', symbol)
        if tick:
            if isinstance(tick, (bytes, str)):
                tick = json.loads(tick)
            tick['timestamp'] = pd.to_datetime(timestamp)
            return tick
    
        print(f"Couldn't find {symbol} tick in TIME AXIS, trying old tick {timestamp}")
        try:
            all_ticks = self.get_all_ticks_by_symbol(symbol, columns='all')
            if all_ticks is None:
                print(f"Couldn't find {symbol} tick in old tick data")
                return self._empty_tick()
            idx = np.searchsorted(pd.to_datetime(all_ticks['timestamp'].values), timestamp, side='right') - 1
            return all_ticks.iloc[idx].to_dict() if idx >= 0 else self._empty_tick()
        except Exception as e:
            print(f'GETTICK ERR: {e}')
            traceback.print_exc()
            return self._empty_tick()

    def _empty_tick(self) -> dict:
        """
        Returns a default empty tick structure with NaN values and no timestamp.

        Returns:
            dict: A tick dictionary with default NaN values for OHLCV and OI, and None for timestamp.
        """
        return {'o': np.nan, 'h': np.nan, 'l': np.nan, 'c': np.nan, 'v': np.nan, 'oi': np.nan, 'timestamp': None}

    def get_ticks_of_symbol_between_timestamps(
        self,
        symbol: str,
        from_timestamp: Optional[Union[str, pd.Timestamp]] = None,
        to_timestamp: Optional[Union[str, pd.Timestamp]] = None
    ) -> pd.DataFrame:
        """
        Retrieves tick data for a symbol within a given time range.

        Parameters:
            symbol (str): The symbol to retrieve ticks for.
            from_timestamp (str or pd.Timestamp, optional): Start time for filtering ticks.
            to_timestamp (str or pd.Timestamp, optional): End time for filtering ticks.

        Returns:
            pd.DataFrame: A DataFrame of tick data filtered by timestamp range.
        """
        if type(from_timestamp) is str:
            from_timestamp = pd.to_datetime(from_timestamp)
        if type(to_timestamp) is str:
            to_timestamp = pd.to_datetime(to_timestamp)

        ticks = self.get_all_ticks_by_symbol(symbol)
        if from_timestamp is not None:
            ticks = ticks[ticks['timestamp'] >= from_timestamp].copy()
        if to_timestamp is not None:
            ticks = ticks[ticks['timestamp'] <= to_timestamp].copy()
        return ticks

    def get_dte(self, timestamp: datetime.datetime, symbol: str) -> int:
        """
        Calculates the number of trading days (DTE - Days to Expiry) remaining until the expiry of the given symbol.

        Parameters:
            timestamp (datetime): The reference timestamp from which DTE is calculated.
            symbol (str): The option symbol whose expiry date is used.

        Returns:
            int: Number of trading days remaining until expiry.

        Raises:
            Exception: If the calculated DTE is negative, indicating the option has expired.
        """
        expiry_date = self.parse_date_from_symbol(symbol)
        start_date = timestamp.date()

        days_list = [
            start_date + datetime.timedelta(days=i)
            for i in range((expiry_date - start_date).days)
            if (start_date + datetime.timedelta(days=i)).weekday() < 5
            and (start_date + datetime.timedelta(days=i)) not in holidays
        ]

        dte = len(days_list)
        if dte < 0:
            raise Exception(f'WARNING: {symbol} Expired {timestamp} {expiry_date}')

        return int(dte)

    def get_underlying(self, symbol: str) -> Optional[str]:
        """
        Extracts and returns the underlying asset name from the given symbol.

        Parameters:
            symbol (str): The full option or futures symbol.

        Returns:
            str or None: The underlying name if recognized, else None. Prints a warning if not found.
        """
        for underlying in indexes:
            if symbol.startswith(underlying):
                return underlying
        print('SYMBOL NOT DEFINED')
        return None



#################

# FUNCTIONS FOR MARGIN CALCULATION
# def single_strike_payoff_cal(strike, option_type, option_price, var_range, qty):
#     option_price_neg_qty = -option_price * qty  # Precompute to avoid redundant calculations
#     payoff_array = [
#         int((var_strike - strike) * qty if var_strike >= strike else option_price_neg_qty)
#         if option_type == "CE"
#         else int((strike - var_strike) * qty if var_strike < strike else option_price_neg_qty)
#         for var_strike in var_range
#     ]
#     return payoff_array

# def single_strike_payoff_cal(strike, option_type, option_price, var_range, qty):
    
#     payoff_array = []
#     if option_type == "CE":
#         for var_strike in var_range:
#             if var_strike < strike:
#                 payoff_array.append(int((option_price)*(-1)*(qty)))
#             else:
#                 payoff_array.append(int((var_strike-strike) * qty))
#     elif option_type == "PE":
#         for var_strike in var_range:
#             if var_strike < strike:
#                 payoff_array.append(int((strike-var_strike) * qty))
#             else:
#                 payoff_array.append(int((option_price)*(-1)*(qty)))

#     return payoff_array

def parse_strike_from_symbol(symbol: str) -> int:
    """
    Extracts and returns the strike price from an option symbol.

    Parameters:
        symbol (str): The full option symbol (e.g., 'NIFTY24050916500CE').

    Returns:
        int: The extracted strike price as an integer.

    Raises:
        ValueError: If the symbol does not start with any recognized underlying from `indexes`.
    """
    underlying_options = indexes
    for underlying in underlying_options:
        if symbol.startswith(underlying):
            break
    else:
        raise ValueError(f'Unrecognized Underlying: {symbol}')

    return int(float(symbol[len(underlying):].strip('CE').strip('PE')[6:]))



class EventInterface(DataInterface):
    """
    Initializes the Intraday trading strategy instance with default attributes..

    Inherits from:
        DataInterface: Provides access to tick data, expiry info, strike calculations, etc.

    """

    def __init__(self):
        """
        Initializes the Intraday trading strategy instance with default attributes.

        Attributes initialized:
            - self.weight (int): Multiplier applied to trade quantity; default is 1.
            - self.event (dict | None): Most recent incoming event data (e.g., tick or bar).
            - self.last_event (dict | None): Previous event processed, used for detecting stale data.
            - self.trades (list): List of all trades executed during the current session/day.
            - self.all_trades (list): Cumulative list of all trades across sessions.
            - self.active_trades (list): Currently open trades (i.e., not yet squared off).
            - self.positions (dict): Net position per symbol, updated with every trade.

        Also calls the parent class’s (DataInterface) constructor using `super().__init__()` to ensure base initialization.
        """
        super().__init__()
        self.weight = 1
        self.event = None
        self.last_event = None
        self.trades = []
        self.all_trades = []
        self.active_trades = []
        self.positions = {}
        # self.positions_SANITY = {}

    # def get_mtm(self) -> float:
    #     """
    #     Calculates the mark-to-market (MTM) profit/loss using vectorized operations.

    #     This is the most efficient method for large datasets, leveraging Pandas to
    #     replace Python loops with optimized, compiled code.

    #     Returns:
    #         float: The total MTM value across all currently active positions.
    #     """
    #     if not self.trades:
    #         self.contract_notes = pd.DataFrame()
    #         return 0.0

    #     # 1. Create DataFrame: Convert the list of trades into a DataFrame.
    #     df = pd.DataFrame(self.trades)

    #     # 2. Vectorized Pre-computation: Create buy/sell columns without loops.
    #     # np.where is a fast, vectorized if/else statement.
    #     df['buy_qty'] = np.where(df['qty_dir'] > 0, df['qty_dir'], 0)
    #     df['buy_value'] = np.where(df['qty_dir'] > 0, df['value'], 0)
    #     df['sell_qty'] = np.where(df['qty_dir'] < 0, df['qty_dir'], 0)
    #     df['sell_value'] = np.where(df['qty_dir'] < 0, df['value'], 0)

    #     # 3. Aggregate: Group by symbol and sum everything up in one go.
    #     # This is the core of the vectorization and replaces the main loop.
    #     agg_df = df.groupby('symbol').agg(
    #         buy_qty=('buy_qty', 'sum'),
    #         buy_value=('buy_value', 'sum'),
    #         sell_qty=('sell_qty', 'sum'),
    #         sell_value=('sell_value', 'sum'),
    #         net_qty=('qty_dir', 'sum')
    #     ).reset_index()

    #     # 4. Filter Expired and Squared-Off Positions
    #     # Apply the date parsing function to the symbol column.
    #     agg_df = agg_df[agg_df['net_qty'] != 0].copy() # Keep only open positions
    #     agg_df['expiry'] = agg_df['symbol'].map(self.parse_date_from_symbol)
    #     agg_df = agg_df[agg_df['expiry'] >= self.now.date()].copy()

    #     if agg_df.empty:
    #         self.contract_notes = pd.DataFrame()
    #         return 0.0

    #     # 5. Fetch LTPs and Calculate Final Values
    #     # Use .map() for an efficient lookup.
    #     active_symbols = agg_df['symbol']
    #     ltp_map = {s: self.get_tick(self.now, s)['c'] for s in active_symbols}
    #     agg_df['ltp'] = agg_df['symbol'].map(ltp_map)

    #     # All subsequent calculations are vectorized across the columns.
    #     with np.errstate(divide='ignore', invalid='ignore'): # Suppress division-by-zero warnings
    #         agg_df['buy_price'] = (agg_df['buy_value'] / agg_df['buy_qty']).fillna(0)
    #         agg_df['sell_price'] = (agg_df['sell_value'] / agg_df['sell_qty']).fillna(0)

    #     agg_df['net_value'] = agg_df['buy_value'] + agg_df['sell_value']
    #     agg_df['net_price'] = (agg_df['net_value'] / agg_df['net_qty']).fillna(0)
    #     agg_df['pnl'] = agg_df['net_value'] + (agg_df['net_qty'] * agg_df['ltp'])

    #     # 6. Finalize
    #     total_mtm = agg_df['pnl'].sum()
    #     self.contract_notes = agg_df # The aggregated DataFrame is our result
        
    #     return total_mtm

    # def get_mtm(self) -> float:
    #     """
    #     Calculates the mark-to-market (MTM) profit/loss for all open, non-expired positions efficiently.

    #     This function operates in two stages for maximum efficiency:
    #     1.  **Aggregation (Single Pass):** It iterates through `self.trades` only ONCE
    #         to aggregate buy/sell quantities and values for each symbol.
    #     2.  **Calculation:** It then iterates through the aggregated unique symbols to
    #         calculate net values and P&L against the current market price (LTP).

    #     Returns:
    #         float: The total MTM value across all currently active positions.
    #     """
    #     if not self.trades:
    #         self.contract_notes = pd.DataFrame()
    #         return 0.0

    #     # Stage 1: Aggregate all trade data in a single pass (O(N))
    #     # The structure is: { 'symbol': {'buy_qty': x, 'buy_value': y, ...} }
    #     symbol_data = defaultdict(lambda: {'buy_qty': 0, 'buy_value': 0, 'sell_qty': 0, 'sell_value': 0})

    #     for trade in self.trades:
    #         symbol = trade['symbol']
    #         stats = symbol_data[symbol] # Get a reference to the dict for this symbol

    #         if trade['qty_dir'] > 0: # It's a buy
    #             stats['buy_qty'] += trade['qty_dir']
    #             stats['buy_value'] += trade['value']
    #         else: # It's a sell
    #             stats['sell_qty'] += trade['qty_dir']
    #             stats['sell_value'] += trade['value']

    #     # Stage 2: Calculate MTM for each symbol using the aggregated data
    #     total_mtm = 0
    #     rms_df_data = []

    #     for symbol, data in symbol_data.items():
    #         # Check for expired options only once per symbol
    #         expiry = self.parse_date_from_symbol(symbol)
    #         if expiry < self.now.date():
    #             continue

    #         # All calculations are now simple and fast
    #         buy_qty = data['buy_qty']
    #         buy_value = data['buy_value']
    #         buy_price = buy_value / buy_qty if buy_qty != 0 else 0

    #         sell_qty = data['sell_qty']
    #         sell_value = data['sell_value']
    #         sell_price = sell_value / sell_qty if sell_qty != 0 else 0

    #         net_qty = buy_qty + sell_qty
    #         net_value = buy_value + sell_value
            
    #         # Only proceed for open positions
    #         if net_qty == 0:
    #             continue

    #         net_price = net_value / net_qty

    #         # Fetch the last traded price (LTP)
    #         ltp = self.get_tick(self.now, symbol)['c']
    #         pnl = net_value + (net_qty * ltp)
    #         total_mtm += pnl

    #         rms_df_data.append({
    #             'symbol': symbol, 'ltp': ltp, 'pnl': pnl, 'net_qty': net_qty,
    #             'net_price': net_price, 'net_value': net_value, 'buy_qty': buy_qty,
    #             'buy_price': buy_price, 'buy_value': buy_value, 'sell_qty': sell_qty,
    #             'sell_price': sell_price, 'sell_value': sell_value
    #         })

    #     self.contract_notes = pd.DataFrame(rms_df_data)
    #     return total_mtm

    def get_mtm(self) -> float:
        """
        Calculates the mark-to-market (MTM) profit or loss based on all trades in the portfolio.

        The function does the following:
        - Groups trades by symbol.
        - Filters out expired instruments.
        - Calculates buy/sell quantities, average prices, and net position for each symbol.
        - Fetches the latest traded price (LTP) for each symbol.
        - Computes unrealized P&L for each symbol.
        - Sums up the P&L across all active symbols to derive the total MTM.
        - Stores a detailed breakdown in `self.contract_notes` as a DataFrame.

        Returns:
            float: Total MTM value (sum of unrealized P&L across all non-expired positions).
        """
        total_mtm = 0
        pnls = []
        rms_df = []

        unique_symbols = {x['symbol'] for x in self.trades}

        if len(self.trades) > 0:
            for s in unique_symbols:
                expiry = self.parse_date_from_symbol(s)
                if expiry < self.now.date():
                    continue

                symbol_trades = [x for x in self.trades if x['symbol'] == s]

                buy_trades = [x for x in symbol_trades if x['qty_dir'] > 0]
                buy_qty = sum([x['qty_dir'] for x in buy_trades])
                buy_value = sum([x['value'] for x in buy_trades])
                buy_price = buy_value / buy_qty if buy_qty != 0 else 0

                sell_trades = [x for x in symbol_trades if x['qty_dir'] < 0]
                sell_qty = sum([x['qty_dir'] for x in sell_trades])
                sell_value = sum([x['value'] for x in sell_trades])
                sell_price = sell_value / sell_qty if sell_qty != 0 else 0

                net_qty = buy_qty + sell_qty
                net_value = buy_value + sell_value
                net_price = net_value / net_qty if net_qty != 0 else 0

                ltp = self.get_tick(self.now, s)['c']
                pnl = net_value + (net_qty * ltp)
                pnls.append(pnl)

                rms_df.append({
                    'symbol': s,
                    'ltp': ltp,
                    'pnl': pnl,
                    'net_qty': net_qty,
                    'net_price': net_price,
                    'net_value': net_value,
                    'buy_qty': buy_qty,
                    'buy_price': buy_price,
                    'buy_value': buy_value,
                    'sell_qty': sell_qty,
                    'sell_price': sell_price,
                    'sell_value': sell_value
                })

            total_mtm = sum(pnls)
        else:
            total_mtm = 0

        self.contract_notes = pd.DataFrame(rms_df)
        return total_mtm
        
    def process_event(self, event: dict) -> None:
        """
        Processes a single incoming market event (e.g., a new tick or bar update) and triggers strategy actions.

        The function performs the following steps:
        - Updates internal state with the current event and timestamp.
        - Skips processing if the event occurs before market open (9:15 AM).
        - Checks for a new trading day using `check_if_new_day()`.
        - Skips stale events by comparing with the last processed event.
        - If the bar is complete (`bar_complete` is True), calls `on_bar_complete()` for strategy logic.
        - After the defined stop time (`self.stop_time`), ensures no positions are left open.
        - Updates `self.last_event` with the current event.

        Parameters:
            event (dict): The incoming event containing at least:
                - 'timestamp': datetime of the event.
                - 'bar_complete': boolean indicating if the bar is completed.

        Raises:
            AssertionError: If any positions remain open after `self.stop_time`.
        """
        self.event = event
        self.now = event['timestamp']

        if self.now.time() < datetime.time(9, 15):
            return

        self.check_if_new_day()

        if self.last_event is not None:
            if self.last_event['timestamp'] > self.event['timestamp']:
                print(f'STALE TIMESTAMP !!! {self.uid}')
                return

        if self.event['bar_complete']:
            try:
                self.on_bar_complete()
            except Exception as e:
                print(f'ERR: {e}')
                traceback.print_exc()
                return

        if self.event['timestamp'].time() >= self.stop_time:
            try:
                assert len(self.positions) == 0
            except AssertionError:
                raise AssertionError(
                    f'Trades open after stop time @ {self.now} @ \n'
                    f'TRADES: {pd.DataFrame(self.trades)}\n'
                    f'POSITIONS: {self.positions}'
                )

        self.last_event = self.event

    def calc_meta_data(self) -> None:
        """
        Calculates and stores current MTM and margin metadata for the strategy instance.

        This function does the following:
        - If `SAVE_MTM` is enabled:
            - Computes the current mark-to-market (MTM) using `get_mtm()`.
            - Saves the MTM in Redis using both a time-keyed hash (`live.mtm_<uid>`) and a latest-value hash (`live.curr_mtm`).
        - If `SAVE_MARGIN` is enabled:
            - Computes current margin and VAR using `get_curr_margin()`.
            - Saves both margin and VAR in Redis using time-keyed and current-value hashes:
            `live.margin_<uid>`, `live.curr_margin`, `live.var_<uid>`, and `live.curr_var`.

        Returns:
            None
        """
        if SAVE_MTM:
            mtm = self.get_mtm()
            r.hset(f'live.mtm_{self.uid}', str(self.now), mtm)
            r.hset('live.curr_mtm', self.uid, round(mtm))

        if SAVE_MARGIN:
            margin, var = self.get_curr_margin()
            r.hset(f'live.margin_{self.uid}', str(self.now), margin)
            r.hset('live.curr_margin', self.uid, margin)
            r.hset(f'live.var_{self.uid}', str(self.now), var)
            r.hset('live.curr_var', self.uid, var)

    def check_if_new_day(self) -> None:
        """
        Checks whether the current event belongs to a new trading day.

        If it is a new day:
        - Clears stored MTM, margin, and VAR data from Redis for this user ID.
        - Clears current day trades and positions.
        - Appends current trades to `self.all_trades` before resetting `self.trades`.
        - Calls `on_new_day()` to trigger any strategy-specific reset or initialization logic.

        This function updates `self.new_day` to True if:
            - There was no previous event (`self.last_event` is None), or
            - The date has changed compared to the last processed event.

        Returns:
            None
        """
        self.new_day = False
        if self.last_event is None:
            self.new_day = True
        elif self.last_event['timestamp'].date() != self.event['timestamp'].date():
            self.new_day = True

        if self.new_day:
            r.delete(f'live.mtm_{self.uid}')
            r.hdel('live.curr_mtm', self.uid)
            r.delete(f'live.margin_{self.uid}')
            r.hdel('live.curr_margin', self.uid)
            r.delete(f'live.var_{self.uid}')
            r.hdel('live.curr_var', self.uid)

            if len(self.trades) > 0:
                self.all_trades += self.trades
                self.trades = []
            self.positions = {}

            self.on_new_day()

    def place_trade(
        self,
        timestamp: datetime.datetime,
        action: str,
        qty: int,
        symbol: str,
        price: Optional[float] = None,
        note: str = "",
        signal_number: Optional[int] = None
    ) -> tuple[bool, float]:
        """
        Places a trade by updating internal state and storing trade details.

        This function:
        - Calculates quantity direction and value based on action ('BUY' or 'SELL') and current weight.
        - Determines price from LTP if not provided.
        - Updates position size for the symbol.
        - Computes trade value and turnover.
        - Records metadata like DTE, note, and system timestamp.
        - Appends trade to the internal `self.trades` list and updates Redis state.

        Parameters:
            timestamp (datetime): The time at which the trade is placed.
            action (str): Trade action ('BUY' or 'SELL').
            qty (int): Quantity to trade (scaled by `self.weight`).
            symbol (str): The symbol being traded.
            price (float, optional): Execution price; if None, fetches LTP.
            note (str, optional): Optional note or reason for the trade.
            signal_number (int, optional): Optional signal ID for traceability.

        Returns:
            tuple:
                - bool: True if trade is successfully placed, False otherwise.
                - float: Trade price (NaN if price fetch failed).
        """
        trade = {}
        trade['uid'] = self.uid
        trade['timestamp'] = timestamp
        trade['dte'] = self.get_dte(timestamp, symbol)
        trade['action'] = action

        if action == 'BUY':
            action_int = 1
        elif action == 'SELL':
            action_int = -1
        trade['action_int'] = action_int

        trade['qty'] = int(qty * self.weight)
        trade['qty_dir'] = int(qty * action_int * self.weight)
        trade['symbol'] = symbol

        price_provided = True
        if price is None:
            try:
                price = float(self.get_tick(timestamp, symbol)['c'])
                price_provided = False
            except Exception:
                return (False, np.nan)

        price = float(price)
        if np.isnan(price):
            return (False, np.nan)
        if price <= 0:
            print(f'ERR: trade price is <= 0 : {price}')
            return (False, price)

        trade['price'] = price
        trade['price_provided'] = price_provided

        if trade['symbol'] not in self.positions:
            self.positions[trade['symbol']] = 0
        self.positions[trade['symbol']] += trade['qty_dir']
        if self.positions[trade['symbol']] == 0:
            self.positions.pop(trade['symbol'])

        trade['value'] = trade['price'] * trade['qty_dir'] * -1
        trade['turnover'] = abs(trade['value'])
        trade['system_timestamp'] = datetime.datetime.now()
        trade['note'] = note
        if signal_number is not None:
            trade['signal_number'] = signal_number

        print('NEWTRADE:', trade)
        self.trades.append(trade)
        # r.hset('live.uid_trades', self.uid, self.trades)
        # r.hset('live.uid_positions', self.uid, self.positions)

        return (True, price)
    
    def place_spread_trade(
        self,
        timestamp: datetime.datetime,
        action: str,
        qty: int,
        symbol_X: Optional[str] = None,
        symbol_Y: Optional[str] = None,
        price_X: Optional[float] = None,
        price_Y: Optional[float] = None,
        note: str = "",
        signal_number: Optional[int] = None
    ) -> tuple[bool, float, float]:
        """
        Places a spread trade involving two legs (symbol_X and symbol_Y).

        Based on the action ('BUY' or 'SELL'), the legs are placed as:
        - 'BUY': BUY symbol_X and SELL symbol_Y
        - 'SELL': SELL symbol_X and BUY symbol_Y

        If price_X or price_Y is not provided, the function fetches LTP from tick data.

        Parameters:
            timestamp (datetime): The timestamp of the trade.
            action (str): Either 'BUY' or 'SELL', defining spread direction.
            qty (int): Quantity to be traded on both legs.
            symbol_X (str, optional): First leg of the spread (can be None).
            symbol_Y (str, optional): Second leg of the spread (can be None).
            price_X (float, optional): Execution price for symbol_X; fetched from LTP if not provided.
            price_Y (float, optional): Execution price for symbol_Y; fetched from LTP if not provided.
            note (str, optional): Additional trade note.
            signal_number (int, optional): Optional signal ID for traceability.

        Returns:
            tuple:
                - bool: True if both trades succeed, False otherwise.
                - float: Executed price for symbol_X (or NaN if not traded).
                - float: Executed price for symbol_Y (or NaN if not traded).

        Raises:
            AssertionError: If either leg of the spread trade fails.
        """
        try:
            if price_X is None and symbol_X is not None:
                price_X = float(self.get_tick(timestamp, symbol_X)['c'])
            if price_Y is None and symbol_Y is not None:
                price_Y = float(self.get_tick(timestamp, symbol_Y)['c'])
        except Exception as e:
            print(f'SPREADTRADE ERR: {e}')
            return (False, price_X, price_Y)

        if symbol_X is None:
            price_X = np.nan
        if symbol_Y is None:
            price_Y = np.nan

        if (np.isnan(price_X) and symbol_X is not None) or (np.isnan(price_Y) and symbol_Y is not None):
            return (False, price_X, price_Y)

        if action == 'BUY':
            success_X = True if symbol_X is None else self.place_trade(
                timestamp, 'BUY', qty, symbol_X, price_X, "bX_" + note, signal_number
            )[0]
            success_Y = True if symbol_Y is None else self.place_trade(
                timestamp, 'SELL', qty, symbol_Y, price_Y, "sY_" + note, signal_number
            )[0]
        elif action == 'SELL':
            success_X = True if symbol_X is None else self.place_trade(
                timestamp, 'SELL', qty, symbol_X, price_X, "sX_" + note, signal_number
            )[0]
            success_Y = True if symbol_Y is None else self.place_trade(
                timestamp, 'BUY', qty, symbol_Y, price_Y, "bY_" + note, signal_number
            )[0]

        assert success_X and success_Y
        return (True, price_X, price_Y)

    def get_active_trades(self) -> list:
        """
        Identifies and returns the currently open (active) trades efficiently.

        This function uses a single pass over the trade list with efficient
        data structures (dictionaries) to achieve high performance.

        This function:
        - Iterates through all trades once.
        - Uses a dictionary to group active trades by symbol for fast access.
        - Tracks net position per symbol.
        - When a position is squared off, its trades are moved from the active
        group to a 'squared_off' list in a single, efficient operation.
        - Updates instance attributes `self.active_trades` and `self.sq_off_trades`.

        Returns:
            list: A list of trades that are currently open.

        Raises:
            AssertionError: If calculated final positions do not match self.positions.
        """
        # Use defaultdict for clean, high-performance tracking.
        positions = defaultdict(int)
        active_trades_by_symbol = defaultdict(list)
        squared_off_trades = []

        for trade in self.trades:
            symbol = trade['symbol']

            # Group trades by symbol for quick access.
            active_trades_by_symbol[symbol].append(trade)

            # Update the net position.
            positions[symbol] += trade['qty_dir']

            # When a position is closed (net is zero), move its trades.
            if positions[symbol] == 0:
                # This is a highly efficient O(1) operation.
                # We pop the list of trades from the active dict...
                closed_trades = active_trades_by_symbol.pop(symbol)
                # ...and add them to our squared_off_trades list.
                squared_off_trades.extend(closed_trades)
                
                # Remove the symbol from our final position tracking.
                del positions[symbol]

        # The remaining items in the dictionary are the active trades.
        # We flatten the dictionary's values into a single list.
        active_trades = [
            trade
            for trade_list in active_trades_by_symbol.values()
            for trade in trade_list
        ]
        
        # Convert defaultdict to a regular dict for the assertion.
        final_positions = dict(positions)
        assert final_positions == self.positions, f'POS MISMATCH: {final_positions} != {self.positions}'

        # The original code had an assertion here which is good practice.
        if len(final_positions) == 0:
            assert len(active_trades) == 0, f'ACTIVE TRADES NOT EMPTY: {active_trades} BUT POSITIONS EMPTY'

        # Update the instance attributes as the original function did.
        self.sq_off_trades = squared_off_trades
        self.active_trades = active_trades
        
        return self.active_trades

    # def get_active_trades(self) -> list:
    #     """
    #     Identifies and returns the currently open (active) trades based on net positions.

    #     This function:
    #     - Iterates through all trades in `self.trades`.
    #     - Tracks net position per symbol using `qty_dir`.
    #     - Adds trades to `active_trades` as long as net position is non-zero.
    #     - When a position is fully squared off (net position becomes zero), removes those trades from `active_trades`
    #     and stores the most recent square-off trade in `self.sq_off_trades`.
    #     - Ensures internal position state (`self.positions`) matches calculated `pos`.

    #     Returns:
    #         list: A list of trades that are currently open (i.e., not yet squared off).

    #     Raises:
    #         AssertionError:
    #             - If calculated positions do not match `self.positions`.
    #             - If there are still active trades even though all positions are closed.
    #     """
    #     active_trades = []
    #     sq_off_trades = []
    #     pos = {}

    #     for trade in self.trades:
    #         symbol = trade['symbol']

    #         if symbol not in pos:
    #             pos[symbol] = 0

    #         pos[symbol] += trade['qty_dir']

    #         if pos[symbol] != 0:
    #             active_trades.append(trade)

    #         if pos[symbol] == 0:
    #             pos.pop(symbol)
    #             for t in active_trades:
    #                 if t['symbol'] == symbol:
    #                     active_trades.remove(t)
    #                     if len(sq_off_trades) == 0:
    #                         sq_off_trades.append(t)
    #                     else:
    #                         sq_off_trades.pop()
    #                         sq_off_trades.append(t)

    #     assert pos == self.positions, f'POS MISMATCH: {pos} != {self.positions}'

    #     if len(pos) == 0:
    #         assert len(active_trades) == 0, f'ACTIVE TRADES NOT EMPTY: {active_trades} BUT POSITIONS EMPTY'

    #     self.sq_off_trades = sq_off_trades
    #     self.active_trades = active_trades
    #     return active_trades
    
    #     """
    #     Processes trades to find final positions and active trades efficiently.
    #     """
    #     # Use defaultdict for cleaner code and better performance.
    #     positions = defaultdict(int)
    #     active_trades_by_symbol = defaultdict(list)
    #     squared_off_trades = []

    #     for trade in self.trades:
    #         symbol = trade['symbol']

    #         # Add the current trade to the list for its symbol.
    #         active_trades_by_symbol[symbol].append(trade)

    #         # Update the position quantity.
    #         positions[symbol] += trade['qty_dir']

    #         # If a symbol's position is zero, it's squared off.
    #         if positions[symbol] == 0:
    #             # Efficiently move all trades for this symbol to the squared_off list.
    #             squared_off_trades.extend(active_trades_by_symbol.pop(symbol))
                
    #             # Remove the symbol from positions. This is an O(1) operation.
    #             del positions[symbol]

    #     # After the loop, what remains in active_trades_by_symbol are the truly active trades.
    #     # We can flatten the dictionary's values into a single list if needed.
    #     active_trades = [
    #         trade 
    #         for trades_list in active_trades_by_symbol.values() 
    #         for trade in trades_list
    #     ]

    #     # Convert defaultdict to a regular dict for the assertion.
    #     final_positions = dict(positions)

    #     assert final_positions == self.positions, f'POS MISMATCH: {final_positions} != {self.positions}'
        
    #     return active_trades, squared_off_trades, final_positions

    # # To use it in your class:
    # # self.active_trades, self.sq_off_trades, self.pos = process_trades_efficiently(self)

    
    def get_curr_margin(self) -> tuple[float, float]:
        """
        Calculates the current margin requirement and VAR (Value at Risk) for all open option positions.

        The margin is computed using a simulated worst-case loss approach across a ±9% spot movement range,
        based on the following:
        - Active trades (non-zero net positions)
        - Lot size and strike difference for the underlying
        - Spot price at current timestamp
        - Payoff simulation across a VAR range of strikes

        Margin components:
        - VAR: Absolute minimum of the net payoff over the VAR range
        - Exposure margin: 2% of spot price * number of lots held short
        - ELM (Extreme Loss Margin): Additional margin for positions expiring today (2% of notional value)

        Returns:
            tuple:
                - total_margin (float): Total margin requirement including VAR, exposure margin, and ELM
                - var (float): Simulated value at risk based on worst-case payoff

        If no active positions exist, both values return as 0.

        Notes:
            - Assumes all positions are on the same underlying index
            - Uses `parse_strike_from_symbol` for strike extraction
            - Uses `single_strike_payoff_cal` for option payoff simulation
        """
        var_per = 0.09
        active_trades = self.get_active_trades()

        if len(active_trades) != 0:
            underlying = self.get_underlying(active_trades[0]['symbol'])
            strike_diff = self.get_strike_diff(underlying)
            lot_size = self.get_lot_size(underlying)
            spot_price = self.get_tick(self.now, f'{underlying}SPOT')['c']

            min_var_price = spot_price * (1 - var_per)
            max_var_price = spot_price * (1 + var_per)
            atm_strike = round(spot_price / strike_diff) * strike_diff
            min_var_strike = round(min_var_price / strike_diff) * strike_diff
            max_var_strike = round(max_var_price / strike_diff) * strike_diff
            var_range = np.arange(min_var_strike, max_var_strike, strike_diff, dtype=np.float64)

            active_trades_df = pd.DataFrame(active_trades)

            try:
                final_df = active_trades_df.groupby('symbol')[['qty_dir', 'value']].sum()
                final_df['qty_dir'] = final_df['qty_dir'].replace(0, np.nan)
                final_df = final_df.dropna()
                final_df['price'] = abs(final_df['value'] / final_df['qty_dir'])
                final_df = final_df.reset_index()
                final_df['strike'] = final_df['symbol'].map(parse_strike_from_symbol)
                final_df = final_df.sort_values('strike')

                unhedged_pos_ce = final_df[final_df['symbol'].str.endswith('CE')]['qty_dir'].sum()
                unhedged_pos_pe = final_df[final_df['symbol'].str.endswith('PE')]['qty_dir'].sum()
                total_hedged_lot = abs(final_df[final_df['qty_dir'] < 0]['qty_dir'].sum() / lot_size)

                final_dict = final_df.to_dict('records')

                first_loop = True
                final_output = []
                elm_margin = 0

                for symbols in final_dict:
                    temp_array = np.array(single_strike_payoff_cal(
                        symbols['strike'], symbols['symbol'][-2:], symbols['price'], var_range, symbols['qty_dir']
                    ))

                    if first_loop:
                        final_output = temp_array
                        first_loop = False
                    else:
                        final_output += temp_array

                    if symbols['qty_dir'] < 0:
                        expiry_date = self.parse_date_from_symbol(symbols['symbol'])
                        dte = (expiry_date - self.now.date()).days
                        if dte == 0:
                            elm_margin += abs(symbols['qty_dir'] * spot_price * 0.02)

                exposure_margin = total_hedged_lot * spot_price * 0.02 * lot_size
                total_margin = round(abs(min(final_output)) + exposure_margin + elm_margin)
                var = abs(min(final_output))

            except Exception as e:
                print('ERROR IN CURRENT MARGIN CALCULATION - ', e)
                total_margin = 0
                var = 0

            return total_margin, var

        else:
            return 0, 0

    #######################################
    #### DEFINE THE FOLLOWING IN STRAT ####
    #######################################
    
    def on_start(self):
        """
        Things to do at start of strategy
        Ex: arrays to store continuous price series
        """
        pass

    def on_stop(self):
        """
        Things to do at stop of strategy
        Ex: log some information 
        """
        pass
    
    def on_new_day(self):
        """
        Things to do at start of new day
        Ex: array to store VWAP as VWAP is new every day
        """
        pass
    
    def on_event(self):
        """
        Things to do on each new event i.e. every second
        """
        pass

    def on_bar_complete(self):
        """
        Things to do on each new bar i.e. every minute 
        """
        pass


class EventInterfacePositional(DataInterface):
    """
    Extends the DataInterface class to support event-driven, multi day positional trading logic.

    """
    def __init__(self):
        """
        Initializes the positional trading interface by setting up all required attributes
        and calling the base DataInterface class constructor.

        Attributes:
            weight (int): Quantity multiplier for scaling trades. Default is 1.

            event (dict | None): The current incoming market event.
            last_event (dict | None): The last processed event, used for detecting stale updates.

            trades (list): All executed trades for the current session/day.
            all_trades (list): Cumulative list of all trades across sessions.
            active_trades (list): List of currently open trades.
            pseudo_trades (list): Placeholder or virtual trades, useful for modeling or simulation.

            positions (dict): Current net positions per symbol.

            symbol_ce (str | None): Active Call option leg symbol.
            symbol_pe (str | None): Active Put option leg symbol.
            symbol_ce_hedge (str | None): Hedge symbol for CE leg.
            symbol_pe_hedge (str | None): Hedge symbol for PE leg.

            reset_count_ce (int): Number of times the CE leg has been reset.
            reset_count_pe (int): Number of times the PE leg has been reset.

            position_ce (int): Net position (in quantity) for CE leg.
            position_pe (int): Net position (in quantity) for PE leg.

            curr_active_dte (int | None): Days to expiry currently being traded.
        """
        super().__init__()
        self.weight = 1
        self.event = None
        self.last_event = None
        self.trades = []
        self.all_trades = []
        self.active_trades = []
        self.pseudo_trades = []
        self.positions = {}

        self.symbol_ce = None
        self.symbol_pe = None

        self.symbol_ce_hedge = None
        self.symbol_pe_hedge = None

        self.reset_count_ce = 0
        self.reset_count_pe = 0

        self.position_ce = 0
        self.position_pe = 0

        self.curr_active_dte = None


    def get_mtm(self) -> float:
        """
        Calculates the mark-to-market (MTM) profit/loss using vectorized operations.

        This is the most efficient method for large datasets, leveraging Pandas to
        replace Python loops with optimized, compiled code.

        Returns:
            float: The total MTM value across all currently active positions.
        """
        if not self.trades:
            self.contract_notes = pd.DataFrame()
            return 0.0

        # 1. Create DataFrame: Convert the list of trades into a DataFrame.
        df = pd.DataFrame(self.trades)

        # 2. Vectorized Pre-computation: Create buy/sell columns without loops.
        # np.where is a fast, vectorized if/else statement.
        df['buy_qty'] = np.where(df['qty_dir'] > 0, df['qty_dir'], 0)
        df['buy_value'] = np.where(df['qty_dir'] > 0, df['value'], 0)
        df['sell_qty'] = np.where(df['qty_dir'] < 0, df['qty_dir'], 0)
        df['sell_value'] = np.where(df['qty_dir'] < 0, df['value'], 0)

        # 3. Aggregate: Group by symbol and sum everything up in one go.
        # This is the core of the vectorization and replaces the main loop.
        agg_df = df.groupby('symbol').agg(
            buy_qty=('buy_qty', 'sum'),
            buy_value=('buy_value', 'sum'),
            sell_qty=('sell_qty', 'sum'),
            sell_value=('sell_value', 'sum'),
            net_qty=('qty_dir', 'sum')
        ).reset_index()

        # 4. Filter Expired and Squared-Off Positions
        # Apply the date parsing function to the symbol column.
        agg_df = agg_df[agg_df['net_qty'] != 0].copy() # Keep only open positions
        agg_df['expiry'] = agg_df['symbol'].map(self.parse_date_from_symbol)
        agg_df = agg_df[agg_df['expiry'] >= self.now.date()].copy()

        if agg_df.empty:
            self.contract_notes = pd.DataFrame()
            return 0.0

        # 5. Fetch LTPs and Calculate Final Values
        # Use .map() for an efficient lookup.
        active_symbols = agg_df['symbol']
        ltp_map = {s: self.get_tick(self.now, s)['c'] for s in active_symbols}
        agg_df['ltp'] = agg_df['symbol'].map(ltp_map)

        # All subsequent calculations are vectorized across the columns.
        with np.errstate(divide='ignore', invalid='ignore'): # Suppress division-by-zero warnings
            agg_df['buy_price'] = (agg_df['buy_value'] / agg_df['buy_qty']).fillna(0)
            agg_df['sell_price'] = (agg_df['sell_value'] / agg_df['sell_qty']).fillna(0)

        agg_df['net_value'] = agg_df['buy_value'] + agg_df['sell_value']
        agg_df['net_price'] = (agg_df['net_value'] / agg_df['net_qty']).fillna(0)
        agg_df['pnl'] = agg_df['net_value'] + (agg_df['net_qty'] * agg_df['ltp'])

        # 6. Finalize
        total_mtm = agg_df['pnl'].sum()
        self.contract_notes = agg_df # The aggregated DataFrame is our result
        
        return total_mtm


    # def get_mtm(self) -> float:
    #     """
    #     Calculates the mark-to-market (MTM) profit/loss for all open, non-expired positions efficiently.

    #     This function operates in two stages for maximum efficiency:
    #     1.  **Aggregation (Single Pass):** It iterates through `self.trades` only ONCE
    #         to aggregate buy/sell quantities and values for each symbol.
    #     2.  **Calculation:** It then iterates through the aggregated unique symbols to
    #         calculate net values and P&L against the current market price (LTP).

    #     Returns:
    #         float: The total MTM value across all currently active positions.
    #     """
    #     if not self.trades:
    #         self.contract_notes = pd.DataFrame()
    #         return 0.0

    #     # Stage 1: Aggregate all trade data in a single pass (O(N))
    #     # The structure is: { 'symbol': {'buy_qty': x, 'buy_value': y, ...} }
    #     symbol_data = defaultdict(lambda: {'buy_qty': 0, 'buy_value': 0, 'sell_qty': 0, 'sell_value': 0})

    #     for trade in self.trades:
    #         symbol = trade['symbol']
    #         stats = symbol_data[symbol] # Get a reference to the dict for this symbol

    #         if trade['qty_dir'] > 0: # It's a buy
    #             stats['buy_qty'] += trade['qty_dir']
    #             stats['buy_value'] += trade['value']
    #         else: # It's a sell
    #             stats['sell_qty'] += trade['qty_dir']
    #             stats['sell_value'] += trade['value']

    #     # Stage 2: Calculate MTM for each symbol using the aggregated data
    #     total_mtm = 0
    #     rms_df_data = []

    #     for symbol, data in symbol_data.items():
    #         # Check for expired options only once per symbol
    #         expiry = self.parse_date_from_symbol(symbol)
    #         if expiry < self.now.date():
    #             continue

    #         # All calculations are now simple and fast
    #         buy_qty = data['buy_qty']
    #         buy_value = data['buy_value']
    #         buy_price = buy_value / buy_qty if buy_qty != 0 else 0

    #         sell_qty = data['sell_qty']
    #         sell_value = data['sell_value']
    #         sell_price = sell_value / sell_qty if sell_qty != 0 else 0

    #         net_qty = buy_qty + sell_qty
    #         net_value = buy_value + sell_value
            
    #         # Only proceed for open positions
    #         if net_qty == 0:
    #             continue

    #         net_price = net_value / net_qty

    #         # Fetch the last traded price (LTP)
    #         ltp = self.get_tick(self.now, symbol)['c']
    #         pnl = net_value + (net_qty * ltp)
    #         total_mtm += pnl

    #         rms_df_data.append({
    #             'symbol': symbol, 'ltp': ltp, 'pnl': pnl, 'net_qty': net_qty,
    #             'net_price': net_price, 'net_value': net_value, 'buy_qty': buy_qty,
    #             'buy_price': buy_price, 'buy_value': buy_value, 'sell_qty': sell_qty,
    #             'sell_price': sell_price, 'sell_value': sell_value
    #         })

    #     self.contract_notes = pd.DataFrame(rms_df_data)
    #     return total_mtm

    # def get_mtm(self) -> float:
    #     """
    #     Calculates the mark-to-market (MTM) profit/loss for all open, non-expired positions.

    #     The function:
    #     - Iterates over all traded symbols.
    #     - Skips trades with expired options.
    #     - Aggregates buy/sell quantities, average prices, and net values per symbol.
    #     - Computes the latest P&L using the current market price (LTP) for each symbol.
    #     - Builds a breakdown of each symbol's trade state (stored in `self.contract_notes` DataFrame).

    #     Returns:
    #         float: The total MTM value across all currently active positions.
    #     """

    #     total_mtm = 0
    #     pnls = []
    #     rms_df = []

    #     unique_symbols = {x['symbol'] for x in self.trades}

    #     if len(self.trades) > 0:
    #         for s in unique_symbols:

    #             expiry = self.parse_date_from_symbol(s)
    #             if expiry < self.now.date():
    #                 continue

    #             symbol_trades = [x for x in self.trades if x['symbol'] == s]
                
    #             buy_trades = [x for x in symbol_trades if x['qty_dir'] > 0]
    #             buy_qty = sum([x['qty_dir'] for x in buy_trades])
    #             buy_value = sum([x['value'] for x in buy_trades])
    #             buy_price = buy_value/buy_qty if buy_qty != 0 else 0

    #             sell_trades = [x for x in symbol_trades if x['qty_dir'] < 0]
    #             sell_qty = sum([x['qty_dir'] for x in sell_trades])
    #             sell_value = sum([x['value'] for x in sell_trades])
    #             sell_price = sell_value/sell_qty if sell_qty != 0 else 0

    #             net_qty = buy_qty + sell_qty
    #             net_value = buy_value + sell_value
    #             net_price = net_value/net_qty if net_qty != 0 else 0

    #             ltp = self.get_tick(self.now, s)['c'] #r.get(f'ltp.{s}')
    #             pnl = net_value + (net_qty*ltp)
    #             pnls.append(pnl)

    #             rms_df.append({'symbol': s, 'ltp': ltp, 'pnl': pnl, 'net_qty': net_qty, 'net_price': net_price, 'net_value': net_value, 'buy_qty': buy_qty, 'buy_price': buy_price, 'buy_value': buy_value, 'sell_qty': sell_qty, 'sell_price': sell_price, 'sell_value': sell_value})
                
    #         total_mtm = sum(pnls)

    #     else:
    #         total_mtm = 0

    #     self.contract_notes = pd.DataFrame(rms_df)
    #     return total_mtm
        
    def process_event(self, event: dict) -> None:
        """
        Processes a single incoming event (e.g., a tick or bar close) in an event-driven trading loop.

        Workflow:
            1. Assigns the current event and timestamp to internal state.
            2. Checks if it's a new trading day and resets necessary state.
            3. Skips processing if the event timestamp is stale (i.e., older than last event).
            4. If the event completes a bar:
                - At 15:29 (end-of-day), closes any open positions with pseudo trades.
                - Otherwise, calls `on_bar_complete()` for strategy logic.
            5. Updates `last_event` to track event progression.

        Parameters:
            event (dict): A dictionary with at least the following keys:
                - 'timestamp' (datetime.datetime): The timestamp of the event.
                - 'bar_complete' (bool): Whether the current bar is complete.

        Returns:
            None
        """
        self.event = event
        self.now = event['timestamp']

        # Step 1: Check if it's a new day
        self.check_if_new_day()

        # Step 2: Prevent processing stale or duplicate timestamps
        if self.last_event is not None:
            if self.last_event['timestamp'] >= self.event['timestamp']:
                print(f'STALE TIMESTAMP !!! {self.uid} {self.event}')
                return

        # Step 3: Handle bar-complete events
        if self.event['bar_complete']:
            # If it's the end-of-day (EOD), force exit any open positions
            if self.now.time() == datetime.time(15, 29):
                if len(self.positions) > 0:
                    for symbol, qty in self.positions.items():
                        action = 'SELL' if qty > 0 else 'BUY'
                        self.place_pseudo_trade(
                            timestamp=self.now,
                            action=action,
                            qty=abs(qty),
                            symbol=symbol,
                            note='pseudo_exit'
                        )
            else:
                # Call strategy logic for bar completion
                self.on_bar_complete()

        # Step 4: Mark event as last processed
        self.last_event = self.event

    def calc_meta_data(self) -> None:
        """
        Calculates and stores real-time MTM and margin data for the current timestamp.

        This function is typically called after each market event or at periodic intervals
        to update live trading metrics in a Redis store.

        Operations:
            - If `SAVE_MTM` is enabled:
                - Calls `get_mtm()` to compute current mark-to-market P&L.
                - Saves it under both timestamped and current MTM Redis keys.

            - If `SAVE_MARGIN` is enabled:
                - Calls `get_curr_margin()` to compute current margin and VAR (Value at Risk).
                - Saves margin and VAR under both timestamped and current Redis keys.

        Redis Keys Used:
            - live.mtm_{uid}, live.curr_mtm
            - live.margin_{uid}, live.curr_margin
            - live.var_{uid}, live.curr_var

        Returns:
            None
        """
        if SAVE_MTM:
            mtm = self.get_mtm()
            r.hset(f'live.mtm_{self.uid}', str(self.now), mtm)
            r.hset('live.curr_mtm', self.uid, round(mtm))

        if SAVE_MARGIN:
            margin, var = self.get_curr_margin()
            r.hset(f'live.margin_{self.uid}', str(self.now), margin)
            r.hset('live.curr_margin', self.uid, margin)
            r.hset(f'live.var_{self.uid}', str(self.now), var)
            r.hset('live.curr_var', self.uid, var)

    def check_if_new_day(self) -> None:
        """
        Detects if the current event belongs to a new trading day and resets internal and Redis state if so.

        Actions on a new day:
            - Sets `self.new_day = True` if:
                - `self.last_event` is None, or
                - The date has changed between `self.last_event` and `self.event`.
            - Clears Redis keys related to MTM, margin, and VAR.
            - Moves existing trades from `self.trades` to `self.all_trades`.
            - Processes `pseudo_trades`:
                - If a pseudo trade is marked as 'pseudo_exit', it appends it to `self.all_trades`,
                then creates a reverse 'pseudo_entry' trade.
            - Adds any leftover pseudo trades back into `self.trades`.
            - Calls `self.on_new_day()` to trigger any strategy-level setup for the new day.

        Returns:
            None
        """
        self.new_day = False

        if self.last_event is None:
            self.new_day = True
        elif self.last_event['timestamp'].date() != self.event['timestamp'].date():
            self.new_day = True

        if self.new_day:
            # Clear Redis-stored MTM, margin, and VAR for previous day
            r.delete(f'live.mtm_{self.uid}')
            r.hdel('live.curr_mtm', self.uid)
            r.delete(f'live.margin_{self.uid}')
            r.hdel('live.curr_margin', self.uid)
            r.delete(f'live.var_{self.uid}')
            r.hdel('live.curr_var', self.uid)

            # Move current trades to all_trades and reset for new day
            if len(self.trades) > 0:
                self.all_trades += self.trades
                self.trades = []

            # Handle pseudo trades by reversing pseudo_exit to entries
            if len(self.pseudo_trades) > 0:
                pseudo_trades = self.pseudo_trades.copy()
                self.pseudo_trades = []
                for trade in pseudo_trades:
                    note = trade['note']
                    if note == 'pseudo_exit':
                        self.all_trades.append(trade)
                        action = trade['action']
                        action_ = 'SELL' if action == 'BUY' else 'BUY'
                        qty = trade['qty']
                        symbol = trade['symbol']
                        price = trade['price']
                        self.place_pseudo_trade(
                            self.now, action_, qty, symbol, price=price, note='pseudo_entry'
                        )
                self.trades += self.pseudo_trades

            # Trigger any custom logic for new day
            self.on_new_day()

    def place_pseudo_trade(
        self,
        timestamp: datetime.datetime,
        action: str,
        qty: int,
        symbol: str,
        price: float | None = None,
        note: str = "",
        signal_number: int | None = None
    ) -> tuple[bool, float]:
        """
        Simulates a trade (pseudo trade) without affecting live positions, useful for modeling or backfilling.

        This function creates a virtual trade entry and appends it to `self.pseudo_trades`. It does not affect
        live positions or update Redis. Common use cases include marking end-of-day exits, re-entries, or 
        hypothetical trades for analysis.

        Parameters:
            timestamp (datetime.datetime): The time the pseudo trade is assumed to occur.
            action (str): Either 'BUY' or 'SELL'.
            qty (int): Quantity of the trade.
            symbol (str): The instrument symbol being traded.
            price (float | None, optional): Trade price. If not provided, the function fetches LTP via `get_tick()`.
            note (str, optional): Optional tag or label for the trade (e.g., 'pseudo_exit', 'backtest').
            signal_number (int | None, optional): Identifier linking the trade to a particular strategy signal.

        Returns:
            tuple[bool, float]:
                - Success flag (True/False depending on whether the trade was valid and recorded).
                - The price used for the trade (fetched or provided).
        """
        trade = {}
        trade['uid'] = self.uid
        trade['timestamp'] = timestamp
        trade['dte'] = self.get_dte(timestamp, symbol)
        trade['action'] = action

        if action == 'BUY':
            action_int = 1
        elif action == 'SELL':
            action_int = -1
        else:
            raise ValueError("Invalid action: must be 'BUY' or 'SELL'")

        trade['action_int'] = action_int
        trade['qty'] = int(qty)
        trade['qty_dir'] = int(qty * action_int)
        trade['symbol'] = symbol

        price_provided = True
        if price is None:
            try:
                price = float(self.get_tick(timestamp, symbol)['c'])
                price_provided = False
            except Exception:
                return (False, float('nan'))

        price = float(price)
        if price <= 0 or not price == price:  # also catches NaN
            print(f'ERR: trade price is <= 0 or NaN : {price}')
            return (False, price)

        trade['price'] = price
        trade['price_provided'] = price_provided
        trade['value'] = trade['price'] * trade['qty_dir'] * -1
        trade['turnover'] = 0
        trade['system_timestamp'] = datetime.datetime.now()
        trade['note'] = note
        if signal_number is not None:
            trade['signal_number'] = signal_number

        print('PSEUDOTRADE:', trade)
        self.pseudo_trades.append(trade)
        return (True, price)
             
    def place_trade(
        self,
        timestamp: datetime.datetime,
        action: str,
        qty: int,
        symbol: str,
        price: float | None = None,
        note: str = "",
        signal_number: int | None = None
    ) -> tuple[bool, float]:
        """
        Places a real trade and updates internal positions and trade logs accordingly.

        This function handles trade execution logic including:
        - Price fetching if not explicitly provided.
        - Quantity scaling by self.weight.
        - Directional quantity calculation based on action.
        - Position tracking and cleanup when position becomes zero.
        - Updates Redis with current trades and positions.

        Parameters:
            timestamp (datetime.datetime): Time at which the trade is executed.
            action (str): 'BUY' or 'SELL'.
            qty (int): Trade quantity (will be scaled by self.weight).
            symbol (str): Trading instrument symbol.
            price (float | None): If None, fetches price from market tick.
            note (str): Optional note to tag the trade.
            signal_number (int | None): Optional identifier for the originating signal.

        Returns:
            tuple[bool, float]: 
                - Success flag (True if placed, False if invalid),
                - Trade price used (NaN if failed).
        """
        trade = {}
        trade['uid'] = self.uid
        trade['timestamp'] = timestamp
        trade['dte'] = self.get_dte(timestamp, symbol)
        trade['action'] = action

        if action == 'BUY':
            action_int = 1
        elif action == 'SELL':
            action_int = -1
        else:
            raise ValueError("Invalid action: must be 'BUY' or 'SELL'")

        trade['action_int'] = action_int
        trade['qty'] = int(qty * self.weight)
        trade['qty_dir'] = int(qty * action_int * self.weight)
        trade['symbol'] = symbol

        price_provided = True
        if price is None:
            try:
                price = float(self.get_tick(timestamp, symbol)['c'])
                price_provided = False
            except Exception:
                return (False, float('nan'))

        price = float(price)
        if np.isnan(price):
            return (False, float('nan'))
        if price <= 0:
            print(f'ERR: trade price is <= 0 : {price}')
            return (False, price)

        trade['price'] = price
        trade['price_provided'] = price_provided
        trade['value'] = trade['price'] * trade['qty_dir'] * -1
        trade['turnover'] = abs(trade['value'])
        trade['system_timestamp'] = datetime.datetime.now()
        trade['note'] = note
        if signal_number is not None:
            trade['signal_number'] = signal_number

        # Update internal position tracking
        if symbol not in self.positions:
            self.positions[symbol] = 0
        self.positions[symbol] += trade['qty_dir']
        if self.positions[symbol] == 0:
            self.positions.pop(symbol)

        # Log trade 
        print('NEWTRADE:', trade)
        self.trades.append(trade)
        # r.hset('live.uid_trades', self.uid, self.trades)
        # r.hset('live.uid_positions', self.uid, self.positions)

        return (True, price)

    def place_spread_trade(
        self,
        timestamp: datetime.datetime,
        action: str,
        qty: int,
        symbol_X: str | None = None,
        symbol_Y: str | None = None,
        price_X: float | None = None,
        price_Y: float | None = None,
        note: str = "",
        signal_number: int | None = None
    ) -> tuple[bool, float, float]:
        """
        Places a spread trade consisting of two legs: one on symbol_X and the other on symbol_Y.

        Logic:
            - If prices are not provided, they are fetched from the database using `get_tick()`.
            - Depending on the main `action`, executes a buy/sell combination on the two symbols.
            - If either symbol is None, that leg is skipped.
            - Trades are routed through `place_trade()` for execution logic.
            - Asserts that both legs succeed (if attempted).

        Parameters:
            timestamp (datetime.datetime): Time of trade.
            action (str): 'BUY' or 'SELL' — determines which leg is bought/sold.
            qty (int): Quantity per leg.
            symbol_X (str | None): First leg symbol (e.g., near leg).
            symbol_Y (str | None): Second leg symbol (e.g., far leg).
            price_X (float | None): Price for symbol_X; if None, fetched from database.
            price_Y (float | None): Price for symbol_Y; if None, fetched from database.
            note (str): Optional tag or description for the trade.
            signal_number (int | None): Optional signal identifier for tracking.

        Returns:
            tuple[bool, float, float]: 
                - Success flag (True if both legs succeeded),
                - Price of symbol_X used,
                - Price of symbol_Y used.
        """
        try:
            if price_X is None and symbol_X is not None:
                price_X = float(self.get_tick(timestamp, symbol_X)['c'])
            if price_Y is None and symbol_Y is not None:
                price_Y = float(self.get_tick(timestamp, symbol_Y)['c'])
        except Exception as e:
            print(f'SPREADTRADE ERR: {e}')
            return (False, price_X, price_Y)

        if symbol_X is None:
            price_X = np.nan
        if symbol_Y is None:
            price_Y = np.nan

        if (np.isnan(price_X) and symbol_X is not None) or (np.isnan(price_Y) and symbol_Y is not None):
            return (False, price_X, price_Y)

        if action == 'BUY':
            success_X = True
            success_Y = True
            if symbol_X is not None:
                success_X, _ = self.place_trade(timestamp, 'BUY', qty, symbol_X, price_X, "bX_" + note, signal_number)
            if symbol_Y is not None:
                success_Y, _ = self.place_trade(timestamp, 'SELL', qty, symbol_Y, price_Y, "sY_" + note, signal_number)

        elif action == 'SELL':
            success_X = True
            success_Y = True
            if symbol_X is not None:
                success_X, _ = self.place_trade(timestamp, 'SELL', qty, symbol_X, price_X, "sX_" + note, signal_number)
            if symbol_Y is not None:
                success_Y, _ = self.place_trade(timestamp, 'BUY', qty, symbol_Y, price_Y, "bY_" + note, signal_number)

        assert success_X and success_Y, "Spread leg failed"
        return (True, price_X, price_Y)


    def get_active_trades(self) -> list:
        """
        Identifies and returns the currently open (active) trades efficiently.

        This function uses a single pass over the trade list with efficient
        data structures (dictionaries) to achieve high performance.

        This function:
        - Iterates through all trades once.
        - Uses a dictionary to group active trades by symbol for fast access.
        - Tracks net position per symbol.
        - When a position is squared off, its trades are moved from the active
        group to a 'squared_off' list in a single, efficient operation.
        - Updates instance attributes `self.active_trades` and `self.sq_off_trades`.

        Returns:
            list: A list of trades that are currently open.

        Raises:
            AssertionError: If calculated final positions do not match self.positions.
        """
        # Use defaultdict for clean, high-performance tracking.
        positions = defaultdict(int)
        active_trades_by_symbol = defaultdict(list)
        squared_off_trades = []

        for trade in self.trades:
            symbol = trade['symbol']

            # Group trades by symbol for quick access.
            active_trades_by_symbol[symbol].append(trade)

            # Update the net position.
            positions[symbol] += trade['qty_dir']

            # When a position is closed (net is zero), move its trades.
            if positions[symbol] == 0:
                # This is a highly efficient O(1) operation.
                # We pop the list of trades from the active dict...
                closed_trades = active_trades_by_symbol.pop(symbol)
                # ...and add them to our squared_off_trades list.
                squared_off_trades.extend(closed_trades)
                
                # Remove the symbol from our final position tracking.
                del positions[symbol]

        # The remaining items in the dictionary are the active trades.
        # We flatten the dictionary's values into a single list.
        active_trades = [
            trade
            for trade_list in active_trades_by_symbol.values()
            for trade in trade_list
        ]
        
        # Convert defaultdict to a regular dict for the assertion.
        final_positions = dict(positions)
        assert final_positions == self.positions, f'POS MISMATCH: {final_positions} != {self.positions}'

        # The original code had an assertion here which is good practice.
        if len(final_positions) == 0:
            assert len(active_trades) == 0, f'ACTIVE TRADES NOT EMPTY: {active_trades} BUT POSITIONS EMPTY'

        # Update the instance attributes as the original function did.
        self.sq_off_trades = squared_off_trades
        self.active_trades = active_trades
        
        return self.active_trades


    # def get_active_trades(self) -> list[dict]:
    #     """
    #     Identifies and returns currently active (open) trades based on net positions.

    #     This function processes `self.trades` in sequence to reconstruct symbol-wise net positions.
    #     It maintains a running position for each symbol and:
    #         - Appends trades to `active_trades` while positions are open.
    #         - Removes them and moves the latest one to `sq_off_trades` when the position is squared off.

    #     It also updates:
    #         - `self.active_trades`: the currently open trades.
    #         - `self.sq_off_trades`: the last trade(s) used to close each position.

    #     Assertions:
    #         - Ensures the internally computed position matches `self.positions`.
    #         - If no positions remain, ensures `active_trades` is also empty.

    #     Returns:
    #         list[dict]: A list of trade dictionaries representing currently open trades.
    #     """
    #     active_trades = []
    #     sq_off_trades = []
    #     pos = {}

    #     for trade in self.trades:
    #         symbol = trade['symbol']

    #         # Initialize position for new symbol
    #         if symbol not in pos:
    #             pos[symbol] = 0

    #         # Update net position
    #         pos[symbol] += trade['qty_dir']

    #         if pos[symbol] != 0:
    #             active_trades.append(trade)

    #         # If position is fully closed, remove related trades
    #         if pos[symbol] == 0:
    #             pos.pop(symbol)
    #             for t in active_trades:
    #                 if t['symbol'] == symbol:
    #                     active_trades.remove(t)
    #                     if len(sq_off_trades) == 0:
    #                         sq_off_trades.append(t)
    #                     else:
    #                         sq_off_trades.pop()
    #                         sq_off_trades.append(t)

    #     # Ensure positions reconstructed from trades match current state
    #     assert pos == self.positions, f'POS MISMATCH: {pos} != {self.positions}'

    #     if len(pos) == 0:
    #         assert len(active_trades) == 0, f'ACTIVE TRADES NOT EMPTY: {active_trades} BUT POSITIONS EMPTY'

    #     self.sq_off_trades = sq_off_trades
    #     self.active_trades = active_trades
    #     return active_trades

    def get_curr_margin(self) -> tuple[float, float]:
        """
        Calculates the current margin requirement based on active option positions.

        The margin is composed of:
        - VAR Margin: Worst-case loss from a simulated price move (±9%) on the spot.
        - Exposure Margin: 2% of the spot price × lot size × hedged lots (i.e., short positions).
        - ELM Margin: Extra margin if short position is expiring today (2% of spot × lot size).

        Workflow:
        - Gets the underlying from one active trade (assumes all trades belong to same index).
        - Computes a range of possible spot prices (±9%).
        - Builds payoff profiles for all positions using `single_strike_payoff_cal`.
        - Aggregates position-level payoff to calculate VAR.
        - Returns total margin (VAR + exposure + ELM) and just the VAR component.

        Returns:
            tuple[float, float]: 
                - Total margin required,
                - VAR component of the margin.
        """
        var_per = 0.09
        active_trades = self.get_active_trades()

        if len(active_trades) != 0:
            underlying = self.get_underlying(active_trades[0]['symbol'])
            strike_diff = self.get_strike_diff(underlying)
            lot_size = self.get_lot_size(underlying)
            spot_price = self.get_tick(self.now, f'{underlying}SPOT')['c']

            min_var_price = spot_price * (1 - var_per)
            max_var_price = spot_price * (1 + var_per)
            atm_strike = round(spot_price / strike_diff) * strike_diff
            min_var_strike = round(min_var_price / strike_diff) * strike_diff
            max_var_strike = round(max_var_price / strike_diff) * strike_diff
            var_range = np.arange(min_var_strike, max_var_strike, strike_diff, dtype=np.float64)

            active_trades_df = pd.DataFrame(active_trades)

            try:
                final_df = active_trades_df.groupby('symbol')[['qty_dir', 'value']].sum()
                final_df['qty_dir'] = final_df['qty_dir'].replace(0, np.nan)
                final_df = final_df.dropna()
                final_df['price'] = abs(final_df['value'] / final_df['qty_dir'])
                final_df = final_df.reset_index()
                final_df['strike'] = final_df['symbol'].map(parse_strike_from_symbol)
                final_df = final_df.sort_values('strike')

                unhedged_pos_ce = final_df[final_df['symbol'].str[-2:] == 'CE']["qty_dir"].sum()
                unhedged_pos_pe = final_df[final_df['symbol'].str[-2:] == 'PE']["qty_dir"].sum()
                total_hedged_lot = abs(final_df[final_df['qty_dir'] < 0]['qty_dir'].sum() / lot_size)

                final_dict = final_df.to_dict('records')
                first_loop = True
                final_output = []
                elm_margin = 0

                for symbols in final_dict:
                    temp_array = np.array(
                        single_strike_payoff_cal(
                            symbols['strike'],
                            symbols['symbol'][-2:],
                            symbols['price'],
                            var_range,
                            symbols['qty_dir']
                        )
                    )
                    if first_loop:
                        final_output = temp_array
                        first_loop = False
                    else:
                        final_output += temp_array

                    # Calculate ELM margin if short option is expiring today
                    if symbols['qty_dir'] < 0:
                        expiry_date = self.parse_date_from_symbol(symbols['symbol'])
                        dte = (expiry_date - self.now.date()).days
                        if dte == 0:
                            elm_margin += abs(symbols['qty_dir'] * spot_price * 0.02)

                exposure_margin = total_hedged_lot * spot_price * 0.02 * lot_size
                total_margin = round(abs(min(final_output)) + exposure_margin + elm_margin)
                var = abs(min(final_output))

            except Exception as e:
                print('ERROR IN CURRENT MARGIN CALCULATION - ', e)
                total_margin = 0
                var = 0

            return total_margin, var

        else:
            return 0, 0
        
        
    
    #######################################
    #### DEFINE THE FOLLOWING IN STRAT ####
    #######################################
    
    def on_start(self):
        """
        Things to do at start of strategy
        Ex: arrays to store continuous price series
        """
        pass

    def on_stop(self):
        """
        Things to do at stop of strategy
        Ex: log some information 
        """
        pass
    
    def on_new_day(self):
        """
        Things to do at start of new day
        Ex: array to store VWAP as VWAP is new every day
        """
        pass
    
    def on_event(self):
        """
        Things to do on each new event i.e. every second
        """
        pass

    def on_bar_complete(self):
        """
        Things to do on each new bar i.e. every minute 
        """
        pass
