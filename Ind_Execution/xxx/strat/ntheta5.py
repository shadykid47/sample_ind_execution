"""
Module: ntheta5.py

This module implements the NTHETA5 strategy, presumed to be an options selling
(likely straddle or strangle) strategy focused on capturing time decay (theta).
It incorporates a dynamic volatility assessment through a custom tick processing function.

Core Logic:
- Strategy Type: Short options (straddle/strangle) aiming to profit from time decay and/or
  a decrease in implied volatility.
- Underlying: Trades NIFTY or SENSEX, typically using current week/month expiries.
- Strike Selection: Primarily uses premium-based selection ('P') to sell Call (CE)
  and Put (PE) options around a target premium (`selector_val`). A `hedge_shift` of 99
  implies it might buy very far OTM options as hedges if not purely naked.
- Volatility Assessment (`process_ticks_optimized`):
    - Takes tick data for the underlying.
    - Identifies price pivot points using `scipy.signal.argrelextrema` or a fallback method.
    - Calculates an adaptive timeframe based on the average time between pivots.
    - Resamples tick data to this adaptive timeframe.
    - Computes a rolling standard deviation of percentage price changes on the
      resampled data. This `final_std` is used as a dynamic volatility measure.
- Entry Condition:
    - The strategy monitors the combined premium of the selected CE and PE options.
    - It tracks `straddle_prices` and sets flags like `straddle_falling` and `decay_present`.
    - An entry is considered when `decay_present` is `False` and `straddle_falling` is `False`.
      This implies entering when the straddle premium is stable or rising, potentially after
      a period of decay, or waiting for volatility to pick up after a calm period.
    - A `straddle_filter` based on the combined premium can also influence entry.
    - The dynamic `final_std` (from `process_ticks_optimized`) multiplied by `ps` parameter
      creates a `threshold` which might be used to adjust SL/TGT or qualify entries.
- Risk Management:
    - Stop-Loss: `sl_pct` (e.g., 60%) applied to the initial combined premium of the sold options.
    - Target Profit: `tgt_pct` (e.g., 60-90%) applied to the initial combined premium.
    - Re-entry: Allows re-entries up to `max_reset` times if SL or TGT is hit.
    - Trailing SL is typically off (`trail_on = False`).

The strategy aims to enter positions when theta decay might have paused or when
volatility is expected to change, managing risk with percentage-based SL/TGT on the
combined premium.
"""
import datetime, time
import numpy as np, pandas as pd
from scipy.signal import argrelextrema # For efficient pivot detection

from xxx.research_ems import EventInterface
import direct_redis

r = direct_redis.DirectRedis(host='localhost', port=6379, db=0, password='foobared1')

from xxx.strat_live.general import *

# mn premium individual stop loss
class NTHETA5(EventInterface):
    """
    Implements the NTHETA5 options selling strategy.

    This strategy sells straddles/strangles, selecting strikes primarily by premium.
    It features a dynamic volatility assessment mechanism and enters when time decay
    appears to have paused or straddle prices are stable/rising. Risk is managed
    via percentage-based stop-loss and target profit on the combined premium.
    """
    def __init__(self):
        """
        Initializes the NTHETA5 strategy instance and sets the strategy ID.
        """
        super().__init__()
        self.strat_id = self.__class__.__name__.lower()

    def get_random_uid(self):
        """
        Generates a unique identifier (UID) by randomly selecting strategy parameters.

        Returns:
            str: A UID string encoding the randomly selected parameters.
        """
        # Select various strategy parameters randomly
        self.active_weekday = np.random.choice([0, 1, 2]) # Day of week (Mon, Tue, Wed)
        self.session = 'x0'#np.random.choice(sessions) # Trading session identifier
        self.timeframe = np.random.choice([1]) # Bar interval (typically 1 min for tick processing)
        self.underlying = np.random.choice(['NIFTY', 'SENSEX']) # Underlying instrument
        selectors = ['P'] # Primarily uses Premium-based selection
        self.selector = np.random.choice(selectors)
        if self.selector == 'PCT': # Percentage based (less common for this variant)
            values = [0.0025, 0.0015, 0.00075, 0.0002, 0.00015, 0.0005, 0.0003, 0.00045] 
            self.selector_val = np.random.choice(values)
        elif self.selector == 'P': # Premium based strike selection
            self.selector_val = np.random.choice([75]) # Target premium for each leg
        elif self.selector == 'R': # Ratio based (less common)
            self.selector_val = round(np.random.choice(np.arange(0.3,02.0, 0.1)),2)
        elif self.selector == 'M': # Moneyness based (less common)
            self.selector_val = np.random.choice([0, 1, 2])

        self.hedge_shift = np.random.choice([99]) # Shift for hedge leg; 99 often means very far OTM / closest available
        self.sl_pct = 0.6 # Stop-loss percentage on combined premium
        self.tgt_pct = np.random.choice([0.6, 0.7, 0.8, 0.9]) # Target profit percentage on combined premium
        self.max_reset = np.random.choice([0, 1, 2, 3, 4]) # Maximum number of re-entries
        self.trail_on = np.random.choice([False]) # Trailing stop-loss disabled by default
        self.Target = np.random.choice([True]) # Target profit is aimed for
        self.delay = np.random.choice(range(0, 120, 20)) # Delay in minutes for strategy start
        self.ps = np.random.choice([0.01]) # Multiplier for `final_std` to get a volatility threshold
        self.straddle_filter = np.random.choice([False]) # Optional filter based on straddle premium value

        # ...
        return self.get_uid_from_params()

    def set_params_from_uid(self, uid):
        """
        Sets the strategy parameters by decoding a given UID string.

        Args:
            uid (str): The UID string representing the strategy parameters.

        Raises:
            ValueError: If the provided UID does not match the strategy ID.
        """
        s = uid.split('_')
        try:
            assert s[0] == self.strat_id
        except AssertionError:
            raise ValueError(f'Invalid UID {uid} for strat ID {self.strat_id}')
        s = s[1:]
        self.active_weekday = int(s.pop(0))
        self.session = s.pop(0)
        self.delay = int(s.pop(0))#=='True'
        self.timeframe = int(s.pop(0))
        self.underlying = s.pop(0)
        self.selector = s.pop(0)
        if self.selector == 'P':
            self.selector_val = int(s.pop(0))
        elif self.selector in ['PCT', 'R']:
            self.selector_val = float(s.pop(0))
        self.hedge_shift = int(s.pop(0))
        self.sl_pct = float(s.pop(0))
        self.tgt_pct = float(s.pop(0))
        self.max_reset = int(s.pop(0))
        self.trail_on = s.pop(0)=='True'
        self.Target = s.pop(0)=='True'
        self.ps = float(s.pop(0))
        self.straddle_filter = s.pop(0)=='True'
        # CROSS CHECK
        assert len(s)==0
        self.gen_uid = self.get_uid_from_params()
        assert uid == self.gen_uid
        self.uid = uid
        print(self.uid)
    
    def get_uid_from_params(self):
        """
        Encodes the current strategy parameters into a UID string.

        Returns:
            str: A UID string representing the current parameters.
        """
        return f"""
        {self.strat_id}_
        {self.active_weekday}_
        {self.session}_
        {self.delay}_
        {self.timeframe}_
        {self.underlying}_
        {self.selector}_
        {self.selector_val}_
        {self.hedge_shift}_
        {self.sl_pct}_
        {self.tgt_pct}_
        {self.max_reset}_
        {self.trail_on}_
        {self.Target}_
        {self.ps}_
        {self.straddle_filter}_
        """.replace('\n', '').replace(' ', '').strip('_')
    
    def process_ticks_optimized(self, ticks: pd.DataFrame):
        """
        Optimized function to process underlying's tick data to derive a dynamic volatility measure.

        The process involves:
        1. Identifying price pivot points (local highs and lows) using `argrelextrema` or a fallback.
        2. Calculating the average time duration between these pivots.
        3. Resampling the original tick data to an adaptive timeframe based on this average pivot time.
        4. Computing the rolling standard deviation of percentage price changes on the resampled data.
        
        This final standard deviation is intended to be a measure of current market volatility.

        Args:
            ticks (pd.DataFrame): DataFrame of tick data with 'timestamp' and 'c' (close price) columns.

        Returns:
            float: The calculated final standard deviation of percentage changes. Defaults to 0.05 if
                   calculation is not possible (e.g., empty input, insufficient data).
        """
        # Ensure 'timestamp' is datetime if not already
        # ticks['timestamp'] = pd.to_datetime(ticks['timestamp'])

        if ticks.empty:
            # Handle empty input DataFrame early
            timeframe = 15 # Default timeframe
            ticks_resampled = pd.DataFrame(columns=['timestamp', 'o', 'h', 'l', 'c', 'pct_chg', 'pct_chg_std'])
            final_std = 0.05
            # print("Input ticks is empty.")
            return final_std # Corrected to return only final_std as per docstring

        # Sort by timestamp and reset index (crucial for subsequent operations)
        ticks = ticks.sort_values(by='timestamp').reset_index(drop=True)

        pivot_indices = []

        # --- Primary Pivot Identification (Strict Local Extremum) ---
        # argrelextrema requires at least 3 data points to find local extremum based on neighbors.
        if len(ticks) >= 3:
            c_numpy = ticks['c'].to_numpy()
            # order=1 means compare with 1 neighbor on each side
            high_indices = argrelextrema(c_numpy, np.greater, order=1)[0]
            low_indices = argrelextrema(c_numpy, np.less, order=1)[0]
            
            if high_indices.size > 0 or low_indices.size > 0:
                pivot_indices = np.sort(np.concatenate((high_indices, low_indices))).tolist()

        # --- Fallback Pivot Identification ---
        if not pivot_indices:
            # print("\nNo pivot points found using strict method, trying alternative.")
            # This vectorized logic aims to replicate the original fallback's behavior,
            # which looked for changes in the sign of price differences.
            price_diff = ticks['c'].diff()
            s_price_diff_diff = np.sign(price_diff).diff()

            sign_change_mask_part1 = s_price_diff_diff.ne(0)
            sign_change_mask_part2 = price_diff.shift(-1).notna()
            
            final_alt_mask = sign_change_mask_part1 & sign_change_mask_part2
            
            pivot_indices = ticks.index[final_alt_mask].tolist()
            
            if pivot_indices and pivot_indices[0] == 0:
                pivot_indices.pop(0)
                
        pivots_df = pd.DataFrame() 
        if pivot_indices:
            pivots_df = ticks.loc[pivot_indices]

        num_pivots = len(pivots_df)

        # --- Average Time Calculation ---
        total_seconds = 60 * 15  # Default: 15 minutes (900 seconds) if no pivots or only one

        if num_pivots > 1:
            pivot_timestamps = pivots_df['timestamp'] 
            time_differences = pivot_timestamps.diff().dropna() 
            
            if not time_differences.empty:
                average_time_difference = time_differences.mean()
                total_seconds = average_time_difference.total_seconds()
        
        timeframe = max(1, int(total_seconds // 60)) 

        # --- Resampling and Further Calculations ---
        # Resample to the adaptive timeframe
        ticks_resampled = ticks.resample(f'{timeframe}min', on='timestamp').agg(
            {'o': 'first', 'h': 'max', 'l': 'min', 'c': 'last'}
        )
        ticks_resampled = ticks_resampled.between_time("9:15", "15:30").dropna().reset_index() # Filter for market hours and drop NaNs

        final_std = 0.05 # Default std if calculation fails

        if not ticks_resampled.empty:
            ticks_resampled['pct_chg'] = ticks_resampled['c'].pct_change() # Calculate percentage change
            
            rolling_window = min(375, len(ticks_resampled)) # Cap window size
            
            if rolling_window > 0:
                ticks_resampled['pct_chg_std'] = ticks_resampled['pct_chg'].rolling(rolling_window, min_periods=1).std()
                calculated_std = ticks_resampled.iloc[-1]['pct_chg_std'] 
                if not np.isnan(calculated_std):
                    final_std = calculated_std
        else:
            pass # ticks_resampled is empty, final_std remains default

        return final_std

    def on_new_day(self):
        """
        Initializes strategy variables at the start of a new trading day.
        Sets underlying-specific parameters, lot size, and resets state variables.
        """
        if self.underlying == 'BANKNIFTY': # BankNifty specific settings (Note: UID usually sets NIFTY/SENSEX for this strat)
            self.mysymbol = "BANKNIFTYSPOT" 
            self.expiry_idx = 'm' # Monthly expiry for BN (if used)
        elif self.underlying == 'NIFTY':
            self.mysymbol = "NIFTYSPOT" 
            self.expiry_idx = 0 # Current expiry for Nifty
        elif self.underlying == 'FINNIFTY':
            self.mysymbol = "FINNIFTYSPOT" 
            self.expiry_idx = 'm' # Monthly expiry for FN (if used)
        elif self.underlying == 'MIDCPNIFTY':
            self.mysymbol = "MIDCPNIFTYSPOT" 
            self.expiry_idx = 'm' # Monthly expiry for MIDCPN (if used)
        elif self.underlying == 'SENSEX':
            self.mysymbol = "SENSEXSPOT"
            self.expiry_idx = 0 # Current expiry for Sensex

        # Initialize strategy state variables
        self.lot_size = self.get_lot_size(self.underlying)
        self.symbol_ce = None # Current call option symbol
        self.symbol_pe = None # Current put option symbol
        self.position_ce = 0 # Call position status: 0=None, 1=Active Short, -1=Exited
        self.position_pe = 0 # Put position status: 0=None, 1=Active Short, -1=Exited
        self.reset_count_ce = 0 # Call re-entry counter
        self.reset_count_pe = 0 # Put re-entry counter

        self.premium_for_day_selection = True # Flag to select options once per day or per re-entry
        
        self.session_vals = sessions_dict[self.session]
        self.start_time = self.session_vals['start_time']
        self.stop_time = self.session_vals['stop_time']
        # ADD DELAY TO START TIME
        dtn = datetime.datetime.now()
        self.start_time = (datetime.datetime.combine(dtn.date(), self.start_time) + datetime.timedelta(minutes=self.delay)).time()
        self.find_dte = True # Flag to fetch DTE once
        self.strike_diff = self.get_strike_diff(self.underlying)

        self.straddle_prices = [] # List to store recent straddle prices
        self.straddle_falling = True # Assumes straddle is initially falling (decaying)
        self.decay_present = True # Assumes decay is initially present
        self.position_lce = 0 # Hedge leg CE position status (if used)
        self.position_lpe = 0 # Hedge leg PE position status (if used)
        self.first_straddle_price = None # Store initial straddle price for reference
                
    def calculate_margin(self):
        """
        Placeholder for margin calculation logic. Not implemented.
        Recalculates margin based on spot price and lot size for NIFTY or other underlyings.
        This method was present in original code but seems to be a simplified/indicative calculation.
        """
        # spot_price = float(self.get_tick(self.now, f'{self.underlying}SPOT')['c'])
        # if self.underlying.startswith('NIFTY'):
        #     self.margin=(spot_price*self.lot_size*2)/14
        # else:
        #     self.margin=(spot_price*self.lot_size*2)/13
        pass # Actual margin calculation depends on broker APIs / more complex rules
    
    def calculate_mn_premium(self):
        """
        Placeholder for calculating moneyness vs premium. Not implemented.
        Original code linked this to margin and self.ps, potentially for dynamic parameter adjustment.
        """
        # self.mn_premium=self.margin*(self.ps)/self.lot_size
        pass

    def on_bar_complete(self):  
        """
        Core trading logic executed upon completion of each time bar.

        Handles:
        - DTE fetching and weekday filtering.
        - Dynamic volatility threshold calculation using `process_ticks_optimized`.
        - Option selection (CE and PE) based on premium, if not already in position.
        - Tracking straddle premium behavior (`straddle_falling`, `decay_present`).
        - Entry logic: Sells CE and PE when conditions (decay paused/reversed, filters) are met.
        - Exit logic for active positions: SL, TGT on combined premium.
        - Re-entry logic on SL or TGT.
        """
        # print(self.now)
        # time.sleep(0.1)

        if self.find_dte:
            self.find_dte = False
            try:
                atm_ce = self.find_symbol_by_moneyness(self.now, self.underlying, self.expiry_idx, 'CE', 0)
                if atm_ce:
                    self.dte = self.get_dte(self.now, atm_ce)
                else:
                    self.dte = None 
                    return # Cannot proceed if ATM not found
            except Exception as e:
                print(f"Error fetching DTE for {self.underlying} at {self.now}: {e}")
                self.dte = None
                return
            
        if self.dte is None or (self.dte != self.active_weekday and self.active_weekday != 99) :
            return
        
        if self.now.time() < self.start_time : return
        if self.now.time().minute % self.timeframe != 0 and self.now.time() < self.stop_time: return

        # GET ALL TICKS FOR THE DAY FOR THE UNDERLYING
        ticks = self.get_all_ticks_by_symbol(self.mysymbol) 
        # Calculate dynamic volatility threshold
        self.threshold = self.process_ticks_optimized(ticks) * self.ps 

        # OPTION SELECTION (once per day or after reset, if no positions)
        if self.premium_for_day_selection and self.position_ce == 0 and self.position_pe == 0:
            # Select Call Option
            if self.selector == 'P':
                self.symbol_ce = self.find_symbol_by_premium(self.now, self.underlying, self.expiry_idx, 'CE', self.selector_val)
            # Select Put Option
            if self.selector == 'P':
                self.symbol_pe = self.find_symbol_by_premium(self.now, self.underlying, self.expiry_idx, 'PE', self.selector_val)
            
            if self.symbol_ce and self.symbol_pe: # Ensure both legs are found
                self.premium_for_day_selection = False # Mark selection as done for this attempt
                self.entry_price_ce = float(self.get_tick(self.now, self.symbol_ce)['c'])
                self.entry_price_pe = float(self.get_tick(self.now, self.symbol_pe)['c'])
                self.combined_entry_premium = self.entry_price_ce + self.entry_price_pe
                self.first_straddle_price = self.combined_entry_premium # Store initial for reference

                # Set SL and TGT based on combined entry premium
                self.sl_price = self.combined_entry_premium * (1 + self.sl_pct) 
                if self.Target:
                    self.tgt_price = self.combined_entry_premium * (1 - self.tgt_pct)
                else:
                    self.tgt_price = 0 # Effectively no target if self.Target is False
            else:
                return # Cannot proceed if option legs are not found

        # If options not selected yet, or if already in position for one leg and other failed, or outside trading time for new entries
        if self.premium_for_day_selection or not (self.symbol_ce and self.symbol_pe) or self.now.time() >= self.stop_time:
            # Check for exit if already in position and it's stop time
            if self.now.time() >= self.stop_time and (self.position_ce == 1 and self.position_pe == 1):
                # Proceed to exit logic below
                pass
            else:
                return

        # STRADDLE PRICE TRACKING & DECAY/FALLING LOGIC
        if self.position_ce == 0 and self.position_pe == 0: # Only track if not in position
            current_ce_price = float(self.get_tick(self.now, self.symbol_ce)['c'])
            current_pe_price = float(self.get_tick(self.now, self.symbol_pe)['c'])
            current_combined_premium = current_ce_price + current_pe_price
            self.straddle_prices.append(current_combined_premium)

            if len(self.straddle_prices) > 10: # Maintain a rolling window of recent prices
                self.straddle_prices.pop(0)
            
            if len(self.straddle_prices) >= 2:
                # Check if straddle premium is falling (indicating decay or price drop)
                if self.straddle_prices[-1] < self.straddle_prices[-2]:
                    self.straddle_falling = True
                    self.decay_present = True # Assume decay if price is falling
                elif self.straddle_prices[-1] > self.straddle_prices[-2]: # Premium is rising
                    self.straddle_falling = False
                    self.decay_present = False # Assume no decay if price is rising (e.g. IV spike)
                else: # Premium is stable
                    self.straddle_falling = False 
                    self.decay_present = False # Assume no active decay if stable

        # ENTRY LOGIC
        if self.position_ce == 0 and self.position_pe == 0 and self.now.time() < self.stop_time: 
            # Entry condition: decay is NOT present AND straddle is NOT falling (i.e., stable or rising premium)
            if not self.decay_present and not self.straddle_falling: 
                # Optional Straddle Premium Filter
                current_straddle_premium_for_filter = float(self.get_tick(self.now, self.symbol_ce)['c']) + float(self.get_tick(self.now, self.symbol_pe)['c'])
                if self.straddle_filter and current_straddle_premium_for_filter > (self.strike_diff*self.selector_val/100): # This filter condition might need review based on its intent
                    pass 
                elif not self.straddle_filter:
                    pass 
                else:
                    return 

                # Sell Call Option
                self.success_ce, self.entry_price_ce_actual = self.place_trade(self.now, 'SELL', self.lot_size, self.symbol_ce, note='ENTRY CE')
                if self.success_ce:
                    self.position_ce = 1 
                
                # Sell Put Option
                self.success_pe, self.entry_price_pe_actual = self.place_trade(self.now, 'SELL', self.lot_size, self.symbol_pe, note='ENTRY PE')
                if self.success_pe:
                    self.position_pe = 1 
                
                if self.position_ce == 1 and self.position_pe == 1:
                    self.combined_entry_premium = self.entry_price_ce_actual + self.entry_price_pe_actual # Use actual fill prices
                    self.sl_price = self.combined_entry_premium * (1 + self.sl_pct) 
                    if self.Target:
                        self.tgt_price = self.combined_entry_premium * (1 - self.tgt_pct)
                    else:
                        self.tgt_price = 0
                    self.straddle_prices = [] 

        # EXIT LOGIC (for combined position)
        if self.position_ce == 1 and self.position_pe == 1: 
            current_ce_price = float(self.get_tick(self.now, self.symbol_ce)['c'])
            current_pe_price = float(self.get_tick(self.now, self.symbol_pe)['c'])
            current_combined_premium = current_ce_price + current_pe_price
            
            to_exit_both = False
            exit_reason = None

            if current_combined_premium >= self.sl_price:
                to_exit_both = True
                exit_reason = 'SL'
            
            if self.Target and self.tgt_price > 0 and current_combined_premium <= self.tgt_price:
                to_exit_both = True
                exit_reason = 'TGT'
            
            if self.now.time() >= self.stop_time:
                to_exit_both = True
                exit_reason = 'TIME'
            
            if to_exit_both:
                success_exit_ce, _ = self.place_trade(self.now, 'BUY', self.lot_size, self.symbol_ce, note=f'{exit_reason} CE')
                if success_exit_ce:
                    self.position_ce = -1
                
                success_exit_pe, _ = self.place_trade(self.now, 'BUY', self.lot_size, self.symbol_pe, note=f'{exit_reason} PE')
                if success_exit_pe:
                    self.position_pe = -1
                
                if (self.reset_count_ce < self.max_reset and self.reset_count_pe < self.max_reset) and exit_reason in ['SL', 'TGT']:
                    self.premium_for_day_selection = True 
                    self.reset_count_ce += 1 
                    self.reset_count_pe += 1 
                    self.straddle_prices = [] 
                    self.straddle_falling = True 
                    self.decay_present = True 
                else: 
                    self.premium_for_day_selection = True 
                    # Stop further trades for the day if max resets reached or time exit.

        # r.hset(f'strat_live__{self.uid}', str(self.now), self.get_mtm())
