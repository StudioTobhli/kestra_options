import pandas as pd
import numpy as np
from sqlalchemy import create_engine
from sqlalchemy.types import Float, Integer, DateTime, VARCHAR

def main():
    # 1. Database Setup
    db_host = 'pgdatabase'
    engine = create_engine(f'postgresql://root:root@{db_host}:5432/option_data')

    # Step 2: Fetch holdings (SQL-filtered for >= 100 shares)
    # This reduces the amount of data Python has to process
    print("Fetching qualifying holdings...")
    holdings_sql = "SELECT ticker, shares, avg_cost_basis FROM current_holdings WHERE shares >= 100"
    holdings_df = pd.read_sql_query(holdings_sql, con=engine)
    
    if holdings_df.empty:
        print("No holdings found with 100+ shares. Exiting.")
        return

    # Step 3: Fetch 30-day history (SQL-filtered for date range)
    print("Fetching 30-day price history...")
    hist_sql = "SELECT ticker, high FROM stock_hist_data WHERE hist_date >= CURRENT_DATE - INTERVAL '30 days'"
    hist_df = pd.read_sql_query(hist_sql, con=engine)
    
    # Calculate Max Price over the 30-day window (Vectorized)
    max_price_df = hist_df.groupby('ticker')['high'].max().reset_index()
    max_price_df.columns = ['ticker', 'max_30d_price']

    # Step 4: Calculate Thresholds
    df = holdings_df.merge(max_price_df, on='ticker', how='left')
    df['target_strike'] = df['avg_cost_basis'] * 0.90
    df['price_threshold'] = df['avg_cost_basis'] * 0.60
    
    # Set lead indicator (1 if max price stayed <= 60% of cost basis)
    df['call_lead_ind'] = (df['max_30d_price'] <= df['price_threshold']).astype(int)

    # Step 5: Filter available options
    print("Filtering available call options...")
    # as_of_date comes from call_option_data (the refresh timestamp written by
    # call_data_ingest.py). current_price comes from stock_dim_data via a LEFT JOIN, so a
    # ticker missing from stock_dim_data keeps its rows (current_price stays NaN).
    options_sql = """
SELECT
    o.ticker,
    o.strike,
    o.bid,
    o.ask,
    o.exp_date,
    o.as_of_date,
    s.current_price
FROM call_option_data AS o
LEFT JOIN stock_dim_data AS s ON s.ticker = o.ticker
"""
    options_df = pd.read_sql_query(options_sql, con=engine)
    
    # Inner join ensures we only keep tickers that actually have option data
    final_df = df.merge(options_df, on='ticker', how='inner')
    
    # Final Filter: Must be a lead AND the specific strike must be >= 90% of cost basis
    output_df = final_df[
        (final_df['call_lead_ind'] == 1) & 
        (final_df['strike'] >= final_df['target_strike'])
    ].copy()

    # Derived metrics (all numeric, computed before storing).
    # Not every row has a tradable two-sided quote: bid can be 0 (or be missing) when
    # no buyer is in the book, so mid = (bid + ask) / 2 is not a price anyone could sell
    # at (e.g. 0.225 for a 0.00 / 0.45 quote). For those rows mid is left NaN (never a
    # quartile estimate) and upfront_premium is instead estimated from the ask alone:
    # the first quartile of the ask in whole cents, floor(round(ask * 100) / 4) cents per
    # share (e.g. 0.50 -> 12 cents per share), times 100 shares. Rows with a real bid are
    # unchanged: mid = (bid + ask) / 2, upfront_premium = mid * 100. If the ask is NaN or
    # not positive for a row with no bid, upfront_premium stays NaN. raw_return,
    # annualized_return and premium_pct_of_cost all flow from upfront_premium, so they
    # follow the same rule.
    has_bid = output_df['bid'] > 0
    output_df['mid'] = np.where(has_bid, (output_df['bid'] + output_df['ask']) / 2, np.nan)
    ask_ok = output_df['ask'].notna() & (output_df['ask'] > 0)
    quarter_cents = np.floor(np.round(output_df['ask'] * 100) / 4)
    upfront_from_ask = (quarter_cents / 100.0) * 100.0
    upfront_from_ask = np.where(ask_ok, upfront_from_ask, np.nan)
    output_df['upfront_premium'] = np.where(has_bid, output_df['mid'] * 100, upfront_from_ask)
    # days_to_expiry counts whole days from the data refresh date to expiration.
    # as_of_date is written by call_data_ingest.py as datetime.now() inside a container
    # whose clock is UTC, and is stored as a timestamp without time zone, so localize it
    # to UTC and convert it to the Los Angeles date -- the same conversion the dashboard
    # header uses in get_refresh_as_of_date(). exp_date is a plain date, so do not
    # time-zone convert it. as_of_date itself is stored unchanged (still UTC).
    as_of_la_date = (
        pd.to_datetime(output_df['as_of_date'])
        .dt.tz_localize('UTC')
        .dt.tz_convert('America/Los_Angeles')
        .dt.tz_localize(None)
        .dt.normalize()
    )
    output_df['days_to_expiry'] = (
        pd.to_datetime(output_df['exp_date']).dt.normalize() - as_of_la_date
    ).dt.days
    output_df['money_aside'] = output_df['strike'] * 100
    output_df['raw_return'] = output_df['upfront_premium'] / output_df['money_aside']
    # Guard: never divide by zero (or negative) days to expiry.
    output_df['annualized_return'] = np.where(
        output_df['days_to_expiry'] > 0,
        output_df['raw_return'] * 365 / output_df['days_to_expiry'],
        np.nan
    )
    # Guard: a missing or non-positive current_price gives NaN, never inf.
    output_df['moneyness_pct'] = np.where(
        output_df['current_price'].notna() & (output_df['current_price'] > 0),
        output_df['strike'] / output_df['current_price'] - 1,
        np.nan
    )
    output_df['strike_pct_of_cost_basis'] = np.where(
        output_df['avg_cost_basis'].notna() & (output_df['avg_cost_basis'] != 0),
        output_df['strike'] / output_df['avg_cost_basis'] - 1,
        np.nan
    )
    # One contract (upfront_premium = mid * 100) covers 100 shares, so compare it with the
    # cost of those 100 shares, not the whole position: the figure then does not shrink
    # when the user holds 200 or 300 shares.
    covered_cost = 100 * output_df['avg_cost_basis']
    output_df['premium_pct_of_cost'] = np.where(
        covered_cost.notna() & (covered_cost != 0),
        output_df['upfront_premium'] / covered_cost,
        np.nan
    )

    # Step 6: Write to Postgres (The source for your next Kestra step)
    print(f"Writing {len(output_df)} candidates to 'call_leads' table...")
    
    column_type_dict = {
        'ticker': VARCHAR(20),
        'shares': Integer(),
        'avg_cost_basis': Float(),
        'max_30d_price': Float(),
        'target_strike': Float(),
        'price_threshold': Float(),
        'strike': Float(),
        'bid': Float(),
        'ask': Float(),
        'exp_date': DateTime(),
        'as_of_date': DateTime(),
        'call_lead_ind': Integer(),
        'current_price': Float(),
        'mid': Float(),
        'upfront_premium': Float(),
        'days_to_expiry': Integer(),
        'money_aside': Float(),
        'raw_return': Float(),
        'annualized_return': Float(),
        'moneyness_pct': Float(),
        'strike_pct_of_cost_basis': Float(),
        'premium_pct_of_cost': Float()
    }
    
    output_df.to_sql(
        'call_leads', 
        con=engine, 
        dtype=column_type_dict, 
        if_exists='replace', 
        index=False
    )
    
    print("Done. Postgres table 'call_leads' updated.")

if __name__ == "__main__":
    main()