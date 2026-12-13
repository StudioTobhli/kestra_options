"""
Put Spread Leads Analysis Script

Builds put credit spreads from put_candidate_options and writes them to the
put_spread_options table for the dashboard's Spreads page.

A put credit spread sells one put at the higher strike (short leg) and buys
one at the lower strike (long leg), same ticker and same expiration.

A pair is kept only when:
- both legs are quoted two-sided (bid > 0 and ask > 0)
- the short leg has at least 1 day to expiration
- long_strike < short_strike
- 0 < upfront_premium < money_aside
  (zero or less is not a credit; at or above the width is a bad quote)
"""

import os

import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.types import Float, Integer, DateTime, VARCHAR

# Table contract for put_spread_options: exact column names and order
COLUMNS = [
    'ticker',
    'exp_date',
    'as_of_date',
    'days_til_strike',
    'current_price',
    'put_candidate_ind',
    'price_strike_discount',
    'long_strike',
    'short_strike',
    'upfront_premium',
    'premium_bid_ask',
    'money_aside',
    'raw_return',
    'monthly_return',
    'monthly_return_bid_ask',
    'long_bid',
    'long_ask',
    'long_mid',
    'short_bid',
    'short_ask',
    'short_mid',
]

# dtypes for the empty frame, matching the column types in the contract
_COLUMN_DTYPES = {
    'ticker': 'object',
    'exp_date': 'datetime64[ns]',
    'as_of_date': 'datetime64[ns]',
    'days_til_strike': 'int64',
    'current_price': 'float64',
    'put_candidate_ind': 'int64',
    'price_strike_discount': 'float64',
    'long_strike': 'float64',
    'short_strike': 'float64',
    'upfront_premium': 'float64',
    'premium_bid_ask': 'float64',
    'money_aside': 'float64',
    'raw_return': 'float64',
    'monthly_return': 'float64',
    'monthly_return_bid_ask': 'float64',
    'long_bid': 'float64',
    'long_ask': 'float64',
    'long_mid': 'float64',
    'short_bid': 'float64',
    'short_ask': 'float64',
    'short_mid': 'float64',
}


def _empty_spreads() -> pd.DataFrame:
    """Empty frame carrying exactly the contract columns."""
    return pd.DataFrame(
        {col: pd.Series(dtype=_COLUMN_DTYPES[col]) for col in COLUMNS}
    )


def build_put_spreads(put_options: pd.DataFrame) -> pd.DataFrame:
    """
    Combine put legs into credit spreads.

    Pure function: no database access, the input frame is not modified, and
    the result always has exactly COLUMNS (in that order) with a fresh index.
    Empty input, or input with no qualifying pair, yields an empty frame
    with the same columns and does not raise.
    """
    if put_options.empty:
        return _empty_spreads()

    # Leg filters (quote and days) apply before pairing
    legs = put_options[
        (put_options['bid'] > 0)
        & (put_options['ask'] > 0)
        & (put_options['days_til_strike'] >= 1)
    ].copy()
    if legs.empty:
        return _empty_spreads()

    # Per-share mid, recomputed from the two-sided quote
    legs['mid'] = (legs['bid'] + legs['ask']) / 2

    shorts = legs.rename(columns={
        'strike': 'short_strike',
        'bid': 'short_bid',
        'ask': 'short_ask',
        'mid': 'short_mid',
    })
    # The long side contributes only its leg columns; the remaining columns
    # (as_of_date, days_til_strike, current_price, put_candidate_ind,
    # price_strike_discount) are inherited from the short leg's row
    longs = legs[['ticker', 'exp_date', 'strike', 'bid', 'ask', 'mid']].rename(columns={
        'strike': 'long_strike',
        'bid': 'long_bid',
        'ask': 'long_ask',
        'mid': 'long_mid',
    })

    spreads = shorts.merge(longs, on=['ticker', 'exp_date'])
    spreads = spreads[spreads['long_strike'] < spreads['short_strike']]
    if spreads.empty:
        return _empty_spreads()

    # Round BEFORE the credit filter: unrounded noise (e.g. mids that differ
    # only by floating point error) must round to 0.0 and be dropped, and a
    # credit equal to the width must compare as 200.0 < 200.0 == False
    spreads['upfront_premium'] = ((spreads['short_mid'] - spreads['long_mid']) * 100).round(2)
    # Cautious figure: selling the short put at its bid and buying the long
    # put at its ask. Often negative -- those rows are KEPT (the filter below
    # is on the mid-based upfront_premium and does not change).
    spreads['premium_bid_ask'] = ((spreads['short_bid'] - spreads['long_ask']) * 100).round(2)
    spreads['money_aside'] = ((spreads['short_strike'] - spreads['long_strike']) * 100).round(2)
    spreads = spreads[
        (spreads['upfront_premium'] > 0) & (spreads['upfront_premium'] < spreads['money_aside'])
    ]
    if spreads.empty:
        return _empty_spreads()

    # Safe divisions: money_aside > 0 and days_til_strike >= 1 by construction
    spreads['raw_return'] = spreads['upfront_premium'] / spreads['money_aside']
    spreads['monthly_return'] = spreads['raw_return'] * 30 / spreads['days_til_strike']
    # Bid/ask version of the monthly return; negative when the spread would
    # lose money filled at the quotes (sell the bid, buy the ask)
    spreads['monthly_return_bid_ask'] = (
        spreads['premium_bid_ask'] / spreads['money_aside'] * 30 / spreads['days_til_strike']
    )

    # as_of_date, days_til_strike, current_price, put_candidate_ind and
    # price_strike_discount all come from the short leg's row, so they vary
    # with the short strike and expiration, not per ticker (per the contract,
    # price_strike_discount is the SHORT strike's discount)
    return spreads[COLUMNS].reset_index(drop=True)


def main():
    # Use environment variable for database host, default to pgdatabase (Docker network)
    # Set DATABASE_HOST=localhost if running locally outside Docker
    db_host = os.getenv('DATABASE_HOST', 'pgdatabase')
    print(f"Connecting to database at {db_host}...")
    engine = create_engine(f'postgresql://root:root@{db_host}:5432/option_data')

    print("Loading put_candidate_options...")
    put_options = pd.read_sql_query("SELECT * FROM put_candidate_options", engine)
    input_tickers = put_options['ticker'].nunique()
    print(f"Loaded {len(put_options)} put option rows across {input_tickers} tickers")

    spreads = build_put_spreads(put_options)

    column_type_dict = {
        'ticker': VARCHAR(20),
        'exp_date': DateTime(),
        'as_of_date': DateTime(),
        'days_til_strike': Integer(),
        'current_price': Float(),
        'put_candidate_ind': Integer(),
        'price_strike_discount': Float(),
        'long_strike': Float(),
        'short_strike': Float(),
        'upfront_premium': Float(),
        'premium_bid_ask': Float(),
        'money_aside': Float(),
        'raw_return': Float(),
        'monthly_return': Float(),
        'monthly_return_bid_ask': Float(),
        'long_bid': Float(),
        'long_ask': Float(),
        'long_mid': Float(),
        'short_bid': Float(),
        'short_ask': Float(),
        'short_mid': Float(),
    }

    print(f"Writing {len(spreads)} put spreads to 'put_spread_options' table...")
    spreads.to_sql(
        'put_spread_options',
        con=engine,
        dtype=column_type_dict,
        if_exists='replace',
        index=False
    )

    print(f"Done. {len(spreads)} put spreads across {spreads['ticker'].nunique()} tickers written to 'put_spread_options'.")


if __name__ == "__main__":
    main()
