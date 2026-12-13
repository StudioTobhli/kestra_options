# Put credit spreads: plan

Goal: a third dashboard page, "Spreads", listing put credit spreads for the same tickers as the put pipeline.

A put credit spread = SELL one put at a higher strike (short leg) + BUY one put at a lower strike (long leg),
same ticker and same expiration. You collect the short leg's price and pay the long leg's price.

## Data flow
put_data_ingest.py -> put_option_data -> put_leads.py -> put_candidate_options   (exists, unchanged)
put_candidate_options -> NEW put_spread_leads.py -> NEW table put_spread_options  (Task A)
put_spread_options -> dashboard.py page "Spreads"                                 (Task B)
The pipeline computes every metric; the page only reads, filters, ranks and formats.

Facts checked against the live database (2026-12-11 data):
- put_candidate_options already holds, per put: strike, bid, ask, mid (= (bid+ask)/2, per share), exp_date, as_of_date,
  ticker, days_til_strike (int, can be 0), current_price, put_candidate_ind, price_strike_discount (decimal, 0.10 = strike is
  10% under the current price), and others. Only strikes below the current price are in it. 665 rows, 6 tickers.
- One row per (ticker, exp_date, strike). Strike gaps are uneven (0.5, 1, 2.5, 5, 10 ...).
- The ingest keeps only the first 3 expirations, so 4 of the 6 tickers have nothing 7 or more days out.
- About 1/3 of rows have bid = 0 or ask = 0 (no usable quote).
- About 5,000 valid pairs result. That is fine; store them all.

## Table contract: put_spread_options (exact names, this order)
| column | type | meaning |
|---|---|---|
| ticker | VARCHAR(20) | |
| exp_date | DateTime | shared by both legs |
| as_of_date | DateTime | from the short leg |
| days_til_strike | Integer | from the short leg |
| current_price | Float | stock price |
| put_candidate_ind | Integer | |
| price_strike_discount | Float | the SHORT strike's discount, decimal |
| long_strike | Float | lower strike, bought |
| short_strike | Float | higher strike, sold |
| upfront_premium | Float | (short_mid - long_mid) * 100, rounded to 2 decimals, dollars per contract |
| money_aside | Float | (short_strike - long_strike) * 100, rounded to 2 decimals, dollars per contract; also treated as the maximum loss |
| raw_return | Float | upfront_premium / money_aside, decimal |
| monthly_return | Float | raw_return * 30 / days_til_strike, decimal |
| long_bid, long_ask, long_mid | Float | per share |
| short_bid, short_ask, short_mid | Float | per share |

Rows kept: both legs have bid > 0 and ask > 0; days_til_strike >= 1; long_strike < short_strike;
0 < upfront_premium < money_aside (zero or less is not a credit; at or above the width is a bad quote).

## Worked example
short 49 (bid 0.89, ask 0.95), long 47 (bid 0.51, ask 0.58), 7 days:
short_mid 0.92, long_mid 0.545, upfront_premium 37.50, money_aside 200.00, raw_return 0.1875, monthly_return 0.8036
