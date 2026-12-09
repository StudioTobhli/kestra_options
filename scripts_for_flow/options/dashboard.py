"""
Streamlit Dashboard for Put and Call Candidate Prices

Use the "Dashboard" radio at the top to switch between the Put dashboard
(unchanged legacy layout) and the Call dashboard (reads call_leads joined
with stock_dim_data, plus stock_hist_data for the price history chart).

Run with: streamlit run dashboard.py
Or via Docker: docker-compose up streamlit-dashboard
"""

import streamlit as st
import pandas as pd
import numpy as np
import sys
import os
from sqlalchemy import create_engine, text
from time import time
import plotly.graph_objects as go

# Add current directory to path to import put_leads
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Import the main function from put_leads
from put_leads import main

st.set_page_config(
    page_title="Put Option Candidates",
    page_icon="📊",
    layout="wide"
)


def get_db_engine():
    """Shared helper: build the SQLAlchemy engine for the option_data database."""
    db_host = os.getenv('DATABASE_HOST', 'pgdatabase')
    return create_engine(f'postgresql://root:root@{db_host}:5432/option_data')


def get_refresh_as_of_date(engine, table):
    """Return the Los Angeles date of the data refresh for `table`, as a string like 'Nov 20, 2026'.

    Rows within one ingest differ by up to an hour, so take MIN(as_of_date) -- the start of
    the ingest -- and convert the stored UTC timestamp to Los Angeles time. Returns 'N/A'
    if there is no data or the query fails.
    """
    try:
        df = pd.read_sql_query(f"SELECT MIN(as_of_date) AS as_of FROM {table}", engine)
        if df is None or len(df) == 0:
            return "N/A"
        ts = df['as_of'].iloc[0]
        if ts is None or pd.isna(ts):
            return "N/A"
        la = pd.Timestamp(ts).tz_localize('UTC').tz_convert('America/Los_Angeles')
        return f"{la.strftime('%b')} {la.day}, {la.year}"
    except Exception:
        return "N/A"


def render_header(title, as_of_str):
    """Page title on the left, 'As of Date' block on the far right of the same header row.

    The header is a flex row: the title takes the remaining space and wraps if needed, while
    the date block is content-sized ('flex: 0 0 auto') with 'white-space: nowrap' on both the
    label and the date, so the date stays on one line at any width and never overflows the
    right edge of the page content.
    """
    st.markdown(
        f"""
        <div style="display:flex;align-items:flex-start;justify-content:space-between;
                    gap:1rem;margin:0 0 1rem 0;">
            <h1 style="margin:0;font-size:2.5rem;line-height:1.2;font-weight:600;">{title}</h1>
            <div style="flex:0 0 auto;text-align:right;">
                <div style="font-size:0.8rem;line-height:1.6;opacity:0.6;white-space:nowrap;">As of Date</div>
                <div style="font-size:1.4rem;font-weight:600;line-height:1.3;white-space:nowrap;">{as_of_str}</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True
    )


def render_put_dashboard():
    # Create postgres connection
    db_host = os.getenv('DATABASE_HOST', 'pgdatabase')
    # db_host = os.getenv('DATABASE_HOST', 'localhost'
    print(f"Connecting to database at {db_host}...")
    engine = create_engine(f'postgresql://root:root@{db_host}:5432/option_data')
    render_header("📊 Put Option Candidates Dashboard", get_refresh_as_of_date(engine, 'put_option_data'))
    st.markdown("---")

    put_option_qry = """
SELECT *
  FROM put_candidate_options
 WHERE 1=1
       AND bid > 0
       AND ask > 0
       AND days_til_strike >= 1
"""


    put_candidates_df = pd.read_sql_query("SELECT * FROM put_candidate_tickers", engine)
    # put_candidate_prices = pd.read_sql_query("SELECT * FROM put_candidate_options", engine)
    put_candidate_prices = pd.read_sql_query(put_option_qry, engine)

    # Run the analysis
    # with st.spinner("Loading data and calculating candidates..."):
    #     try:
    #         put_candidates_df, put_candidate_prices = main()
    #     except Exception as e:
    #         st.error(f"Error running analysis: {str(e)}")
    #         st.stop()

    # Summary statistics
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Tickers", len(put_candidates_df))
    with col2:
        st.metric("Candidates", put_candidates_df['put_candidate_ind'].sum())
    with col3:
        st.metric("Total Options", len(put_candidate_prices))
    with col4:
        if len(put_candidate_prices) > 0:
            avg_return = put_candidate_prices['annualized_return'].mean()
            st.metric("Avg Annualized Return", f"{avg_return:.1%}")
        else:
            st.metric("Avg Annualized Return", "N/A")

    st.markdown("---")

    # Main results table
    st.subheader("🎯 Put Candidate Prices")
    if len(put_candidate_prices) > 0:
        # Format the dataframe for display
        display_df = put_candidate_prices.copy()
        display_df['annualized_return'] = display_df['annualized_return'].apply(lambda x: f"{x:.2%}")
        display_df['raw_return'] = display_df['raw_return'].apply(lambda x: f"{x:.2%}")
        display_df['upfront_premium'] = display_df['upfront_premium'].apply(lambda x: f"${x:,.2f}")
        display_df['money_aside'] = display_df['money_aside'].apply(lambda x: f"${x:,.2f}")


        # Sidebar filters
        st.sidebar.header("Filters")

        # Days til strike filter
        # min_days = st.sidebar.number_input(
        min_days = st.sidebar.slider(      
            "Min Days til Strike", 
            min_value=0, 
            value=7, 
            step=1
        )
        # max_days = st.sidebar.number_input(
        max_days = st.sidebar.slider(
            "Max Days til Strike", 
            min_value=0, 
            value=365, 
            step=1
        )

        # Price discount filter
        min_discount = st.sidebar.slider(
            "Min Price Discount (%)", 
            min_value=0.0, 
            max_value=100.0, 
            value=10.0, 
            step=0.5
        )
        max_discount = st.sidebar.slider(
            "Max Price Discount (%)", 
            min_value=0.0, 
            max_value=100.0, 
            value=100.0, 
            step=0.5
        )

        # Apply filters (slider returns percent 0-100, data is stored as decimal 0-1)
        filtered_df = display_df.copy()[
            (display_df['days_til_strike'] >= min_days) & 
            (display_df['days_til_strike'] <= max_days) &
            (display_df['price_strike_discount'] >= min_discount / 100.0) &
            (display_df['price_strike_discount'] <= max_discount / 100.0)
        ].reset_index(drop=True)

        filtered_df['price_strike_discount'] = filtered_df['price_strike_discount'].apply(lambda x: f"{x:.2%}")

        # Get top 3 per ticker by annualized_return
        top_3_per_ticker = (
            filtered_df
            .sort_values('annualized_return', ascending=False)
            .groupby('ticker')
            .head(3)
            .reset_index(drop=True)
        )[['ticker', 'put_candidate_ind', 'strike', 'current_price', 'price_strike_discount', 'exp_date',
           'bid', 'ask', 'mid', 'upfront_premium', 'annualized_return', 'raw_return']]

        # Display results
        st.subheader(f"Top 3 Options per Ticker ({len(top_3_per_ticker)} total)")
        st.dataframe(
            top_3_per_ticker,
            use_container_width=True,
            hide_index=True
        )
        # st.dataframe(top_3_per_ticker)

        # Download button
        csv = put_candidate_prices.to_csv(index=False)
        st.download_button(
            label="📥 Download CSV",
            data=csv,
            file_name="put_candidate_prices.csv",
            mime="text/csv"
        )
    else:
        st.warning("No put candidates found matching the criteria.")

    st.markdown("---")

    # ### Daily Price Trend Chart
    # - Data source: stock_hist_data (populated by stock_hist.py each morning)
    # - Line chart of daily closing price for the last month of trading days
    # - Ticker selectable from put_candidate_tickers (already loaded above)
    st.subheader("Closing Price 1-month History")

    ticker_list = sorted(put_candidates_df['ticker'].dropna().unique().tolist())

    if not ticker_list:
        st.warning("No candidate tickers available to chart.")
    else:
        selected_ticker = st.selectbox("Ticker", ticker_list, key="price_trend_ticker")

        price_sql = """
        SELECT
            hist_date,
            close
        FROM stock_hist_data
        WHERE ticker = :ticker
          AND as_of_date = (SELECT MAX(as_of_date) FROM stock_hist_data)
        ORDER BY hist_date
    """

        chart_start_time = time()
        try:
            price_df = pd.read_sql_query(text(price_sql), con=engine, params={'ticker': selected_ticker})
        except Exception as e:
            st.error(f"Error loading price history for {selected_ticker}: {e}")
            price_df = pd.DataFrame(columns=['hist_date', 'close'])

        if price_df.empty:
            st.info(f"No price history available for {selected_ticker}. Run the stock_hist ingest first.")
        else:
            fig = go.Figure(data=[
                go.Scatter(
                    x=price_df['hist_date'],
                    y=price_df['close'],
                    mode='lines',
                    name=selected_ticker
                )
            ])
            fig.update_layout(
                title="Closing Price 1-month History",
                xaxis_title="Trading Day",
                yaxis_title="Close ($)",
                height=350,
                margin=dict(t=40, b=20, l=20, r=20)
            )
            st.plotly_chart(fig, use_container_width=True)

        print(f"Price trend chart query time: {time() - chart_start_time:.3f} seconds")

    st.markdown("---")

    # Candidate summary table
    st.subheader("📈 Candidate Summary")
    if len(put_candidates_df) > 0:
        summary_cols = ['ticker', 'current_price', 'week_52_high', 'week_52_low', 'lower_qrt_ind', 
                        'up_vs_pri_day_vs_8day', 'up_vs_pri_wk_vs_8day', 'put_candidate_ind']
        st.dataframe(
            put_candidates_df[summary_cols],
            use_container_width=True,
            hide_index=True
        )


def render_call_dashboard():
    engine = get_db_engine()
    render_header("📞 Call Option Candidates Dashboard", get_refresh_as_of_date(engine, 'call_option_data'))

    CALL_LEADS_SQL = """
SELECT
    l.ticker,
    l.shares,
    l.avg_cost_basis,
    l.max_30d_price,
    l.target_strike,
    l.price_threshold,
    l.strike,
    l.bid,
    l.ask,
    l.exp_date,
    l.call_lead_ind,
    s.current_price,
    s.week_52_high,
    s.week_52_low,
    s.latest_close_date
FROM call_leads AS l
LEFT JOIN stock_dim_data AS s ON s.ticker = l.ticker
-- call_leads holds every lead by construction, so do not drop rows for a missing bid:
-- a bid of 0 (nobody bidding yet, common on deep out-of-the-money calls) is still a real
-- lead and must stay visible. Keep requiring a positive ask, since a zero ask means
-- there is no quote at all. For bid = 0 rows mid is left NaN below, but upfront_premium (and the returns built on it) is estimated from the ask quartile.
WHERE l.ask > 0
"""

    # Load call leads (every row in call_leads is a lead by construction).
    try:
        call_df = pd.read_sql_query(text(CALL_LEADS_SQL), con=engine)
    except Exception as e:
        st.error(f"Error loading call data: {e}")
        st.stop()

    if call_df.empty:
        st.warning("No call candidates found matching the criteria.")
        st.stop()

    # Derived metrics (all numeric, computed before any display formatting).
    # Not every row has a tradable two-sided quote: bid can be 0 (or be missing) when
    # no buyer is in the book, so mid = (bid + ask) / 2 is not a price anyone could sell
    # at (e.g. 0.225 for a 0.00 / 0.45 quote). For those rows mid is left NaN (never a
    # quartile estimate) and upfront_premium is instead estimated from the ask alone:
    # the first quartile of the ask in whole cents, floor(round(ask * 100) / 4) cents per
    # share (e.g. 0.50 -> 12 cents per share), times 100 shares. Rows with a real bid are
    # unchanged: mid = (bid + ask) / 2, upfront_premium = mid * 100. If the ask is NaN or
    # not positive for a row with no bid, upfront_premium stays NaN. raw_return,
    # annualized_return and premium_pct_of_cost all flow from upfront_premium, so they
    # follow the same rule, and are rendered as "N/A" when it is NaN.
    has_bid = call_df['bid'] > 0
    call_df['mid'] = np.where(has_bid, (call_df['bid'] + call_df['ask']) / 2, np.nan)
    ask_ok = call_df['ask'].notna() & (call_df['ask'] > 0)
    quarter_cents = np.floor(np.round(call_df['ask'] * 100) / 4)
    upfront_from_ask = (quarter_cents / 100.0) * 100.0
    upfront_from_ask = np.where(ask_ok, upfront_from_ask, np.nan)
    call_df['upfront_premium'] = np.where(has_bid, call_df['mid'] * 100, upfront_from_ask)
    call_df['days_to_expiry'] = (
        pd.to_datetime(call_df['exp_date']).dt.normalize()
        - pd.Timestamp.today().normalize()
    ).dt.days
    call_df['money_aside'] = call_df['strike'] * 100
    call_df['raw_return'] = call_df['upfront_premium'] / call_df['money_aside']
    # Guard: never divide by zero (or negative) days to expiry.
    call_df['annualized_return'] = np.where(
        call_df['days_to_expiry'] > 0,
        call_df['raw_return'] * 365 / call_df['days_to_expiry'],
        np.nan
    )
    # Guard: a missing or non-positive current_price gives NaN, never inf.
    call_df['moneyness_pct'] = np.where(
        call_df['current_price'].notna() & (call_df['current_price'] > 0),
        call_df['strike'] / call_df['current_price'] - 1,
        np.nan
    )
    call_df['strike_pct_of_cost_basis'] = np.where(
        call_df['avg_cost_basis'].notna() & (call_df['avg_cost_basis'] != 0),
        call_df['strike'] / call_df['avg_cost_basis'] - 1,
        np.nan
    )
    # One contract (upfront_premium = mid * 100) covers 100 shares, so compare it with the
    # cost of those 100 shares, not the whole position: the figure then does not shrink
    # when the user holds 200 or 300 shares.
    covered_cost = 100 * call_df['avg_cost_basis']
    call_df['premium_pct_of_cost'] = np.where(
        covered_cost.notna() & (covered_cost != 0),
        call_df['upfront_premium'] / covered_cost,
        np.nan
    )

    # Summary metrics (computed over the loaded frame, same basis as the put dashboard).
    avg_ann_return = call_df['annualized_return'].mean()
    avg_premium = call_df['upfront_premium'].mean()

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Tickers", call_df['ticker'].nunique())
    with col2:
        st.metric("Total Options", len(call_df))
    with col3:
        if pd.isna(avg_ann_return):
            st.metric("Avg Annualized Return", "N/A")
        else:
            st.metric("Avg Annualized Return", f"{avg_ann_return:.1%}")
    with col4:
        if pd.isna(avg_premium):
            st.metric("Avg Upfront Premium", "N/A")
        else:
            st.metric("Avg Upfront Premium", f"${avg_premium:,.2f}")

    st.markdown("---")

    # Sidebar filters
    st.sidebar.header("Filters")

    min_days = st.sidebar.slider(
        "Min Days to Expiry",
        min_value=1,
        max_value=365,
        value=7,
        step=1,
        key="call_min_days"
    )
    max_days = st.sidebar.slider(
        "Max Days to Expiry",
        min_value=1,
        max_value=365,
        value=365,
        step=1,
        key="call_max_days"
    )
    max_days = max(max_days, min_days)

    # call_leads only holds stocks trading far below cost basis (30-day max <= 60% of
    # cost basis) with strikes >= 90% of cost basis, so strikes are always at least ~50%
    # above the current price and often well over 100%. Size the slider to the data
    # (never below 100%) and default the max to the top so no lead is hidden.
    finite_moneyness = call_df['moneyness_pct'].replace([np.inf, -np.inf], np.nan).dropna()
    data_max_pct = float(finite_moneyness.max()) * 100.0 if len(finite_moneyness) else 0.0
    moneyness_slider_max = float(max(100.0, np.ceil(data_max_pct / 5.0) * 5.0))

    min_moneyness_pct = st.sidebar.slider(
        "Min Strike Above Price (%)",
        min_value=0.0,
        max_value=moneyness_slider_max,
        value=0.0,
        step=0.5,
        key="call_min_moneyness"
    )
    max_moneyness_pct = st.sidebar.slider(
        "Max Strike Above Price (%)",
        min_value=0.0,
        max_value=moneyness_slider_max,
        value=moneyness_slider_max,
        step=0.5,
        key="call_max_moneyness"
    )

    ticker_options = sorted(call_df['ticker'].dropna().unique().tolist())
    selected_tickers = st.sidebar.multiselect(
        "Tickers",
        ticker_options,
        default=[],
        key="call_tickers"
    )

    # Filter on numeric columns only (formatting happens at display time).
    filtered_df = call_df[
        (call_df['days_to_expiry'] >= min_days) &
        (call_df['days_to_expiry'] <= max_days) &
        (call_df['moneyness_pct'] >= min_moneyness_pct / 100.0) &
        (call_df['moneyness_pct'] <= max_moneyness_pct / 100.0) &
        ((len(selected_tickers) == 0) | call_df['ticker'].isin(selected_tickers))
    ].reset_index(drop=True)

    # Top options table
    st.subheader("🎯 Call Candidate Prices")
    if len(filtered_df) == 0:
        st.warning("No call candidates found matching the criteria.")
    else:
        # Top 3 per ticker by numeric annualized_return (sort BEFORE formatting).
        top_3_per_ticker = (
            filtered_df
            .sort_values('annualized_return', ascending=False)
            .groupby('ticker')
            .head(3)
            .reset_index(drop=True)
        )

        # Format at display time only.
        def fmt_pct(x):
            return "N/A" if pd.isna(x) else f"{x:.2%}"

        def fmt_money(x):
            return "N/A" if pd.isna(x) else f"${x:,.2f}"

        display_df = top_3_per_ticker.copy()
        for col in ['strike_pct_of_cost_basis', 'raw_return',
                    'annualized_return', 'premium_pct_of_cost']:
            display_df[col] = display_df[col].apply(fmt_pct)
        for col in ['upfront_premium', 'mid', 'bid', 'ask', 'strike', 'avg_cost_basis', 'current_price']:
            display_df[col] = display_df[col].apply(fmt_money)
        display_df['exp_date'] = pd.to_datetime(display_df['exp_date']).dt.strftime('%Y-%m-%d')
        display_df['days_to_expiry'] = display_df['days_to_expiry'].apply(
            lambda x: "N/A" if pd.isna(x) else int(x)
        )

        display_cols = ['ticker', 'shares', 'strike', 'avg_cost_basis', 'current_price',
                        'strike_pct_of_cost_basis', 'exp_date', 'bid', 'ask', 'mid',
                        'upfront_premium', 'annualized_return', 'raw_return',
                        'days_to_expiry', 'premium_pct_of_cost', 'call_lead_ind']
        display_df = display_df[display_cols]

        st.subheader(f"Top 3 Options per Ticker ({len(display_df)} total)")
        st.dataframe(
            display_df,
            use_container_width=True,
            hide_index=True
        )

        # Download button (unformatted numeric frame)
        st.download_button(
            label="📥 Download CSV",
            data=filtered_df.drop(columns=['moneyness_pct']).to_csv(index=False),
            file_name="call_candidate_prices.csv",
            mime="text/csv"
        )

    st.markdown("---")

    # ### Daily Price Trend Chart
    # - Data source: stock_hist_data (populated by stock_hist.py each morning)
    # - Line chart of daily closing price for the last month of trading days
    # - Ticker selectable from the call_leads tickers (already loaded above)
    st.subheader("Closing Price 1-month History")

    chart_ticker_list = sorted(call_df['ticker'].dropna().unique().tolist())

    if not chart_ticker_list:
        st.warning("No candidate tickers available to chart.")
    else:
        selected_chart_ticker = st.selectbox(
            "Ticker",
            chart_ticker_list,
            key="price_trend_ticker_call"
        )

        price_sql = """
        SELECT
            hist_date,
            close
        FROM stock_hist_data
        WHERE ticker = :ticker
          AND as_of_date = (SELECT MAX(as_of_date) FROM stock_hist_data)
        ORDER BY hist_date
    """

        chart_start_time = time()
        try:
            price_df = pd.read_sql_query(
                text(price_sql), con=engine, params={'ticker': selected_chart_ticker}
            )
        except Exception as e:
            st.error(f"Error loading price history for {selected_chart_ticker}: {e}")
            price_df = pd.DataFrame(columns=['hist_date', 'close'])

        if price_df.empty:
            st.info(
                f"No price history available for {selected_chart_ticker}. "
                "Run the stock_hist ingest first."
            )
        else:
            fig = go.Figure(data=[
                go.Scatter(
                    x=price_df['hist_date'],
                    y=price_df['close'],
                    mode='lines',
                    name=selected_chart_ticker
                )
            ])
            fig.update_layout(
                title="Closing Price 1-month History",
                xaxis_title="Trading Day",
                yaxis_title="Close ($)",
                height=350,
                margin=dict(t=40, b=20, l=20, r=20)
            )
            st.plotly_chart(fig, use_container_width=True)

        print(f"Price trend chart query time: {time() - chart_start_time:.3f} seconds")

    st.markdown("---")

    # Candidate summary table (one row per ticker)
    st.subheader("📈 Candidate Summary")
    summary_cols = ['ticker', 'shares', 'avg_cost_basis', 'max_30d_price', 'target_strike',
                    'price_threshold', 'current_price', 'week_52_high', 'week_52_low',
                    'latest_close_date', 'call_lead_ind']
    summary = call_df.drop_duplicates(subset=['ticker'])[summary_cols].sort_values('ticker')
    st.dataframe(
        summary,
        use_container_width=True,
        hide_index=True
    )


selected = st.radio("Dashboard", ["Put", "Call"], horizontal=True, key="dashboard_selector")
if selected == "Put":
    render_put_dashboard()
else:
    render_call_dashboard()
