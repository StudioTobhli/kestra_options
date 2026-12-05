# Call Options Dashboard — Implementation Plan

Project: `/Users/blue_mini/kestra_options` (read-only context; only `scripts_for_flow/options/dashboard.py` should be modified, plus this plan file).
Prior art: `.specify/plans/call_options_implementation.md` (same style: data sources, steps, files, testing).

## 1. Decision: where the dashboard lives and why

**Decision: extend the existing Streamlit app `scripts_for_flow/options/dashboard.py`** (single file, single Docker image, single URL `:8501`).

Do **NOT** create a separate `call_dashboard.py` and do **NOT** touch `Dockerfile.streamlit` / `docker-compose.yml` / `flows/*.yml`.

Implementation pattern: a `st.radio("Dashboard", ["Put", "Call"], horizontal=True)` at the top of the file, then:

```python
selected = st.radio("Dashboard", ["Put", "Call"], horizontal=True, key="dashboard_selector")
if selected == "Put":
    render_put_dashboard()
else:
    render_call_dashboard()
```

Rationale:
- The existing put dashboard is one flat ~200-line script. Wrapping it in `def render_put_dashboard():` keeps the put behavior and layout byte-for-byte identical after indentation.
- **Avoid `st.tabs`.** Confirmed pitfall: with `st.tabs`, *every* tab body executes on every script run. That would run the put sidebar sliders on the call tab, run both datasets' queries twice, and collide widget keys. A radio + `if/else` runs exactly one branch — one dataset loaded, one set of sidebar widgets, one chart. Use this pattern.

Code structure added to the file (top level, after the module docstring and imports):
- `def render_put_dashboard():` — the *existing* dashboard body, indented by 4 spaces, including its `st.title("📊 Put Option Candidates Dashboard")` line. Do not change anything else inside it. Keep `st.set_page_config(...)` at module level above the radio (it must be called before any other Streamlit call).
- `def render_call_dashboard():` — new function (details below).
- `def get_db_engine():` — shared helper:
  ```python
  def get_db_engine():
      db_host = os.getenv('DATABASE_HOST', 'pgdatabase')
      return create_engine(f'postgresql://root:root@{db_host}:5432/option_data')
  ```
  `render_put_dashboard()` is allowed to keep its current inline connection (no need to touch put code), but you may use the helper there as long as behavior is unchanged. The put dashboard currently does NOT wrap its queries in try/except — leave it as-is (out of scope).
- There is no `main()`/`if __name__ == "__main__"` guard (Streamlit runs the file by importing it). The radio + `if/else` dispatcher goes at module level, after the function definitions.

## 2. Exact files to create/modify

- **Modify**: `scripts_for_flow/options/dashboard.py` (only this file)
  - Wrap the existing body in `render_put_dashboard()`.
  - Add `get_db_engine()`, `render_call_dashboard()`, radio dispatcher.
- **Create**: nothing else. (The call dashboard reuses `stock_hist_data` and `stock_dim_data`; no new scripts, no new tables, no new flows.)
- **Do NOT modify**: `call_leads.py`, `put_leads.py`, `call_data_ingest.py`, `put_data_ingest.py`, `stock_dim_ingest.py`, `stock_hist.py`, `holdings_ingest.py`, `flows/options/*.yml`, `docker-compose.yml`, `Dockerfile.streamlit`, `Dockerfile`, `.specify/**`.

No changes to `call_leads.py`: the call dashboard computes every derived column itself (see §4). This is the smallest safe change; the pipeline keeps writing its own 11-column `call_leads` table untouched.

## 3. Data sources (verified against the code)

Tables live in Postgres database `option_data` (host from `DATABASE_HOST` env var, default `pgdatabase`; docker-compose sets `DATABASE_HOST=pgdatabase`).

### 3.1 `call_leads` (written by `scripts_for_flow/options/call_leads.py`, `if_exists='replace'`)
Exact columns written (11):
```
ticker (VARCHAR 20), shares (INTEGER), avg_cost_basis (FLOAT), max_30d_price (FLOAT),
target_strike (FLOAT), price_threshold (FLOAT), strike (FLOAT), bid (FLOAT), ask (FLOAT),
exp_date (DateTime), call_lead_ind (INTEGER)
```
Notes (verified in `call_leads.py`):
- Rows are already filtered: `call_lead_ind == 1` AND `strike >= target_strike` (= 0.90 × avg_cost_basis). So **every row in `call_leads` is a lead** — do not re-filter on `call_lead_ind`. Note that a ticker can appear once per matching strike, so `len(df)` counts *options*, not *tickers*; use `nunique()` for tickers. See §5 for the summary metric definitions.
- **The table has NO `as_of_date`, no `mid`, no `premium`, no `annualized_return`, no `current_price`, no `latest_close_date`.** All of these must be computed/joined. Do not invent columns.
- `exp_date` is stored as `DateTime` (yfinance dates, stored via `to_sql`; values are date-like).
- `call_leads.py` reads `current_holdings` (shares >= 100) and `stock_hist_data` (high, last 30 days) and `call_option_data` (ticker, strike, bid, ask, exp_date). See §3.4 for the other tables it references if you need to inspect the pipeline.

### 3.2 `stock_dim_data` (written by `stock_dim_ingest.py`)
Columns: `ticker, current_price (FLOAT), week_52_high (FLOAT), week_52_low (FLOAT), latest_close_date (DateTime)`. One row per ticker (tickers from `current_holdings` ∪ `put_option_data` tickers; holdings tickers are included, so `call_leads` tickers will be present; left join and tolerate missing).

### 3.3 `stock_hist_data` (written by `stock_hist.py`)
Columns: `ticker, hist_date (DateTime), open, high, low, close, as_of_date (DateTime)`. One row per ticker per trading day (~1 month of history, `period="1mo"`).

### 3.4 `call_option_data` (reference only — NOT read by the dashboard)
Columns: `strike, bid, ask, impliedVolatility, exp_date (Date), as_of_date (DateTime), ticker`. Read by `call_leads.py`, not by the dashboard.

### 3.5 SQL for the dashboard
```python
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
WHERE l.bid > 0 AND l.ask > 0
"""
```
(The `bid > 0 AND ask > 0` mirrors the put dashboard's `put_option_qry` filter and guards against zero-width quotes.)

Price history chart query (exact copy of the put dashboard's, different key):
```sql
SELECT hist_date, close
FROM stock_hist_data
WHERE ticker = :ticker
  AND as_of_date = (SELECT MAX(as_of_date) FROM stock_hist_data)
ORDER BY hist_date
```
Using `as_of_date = max(as_of_date)` (as the put dashboard does) picks the most recent ingest run's snapshots.

## 4. Derived metrics (exact formulas, computed in pandas before any display formatting)

Compute AFTER loading and after the bid/ask filter. Columns, in order (all numeric until formatted):

| Column | Formula | Guard / notes |
|---|---|---|
| `mid` | `(bid + ask) / 2` | bid/ask already > 0 |
| `upfront_premium` | `mid * 100` | per contract (100 shares) |
| `days_to_expiry` | `(pd.to_datetime(exp_date).dt.normalize() - pd.Timestamp.today().normalize()).dt.days` | call_leads has no `as_of_date`; today is the only honest clock. Mirror the put dashboard's `days_til_strike` usage (filter `days_to_expiry >= 1`). |
| `money_aside` | `strike * 100` | obligation per contract, mirrors put |
| `raw_return` | `upfront_premium / money_aside` | = `mid / strike` by algebra; keep the explicit formula for parity |
| `annualized_return` | `raw_return * 365 / days_to_expiry` | **NaN if `days_to_expiry <= 0`** (guard with `np.where(days_to_expiry > 0, raw_return * 365 / days_to_expiry, np.nan)`). Never divide by zero; do not substitute 1. |
| `moneyness_pct` | `strike / current_price - 1` | NaN when `current_price` is NaN (missing stock_dim row). Positive = OTM call (strike above price) — the interesting case for covered-call selling. |
| `strike_pct_of_cost_basis` | `strike / avg_cost_basis - 1` | NaN if `avg_cost_basis` is NaN/0 |
| `premium_pct_of_position` | `upfront_premium / (shares * avg_cost_basis)` | premium as % of total position cost; NaN if `shares * avg_cost_basis` is NaN/0 |

Filter rules (all on numeric columns, **before** formatting):
- `days_to_expiry >= min_days` (default 7) and `<= max_days` (default 365)
- `moneyness_pct >= min_moneyness_pct / 100.0` and `<= max_moneyness_pct / 100.0` (sliders 0–100, percent display, data stored as decimal — same percent/decimal conversion as the put dashboard)
- Optional ticker multiselect (default: all tickers)

**Bug to avoid (verified in the put dashboard, do NOT replicate):** the put dashboard formats `annualized_return` to strings (`f"{x:.2%}"`) *before* sorting by it, so "Top 3 per ticker by annualized_return" sorts lexicographically (`"12.50%" < "9.00%"`) and is wrong. In the call dashboard: filter, sort on the **numeric** `annualized_return`, take `.head(3)`, and format to strings only in the final display DataFrame (or with a `format=` on `st.dataframe`). Top-N selection must use the unformatted numbers.

## 5. UI layout (`render_call_dashboard()`)

Top to bottom, mirroring the put dashboard:

1. `st.title("📞 Call Option Candidates Dashboard")` as the first statement inside `render_call_dashboard()` (mirrors the put branch's own `st.title` — the put branch keeps its title inside its function, so the two branches are visually independent).
2. **Summary metric row** (`st.columns(4)`):
   - `Total Tickers` → `call_df['ticker'].nunique()`
   - `Total Options` → `len(call_df)` (rows are per strike; every row passes `call_lead_ind == 1` by construction)
   - `Avg Annualized Return` → mean of numeric `annualized_return` over the **loaded** frame (same basis as the put dashboard's summary metrics; NaN-safe: `.mean()` skips NaN; display `"N/A"` if no valid values; display `f"{x:.1%}"`)
   - `Avg Upfront Premium` → mean of numeric `upfront_premium` over the **loaded** frame (display `f"${x:,.2f}"`; "N/A" if no valid values)
   - Keep the put dashboard's 4-column layout (`st.columns(4)`).
3. `st.markdown("---")`
4. **Sidebar** (`st.sidebar.header("Filters")`):
   - Min Days to Expiry: `st.sidebar.slider("Min Days to Expiry", 1, 365, 7, 1)`
   - Max Days to Expiry: `st.sidebar.slider("Max Days to Expiry", 1, 365, 365, 1)` (force `max >= min` by clamping: `max_days = max(max_days, min_days)`)
   - Min Moneyness above Price (%): `st.sidebar.slider("Min Strike Above Price (%)", 0.0, 100.0, 0.0, 0.5)`
   - Max Moneyness above Price (%): `st.sidebar.slider("Max Strike Above Price (%)", 0.0, 100.0, 100.0, 0.5)`
   - Ticker filter: `st.sidebar.multiselect("Tickers", sorted(unique tickers), key="call_tickers", default=[])` — empty selection means "all" (use `(len(selected) == 0) | call_df['ticker'].isin(selected)`; do **not** default to every ticker as a giant list)
   - All these widgets get unique `key=` prefixes (`call_min_days`, `call_max_days`, ...) to avoid collisions with the put tab's same-named widgets — but note the put tab and call tab never render at the same time (radio + if/else), so key collisions cannot occur; unique keys are still cheap insurance.
5. **Top options table** (after filtering + sorting):
   - `filtered = call_df[(call_df['days_to_expiry'] >= min_days) & (call_df['days_to_expiry'] <= max_days) & (call_df['moneyness_pct'] >= lo) & (call_df['moneyness_pct'] <= hi) & ((len(selected_tickers) == 0) | call_df['ticker'].isin(selected_tickers))]` (numeric columns only; `moneyness_pct` NaN rows are excluded by the range comparisons — acceptable and documented)
   - Top 3 per ticker by `annualized_return` (desc): `filtered.sort_values('annualized_return', ascending=False).groupby('ticker').head(3).reset_index(drop=True)`
   - Display columns (fixed order): `ticker`, `shares`, `strike`, `current_price`, `moneyness_pct`, `strike_pct_of_cost_basis`, `exp_date`, `bid`, `ask`, `mid`, `upfront_premium`, `annualized_return`, `raw_return`, `days_to_expiry`, `premium_pct_of_position`, `call_lead_ind`
   - Format **at display time** only: percent columns (`moneyness_pct`, `strike_pct_of_cost_basis`, `raw_return`, `annualized_return`, `premium_pct_of_position`) via `f"{x:.2%}"` (`"N/A"` for NaN), money columns (`upfront_premium`, `mid`, `bid`, `ask`) via `f"${x:,.2f}"`, `strike`/`current_price` via `f"${x:,.2f}"`, `exp_date` via `pd.to_datetime(...).strftime('%Y-%m-%d')`, `days_to_expiry` as int.
   - Render with `st.dataframe(display_df, use_container_width=True, hide_index=True)`; header `st.subheader(f"Top 3 Options per Ticker ({len(display_df)} total)")`
6. **Download CSV** of the *filtered numeric* dataframe (unformatted): `st.download_button("📥 Download CSV", data=filtered_df.to_csv(index=False), file_name="call_candidate_prices.csv", mime="text/csv")`
7. `st.markdown("---")`
8. **Price history chart** (mirror the put dashboard exactly, with the key renamed):
   - `st.subheader("Closing Price 1-month History")`
   - Ticker selectbox from `sorted(call_df['ticker'].unique())` with `key="price_trend_ticker_call"`
   - `pd.read_sql_query(text(price_sql), con=engine, params={'ticker': selected})` wrapped in `try/except Exception` → `st.error(...)` + empty dataframe
   - If empty: `st.info(f"No price history available for {selected}. Run the stock_hist ingest first.")`
   - Else: `go.Figure` + `st.plotly_chart(fig, use_container_width=True)`, same `update_layout` (title, xaxis/yaxis titles, height=350, margins)
9. `st.markdown("---")`
10. **Candidate summary table** (one row per ticker, unformatted numeric is fine but format money/percent columns for readability):
   - One row per ticker: rows are per-strike, so `call_df.drop_duplicates(subset=['ticker'])` keeps the first strike per ticker (fine for a summary table; values are identical except strike-level columns, which we do not show here). Use `summary_cols = ['ticker', 'shares', 'avg_cost_basis', 'max_30d_price', 'target_strike', 'price_threshold', 'current_price', 'week_52_high', 'week_52_low', 'latest_close_date', 'call_lead_ind']`, then `call_df.drop_duplicates(subset=['ticker'])[summary_cols].sort_values('ticker')`. `current_price`/`week_52_*`/`latest_close_date` are identical per ticker via the left join, so duplicates are safe to drop.
   - `st.dataframe(summary, use_container_width=True, hide_index=True)`

Empty-state handling (put everything behind `try/except` + length checks):
- Table query fails (table missing / DB down) → `st.error(f"Error loading call data: {e}")` and `st.stop()`. The put path is *not* wrapped (out of scope), but the call path must degrade gracefully.
- `call_df.empty` → `st.warning("No call candidates found matching the criteria.")` and stop before filtering/display.
- Chart section already degrades (see §5-8).

## 6. Code structure / DB connection

- Reuse: `PANDAS` from `pandas`, `numpy` (`np.where` guards), `create_engine`, `text`, `time`, `go`, `st`, `os`, `sys`, `datetime`/`pd.to_datetime`/`pd.Timestamp`.
- No new dependencies; no new tables; no new Kestra tasks.
- Reuse of the put dashboard: nothing is imported except the existing `from put_leads import main` at module level (it is unused and must not be called; keep it where it is). Do **not** import `call_leads` (its import-time code has no side effects like `main()` being called, but importing is pointless — the dashboard reads the table, it doesn't re-run the analysis).
- Connection helper as in §1 (`get_db_engine()`), default host `pgdatabase`, same connection string. `DATABASE_HOST=localhost` for local runs.
- Keep the module docstring at the top; update it to mention the put/call split.
- Line length < 120 chars, 4-space indent, `snake_case`.

## 7. Edge cases and pitfalls

1. **Format-before-filter bug** (put dashboard, verified): strings compared to numbers → wrong Top-3. Avoid by filtering/sorting on numerics, formatting at display. (§4)
2. **`days_to_expiry <= 0`** (expired expiry): exclude from filters (default min 7) and NaN the annualized return. Do not divide by zero; do not clamp `days_to_expiry` to 1.
3. **NaN `current_price`** (missing stock_dim row): `moneyness_pct` NaN → excluded by the moneyness range filter; the `Top 3` sort also drops NaN annualized_return rows from the top (sort puts NaN last, which is acceptable). Display "N/A".
4. **NaN bid/ask**: excluded by the SQL `bid > 0 AND ask > 0` filter. The `mid`/premiums/returns are only computed on the filtered frame.
5. **Duplicate tickers** (one row per strike): summary table uses `drop_duplicates(['ticker'])`; chart uses the same `ticker_list` dedup as put (`.dropna().unique()`).
6. **Empty `call_leads`**: must not crash; show `st.warning(...)` + `st.stop()`.
7. **Yfinance exp_date stored as DateTime**: `pd.to_datetime(exp_date)` first; then normalize to date before subtracting.
8. **Key collisions / double execution**: use the radio + if/else pattern, unique `key=` prefixes for call widgets, and give the chart selectbox `key="price_trend_ticker_call"` (not `price_trend_ticker`).
9. **`st.stop()` semantics**: it raises; only use it for the error/empty early-returns, not for control flow within the branch.
10. **Docker/local host**: `DATABASE_HOST` default `pgdatabase` (container). In local dev set `DATABASE_HOST=localhost`. The dashboard is started by `docker-compose` (`streamlit-dashboard` service, port 8501, volume mounts `./scripts_for_flow/options` → `/app/scripts`); `streamlit run dashboard.py` stays the CMD — **do not edit Dockerfile.streamlit**.
11. **put dashboard unchanged**: its flat structure, sidebar, chart, and behavior must not be modified. Only wrapping it in a function (indentation) is required.
12. Do not change `call_leads.py` (no new columns) — the dashboard is allowed to be self-sufficient. If a future change adds columns to `call_leads`, they should be added there, not here.

## 8. Step-by-step task list (each step has a verification)

1. **Wrap the put dashboard**
   - In `dashboard.py`: move the existing body (everything from the `st.title("📊 Put Option Candidates Dashboard")` line through the final summary `st.dataframe(...)` ) into `def render_put_dashboard():` indented 4 spaces. Keep imports and `st.set_page_config(...)` at module level above the radio. Do not move the title/divider out; they live inside the put function.
   - Verification: `python -m py_compile scripts_for_flow/options/dashboard.py` and read the file to confirm the put branch is byte-equivalent after indentation (only whitespace changed; logic untouched).
2. **Add `get_db_engine()`** helper (module level). Use it in `render_call_dashboard()`. (Optionally reuse in `render_put_dashboard()`; do **not** change the put connection logic if you prefer to leave it.)
   - Verification: `python -m py_compile`.
3. **Add `render_call_dashboard()`** with the SQL, derived-column math, filters, summary metrics, Top-3 table with display-time formatting, CSV download, price-history chart, candidate summary table, and empty/error handling per §5/§7.
   - Verification: `python -m py_compile scripts_for_flow/options/dashboard.py`.
4. **Wire the radio dispatcher** at module level:
   ```python
   selected = st.radio("Dashboard", ["Put", "Call"], horizontal=True, key="dashboard_selector")
   if selected == "Put":
       render_put_dashboard()
   else:
       render_call_dashboard()
   ```
   - Verification: `python -m py_compile scripts_for_flow/options/dashboard.py`.
5. **Smoke run** (local, DB available — e.g. `docker-compose up -d pgdatabase`, then):
   ```bash
   cd scripts_for_flow/options
   DATABASE_HOST=localhost streamlit run dashboard.py --server.headless true --server.port=8501
   ```
   - Expect: app starts; put branch renders (unchanged behavior); radio switches to Call without errors. If the DB is unreachable, the put branch shows its current behavior (unchanged) and the call branch shows `st.error(...)` + `st.stop()` cleanly. Smoke-test the call branch with a mock/empty DB: e.g. temporarily create an empty `call_leads` table (or point `DATABASE_HOST` at a throwaway instance) and confirm the warning state instead of a traceback.
   - Verification: app responds on port 8501 and the radio switching works.
6. **Regression check (put branch)**: with the same DB running, switch back to the Put tab and confirm it matches prior behavior (summary metrics, filters, top-3, CSV, chart, summary). Do **not** "improve" the put dashboard — if anything looks broken, note it; do not fix it in this task.
   - Verification: manual comparison vs. the original put dashboard output.

## 9. Out of scope / do-not-touch

- `call_leads.py` — no schema or logic changes (the dashboard computes its own derived columns).
- `put_leads.py`, `call_data_ingest.py`, `put_data_ingest.py`, `stock_dim_ingest.py`, `stock_hist.py`, `holdings_ingest.py` — untouched.
- `flows/options/*.yml` (Kestra), `docker-compose.yml`, `Dockerfile`, `Dockerfile.streamlit` — untouched (no new service, no new flow, no new build).
- `.specify/**`, `.env`, `.env_encoded` — untouched.
- The put dashboard's logic, sidebar, filters, table formatting, chart, and summary output — functionally unchanged (only indentation/wrapping).
- No new tables, no new Kestra tasks, no new dependencies, no new CSV sources.
- No "call lead re-analysis" — the dashboard only reads `call_leads` + `stock_dim_data` + `stock_hist_data` (+ pure SQL) at render time; it never writes.
