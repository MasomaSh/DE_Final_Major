import altair as alt
import pandas as pd
import psycopg
import streamlit as st

st.set_page_config(page_title='MarketPulse | Live simulation', layout='wide')
st.title('MarketPulse | Live Market Monitor')
st.caption('Real-time simulated stock trades · Apache Kafka → PostgreSQL → Streamlit')
st.info('Synthetic data only. Prices are not live market quotes or trading signals.')


def fetch(cur, sql, params=()):
    cur.execute(sql, params)
    return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


@st.fragment(run_every='2s')
def live():
    try:
        with psycopg.connect(connect_timeout=5) as conn, conn.cursor() as cur:
            cur.execute('''SELECT count(*), COALESCE(sum(quantity),0), COALESCE(sum(price*quantity),0), max(ingested_at),
                           EXTRACT(EPOCH FROM (now() - max(ingested_at))) FROM market_trades''')
            count, volume, notional, last, age = cur.fetchone()
            cur.execute('SELECT count(*) FILTER (WHERE is_anomaly), count(*), EXTRACT(EPOCH FROM (now() - max(processed_at))) FROM market_analytics')
            alerts, processed, analytics_age = cur.fetchone()
            trades = fetch(cur, '''SELECT event_time,symbol,sector,price,quantity,side,exchange
                FROM market_trades WHERE event_time >= now() - interval '5 minutes' ORDER BY event_time''')
            derived = fetch(cur, '''SELECT event_time,symbol,price,rolling_avg_price,return_pct,z_score,is_anomaly
                FROM market_analytics WHERE event_time >= now() - interval '5 minutes' ORDER BY event_time''')
            latest = fetch(cur, '''SELECT event_time,symbol,price,return_pct,z_score FROM market_analytics
                WHERE is_anomaly ORDER BY event_time DESC LIMIT 10''')
    except psycopg.Error as exc:
        st.error(f'Database unavailable: {type(exc).__name__}. Check service logs.')
        return
    cards = st.columns(5)
    cards[0].metric('Trades stored', f'{count:,}')
    cards[1].metric('Shares traded', f'{volume:,}')
    cards[2].metric('Trade notional', f'${notional:,.0f}')
    cards[3].metric('Events analyzed', f'{processed:,}')
    cards[4].metric('Anomaly alerts', f'{alerts:,}')
    if last is None:
        st.warning('Waiting for the first event…')
    elif float(age) > 10:
        st.warning(f'No newly stored trades in {float(age):.0f} seconds. Check the producer/consumer.')
    else:
        st.success(f'Last stored event: {last:%H:%M:%S} UTC · Refresh every 2 seconds')
    if analytics_age is None or float(analytics_age) > 10:
        st.warning('Analytics consumer has not recently processed an event.')
    if trades.empty:
        st.info('No trades in the past five minutes.')
    else:
        st.subheader('Last five minutes')
        a, b = st.columns(2)
        # Normalize each series to its first price in the displayed window for comparison.
        trades['relative_change_pct'] = (trades['price'] / trades.groupby('symbol')['price'].transform('first') - 1) * 100
        a.altair_chart(alt.Chart(trades).mark_line(point=True).encode(
            x=alt.X('event_time:T', title='Time'), y=alt.Y('relative_change_pct:Q', title='Change since window start (%)'),
            color='symbol:N', tooltip=['symbol:N','event_time:T','price:Q','relative_change_pct:Q']).properties(title='Relative price movement'), use_container_width=True)
        b.altair_chart(alt.Chart(trades).mark_bar().encode(x=alt.X('symbol:N', title='Stock'),
            y=alt.Y('sum(quantity):Q', title='Shares'), color='side:N', tooltip=['symbol:N','side:N','sum(quantity):Q'])
            .properties(title='Trading volume by stock and side'), use_container_width=True)
        st.altair_chart(alt.Chart(trades).mark_bar().encode(
            x=alt.X('yearmonthdatehoursminutes(event_time):T', title='Minute'), y=alt.Y('count():Q', title='Trades'),
            color='sector:N', tooltip=['sector:N','count():Q']).properties(title='Trade activity per minute'), use_container_width=True)
    st.subheader('Streaming analytics')
    if not derived.empty:
        symbol = st.selectbox('Inspect a stock', sorted(derived['symbol'].unique()), key='symbol')
        one = derived.loc[derived['symbol'] == symbol]
        trend = one.melt(id_vars=['event_time'], value_vars=['price','rolling_avg_price'], var_name='series', value_name='value')
        st.altair_chart(alt.Chart(trend).mark_line(point=True).encode(x='event_time:T',
            y=alt.Y('value:Q', title='USD', scale=alt.Scale(zero=False)), color='series:N')
            .properties(title='Trade price vs. rolling 20-trade average'), use_container_width=True)
        valid = one.dropna(subset=['z_score'])
        if not valid.empty:
            points = alt.Chart(valid).mark_point(filled=True, size=60).encode(x='event_time:T',
                y=alt.Y('z_score:Q', title='Return z-score'), color=alt.Color('is_anomaly:N'), tooltip=['event_time:T','return_pct:Q','z_score:Q'])
            limits = alt.Chart(pd.DataFrame({'limit': [-3,3]})).mark_rule(strokeDash=[5,4]).encode(y='limit:Q')
            st.altair_chart((points + limits).properties(title='Sequential anomaly detector'), use_container_width=True)
        else:
            st.caption('Waiting for at least 10 historical returns for this stock.')
    else:
        st.caption('Waiting for analytics consumer.')
    st.write('Recent anomaly alerts (all time)')
    st.dataframe(latest, hide_index=True, use_container_width=True)
    st.write('Recent raw trades (last five minutes)')
    st.dataframe(trades.drop(columns=['relative_change_pct'], errors='ignore').tail(15).iloc[::-1], hide_index=True, use_container_width=True)

live()
