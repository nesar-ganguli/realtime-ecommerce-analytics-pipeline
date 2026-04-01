import streamlit as st
import pandas as pd
import psycopg
import plotly.graph_objects as go

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "ecommerce",
    "user": "nesarganguli",
    "password": "",
}

st.set_page_config(page_title="Ecommerce Realtime Dashboard", layout="wide")
st.title("Ecommerce Realtime Dashboard")
st.caption("Kafka + Spark Structured Streaming + PostgreSQL")
st.markdown("Latest metrics are based on a 1 minute sliding window. Dashboard refreshes every 30 seconds.")


@st.cache_data(ttl=5)
def run_query(query: str) -> pd.DataFrame:
    with psycopg.connect(**DB_CONFIG) as conn:
        return pd.read_sql(query, conn)


def get_latest_counts() -> pd.DataFrame:
    query = """
    WITH latest_window AS (
        SELECT MAX(window_start) AS max_window_start
        FROM event_counts
    )
    SELECT
        window_start,
        window_end,
        event_type,
        event_count
    FROM event_counts
    WHERE window_start = (SELECT max_window_start FROM latest_window)
    ORDER BY event_type;
    """
    return run_query(query)


def get_counts_over_time() -> pd.DataFrame:
    query = """
    SELECT
        window_start,
        event_type,
        event_count
    FROM event_counts
    ORDER BY window_start, event_type;
    """
    return run_query(query)


def get_recent_windows(limit: int = 20) -> pd.DataFrame:
    query = f"""
    SELECT
        window_start,
        window_end,
        event_type,
        event_count
    FROM event_counts
    ORDER BY window_start DESC, event_type
    LIMIT {limit};
    """
    return run_query(query)


def get_top_viewed_products(limit: int = 10) -> pd.DataFrame:
    query = f"""
    SELECT
        product_id,
        product_name,
        category,
        SUM(event_count) AS total_views
    FROM product_event_metrics
    WHERE event_type = 'page_view'
    GROUP BY product_id, product_name, category
    ORDER BY total_views DESC
    LIMIT {limit};
    """
    return run_query(query)


def get_top_purchased_products(limit: int = 10) -> pd.DataFrame:
    query = f"""
    SELECT
        product_id,
        product_name,
        category,
        SUM(event_count) AS total_purchases
    FROM product_event_metrics
    WHERE event_type = 'purchase'
    GROUP BY product_id, product_name, category
    ORDER BY total_purchases DESC
    LIMIT {limit};
    """
    return run_query(query)


def get_revenue_by_product(limit: int = 10) -> pd.DataFrame:
    query = f"""
    SELECT
        product_id,
        product_name,
        category,
        ROUND(SUM(total_revenue)::numeric, 2) AS revenue
    FROM product_event_metrics
    WHERE event_type = 'purchase'
    GROUP BY product_id, product_name, category
    ORDER BY revenue DESC
    LIMIT {limit};
    """
    return run_query(query)


def get_category_performance() -> pd.DataFrame:
    query = """
    SELECT
        category,
        SUM(CASE WHEN event_type = 'page_view' THEN event_count ELSE 0 END) AS page_views,
        SUM(CASE WHEN event_type = 'add_to_cart' THEN event_count ELSE 0 END) AS add_to_cart,
        SUM(CASE WHEN event_type = 'checkout_start' THEN event_count ELSE 0 END) AS checkout_start,
        SUM(CASE WHEN event_type = 'purchase' THEN event_count ELSE 0 END) AS purchases,
        ROUND(SUM(CASE WHEN event_type = 'purchase' THEN total_revenue ELSE 0 END)::numeric, 2) AS revenue
    FROM product_event_metrics
    GROUP BY category
    ORDER BY revenue DESC, purchases DESC;
    """
    return run_query(query)


def get_average_selling_price() -> pd.DataFrame:
    query = """
    SELECT
        product_id,
        product_name,
        category,
        ROUND(AVG(avg_price)::numeric, 2) AS avg_selling_price
    FROM product_event_metrics
    WHERE event_type = 'purchase'
    GROUP BY product_id, product_name, category
    ORDER BY avg_selling_price DESC;
    """
    return run_query(query)


def get_high_interest_low_purchase(limit: int = 10) -> pd.DataFrame:
    query = f"""
    WITH views AS (
        SELECT
            product_id,
            product_name,
            category,
            SUM(event_count) AS page_views
        FROM product_event_metrics
        WHERE event_type = 'page_view'
        GROUP BY product_id, product_name, category
    ),
    purchases AS (
        SELECT
            product_id,
            SUM(event_count) AS purchases
        FROM product_event_metrics
        WHERE event_type = 'purchase'
        GROUP BY product_id
    )
    SELECT
        v.product_id,
        v.product_name,
        v.category,
        v.page_views,
        COALESCE(p.purchases, 0) AS purchases,
        ROUND(
            CASE
                WHEN v.page_views > 0 THEN COALESCE(p.purchases, 0)::numeric / v.page_views
                ELSE 0
            END, 3
        ) AS purchase_rate
    FROM views v
    LEFT JOIN purchases p
        ON v.product_id = p.product_id
    ORDER BY v.page_views DESC, purchase_rate ASC
    LIMIT {limit};
    """
    return run_query(query)


@st.fragment(run_every="30s")
def live_dashboard():
    latest_df = get_latest_counts()
    trend_df = get_counts_over_time()
    recent_df = get_recent_windows()

    top_viewed_df = get_top_viewed_products()
    top_purchased_df = get_top_purchased_products()
    revenue_df = get_revenue_by_product()
    category_df = get_category_performance()
    avg_price_df = get_average_selling_price()
    weak_conversion_df = get_high_interest_low_purchase()

    if latest_df.empty:
        st.warning("No data found yet. Make sure producer, Kafka, Spark, and Postgres are all running.")
        return

    st.subheader("Latest 1 Minute Window Metrics")

    metric_map = {
        "page_view": 0,
        "add_to_cart": 0,
        "checkout_start": 0,
        "purchase": 0,
    }

    for _, row in latest_df.iterrows():
        metric_map[row["event_type"]] = int(row["event_count"])

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Page Views", metric_map["page_view"])
    c2.metric("Add to Cart", metric_map["add_to_cart"])
    c3.metric("Checkout Start", metric_map["checkout_start"])
    c4.metric("Purchases", metric_map["purchase"])

    st.subheader("Event Trends Over Time")
    if not trend_df.empty:
        chart_df = trend_df.pivot(index="window_start", columns="event_type", values="event_count").fillna(0)
        chart_df = chart_df.sort_index()

        fig = go.Figure()

        for column in chart_df.columns:
            fig.add_trace(
                go.Scatter(
                    x=chart_df.index,
                    y=chart_df[column],
                    mode="lines+markers",
                    name=column
                )
            )

        fig.update_layout(
            hovermode="x unified",
            xaxis_title="Window Start",
            yaxis_title="Event Count",
            legend_title="Event Type",
            height=500
        )

        st.plotly_chart(fig, use_container_width=True)

    st.subheader("Top Product Insights")

    left, right = st.columns(2)

    with left:
        st.markdown("**Top Viewed Products**")
        st.dataframe(top_viewed_df, use_container_width=True, hide_index=True)

    with right:
        st.markdown("**Top Purchased Products**")
        st.dataframe(top_purchased_df, use_container_width=True, hide_index=True)

    left2, right2 = st.columns(2)

    with left2:
        st.markdown("**Revenue by Product**")
        if not revenue_df.empty:
            revenue_chart = revenue_df.set_index("product_name")["revenue"]
            st.bar_chart(revenue_chart, use_container_width=True)
        st.dataframe(revenue_df, use_container_width=True, hide_index=True)

    with right2:
        st.markdown("**Category Wise Performance**")
        st.dataframe(category_df, use_container_width=True, hide_index=True)

    left3, right3 = st.columns(2)

    with left3:
        st.markdown("**Average Selling Price by Product**")
        st.dataframe(avg_price_df, use_container_width=True, hide_index=True)

    with right3:
        st.markdown("**High Interest but Low Purchase Products**")
        st.dataframe(weak_conversion_df, use_container_width=True, hide_index=True)

    st.subheader("Recent Overall Windows")
    st.dataframe(recent_df, use_container_width=True, hide_index=True)


live_dashboard()
