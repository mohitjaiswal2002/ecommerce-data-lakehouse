"""
Streamlit dashboard for the Gold layer.

Reads the Gold Parquet tables written by gold_products.py, gold_carts.py and
gold_users.py and shows the main business KPIs: cart value, category and brand
performance, customer segments and low-stock alerts.

Run from the project root:
    streamlit run dashboard/app.py
"""

import os
import sys

import altair as alt
import pandas as pd
import streamlit as st

# Make utils/ importable when the app is started from the project root.
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.config import (  # noqa: E402
    GOLD_BRAND_PERFORMANCE,
    GOLD_CATEGORY_METRICS,
    GOLD_CATEGORY_SUMMARY,
    GOLD_DEMOGRAPHIC_METRICS,
    GOLD_LOW_STOCK_ALERTS,
    GOLD_PRODUCT_METRICS,
    GOLD_TOP_PRODUCTS,
    GOLD_USER_SEGMENTS,
    LOW_STOCK_THRESHOLD,
)

st.set_page_config(page_title="Ecommerce Gold KPIs", layout="wide")


# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------
@st.cache_data
def load_table(path: str) -> pd.DataFrame:
    """Read one Gold table (a folder of Parquet part files)."""
    if not os.path.exists(path):
        return pd.DataFrame()
    return pd.read_parquet(path)


def money(value: float) -> str:
    """Short currency format: $3.46M, $512K, $940."""
    for limit, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(value) >= limit:
            return f"${value / limit:,.2f}{suffix}"
    return f"${value:,.0f}"


def pretty(name: str) -> str:
    return str(name).replace("-", " ").capitalize()


product_metrics = load_table(GOLD_PRODUCT_METRICS)
category_metrics = load_table(GOLD_CATEGORY_METRICS)
category_summary = load_table(GOLD_CATEGORY_SUMMARY)
brand_performance = load_table(GOLD_BRAND_PERFORMANCE)
top_products = load_table(GOLD_TOP_PRODUCTS)
low_stock = load_table(GOLD_LOW_STOCK_ALERTS)
user_segments = load_table(GOLD_USER_SEGMENTS)
demographics = load_table(GOLD_DEMOGRAPHIC_METRICS)

if product_metrics.empty or user_segments.empty:
    st.error("Gold tables not found. Run the pipeline (Bronze -> Silver -> Gold) first.")
    st.stop()


# ---------------------------------------------------------------------------
# Headline KPIs
# ---------------------------------------------------------------------------
snapshot = product_metrics["gold_date"].max()
cart_value_net = user_segments["total_spent"].sum()
cart_value_gross = product_metrics["revenue_estimate"].sum()
total_carts = int(user_segments["total_carts"].sum())
avg_cart_value = cart_value_net / max(total_carts, 1)
median_cart_value = user_segments["total_spent"].median()
units_in_carts = int(product_metrics["total_quantity_in_carts"].sum())
products_carted = int((product_metrics["cart_appearances"] > 0).sum())
inventory_value = category_summary["total_inventory_value"].sum()
total_stock = int(category_summary["total_stock"].sum())
low_stock_count = int(product_metrics["is_low_stock"].sum())
out_of_stock_count = int((product_metrics["stock"] == 0).sum())

cat_sorted = category_metrics.sort_values("total_revenue_estimate", ascending=False)
top_category = cat_sorted.iloc[0]
top_category_share = top_category["total_revenue_estimate"] / cat_sorted["total_revenue_estimate"].sum()
high_value_share = (
    user_segments.loc[user_segments["value_segment"] == "High Value", "total_spent"].sum() / cart_value_net
)

st.title("Ecommerce Gold KPIs")
st.markdown(
    f"Gold layer as of **{pd.to_datetime(snapshot):%d %b %Y}**. "
    f"The **{pretty(top_category['category']).lower()}** category alone carries "
    f"**{top_category_share:.0%}** of cart value, the top third of customers account for "
    f"**{high_value_share:.0%}** of spend, and **{low_stock_count}** products are below "
    f"{LOW_STOCK_THRESHOLD} units in stock."
)

c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Cart value after discount", money(cart_value_net), help=f"{money(cart_value_gross)} at list price")
c2.metric("Average cart value", money(avg_cart_value), help=f"Median {money(median_cart_value)} over {total_carts} carts")
c3.metric("Units in carts", f"{units_in_carts:,}", help=f"{products_carted} of {len(product_metrics)} products carted")
c4.metric("Inventory value", money(inventory_value), help=f"{total_stock:,} units at discounted price")
c5.metric(f"Products below {LOW_STOCK_THRESHOLD} units", low_stock_count, help=f"{out_of_stock_count} out of stock")
c6.metric("Average product rating", f"{product_metrics['rating'].mean():.2f} / 5")

st.divider()


# ---------------------------------------------------------------------------
# Category and brand performance
# ---------------------------------------------------------------------------
left, right = st.columns(2)

with left:
    st.subheader("Cart value by category")
    st.caption("Quantity in carts x list price. Hover a bar for stock and rating.")
    cat_chart_df = cat_sorted.assign(category_label=cat_sorted["category"].map(pretty))
    st.altair_chart(
        alt.Chart(cat_chart_df)
        .mark_bar()
        .encode(
            x=alt.X("total_revenue_estimate:Q", title="Cart value ($)"),
            y=alt.Y("category_label:N", sort="-x", title=None),
            tooltip=[
                alt.Tooltip("category_label:N", title="Category"),
                alt.Tooltip("total_revenue_estimate:Q", title="Cart value", format="$,.2f"),
                alt.Tooltip("product_count:Q", title="Products"),
                alt.Tooltip("avg_price:Q", title="Avg price", format="$,.2f"),
                alt.Tooltip("avg_rating:Q", title="Avg rating", format=".2f"),
                alt.Tooltip("low_stock_product_count:Q", title="Low stock"),
            ],
        )
        .properties(height=520),
        width="stretch",
    )

with right:
    st.subheader("Brands holding the most inventory value")
    st.caption("Top 12 brands by stock x discounted price. Stock on hand, not sales.")
    top_brands = brand_performance.nlargest(12, "revenue_potential")
    st.altair_chart(
        alt.Chart(top_brands)
        .mark_bar()
        .encode(
            x=alt.X("revenue_potential:Q", title="Inventory value ($)"),
            y=alt.Y("brand:N", sort="-x", title=None),
            color=alt.Color("brand_tier:N", title="Tier"),
            tooltip=[
                "brand",
                "brand_tier",
                alt.Tooltip("revenue_potential:Q", title="Inventory value", format="$,.2f"),
                alt.Tooltip("total_products:Q", title="Products"),
                alt.Tooltip("avg_discounted_price:Q", title="Avg discounted price", format="$,.2f"),
                alt.Tooltip("total_stock:Q", title="Units in stock"),
            ],
        )
        .properties(height=520),
        width="stretch",
    )

st.divider()


# ---------------------------------------------------------------------------
# Customers
# ---------------------------------------------------------------------------
left, right = st.columns(2)

with left:
    st.subheader("Customer value segments")
    st.caption(
        "Customers split into thirds by spend. Every customer has exactly one cart in "
        "this snapshot, so repeat-purchase metrics are not shown."
    )
    segments = (
        user_segments.groupby("value_segment")
        .agg(customers=("user_id", "count"), spend=("total_spent", "sum"))
        .reindex(["High Value", "Mid Value", "Low Value"])
        .reset_index()
    )
    segments["share"] = segments["spend"] / segments["spend"].sum()
    st.altair_chart(
        alt.Chart(segments)
        .mark_bar()
        .encode(
            x=alt.X("spend:Q", title="Spend ($)"),
            y=alt.Y("value_segment:N", sort=None, title=None),
            tooltip=[
                "value_segment",
                "customers",
                alt.Tooltip("spend:Q", format="$,.2f"),
                alt.Tooltip("share:Q", format=".0%"),
            ],
        )
        .properties(height=160),
        width="stretch",
    )
    st.dataframe(
        segments.rename(columns={"value_segment": "Segment", "customers": "Customers", "spend": "Spend", "share": "Share"}),
        column_config={
            "Spend": st.column_config.NumberColumn(format="$%.2f"),
            "Share": st.column_config.ProgressColumn(format="%.2f", min_value=0, max_value=1),
        },
        hide_index=True,
        width="stretch",
    )

with right:
    st.subheader("Spend by age group and gender")
    st.caption("All customers in the current snapshot are in the United States.")
    st.dataframe(
        demographics[["age_group", "gender", "total_users", "avg_spending", "total_demographic_spending"]]
        .sort_values("total_demographic_spending", ascending=False)
        .rename(
            columns={
                "age_group": "Age",
                "gender": "Gender",
                "total_users": "Customers",
                "avg_spending": "Avg spend",
                "total_demographic_spending": "Total spend",
            }
        ),
        column_config={
            "Avg spend": st.column_config.NumberColumn(format="$%.2f"),
            "Total spend": st.column_config.NumberColumn(format="$%.2f"),
        },
        hide_index=True,
        width="stretch",
    )

st.divider()


# ---------------------------------------------------------------------------
# Products and stock
# ---------------------------------------------------------------------------
left, right = st.columns(2)

with left:
    st.subheader("Most-carted products")
    st.dataframe(
        top_products[["rank", "title", "category", "cart_appearances", "revenue_estimate"]].rename(
            columns={
                "rank": "#",
                "title": "Product",
                "category": "Category",
                "cart_appearances": "Carts",
                "revenue_estimate": "Cart value",
            }
        ),
        column_config={"Cart value": st.column_config.NumberColumn(format="$%.2f")},
        hide_index=True,
        width="stretch",
    )

with right:
    st.subheader("Low-stock alerts")
    alerts = low_stock.sort_values(["stock", "price"], ascending=[True, False]).assign(
        status=lambda df: df["stock"].map(lambda s: "Out of stock" if s == 0 else "Low")
    )
    st.dataframe(
        alerts[["title", "category", "stock", "price", "status"]].rename(
            columns={"title": "Product", "category": "Category", "stock": "Stock", "price": "Price", "status": "Status"}
        ),
        column_config={"Price": st.column_config.NumberColumn(format="$%.2f")},
        hide_index=True,
        width="stretch",
    )

with st.expander("Metric definitions"):
    st.markdown(
        f"""
- **Cart value after discount**: sum of each cart's discounted total (Gold `user_segments.total_spent`).
  DummyJSON carts are not completed orders, so this is basket value rather than booked revenue.
- **Cart value at list price** and the category chart: quantity x list price (Gold `product_metrics.revenue_estimate`).
- **Inventory value**: stock x discounted price (Gold `category_summary.total_inventory_value`;
  the brand chart uses the same measure, `brand_performance.revenue_potential`).
- **Low stock**: fewer than {LOW_STOCK_THRESHOLD} units (`LOW_STOCK_THRESHOLD` in `utils/config.py`).
- **Value segments**: thirds by spend (percent rank 0.33 and 0.67).
- Prices are assumed to be in US dollars.
"""
    )
