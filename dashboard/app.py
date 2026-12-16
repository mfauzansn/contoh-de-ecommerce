"""Dashboard ringkas di atas mart reporting. Jalankan: make dashboard

Semua angka berasal dari data rekaan (sintetis) yang dibuat generator di repo ini.
"""

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

from ecommerce_pipeline import settings

BLUE = "#257de0"  # satu hue untuk semua grafik satu-seri
TEXT_SECONDARY = "#666666"

st.set_page_config(page_title="Marketplace rekaan: ringkasan", layout="wide")


@st.cache_data(ttl=60)
def query(sql: str) -> pd.DataFrame:
    with duckdb.connect(str(settings.warehouse_path()), read_only=True) as con:
        return con.execute(sql).df()


def rupiah(x: float) -> str:
    return "Rp" + f"{x:,.0f}".replace(",", ".")


def bar_h(df: pd.DataFrame, y: str, x: str, x_title: str, fmt: str) -> alt.Chart:
    base = alt.Chart(df).encode(
        y=alt.Y(f"{y}:N", sort="-x", title=None),
        x=alt.X(f"{x}:Q", title=x_title, axis=alt.Axis(format=fmt, grid=False)),
        tooltip=[alt.Tooltip(f"{y}:N"), alt.Tooltip(f"{x}:Q", format=fmt)],
    )
    bars = base.mark_bar(color=BLUE, cornerRadiusEnd=4, height={"band": 0.7})
    labels = base.mark_text(align="left", dx=4, color=TEXT_SECONDARY).encode(
        text=alt.Text(f"{x}:Q", format=fmt)
    )
    return (bars + labels).properties(height=alt.Step(26))


st.title("Marketplace rekaan: ringkasan operasional")
st.caption(
    "Contoh proyek portfolio buatan tim anakdata untuk Bootcamp Data Engineering. "
    "Data rekaan (sintetis), bukan data marketplace sungguhan."
)

try:
    daily = query("select * from marts.agg_daily_gmv_province")
except duckdb.Error:
    st.error("Mart belum ada. Jalankan `make data` lalu `make run` dulu.")
    st.stop()

kpi = query(
    """
    select
        sum(gmv_amount) as gmv,
        count(*) as orders,
        avg(is_cancelled::int) as cancel_rate,
        avg(is_sla_met::int) filter (where is_sla_met is not null) as sla_rate,
        min(order_date_wib) as first_day,
        max(order_date_wib) as last_day
    from marts.fct_orders
    """
).iloc[0]

st.markdown(
    f"Rentang data: **{kpi.first_day:%d %b %Y}** s.d. **{kpi.last_day:%d %b %Y}** (tanggal WIB). "
    "Hari-hari terakhir masih bisa berubah karena pesanan yang menunggu pembayaran bisa batal."
)
c1, c2, c3, c4 = st.columns(4)
c1.metric("GMV", rupiah(kpi.gmv))
c2.metric("Pesanan", f"{kpi.orders:,}".replace(",", "."))
c3.metric("Cancellation rate", f"{kpi.cancel_rate:.1%}")
c4.metric("Sesuai SLA", f"{kpi.sla_rate:.1%}")

# --- GMV harian ---
st.subheader("GMV harian")
regions = sorted(daily["region"].unique())
picked = st.multiselect("Wilayah", regions, default=regions)
filtered = daily[daily["region"].isin(picked)]
per_day = filtered.groupby("order_date_wib", as_index=False)["gmv_amount"].sum()
line = (
    alt.Chart(per_day)
    .mark_line(color=BLUE, strokeWidth=2, point=alt.OverlayMarkDef(size=36, color=BLUE))
    .encode(
        x=alt.X("order_date_wib:T", title=None, axis=alt.Axis(format="%d %b", grid=False)),
        y=alt.Y("gmv_amount:Q", title="GMV (Rp)", axis=alt.Axis(format="~s")),
        tooltip=[
            alt.Tooltip("order_date_wib:T", title="Tanggal", format="%d %b %Y"),
            alt.Tooltip("gmv_amount:Q", title="GMV", format=",.0f"),
        ],
    )
    .properties(height=280)
)
st.altair_chart(line, width="stretch")

left, right = st.columns(2)
with left:
    st.markdown("**10 provinsi dengan GMV terbesar**")
    top = (
        filtered.groupby("province", as_index=False)["gmv_amount"].sum().nlargest(10, "gmv_amount")
    )
    st.altair_chart(bar_h(top, "province", "gmv_amount", "GMV (Rp)", "~s"), width="stretch")

with right:
    st.markdown("**Cancellation rate per metode bayar**")
    cancel = query(
        """
        select payment_method,
               sum(orders_cancelled) / sum(orders_placed) as cancellation_rate,
               sum(orders_placed) as orders_placed
        from marts.agg_cancellation_by_payment
        group by 1
        """
    )
    unpaid = cancel[cancel["payment_method"] == "(belum ada)"]
    cancel = cancel[cancel["payment_method"] != "(belum ada)"]
    if not unpaid.empty:
        st.caption(
            f"{int(unpaid['orders_placed'].sum())} pesanan yang belum memilih metode bayar "
            "tidak ditampilkan di grafik ini."
        )
    st.altair_chart(
        bar_h(cancel, "payment_method", "cancellation_rate", "Cancellation rate", ".1%"),
        width="stretch",
    )

left, right = st.columns(2)
with left:
    st.markdown("**Repeat rate mingguan**")
    st.caption("Minggu awal rendah karena riwayat sebelum data mulai tidak ada.")
    repeat = query("select * from marts.agg_weekly_repeat_rate order by week_start")
    repeat["minggu"] = pd.to_datetime(repeat["week_start"]).dt.strftime("%d %b")
    repeat_base = alt.Chart(repeat).encode(
        x=alt.X("minggu:O", title="Minggu mulai", sort=None, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("repeat_rate:Q", title="Repeat rate", axis=alt.Axis(format="%")),
    )
    st.altair_chart(
        (
            repeat_base.mark_bar(
                color=BLUE, cornerRadiusTopLeft=4, cornerRadiusTopRight=4, size=48
            ).encode(
                tooltip=[
                    alt.Tooltip("week_start:T", title="Minggu", format="%d %b %Y"),
                    alt.Tooltip("buyers:Q", title="Pembeli"),
                    alt.Tooltip("returning_buyers:Q", title="Pembeli kembali"),
                    alt.Tooltip("repeat_rate:Q", title="Repeat rate", format=".1%"),
                ],
            )
            + repeat_base.mark_text(dy=-8, fontSize=12).encode(
                text=alt.Text("repeat_rate:Q", format=".0%")
            )
        ).properties(height=260),
        width="stretch",
    )

with right:
    st.markdown("**Pesanan sampai sesuai SLA, per wilayah**")
    sla = query(
        """
        select region,
               sum(sla_met_orders) / sum(delivered_orders) as sla_met_rate,
               sum(delivered_orders) as delivered_orders
        from marts.agg_delivery_sla
        group by 1
        """
    )
    st.altair_chart(bar_h(sla, "region", "sla_met_rate", "Sesuai SLA", ".0%"), width="stretch")

with st.expander("Lihat tabel mart"):
    st.dataframe(daily.sort_values(["order_date_wib", "province"]), width="stretch")
