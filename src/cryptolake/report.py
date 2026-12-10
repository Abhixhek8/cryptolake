"""Builds a self-contained HTML report (charts embedded as base64 PNG) from the gold marts."""

from __future__ import annotations

import base64
import html
import io
import logging
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from cryptolake import load  # noqa: E402
from cryptolake.config import Settings  # noqa: E402

log = logging.getLogger(__name__)

# Okabe-Ito colour-blind-safe palette
PALETTE = ["#0072B2", "#E69F00", "#009E73", "#D55E00", "#CC79A7", "#56B4E9", "#F0E442", "#000000"]
plt.rcParams.update({
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "grid.alpha": 0.25, "figure.dpi": 110, "font.size": 9,
})


def _b64(fig) -> str:
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight")
    plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode()


def fig_price(metrics: pd.DataFrame, ticker: str = "BTC") -> str:
    d = metrics[metrics.ticker == ticker].sort_values("price_date").tail(365)
    fig, ax = plt.subplots(figsize=(9, 3.6))
    ax.fill_between(d.price_date, d.bollinger_lower, d.bollinger_upper, color=PALETTE[5], alpha=0.18, label="Bollinger (20, 2σ)")
    ax.plot(d.price_date, d.close, color=PALETTE[0], lw=1.4, label="Close")
    ax.plot(d.price_date, d.sma_50, color=PALETTE[1], lw=1.1, label="SMA 50")
    ax.plot(d.price_date, d.sma_200, color=PALETTE[3], lw=1.1, label="SMA 200")
    ax.set_title(f"{ticker}/USDT - last 365 days: price, moving averages, Bollinger bands", loc="left")
    ax.legend(frameon=False, ncol=4, loc="upper left")
    return _b64(fig)


def fig_drawdown(metrics: pd.DataFrame) -> str:
    fig, ax = plt.subplots(figsize=(9, 3.6))
    for i, (t, g) in enumerate(metrics.sort_values("price_date").groupby("ticker")):
        ax.plot(g.price_date, g.drawdown * 100, lw=0.9, color=PALETTE[i % len(PALETTE)], label=t)
    ax.set_ylabel("% below all-time high")
    ax.set_title("Drawdown from running all-time high", loc="left")
    ax.legend(frameon=False, ncol=10, fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.1))
    return _b64(fig)


def fig_corr(corr: pd.DataFrame) -> str:
    m = corr.pivot(index="ticker_a", columns="ticker_b", values="correlation")
    fig, ax = plt.subplots(figsize=(5.2, 4.4))
    im = ax.imshow(m.values, vmin=-1, vmax=1, cmap="RdBu_r")
    ax.set_xticks(range(len(m)), m.columns, rotation=45)
    ax.set_yticks(range(len(m)), m.index)
    ax.grid(False)
    for (i, j), v in np.ndenumerate(m.values):
        ax.text(j, i, f"{v:.2f}", ha="center", va="center", fontsize=7)
    fig.colorbar(im, ax=ax, shrink=0.8)
    ax.set_title("90-day correlation of daily log-returns", loc="left")
    return _b64(fig)


def fig_sentiment(s: pd.DataFrame) -> str:
    s = s[s.fear_greed_class != "ALL"]
    fig, ax = plt.subplots(figsize=(5.6, 3.6))
    colors = [PALETTE[3] if v < 0 else PALETTE[2] for v in s.avg_next_day_ew_return]
    ax.bar(s.fear_greed_class, s.avg_next_day_ew_return * 100, color=colors)
    for x, (v, w) in enumerate(zip(s.avg_next_day_ew_return, s.next_day_win_rate)):
        ax.text(x, v * 100, f"win {w:.0%}", ha="center", va="bottom" if v >= 0 else "top", fontsize=7)
    ax.axhline(0, color="black", lw=0.8)
    ax.set_ylabel("avg next-day return (%)")
    ax.set_title("Next-day market return by Fear & Greed bucket", loc="left")
    plt.setp(ax.get_xticklabels(), rotation=20)
    return _b64(fig)


def fig_monthly_heatmap(monthly: pd.DataFrame, ticker: str = "BTC") -> str:
    d = monthly[(monthly.ticker == ticker) & (monthly.is_complete_month)].copy()
    d["year"] = pd.to_datetime(d.month_start).dt.year
    d["month"] = pd.to_datetime(d.month_start).dt.month
    m = d.pivot(index="year", columns="month", values="month_return") * 100
    fig, ax = plt.subplots(figsize=(7, 2.8))
    lim = float(np.nanmax(np.abs(m.values))) or 1
    im = ax.imshow(m.values, cmap="RdYlGn", vmin=-lim, vmax=lim, aspect="auto")
    ax.set_xticks(range(12), ["J", "F", "M", "A", "M", "J", "J", "A", "S", "O", "N", "D"])
    ax.set_yticks(range(len(m)), m.index)
    ax.grid(False)
    for (i, j), v in np.ndenumerate(m.values):
        if not np.isnan(v):
            ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=7)
    fig.colorbar(im, ax=ax, shrink=0.8, label="% return")
    ax.set_title(f"{ticker} monthly returns (%)", loc="left")
    return _b64(fig)


def _table(df: pd.DataFrame) -> str:
    return df.to_html(index=False, border=0, classes="t", na_rep="-", escape=True)


def build_report(settings: Settings, mode: str) -> Path:
    con = load.connect(settings, read_only=True)
    try:
        metrics = con.execute("SELECT * FROM marts.fct_daily_metrics").fetchdf()
        corr = con.execute("SELECT * FROM marts.mart_correlation_matrix").fetchdf()
        sent = con.execute("SELECT * FROM marts.mart_sentiment_summary").fetchdf()
        monthly = con.execute("SELECT * FROM marts.mart_monthly_performance").fetchdf()
        latest = con.execute(
            """
            SELECT ticker, close, return_7d*100 AS "7d %", return_30d*100 AS "30d %",
                   rsi_14 AS rsi, volatility_30d_ann*100 AS "vol % (ann)", drawdown*100 AS "drawdown %",
                   trend_signal AS trend
            FROM marts.fct_daily_metrics
            QUALIFY row_number() OVER (PARTITION BY ticker ORDER BY price_date DESC) = 1
            ORDER BY ticker
            """
        ).fetchdf()
        asof = con.execute("SELECT max(price_date) FROM marts.fct_daily_prices").fetchone()[0]
        n_rows = con.execute("SELECT count(*) FROM marts.fct_daily_prices").fetchone()[0]
    finally:
        con.close()

    latest = latest.round(2).assign(close=latest.close.map(lambda v: f"{v:,.6g}"))
    banner = (
        '<div class="warn"><b>SYNTHETIC DATA.</b> This report was generated offline from simulated '
        "prices. Numbers and patterns are NOT real market data.</div>"
        if mode == "synthetic"
        else '<div class="ok">Live data: Binance, CoinGecko, alternative.me, Frankfurter (ECB).</div>'
    )
    imgs = {
        "price": fig_price(metrics), "dd": fig_drawdown(metrics), "corr": fig_corr(corr),
        "sent": fig_sentiment(sent), "month": fig_monthly_heatmap(monthly),
    }
    sent_tbl = sent.assign(
        avg_next_day_ew_return=(sent.avg_next_day_ew_return * 100).round(3),
        avg_next_day_btc_return=(sent.avg_next_day_btc_return * 100).round(3),
        next_day_win_rate=(sent.next_day_win_rate * 100).round(1),
        avg_index_value=sent.avg_index_value.round(1),
        corr_index_vs_next_day_return=sent.corr_index_vs_next_day_return.round(3),
    ).rename(columns={"avg_next_day_ew_return": "avg next-day ret %", "avg_next_day_btc_return": "BTC next-day %",
                       "next_day_win_rate": "win rate %", "corr_index_vs_next_day_return": "corr"})

    def img(k: str) -> str:
        return f'<img src="data:image/png;base64,{imgs[k]}" alt="{k} chart">'

    page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>CryptoLake report</title>
<style>
body{{font:14px/1.5 system-ui,sans-serif;max-width:980px;margin:24px auto;padding:0 16px;color:#1b1f23}}
h1{{margin-bottom:0}} .sub{{color:#57606a;margin-top:2px}}
.warn{{background:#fff4ce;border:1px solid #e0b400;padding:8px 12px;border-radius:6px;margin:12px 0}}
.ok{{background:#e6f4ea;border:1px solid #2d9d4f;padding:8px 12px;border-radius:6px;margin:12px 0}}
table.t{{border-collapse:collapse;width:100%;font-size:13px}} .t th,.t td{{padding:4px 8px;text-align:right;border-bottom:1px solid #d8dee4}}
.t th:first-child,.t td:first-child{{text-align:left}} img{{max-width:100%;height:auto}}
.grid{{display:grid;grid-template-columns:1fr 1fr;gap:16px}} @media(max-width:760px){{.grid{{grid-template-columns:1fr}}}}
</style></head><body>
<h1>CryptoLake - market report</h1>
<p class="sub">Data through {html.escape(str(asof))} - {n_rows:,} coin-day rows - {len(latest)} coins</p>
{banner}
<h3>Latest indicators</h3>{_table(latest)}
<h3>Price &amp; trend</h3>{img("price")}
<h3>Risk</h3>{img("dd")}
<div class="grid"><div><h3>Correlation</h3>{img("corr")}</div><div><h3>Sentiment</h3>{img("sent")}</div></div>
<h3>Sentiment buckets</h3>{_table(sent_tbl)}
<h3>Seasonality</h3>{img("month")}
<p class="sub">Generated by CryptoLake. Educational project; not financial advice.</p>
</body></html>"""
    settings.reports_dir.mkdir(parents=True, exist_ok=True)
    out = settings.reports_dir / "report.html"
    out.write_text(page, encoding="utf-8")
    log.info("report: %s (%.0f KB)", out, out.stat().st_size / 1024)
    return out
