import os
import json
import sqlite3
import requests
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse
from apscheduler.schedulers.background import BackgroundScheduler

app = FastAPI()
DB_PATH = "funding_history.db"
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
MIN_MCAP_USD = 80_000_000
ALL_VENUES = ["Bybit", "Hyperliquid", "Bitget", "XT.com", "Aster", "Lighter", "Extended", "Variational", "MEXC"]

# Bekannte Aktien- / Index- / Rohstoff-Perp-Ticker (z.B. Hyperliquid HIP-3, Extended, Variational, Lighter)
STOCK_TICKERS = {
    "AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "GOOGL", "GOOG", "META", "NFLX",
    "AMD", "INTC", "PLTR", "COIN", "MSTR", "HOOD", "GME", "AMC", "BABA",
    "NIO", "RIVN", "UBER", "ABNB", "SHOP", "SQ", "PYPL", "CRM", "ORCL",
    "AVGO", "QCOM", "ARM", "SMCI", "TSM", "ASML", "MU", "SNOW", "CRWD",
    "BA", "DIS", "KO", "PEP", "MCD", "NKE", "JPM", "GS", "V", "MA",
    "BRK", "XOM", "CVX", "LLY", "UNH", "PFE", "MRNA", "SPX", "SPY",
    "NDX", "QQQ", "DJI", "IWM", "RUT", "GOLD", "XAU", "SILVER", "XAG", "OIL", "WTI", "BRENT"
}


def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            coin TEXT,
            oi_usd REAL,
            spread_apr REAL,
            long_venue TEXT,
            long_apr REAL,
            short_venue TEXT,
            short_apr REAL,
            venue_rates TEXT
        )
    ''')
    c.execute("PRAGMA table_info(snapshots)")
    cols = [row[1] for row in c.fetchall()]
    if "venue_rates" not in cols:
        c.execute("ALTER TABLE snapshots ADD COLUMN venue_rates TEXT")
    conn.commit()
    conn.close()


def clean_symbol(sym):
    s = sym.upper().strip()
    # HIP-3 / DEX-Präfixe wie "XYZ:NVDA" oder "FLX:TSLA" bereinigen
    if ":" in s:
        s = s.split(":")[-1]
    for suffix in ["-PERP", "_PERP", "-USD", "_USD", "-USDT", "_USDT", "USDT", "USDC", "-USDC", "_USDC"]:
        if s.endswith(suffix):
            s = s[:-len(suffix)]
    if s.startswith("1000"):
        s = s[4:]
    return s


# 1. BYBIT
def fetch_bybit():
    data = {}
    try:
        r = requests.get("https://api.bybit.com/v5/market/tickers?category=linear", headers=HEADERS, timeout=12).json()
        for item in r.get("result", {}).get("list", []):
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                coin = clean_symbol(sym)
                fr = float(item.get("fundingRate") or 0)
                oi = float(item.get("openInterestValue") or 0)
                data[coin] = {"apr": fr * 3 * 365 * 100, "oi": oi}
    except Exception as e:
        print("Bybit Error:", e)
    return data


# 2. HYPERLIQUID (inkl. HIP-3 Perp-DEXs für Stocks falls vorhanden)
def fetch_hyperliquid():
    data = {}
    try:
        r = requests.post("https://api.hyperliquid.xyz/info", json={"type": "metaAndAssetCtxs"}, headers=HEADERS, timeout=12).json()
        for meta, ctx in zip(r[0]["universe"], r[1]):
            coin = clean_symbol(meta["name"])
            fr_1h = float(ctx.get("funding") or 0)
            oi_coins = float(ctx.get("openInterest") or 0)
            mark_px = float(ctx.get("markPx") or 0)
            data[coin] = {"apr": fr_1h * 24 * 365 * 100, "oi": oi_coins * mark_px}
    except Exception as e:
        print("Hyperliquid Error:", e)

    # HIP-3 Builder-Deployed Perp DEXs (z.B. xyz für Aktien-Perps auf Hyperliquid)
    try:
        dex_list = requests.post("https://api.hyperliquid.xyz/info", json={"type": "perpDexs"}, headers=HEADERS, timeout=10).json()
        if isinstance(dex_list, list):
            for dex in dex_list:
                if not dex or not isinstance(dex, dict):
                    continue
                dex_name = dex.get("name")
                if not dex_name:
                    continue
                dr = requests.post(
                    "https://api.hyperliquid.xyz/info",
                    json={"type": "metaAndAssetCtxs", "dex": dex_name},
                    headers=HEADERS,
                    timeout=10
                ).json()
                for meta, ctx in zip(dr[0]["universe"], dr[1]):
                    coin = clean_symbol(meta["name"])
                    fr_1h = float(ctx.get("funding") or 0)
                    oi_coins = float(ctx.get("openInterest") or 0)
                    mark_px = float(ctx.get("markPx") or 0)
                    oi_usd = oi_coins * mark_px
                    if coin not in data or oi_usd > data[coin]["oi"]:
                        data[coin] = {"apr": fr_1h * 24 * 365 * 100, "oi": oi_usd}
    except Exception as e:
        print("Hyperliquid HIP-3 Error:", e)

    return data


# 3. BITGET
def fetch_bitget():
    data = {}
    try:
        r = requests.get("https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES", headers=HEADERS, timeout=12).json()
        for item in r.get("data", []):
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                coin = clean_symbol(sym)
                fr = float(item.get("fundingRate") or 0)
                oi_coins = float(item.get("holdingAmount") or 0)
                price = float(item.get("lastPr") or 0)
                data[coin] = {"apr": fr * 3 * 365 * 100, "oi": oi_coins * price}
    except Exception as e:
        print("Bitget Error:", e)
    return data


# 4. XT.COM
def fetch_xt():
    data = {}
    try:
        r = requests.get("https://fapi.xt.com/future/market/v1/public/cg/contracts", headers=HEADERS, timeout=12).json()
        items = r if isinstance(r, list) else r.get("result", [])
        for item in items:
            sym = item.get("symbol", "")
            if "usdt" in sym.lower():
                coin = clean_symbol(sym)
                fr = float(item.get("funding_rate") or 0)
                oi_contracts = float(item.get("open_interest") or 0)
                c_size = float(item.get("contractSize") or 1)
                price = float(item.get("last_price") or item.get("index_price") or 0)
                data[coin] = {"apr": fr * 3 * 365 * 100, "oi": oi_contracts * c_size * price}
    except Exception as e:
        print("XT Error:", e)
    return data


# 5. ASTER
def fetch_aster():
    data = {}
    try:
        intervals = {}
        try:
            fi = requests.get("https://fapi.asterdex.com/fapi/v1/fundingInfo", headers=HEADERS, timeout=10).json()
            for x in fi:
                intervals[x.get("symbol")] = int(x.get("fundingIntervalHours", 8))
        except Exception:
            pass
        r = requests.get("https://fapi.asterdex.com/fapi/v1/premiumIndex", headers=HEADERS, timeout=12).json()
        for item in r:
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                coin = clean_symbol(sym)
                fr = float(item.get("lastFundingRate") or 0)
                hrs = intervals.get(sym, 8)
                apr = fr * (24 / hrs) * 365 * 100
                data[coin] = {"apr": apr, "oi": 0}
    except Exception as e:
        print("Aster Error:", e)
    return data


# 6. LIGHTER (rate als 8h-Dezimalzahl -> * 3 * 365 * 100)
def fetch_lighter():
    data = {}
    try:
        r = requests.get("https://mainnet.zklighter.elliot.ai/api/v1/funding-rates", headers=HEADERS, timeout=12).json()
        rates_list = r.get("funding_rates", []) if isinstance(r, dict) else r
        for item in rates_list:
            if item.get("exchange", "lighter").lower() == "lighter":
                coin = clean_symbol(item.get("symbol", ""))
                fr_8h = float(item.get("rate") or 0)
                data[coin] = {"apr": fr_8h * 3 * 365 * 100, "oi": 0}
    except Exception as e:
        print("Lighter Error:", e)
    return data


# 7. EXTENDED
def fetch_extended():
    data = {}
    try:
        r = requests.get("https://api.starknet.extended.exchange/api/v1/info/markets", headers=HEADERS, timeout=12).json()
        markets = r.get("data", []) if isinstance(r, dict) else r
        for m in markets:
            stats = m.get("marketStats", {})
            coin = clean_symbol(m.get("assetName") or m.get("name", ""))
            fr_1h = float(stats.get("fundingRate") or 0)
            oi = float(stats.get("openInterest") or 0)
            data[coin] = {"apr": fr_1h * 24 * 365 * 100, "oi": oi}
    except Exception as e:
        print("Extended Error:", e)
    return data


# 8. VARIATIONAL
def fetch_variational():
    data = {}
    try:
        r = requests.get("https://omni-client-api.prod.ap-northeast-1.variational.io/metadata/v2/stats", headers=HEADERS, timeout=12).json()
        for item in r.get("listings", []):
            if item.get("contract_type") == "perpetual":
                coin = clean_symbol(item.get("ticker", ""))
                funding = item.get("funding") or {}
                last = funding.get("last") or {}
                ann_rate = float(last.get("annualized_rate") or 0)
                oi_obj = item.get("open_interest") or {}
                oi = float(oi_obj.get("long_open_interest") or 0) + float(oi_obj.get("short_open_interest") or 0)
                data[coin] = {"apr": ann_rate * 100, "oi": oi}
    except Exception as e:
        print("Variational Error:", e)
    return data


# 9. MEXC (USDT Perpetuals)
def fetch_mexc():
    data = {}
    try:
        c_sizes = {}
        try:
            det = requests.get("https://contract.mexc.com/api/v1/contract/detail", headers=HEADERS, timeout=10).json()
            for d in det.get("data", []):
                c_sizes[d.get("symbol")] = float(d.get("contractSize") or 1)
        except Exception:
            pass

        r = requests.get("https://contract.mexc.com/api/v1/contract/ticker", headers=HEADERS, timeout=12).json()
        for item in r.get("data", []):
            sym = item.get("symbol", "")
            if sym.endswith("_USDT"):
                coin = clean_symbol(sym)
                fr_8h = float(item.get("fundingRate") or 0)
                hold_vol = float(item.get("holdVol") or 0)
                price = float(item.get("lastPrice") or item.get("fairPrice") or 0)
                c_size = c_sizes.get(sym, 1.0)
                data[coin] = {
                    "apr": fr_8h * 3 * 365 * 100,
                    "oi": hold_vol * c_size * price
                }
    except Exception as e:
        print("MEXC Error:", e)
    return data


# COINMARKETCAP MARKET CAPS
def fetch_cmc_marketcaps(limit=500):
    mcaps = {}
    best_rank = {}
    api_key = os.getenv("CMC_API_KEY", "").strip()
    try:
        if api_key:
            url = "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest"
            headers = {**HEADERS, "X-CMC_PRO_API_KEY": api_key}
        else:
            url = "https://pro-api.coinmarketcap.com/public-api/v1/cryptocurrency/listings/latest"
            headers = HEADERS

        r = requests.get(
            url,
            params={"start": 1, "limit": limit, "convert": "USD", "sort": "market_cap"},
            headers=headers,
            timeout=15
        ).json()

        for item in r.get("data", []):
            sym = clean_symbol(item.get("symbol", ""))
            if not sym:
                continue
            rank = int(item.get("cmc_rank") or 999999)
            quote_usd = (item.get("quote") or {}).get("USD") or {}
            mcap = float(quote_usd.get("market_cap") or 0)
            if sym not in best_rank or rank < best_rank[sym]:
                best_rank[sym] = rank
                mcaps[sym] = mcap
    except Exception as e:
        print("CMC Error:", e)
    return mcaps


def is_stock_ticker(coin: str) -> bool:
    return coin.upper() in STOCK_TICKERS


def update_all_data():
    print(f"[{datetime.now()}] Starte 9-Börsen-Scan...")
    fetchers = {
        "Bybit": fetch_bybit,
        "Hyperliquid": fetch_hyperliquid,
        "Bitget": fetch_bitget,
        "XT.com": fetch_xt,
        "Aster": fetch_aster,
        "Lighter": fetch_lighter,
        "Extended": fetch_extended,
        "Variational": fetch_variational,
        "MEXC": fetch_mexc
    }

    venues = {}
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = {name: executor.submit(fn) for name, fn in fetchers.items()}
        cmc_future = executor.submit(fetch_cmc_marketcaps, 500)

        for name, fut in futures.items():
            venues[name] = fut.result()
            print(f"  -> {name}: {len(venues[name])} Coins/Assets geladen")

        cmc_mcaps = cmc_future.result()
        print(f"  -> CoinMarketCap: {len(cmc_mcaps)} Symbole geladen")

    all_coins = set()
    for v_data in venues.values():
        all_coins.update(v_data.keys())

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    for coin in all_coins:
        if not coin:
            continue

        # Stocks durchlassen; Krypto auf CMC Market Cap > MIN_MCAP_USD prüfen
        if not is_stock_ticker(coin):
            if cmc_mcaps and cmc_mcaps.get(coin, 0) <= MIN_MCAP_USD:
                continue

        venue_map = {}
        for v_name, v_data in venues.items():
            if coin in v_data:
                venue_map[v_name] = {
                    "apr": v_data[coin]["apr"],
                    "oi": float(v_data[coin].get("oi") or 0.0)
                }

        if len(venue_map) >= 2:
            short_venue = max(venue_map, key=lambda k: venue_map[k]["apr"])
            long_venue = min(venue_map, key=lambda k: venue_map[k]["apr"])
            spread = venue_map[short_venue]["apr"] - venue_map[long_venue]["apr"]
            pair_oi = venue_map[long_venue]["oi"] + venue_map[short_venue]["oi"]

            c.execute('''
                INSERT INTO snapshots (timestamp, coin, oi_usd, spread_apr, long_venue, long_apr, short_venue, short_apr, venue_rates)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                now_str,
                coin,
                pair_oi,
                spread,
                long_venue,
                venue_map[long_venue]["apr"],
                short_venue,
                venue_map[short_venue]["apr"],
                json.dumps(venue_map)
            ))

    conn.commit()
    conn.close()
    print("9-Börsen-Scan abgeschlossen.")


def eval_pair_for_venues(row, active_set):
    _, ts, coin, oi_legacy, spread_legacy, l_ven_legacy, l_apr_legacy, s_ven_legacy, s_apr_legacy, venue_rates_json = row
    asset_type = "stock" if is_stock_ticker(coin) else "crypto"

    if venue_rates_json:
        try:
            v_map = json.loads(venue_rates_json)
            filtered = {k: v for k, v in v_map.items() if k in active_set}
            if len(filtered) < 2:
                return None
            short_v = max(filtered, key=lambda k: filtered[k]["apr"])
            long_v = min(filtered, key=lambda k: filtered[k]["apr"])
            spread = filtered[short_v]["apr"] - filtered[long_v]["apr"]
            pair_oi = float(filtered[long_v].get("oi", 0)) + float(filtered[short_v].get("oi", 0))
            if pair_oi <= 2_000_000:
                return None
            return {
                "coin": coin,
                "asset_type": asset_type,
                "oi": pair_oi,
                "spread": spread,
                "long_venue": long_v,
                "long_apr": filtered[long_v]["apr"],
                "short_venue": short_v,
                "short_apr": filtered[short_v]["apr"]
            }
        except Exception:
            pass

    if l_ven_legacy in active_set and s_ven_legacy in active_set and oi_legacy > 2_000_000:
        return {
            "coin": coin,
            "asset_type": asset_type,
            "oi": oi_legacy,
            "spread": spread_legacy,
            "long_venue": l_ven_legacy,
            "long_apr": l_apr_legacy,
            "short_venue": s_ven_legacy,
            "short_apr": s_apr_legacy
        }
    return None


def get_latest_analyzed(selected_venues, asset_mode="crypto", sort_by="spread", sort_dir="desc"):
    active_set = set(selected_venues)
    if len(active_set) < 2:
        return [], "Bitte mindestens 2 Börsen aktivieren"

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT DISTINCT timestamp FROM snapshots ORDER BY id DESC LIMIT 1")
    row = c.fetchone()
    if not row:
        conn.close()
        return [], "Noch keine Daten"

    latest_ts = row[0]
    c.execute("SELECT * FROM snapshots WHERE timestamp = ?", (latest_ts,))
    latest_rows = c.fetchall()

    candidates = []
    seen_coins = set()
    for r in latest_rows:
        coin = r[2]
        if coin in seen_coins:
            continue
        if asset_mode == "crypto" and is_stock_ticker(coin):
            continue
        if asset_mode == "stocks" and not is_stock_ticker(coin):
            continue

        evaluated = eval_pair_for_venues(r, active_set)
        if evaluated:
            seen_coins.add(coin)
            candidates.append(evaluated)

    # Sortieren nach Spread APR oder Paar OI
    reverse = (sort_dir != "asc")
    sort_key = "oi" if sort_by == "oi" else "spread"
    candidates.sort(key=lambda x: x[sort_key], reverse=reverse)
    top_100 = candidates[:100]

    results = []
    for item in top_100:
        coin = item["coin"]
        l_ven = item["long_venue"]
        s_ven = item["short_venue"]
        spread = item["spread"]

        c.execute("SELECT * FROM snapshots WHERE coin = ? ORDER BY id DESC LIMIT 12", (coin,))
        raw_hist = c.fetchall()

        valid_hist = []
        for h_row in raw_hist:
            ev = eval_pair_for_venues(h_row, active_set)
            if ev:
                valid_hist.append(ev)
            if len(valid_hist) == 6:
                break

        flips = sum(1 for h in valid_hist if h["long_venue"] != l_ven or h["short_venue"] != s_ven)

        if len(valid_hist) < 2:
            status = "NEU (Beobachten)"
        elif len(valid_hist) < 6:
            status = f"AUFBAU ({len(valid_hist)}/6 Scans)"
        elif flips == 0 and spread > 25:
            status = "STABIL"
        else:
            status = f"UNRUHIG ({flips}x Wechsel)"

        item["status"] = status
        results.append(item)

    conn.close()
    return results, latest_ts


@app.on_event("startup")
def startup_event():
    init_db()
    update_all_data()
    scheduler = BackgroundScheduler()
    scheduler.add_job(update_all_data, 'interval', hours=4)
    scheduler.start()


@app.get("/", response_class=HTMLResponse)
def read_root():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()


@app.get("/api/data")
def api_data(
    venues: str = Query(default=",".join(ALL_VENUES)),
    asset_mode: str = Query(default="crypto"),
    sort_by: str = Query(default="spread"),
    sort_dir: str = Query(default="desc")
):
    selected = [v.strip() for v in venues.split(",") if v.strip() in ALL_VENUES]
    if len(selected) < 2:
        return {"timestamp": "Bitte mindestens 2 Börsen auswählen", "data": [], "error": "MIN_2_VENUES"}
    rows, ts = get_latest_analyzed(selected, asset_mode=asset_mode, sort_by=sort_by, sort_dir=sort_dir)
    return {"timestamp": ts, "data": rows}


@app.post("/api/refresh")
def manual_refresh():
    update_all_data()
    return {"status": "ok"}
