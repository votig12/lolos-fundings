import os
import json
import psycopg2
from psycopg2.extras import RealDictCursor
import hmac
import hashlib
import secrets
import threading
import requests
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from typing import Optional
from fastapi import FastAPI, Query, Response, Cookie, Depends, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from apscheduler.schedulers.background import BackgroundScheduler

app = FastAPI()
DATABASE_URL = os.getenv("DATABASE_URL")

def get_db():
    return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
MIN_MCAP_USD = 80_000_000
MAX_PAIRS_PER_COIN = 2
MIN_PAIR_OI_USD = 2_000_000
ALL_VENUES = [
    "Bybit", "Binance", "Gate.io", "Hyperliquid", "Bitget",
    "WhiteBIT", "XT.com", "OKX", "Aster", "Lighter", "Extended", "Variational",
]
VENUE_GROUPS = {
    "Bybit": "CEX",
    "Binance": "CEX",
    "Gate.io": "CEX",
    "Bitget": "CEX",
    "WhiteBIT": "CEX",
    "XT.com": "CEX",
    "OKX": "CEX",
    "Hyperliquid": "DEX",
    "Aster": "DEX",
    "Lighter": "DEX",
    "Extended": "DEX",
    "Variational": "DEX",
}

CEX_VENUES = [v for v in ALL_VENUES if VENUE_GROUPS.get(v) == "CEX"]
DEX_VENUES = [v for v in ALL_VENUES if VENUE_GROUPS.get(v) == "DEX"]
BITGET_FUNDING_HOURS = {
    # Nur Ausnahmen eintragen, z. B.:
    # "COINX": 4,
}
BYBIT_FUNDING_HOURS = {
    # Nur Ausnahmen eintragen, z. B.:
    # "COINX": 4,
}
OKX_FUNDING_HOURS = {
    # Nur Ausnahmen eintragen, z. B.:
    # "COINX": 4,
}

STOCK_TICKERS = {
    "AAPL", "MSFT", "NVDA", "GOOGL", "GOOG", "AMZN", "META", "TSLA", "AVGO", "ORCL",
    "AMD", "INTC", "QCOM", "ARM", "MU", "SMCI", "TSM", "ASML", "NFLX", "DIS",
    "COIN", "MSTR", "HOOD", "PLTR", "CRM", "UBER", "ABNB", "SHOP", "SQ", "PYPL",
    "JPM", "GS", "BAC", "V", "MA", "BRK", "WMT", "COST", "KO", "PEP", "MCD", "NKE",
    "XOM", "CVX", "BA", "LMT", "CAT", "GE", "F", "GM", "RIVN", "LCID", "NIO",
    "GME", "AMC", "RDDT", "SNOW", "CRWD", "PANW", "NOW", "ADBE", "IBM", "CSCO",
    "LLY", "NVO", "UNH", "JNJ", "PFE", "MRNA",
    "SPY", "QQQ", "SPX", "SPX500", "NDX", "NAS100", "DJI", "US30", "IWM", "RUT", "VIX", "MAG7"
}


class RunningTradeIn(BaseModel):
    coin: str
    long_venue: str
    short_venue: str
    long_coins: Optional[float] = 0.0
    short_coins: Optional[float] = 0.0


class RunningPositionUpdate(BaseModel):
    coin: str
    long_venue: str
    short_venue: str
    long_coins: float
    short_coins: float


def init_db():
    conn = get_db()
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS snapshots (
            id SERIAL PRIMARY KEY,
            timestamp TEXT,
            coin TEXT,
            oi_usd DOUBLE PRECISION,
            spread_apr DOUBLE PRECISION,
            long_venue TEXT,
            long_apr DOUBLE PRECISION,
            short_venue TEXT,
            short_apr DOUBLE PRECISION,
            venue_rates TEXT,
            asset_type TEXT
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS running_trades (
            id SERIAL PRIMARY KEY,
            coin TEXT NOT NULL,
            long_venue TEXT NOT NULL,
            short_venue TEXT NOT NULL,
            long_coins DOUBLE PRECISION DEFAULT 0.0,
            short_coins DOUBLE PRECISION DEFAULT 0.0,
            created_at TEXT,
            UNIQUE(coin, long_venue, short_venue)
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS closed_trades (
            id SERIAL PRIMARY KEY,
            coin TEXT NOT NULL,
            long_venue TEXT NOT NULL,
            short_venue TEXT NOT NULL,
            coins_per_leg DOUBLE PRECISION DEFAULT 0.0,
            total_coins DOUBLE PRECISION DEFAULT 0.0,
            total_usd DOUBLE PRECISION DEFAULT 0.0,
            started_at TEXT,
            stopped_at TEXT,
            duration_str TEXT,
            last_net_apr DOUBLE PRECISION,
            last_24h_usd DOUBLE PRECISION,
            est_earned_usd DOUBLE PRECISION,
            created_at TEXT
        )
    """)
    c.execute("ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS venue_rates TEXT")
    c.execute("ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS asset_type TEXT DEFAULT 'crypto'")

    c.execute("ALTER TABLE running_trades ADD COLUMN IF NOT EXISTS long_coins DOUBLE PRECISION DEFAULT 0.0")
    c.execute("ALTER TABLE running_trades ADD COLUMN IF NOT EXISTS short_coins DOUBLE PRECISION DEFAULT 0.0")
    c.execute("ALTER TABLE running_trades ADD COLUMN IF NOT EXISTS user_id INTEGER")

    c.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            email TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            user_id INTEGER NOT NULL,
            expires_at TEXT NOT NULL,
            FOREIGN KEY (user_id) REFERENCES users (id)
        )
    """)

    conn.commit()
    c.close()
    conn.close()
    SESSION_COOKIE = "lolos_session"
SESSION_DAYS = 14


def _db_conn():
    return get_db()

def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100_000)
    return f"{salt}${dk.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        salt, hex_hash = stored.split("$", 1)
    except ValueError:
        return False
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100_000)
    return hmac.compare_digest(dk.hex(), hex_hash)


class AuthRequest(BaseModel):
    email: str
    password: str
SESSION_COOKIE = "lolos_session"
SESSION_DAYS = 14

def get_current_user(session_token: Optional[str] = Cookie(default=None, alias=SESSION_COOKIE)) -> dict:
    if not session_token:
        raise HTTPException(status_code=401, detail="Nicht eingeloggt")
    now_iso = datetime.now(timezone.utc).isoformat()
    conn = get_db()
    c = conn.cursor()
    try:
        c.execute(
            """
            SELECT u.id, u.email
            FROM sessions s
            JOIN users u ON u.id = s.user_id
            WHERE s.token = %s AND s.expires_at > %s
            """,
            (session_token, now_iso),
        )
        row = c.fetchone()
    finally:
        c.close()
        conn.close()
    if not row:
        raise HTTPException(status_code=401, detail="Session abgelaufen oder ungültig")
    return {"id": row["id"], "email": row["email"]}


@app.post("/api/auth/register")
def auth_register(payload: AuthRequest, response: Response):
    email = payload.email.strip().lower()
    if "@" not in email or len(payload.password) < 6:
        raise HTTPException(status_code=400, detail="Gültige E-Mail und Passwort (min. 6 Zeichen) nötig")

    now = datetime.now(timezone.utc)
    conn = get_db()
    c = conn.cursor()
    try:
        c.execute("SELECT id FROM users WHERE email = %s", (email,))
        exists = c.fetchone()
        if exists:
            raise HTTPException(status_code=409, detail="E-Mail ist bereits registriert")
        c.execute(
            "INSERT INTO users (email, password_hash, created_at) VALUES (%s, %s, %s) RETURNING id",
            (email, hash_password(payload.password), now.isoformat()),
        )
        user_id = c.fetchone()["id"]
        token = secrets.token_urlsafe(32)
        expires = (now + timedelta(days=SESSION_DAYS)).isoformat()
        c.execute(
            "INSERT INTO sessions (token, user_id, expires_at) VALUES (%s, %s, %s)",
            (token, user_id, expires),
        )
        conn.commit()
    finally:
        c.close()
        conn.close()

    response.set_cookie(
        key=SESSION_COOKIE,
        value=token,
        httponly=True,
        samesite="lax",
        max_age=SESSION_DAYS * 86400,
        path="/",
    )
    return {"id": user_id, "email": email}


@app.post("/api/auth/login")
def auth_login(payload: AuthRequest, response: Response):
    email = payload.email.strip().lower()
    conn = get_db()
    c = conn.cursor()
    try:
        c.execute(
            "SELECT id, email, password_hash FROM users WHERE email = %s",
            (email,),
        )
        user = c.fetchone()
        if not user or not verify_password(payload.password, user["password_hash"]):
            raise HTTPException(status_code=401, detail="E-Mail oder Passwort falsch")

        now = datetime.now(timezone.utc)
        token = secrets.token_urlsafe(32)
        expires = (now + timedelta(days=SESSION_DAYS)).isoformat()
        c.execute(
            "INSERT INTO sessions (token, user_id, expires_at) VALUES (%s, %s, %s)",
            (token, user["id"], expires),
        )
        conn.commit()
    finally:
        c.close()
        conn.close()

    response.set_cookie(
        key=SESSION_COOKIE,
        value=token,
        httponly=True,
        samesite="lax",
        max_age=SESSION_DAYS * 86400,
        path="/",
    )
    return {"id": user["id"], "email": user["email"]}


@app.post("/api/auth/logout")
def auth_logout(response: Response, session_token: Optional[str] = Cookie(default=None, alias=SESSION_COOKIE)):
    if session_token:
        conn = _db_conn()
        try:
            conn.execute("DELETE FROM sessions WHERE token = %s", (session_token,))
            conn.commit()
        finally:
            conn.close()
    response.delete_cookie(key=SESSION_COOKIE, path="/")
    return {"ok": True}


@app.get("/api/auth/me")
def auth_me(user: dict = Depends(get_current_user)):
    return user


def clean_symbol(sym):
    s = sym.upper()
    for suffix in ["-PERP", "_PERP", "-USD", "_USD", "-USDT", "_USDT", "USDT", "USDC", "-USDC", "_USDC"]:
        if s.endswith(suffix):
            s = s[:-len(suffix)]
    if s.startswith("1000"):
        s = s[4:]
    return s


def fetch_bybit():
    data = {}
    intervals = {}
    try:
        r_int = requests.get(
            "https://api.bybit.com/v5/market/instruments-info?category=linear",
            headers=HEADERS,
            timeout=12,
        ).json()
        for item in r_int.get("result", {}).get("list", []):
            sym_i = item.get("symbol", "")
            val = item.get("fundingInterval")
            if sym_i and val:
                intervals[sym_i] = int(val) // 60
    except Exception as e:
        print("Bybit Interval Warning:", e)

    try:
        r = requests.get(
            "https://api.bybit.com/v5/market/tickers?category=linear",
            headers=HEADERS,
            timeout=12,
        ).json()
        for item in r.get("result", {}).get("list", []):
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                coin = clean_symbol(sym)
                fr = float(item.get("fundingRate") or 0)
                oi = float(item.get("openInterestValue") or 0)
                price = float(item.get("lastPrice") or item.get("markPrice") or 0)
                hours = BYBIT_FUNDING_HOURS.get(coin) or intervals.get(sym, 8)
                apr = fr * (24 / hours) * 365 * 100
                data[coin] = {"apr": apr, "oi": oi, "price": price}
    except Exception as e:
        print("Bybit Error:", e)
    return data


def fetch_binance():
    data = {}
    try:
        intervals = {}
        try:
            fi = requests.get("https://fapi.binance.com/fapi/v1/fundingInfo", headers=HEADERS, timeout=10).json()
            if isinstance(fi, list):
                for x in fi:
                    intervals[x.get("symbol")] = int(x.get("fundingIntervalHours", 8))
        except Exception:
            pass

        r = requests.get("https://fapi.binance.com/fapi/v1/premiumIndex", headers=HEADERS, timeout=12).json()
        if not isinstance(r, list):
            print("Binance unerwartete Antwort:", r)
            return data

        for item in r:
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                coin = clean_symbol(sym)
                fr = float(item.get("lastFundingRate") or 0)
                hrs = max(int(intervals.get(sym, 8) or 8), 1)
                apr = fr * (24 / hrs) * 365 * 100
                price = float(item.get("markPrice") or 0)
                data[coin] = {"apr": apr, "oi": 0, "price": price}
    except Exception as e:
        print("Binance Error:", e)
    return data


def fetch_gateio():
    data = {}
    try:
        contracts_meta = {}
        try:
            c_res = requests.get("https://api.gateio.ws/api/v4/futures/usdt/contracts", headers=HEADERS, timeout=12).json()
            if isinstance(c_res, list):
                for c in c_res:
                    name = c.get("name", "")
                    contracts_meta[name] = {
                        "quanto": float(c.get("quanto_multiplier") or 1),
                        "interval": int(c.get("funding_interval") or 28800)
                    }
        except Exception:
            pass

        r = requests.get("https://api.gateio.ws/api/v4/futures/usdt/tickers", headers=HEADERS, timeout=12).json()
        if isinstance(r, list):
            for item in r:
                sym = item.get("contract", "")
                if sym.endswith("_USDT"):
                    coin = clean_symbol(sym)
                    fr = float(item.get("funding_rate") or 0)
                    total_size = float(item.get("total_size") or 0)
                    mark_px = float(item.get("mark_price") or item.get("last") or 0)
                    meta = contracts_meta.get(sym, {"quanto": 1.0, "interval": 28800})
                    hrs = max(meta["interval"] / 3600.0, 1.0)
                    apr = fr * (24.0 / hrs) * 365 * 100
                    oi_usd = total_size * meta["quanto"] * mark_px
                    data[coin] = {"apr": apr, "oi": oi_usd, "price": mark_px}
    except Exception as e:
        print("Gate.io Error:", e)
    return data


def fetch_hyperliquid():
    data = {}
    try:
        r = requests.post("https://api.hyperliquid.xyz/info", json={"type": "metaAndAssetCtxs"}, headers=HEADERS, timeout=12).json()
        for meta, ctx in zip(r[0]["universe"], r[1]):
            coin = clean_symbol(meta["name"])
            fr_1h = float(ctx.get("funding") or 0)
            oi_coins = float(ctx.get("openInterest") or 0)
            mark_px = float(ctx.get("markPx") or 0)
            data[coin] = {"apr": fr_1h * 24 * 365 * 100, "oi": oi_coins * mark_px, "price": mark_px}
    except Exception as e:
        print("Hyperliquid Error:", e)
    return data


def fetch_bitget():
    data = {}
    intervals = {}
    try:
        r_int = requests.get(
            "https://api.bitget.com/api/v2/mix/market/current-fund-rate?productType=USDT-FUTURES",
            headers=HEADERS,
            timeout=12,
        ).json()
        for item in r_int.get("data", []):
            sym_i = item.get("symbol", "")
            val = item.get("fundingRateInterval")
            if sym_i and val:
                intervals[sym_i] = int(val)
    except Exception as e:
        print("Bitget Interval Warning:", e)

    try:
        r = requests.get(
            "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES",
            headers=HEADERS,
            timeout=12,
        ).json()
        for item in r.get("data", []):
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                coin = clean_symbol(sym)
                fr = float(item.get("fundingRate") or 0)
                oi_coins = float(item.get("holdingAmount") or 0)
                price = float(item.get("lastPr") or 0)
                hours = BITGET_FUNDING_HOURS.get(coin) or intervals.get(sym, 8)
                apr = fr * (24 / hours) * 365 * 100
                data[coin] = {"apr": apr, "oi": oi_coins * price, "price": price}
    except Exception as e:
        print("Bitget Error:", e)
    return data

def fetch_okx():
    data = {}
    intervals = {}
    try:
        # 1) Alle SWAP-Ticker (Preis) in einem Call
        r_tick = requests.get(
            "https://www.okx.com/api/v5/market/tickers?instType=SWAP",
            headers=HEADERS,
            timeout=12,
        ).json()
        tickers = {}
        for t in r_tick.get("data", []):
            inst_id = t.get("instId", "")
            if inst_id.endswith("-USDT-SWAP"):
                tickers[inst_id] = float(t.get("last") or 0)

        # 2) Open Interest in USD in einem Call
        oi_map = {}
        try:
            r_oi = requests.get(
                "https://www.okx.com/api/v5/public/open-interest?instType=SWAP",
                headers=HEADERS,
                timeout=12,
            ).json()
            for item in r_oi.get("data", []):
                inst_id = item.get("instId", "")
                if inst_id.endswith("-USDT-SWAP"):
                    oi_map[inst_id] = float(item.get("oiUsd") or 0)
        except Exception as e:
            print("OKX OI Warning:", e)

        # 3) Funding-Rates inkl. automatischem Intervall (fundingTime -> nextFundingTime)
        r_fr = requests.get(
            "https://www.okx.com/api/v5/public/funding-rate?instId=ANY",
            headers=HEADERS,
            timeout=12,
        ).json()
        for item in r_fr.get("data", []):
            inst_id = item.get("instId", "")
            if not inst_id.endswith("-USDT-SWAP"):
                continue
            coin = clean_symbol(inst_id.replace("-USDT-SWAP", "USDT"))
            fr = float(item.get("fundingRate") or 0)
            price = tickers.get(inst_id, 0.0)
            oi_usd = oi_map.get(inst_id, 0.0)

            ft = item.get("fundingTime")
            nft = item.get("nextFundingTime")
            if ft and nft:
                diff_h = round((int(nft) - int(ft)) / 3_600_000)
                if diff_h in (1, 2, 4, 8):
                    intervals[inst_id] = diff_h

            hrs = intervals.get(inst_id) or 8
            apr = fr * (24.0 / hrs) * 365 * 100
            data[coin] = {"apr": apr, "oi": oi_usd, "price": price}
    except Exception as e:
        print("OKX Error:", e)
    print("OKX loaded:", len(data))
    print("OKX sample:", list(data.keys())[:15], "BCH:", "BCH" in data, "TRUMP:", "TRUMP" in data)
    return data


def fetch_whitebit():
    data = {}
    try:
        r = requests.get("https://whitebit.com/api/v4/public/futures", headers=HEADERS, timeout=12).json()
        items = r.get("result", []) if isinstance(r, dict) else r
        for item in items:
            if item.get("product_type") == "Perpetual":
                ticker = item.get("ticker_id", "")
                if ticker.endswith("_PERP"):
                    coin = clean_symbol(ticker)
                    fr = float(item.get("funding_rate") or 0)
                    oi_coins = float(item.get("open_interest") or 0)
                    price = float(item.get("last_price") or item.get("index_price") or 0)
                    interval_min = float(item.get("funding_interval_minutes") or 480)
                    hrs = max(interval_min / 60.0, 1.0)
                    apr = fr * (24.0 / hrs) * 365 * 100
                    data[coin] = {"apr": apr, "oi": oi_coins * price, "price": price}
    except Exception as e:
        print("WhiteBIT Error:", e)
    return data


def fetch_xt():
    data = {}
    xt_intervals = {
        "O": 1,
        "BTW": 1,
        # 4h-Coins (bitte bei XT gegenprüfen):
        "SKYAI": 4,
        "HYPE": 4,
        "RIVER": 4,
        "STRK": 4,
        "TAO": 4,
        "PENGU": 4,
        "VIRTUAL": 4,
        "1000BONK": 4,
        "PIEVERSE": 4,
        "ENA": 4,
        "ONDO": 4,
        "XAU": 4,
        "ASTER": 4,
        "XPL": 4,
        "GRAM": 4,
        "CC": 4,
        "SPX": 4,
        "EVAA": 4,
        "XAG": 4,
        "KAS": 4,
        "ORDI": 4,
        "TIA": 4,
        "VVV": 4,
        "POL": 4,
        "RENDER": 4,
        "TRUMP": 4,
        "PUMP": 4,
        "JTO": 4,
        "FARTCOIN": 4,
        "MEGA": 4,
    }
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
                hours = xt_intervals.get(coin.upper(), 8)
                per_day = 24 / hours
                data[coin] = {"apr": fr * per_day * 365 * 100, "oi": oi_contracts * c_size * price, "price": price}
    except Exception as e:
        print("XT Error:", e)
    return data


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
                price = float(item.get("markPrice") or 0)
                data[coin] = {"apr": apr, "oi": 0, "price": price}
    except Exception as e:
        print("Aster Error:", e)
    return data


def fetch_lighter():
    data = {}
    try:
        r = requests.get("https://mainnet.zklighter.elliot.ai/api/v1/funding-rates", headers=HEADERS, timeout=12).json()
        rates_list = r.get("funding_rates", []) if isinstance(r, dict) else r
        for item in rates_list:
            if item.get("exchange", "lighter").lower() == "lighter":
                coin = clean_symbol(item.get("symbol", ""))
                fr_8h = float(item.get("rate") or 0)
                price = float(item.get("mark_price") or item.get("price") or 0)
                data[coin] = {"apr": fr_8h * 3 * 365 * 100, "oi": 0, "price": price}
    except Exception as e:
        print("Lighter Error:", e)
    return data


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
            price = float(stats.get("markPrice") or stats.get("indexPrice") or 0)
            data[coin] = {"apr": fr_1h * 24 * 365 * 100, "oi": oi, "price": price}
    except Exception as e:
        print("Extended Error:", e)
    return data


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
                price = float(item.get("mark_price") or item.get("index_price") or 0)
                data[coin] = {"apr": ann_rate * 100, "oi": oi, "price": price}
    except Exception as e:
        print("Variational Error:", e)
    return data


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


def update_all_data():
    print(f"[{datetime.now()}] Starte 12-Boersen-Scan...")
    fetchers = {
        "Bybit": fetch_bybit,
        "Binance": fetch_binance,
        "Gate.io": fetch_gateio,
        "Hyperliquid": fetch_hyperliquid,
        "Bitget": fetch_bitget,
        "WhiteBIT": fetch_whitebit,
        "XT.com": fetch_xt,
        "Aster": fetch_aster,
        "Lighter": fetch_lighter,
        "Extended": fetch_extended,
        "Variational": fetch_variational,
        "OKX": fetch_okx,
    }

    venues = {}
    with ThreadPoolExecutor(max_workers=12) as executor:
        futures = {name: executor.submit(fn) for name, fn in fetchers.items()}
        cmc_future = executor.submit(fetch_cmc_marketcaps, 500)

        for name, fut in futures.items():
            venues[name] = fut.result()
            print(f"  -> {name}: {len(venues[name])} Coins geladen")

        cmc_mcaps = cmc_future.result()
        print(f"  -> CoinMarketCap: {len(cmc_mcaps)} Symbole geladen")

    all_coins = set()
    for v_data in venues.values():
        all_coins.update(v_data.keys())

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    conn = get_db()
    c = conn.cursor()

    for coin in all_coins:
        if not coin:
            continue

        is_stock = coin in STOCK_TICKERS
        asset_type = "stock" if is_stock else "crypto"

        if not is_stock and cmc_mcaps and cmc_mcaps.get(coin, 0) <= MIN_MCAP_USD:
            continue

        venue_map = {}
        for v_name, v_data in venues.items():
            if coin in v_data:
                venue_map[v_name] = {
                    "apr": v_data[coin]["apr"],
                    "oi": float(v_data[coin].get("oi") or 0.0),
                    "price": float(v_data[coin].get("price") or 0.0)
                }

        if len(venue_map) >= 2:
            short_venue = max(venue_map, key=lambda k: venue_map[k]["apr"])
            long_venue = min(venue_map, key=lambda k: venue_map[k]["apr"])
            spread = venue_map[short_venue]["apr"] - venue_map[long_venue]["apr"]
            pair_oi = venue_map[long_venue]["oi"] + venue_map[short_venue]["oi"]

            c.execute('''
            INSERT INTO snapshots (timestamp, coin, oi_usd, spread_apr, long_venue, long_apr, short_venue, short_apr, venue_rates, asset_type)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ''', (
            now_str,
            coin,
            pair_oi,
            spread,
            long_venue,
            venue_map[long_venue]["apr"],
            short_venue,
            venue_map[short_venue]["apr"],
            json.dumps(venue_map),
            asset_type
        ))

    conn.commit()
    conn.close()
    print("11-Boersen-Scan abgeschlossen.")
def calc_price_diff_pct(long_px: float, short_px: float) -> Optional[float]:
    if long_px > 0 and short_px > 0:
        return round(((short_px - long_px) / long_px) * 100.0, 2)
    return None


def build_top_pairs_for_row(row, active_set, max_pairs=MAX_PAIRS_PER_COIN):
    ts = row["timestamp"]
    coin = row["coin"]
    oi_legacy = row["oi_usd"]
    spread_legacy = row["spread_apr"]
    l_ven_legacy = row["long_venue"]
    l_apr_legacy = row["long_apr"]
    s_ven_legacy = row["short_venue"]
    s_apr_legacy = row["short_apr"]
    venue_rates_json = row["venue_rates"]
    asset_type = row.get("asset_type") or ("stock" if coin in STOCK_TICKERS else "crypto")

    if venue_rates_json:
        try:
            v_map = json.loads(venue_rates_json)
            filtered = {k: v for k, v in v_map.items() if k in active_set}
            if len(filtered) < 2:
                return []

            rates_only = {k: round(float(v["apr"]), 2) for k, v in filtered.items()}
            venue_names = list(filtered.keys())
            pair_candidates = []

            for i in range(len(venue_names)):
                for j in range(i + 1, len(venue_names)):
                    v1, v2 = venue_names[i], venue_names[j]
                    apr1 = float(filtered[v1]["apr"])
                    apr2 = float(filtered[v2]["apr"])
                    oi1 = float(filtered[v1].get("oi", 0))
                    oi2 = float(filtered[v2].get("oi", 0))
                    pair_oi = oi1 + oi2
                    if pair_oi <= MIN_PAIR_OI_USD:
                        continue

                    if apr1 <= apr2:
                        long_v, long_apr = v1, apr1
                        short_v, short_apr = v2, apr2
                    else:
                        long_v, long_apr = v2, apr2
                        short_v, short_apr = v1, apr1

                    long_px = float(filtered[long_v].get("price") or 0.0)
                    short_px = float(filtered[short_v].get("price") or 0.0)
                    spread = short_apr - long_apr

                    pair_candidates.append({
                        "coin": coin,
                        "asset_type": asset_type,
                        "oi": pair_oi,
                        "spread": spread,
                        "long_venue": long_v,
                        "long_apr": long_apr,
                        "short_venue": short_v,
                        "short_apr": short_apr,
                        "long_price": long_px,
                        "short_price": short_px,
                        "price_diff_pct": calc_price_diff_pct(long_px, short_px),
                        "rates": rates_only
                    })

            pair_candidates.sort(key=lambda x: x["spread"], reverse=True)
            return pair_candidates[:max_pairs]
        except Exception:
            pass

    if l_ven_legacy in active_set and s_ven_legacy in active_set and oi_legacy > MIN_PAIR_OI_USD:
        return [{
            "coin": coin,
            "asset_type": asset_type,
            "oi": oi_legacy,
            "spread": spread_legacy,
            "long_venue": l_ven_legacy,
            "long_apr": l_apr_legacy,
            "short_venue": s_ven_legacy,
            "short_apr": s_apr_legacy,
            "long_price": 0.0,
            "short_price": 0.0,
            "price_diff_pct": None,
            "rates": {l_ven_legacy: round(float(l_apr_legacy), 2), s_ven_legacy: round(float(s_apr_legacy), 2)}
        }]
    return []


def extract_specific_pair(row, active_set, target_long, target_short):
    ts = row["timestamp"]
    coin = row["coin"]
    oi_legacy = row["oi_usd"]
    spread_legacy = row["spread_apr"]
    l_ven_legacy = row["long_venue"]
    l_apr_legacy = row["long_apr"]
    s_ven_legacy = row["short_venue"]
    s_apr_legacy = row["short_apr"]
    venue_rates_json = row["venue_rates"]
    asset_type = row.get("asset_type") or ("stock" if coin in STOCK_TICKERS else "crypto")

    if venue_rates_json:
        try:
            v_map = json.loads(venue_rates_json)
            if target_long in v_map and target_short in v_map and target_long in active_set and target_short in active_set:
                long_apr = float(v_map[target_long]["apr"])
                short_apr = float(v_map[target_short]["apr"])
                long_px = float(v_map[target_long].get("price") or 0.0)
                short_px = float(v_map[target_short].get("price") or 0.0)
                pair_oi = float(v_map[target_long].get("oi", 0)) + float(v_map[target_short].get("oi", 0))
                if pair_oi <= MIN_PAIR_OI_USD:
                    return None
                rates_only = {k: round(float(v["apr"]), 2) for k, v in v_map.items() if k in active_set}
                return {
                    "coin": coin,
                    "asset_type": asset_type,
                    "oi": pair_oi,
                    "spread": short_apr - long_apr,
                    "long_venue": target_long,
                    "long_apr": long_apr,
                    "short_venue": target_short,
                    "short_apr": short_apr,
                    "long_price": long_px,
                    "short_price": short_px,
                    "price_diff_pct": calc_price_diff_pct(long_px, short_px),
                    "rates": rates_only
                }
        except Exception:
            pass

    if l_ven_legacy == target_long and s_ven_legacy == target_short and oi_legacy > MIN_PAIR_OI_USD:
        return {
            "coin": coin,
            "asset_type": asset_type,
            "oi": oi_legacy,
            "spread": spread_legacy,
            "long_venue": l_ven_legacy,
            "long_apr": l_apr_legacy,
            "short_venue": s_ven_legacy,
            "short_apr": s_apr_legacy,
            "long_price": 0.0,
            "short_price": 0.0,
            "price_diff_pct": None,
            "rates": {l_ven_legacy: round(float(l_apr_legacy), 2), s_ven_legacy: round(float(s_apr_legacy), 2)}
        }
    return None


def venue_apr_range(hist_list, venue_name):
    vals = [
        float(h["rates"][venue_name])
        for h in hist_list
        if venue_name in h.get("rates", {})
    ]
    if len(vals) < 2:
        return None
    return max(vals) - min(vals)

import json
import time
import urllib.request

_MCAP_CACHE = {"ts": 0.0, "by_symbol": {}}
_MCAP_TTL_SEC = 600
def get_market_caps_by_symbol():
    now = time.time()
    if _MCAP_CACHE["by_symbol"] and (now - _MCAP_CACHE["ts"]) < _MCAP_TTL_SEC:
        return _MCAP_CACHE["by_symbol"]

    api_key = os.getenv("CMC_API_KEY", "").strip()
    mapping = {}

    try:
        if api_key:
            url = "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest?start=1&limit=250&convert=USD"
            headers = {
                "Accept": "application/json",
                "X-CMC_PRO_API_KEY": api_key,
                "User-Agent": "Mozilla/5.0",
            }
        else:
            url = "https://pro-api.coinmarketcap.com/public-api/v3/cryptocurrency/listings/latest?start=1&limit=250&convert=USD"
            headers = {
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0",
            }

        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))

        items = payload.get("data") if isinstance(payload, dict) else payload
        for it in items or []:
            if not isinstance(it, dict):
                continue
            sym = str(it.get("symbol") or "").upper().strip()
            raw_quote = it.get("quote")
            quote_usd = {}

            if isinstance(raw_quote, dict):
                q_val = raw_quote.get("USD")
                if not isinstance(q_val, dict):
                    q_val = next((v for v in raw_quote.values() if isinstance(v, dict)), {})
                if isinstance(q_val, dict):
                    quote_usd = q_val
            elif isinstance(raw_quote, list):
                for entry in raw_quote:
                    if isinstance(entry, dict):
                        if isinstance(entry.get("USD"), dict):
                            quote_usd = entry["USD"]
                            break
                        if str(entry.get("symbol") or "").upper() == "USD":
                            quote_usd = entry
                            break

            mcap = quote_usd.get("market_cap") if isinstance(quote_usd, dict) else None
            if sym and mcap:
                if sym not in mapping or float(mcap) > float(mapping[sym]):
                    mapping[sym] = float(mcap)

        if mapping:
            _MCAP_CACHE["by_symbol"] = mapping
            _MCAP_CACHE["ts"] = now
            print(f"[MCAP OK] geladen: {len(mapping)} Symbole")
        else:
            print("[MCAP EMPTY] mapping ist leer")
    except Exception as e:
        if _MCAP_CACHE["by_symbol"]:
            _MCAP_CACHE["ts"] = now - _MCAP_TTL_SEC + 300
        else:
            _MCAP_CACHE["ts"] = 0.0
        print("[MCAP ERR]", repr(e))

    return _MCAP_CACHE["by_symbol"]
def _resolve_mcap(mcap_map, coin):
    if not mcap_map or not coin:
        return None
    s = str(coin).upper().strip()
    if s in mcap_map:
        return mcap_map[s]
    for suffix in ("USDT", "USDC", "USD", "-PERP", "_PERP"):
        if s.endswith(suffix) and len(s) > len(suffix):
            base = s[: -len(suffix)]
            if base in mcap_map:
                return mcap_map[base]
    for prefix in ("1000000", "100000", "10000", "1000", "1M", "K"):
        if s.startswith(prefix) and len(s) > len(prefix):
            base = s[len(prefix) :]
            if base in mcap_map:
                return mcap_map[base]
    return None

def get_latest_analyzed(selected_venues, sort_by="spread", sort_dir="desc", asset_filter="crypto"):
    active_set = set(selected_venues)
    if len(active_set) < 2:
        return [], "Bitte mindestens 2 Boersen aktivieren"

    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT timestamp FROM snapshots ORDER BY id DESC LIMIT 1")
    row = c.fetchone()
    if not row:
        c.close()
        conn.close()
        return [], "Noch keine Daten"

    latest_ts = row["timestamp"]
    c.execute("SELECT * FROM snapshots WHERE timestamp = %s", (latest_ts,))
    latest_rows = c.fetchall()

    candidates = []
    seen_coins = set()
    mcap_map = get_market_caps_by_symbol()
    for r in latest_rows:
        coin = r["coin"]
        mcap = mcap_map.get(coin)
        if mcap is None or float(mcap) < 50_000_000:
            continue
        if coin in seen_coins:
            continue
        top_pairs = build_top_pairs_for_row(r, active_set, max_pairs=MAX_PAIRS_PER_COIN)
        if not top_pairs:
            continue
        if asset_filter == "crypto" and top_pairs[0]["asset_type"] != "crypto":
            continue
        seen_coins.add(coin)
        candidates.extend(top_pairs)

    reverse = (sort_dir != "asc")
    if sort_by == "oi":
        candidates.sort(key=lambda x: x["oi"], reverse=reverse)
    elif sort_by == "coin":
        candidates.sort(key=lambda x: (x["coin"], -x["spread"]), reverse=reverse)
    elif sort_by in ALL_VENUES:
        with_val = [x for x in candidates if sort_by in x["rates"]]
        without_val = [x for x in candidates if sort_by not in x["rates"]]
        with_val.sort(key=lambda x: x["rates"][sort_by], reverse=reverse)
        candidates = with_val + without_val
    else:
        candidates.sort(key=lambda x: x["spread"], reverse=reverse)

    top_200 = candidates[:200]

    results = []
    for item in top_200:
        coin = item["coin"]
        l_ven = item["long_venue"]
        s_ven = item["short_venue"]
        spread = item["spread"]

        c.execute("SELECT * FROM snapshots WHERE coin = %s ORDER BY id DESC LIMIT 60", (coin,))
        raw_hist = c.fetchall()

        valid_hist = []
        for h_row in raw_hist:
            ev = extract_specific_pair(h_row, active_set, l_ven, s_ven)
            if ev:
                valid_hist.append(ev)
            if len(valid_hist) == 12:
                break

        long_swing = venue_apr_range(valid_hist, l_ven)
        short_swing = venue_apr_range(valid_hist, s_ven)
        swings = [x for x in (long_swing, short_swing) if x is not None]
        max_swing = max(swings) if swings else 0.0

        sign_flip = False
        for v_name in (l_ven, s_ven):
            vals = [
                float(h["rates"][v_name])
                for h in valid_hist
                if v_name in h.get("rates", {}) and float(h["rates"][v_name]) != 0
            ]
            if any(x > 0 for x in vals) and any(x < 0 for x in vals):
                sign_flip = True
                break

        if len(valid_hist) < 2:
            status = "NEU (Beobachten)"
        elif len(valid_hist) < 12:
            n = len(valid_hist)
            if sign_flip:
                status = f"AUFBAU ({n}/12 · +/- Wechsel)"
            elif max_swing <= 30:
                status = f"AUFBAU ({n}/12 · bisher stabil)"
            else:
                status = f"AUFBAU ({n}/12 · Spanne {max_swing:.0f}%)"
        elif not sign_flip and max_swing <= 30 and spread > 25:
            status = "STABIL"
        elif sign_flip:
            status = "UNRUHIG (+/- Wechsel)"
        else:
            status = f"UNRUHIG (APR-Spanne {max_swing:.0f}%)"

        item["status"] = status
        item["market_cap"] = _resolve_mcap(mcap_map, coin)
        results.append(item)

    c.close()
    conn.close()
    return results, latest_ts

def evaluate_running_trades():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT id, coin, long_venue, short_venue, long_coins, short_coins, created_at FROM running_trades ORDER BY id DESC")
    trades = c.fetchall()

    if not trades:
        c.close()
        conn.close()
        return []

    c.execute("SELECT timestamp FROM snapshots ORDER BY id DESC LIMIT 1")
    ts_row = c.fetchone()
    latest_by_coin = {}
    if ts_row:
        c.execute("SELECT coin, venue_rates, long_venue, long_apr, short_venue, short_apr FROM snapshots WHERE timestamp = %s", (ts_row["timestamp"],))
        for r in c.fetchall():
            latest_by_coin[r["coin"]] = r
    c.close()
    conn.close()

    evaluated = []
    for t in trades:
        t_id = t["id"]
        coin = t["coin"]
        long_v = t["long_venue"]
        short_v = t["short_venue"]
        l_qty = float(t["long_coins"] or 0.0)
        s_qty = float(t["short_coins"] or 0.0)
        created_at = t["created_at"]
        snap = latest_by_coin.get(coin)
        long_apr = None
        short_apr = None
        coin_price = 0.0

        if snap:
            v_json = snap["venue_rates"]
            l_leg = snap["long_venue"]
            l_apr_leg = snap["long_apr"]
            s_leg = snap["short_venue"]
            s_apr_leg = snap["short_apr"]
            if v_json:
                try:
                    v_map = json.loads(v_json)
                    if long_v in v_map:
                        long_apr = float(v_map[long_v]["apr"])
                        if float(v_map[long_v].get("price") or 0) > 0:
                            coin_price = float(v_map[long_v]["price"])
                    if short_v in v_map:
                        short_apr = float(v_map[short_v]["apr"])
                        if coin_price <= 0 and float(v_map[short_v].get("price") or 0) > 0:
                            coin_price = float(v_map[short_v]["price"])
                    if coin_price <= 0:
                        for info in v_map.values():
                            if float(info.get("price") or 0) > 0:
                                coin_price = float(info["price"])
                                break
                except Exception:
                    pass
            if long_apr is None and l_leg == long_v:
                long_apr = float(l_apr_leg)
            if short_apr is None and s_leg == short_v:
                short_apr = float(s_apr_leg)

        long_usd = l_qty * coin_price
        short_usd = s_qty * coin_price
        total_coins = l_qty + s_qty
        total_usd = long_usd + short_usd

        if long_apr is None or short_apr is None:
            evaluated.append({
                "id": t_id,
                "coin": coin,
                "long_venue": long_v,
                "short_venue": short_v,
                "long_coins": round(l_qty, 4),
                "short_coins": round(s_qty, 4),
                "total_coins": round(total_coins, 4),
                "coin_price": round(coin_price, 6),
                "long_usd": round(long_usd, 2),
                "short_usd": round(short_usd, 2),
                "total_usd": round(total_usd, 2),
                "long_apr": long_apr,
                "short_apr": short_apr,
                "net_apr": None,
                "pnl_8h_usd": None,
                "pnl_24h_usd": None,
                "long_24h_usd": None,
                "short_24h_usd": None,
                "health": "yellow",
                "health_label": "KEINE LIVE-DATEN",
                "created_at": created_at
            })
            continue

        long_24h_usd = long_usd * ((-long_apr / 100.0) / 365.0)
        short_24h_usd = short_usd * ((short_apr / 100.0) / 365.0)
        pnl_24h_usd = long_24h_usd + short_24h_usd
        pnl_8h_usd = pnl_24h_usd / 3.0

        if total_usd > 0:
            net_apr = round((pnl_24h_usd * 365.0 / total_usd) * 100.0, 2)
        else:
            net_apr = round(short_apr - long_apr, 2)

        if net_apr < 0:
            health = "red"
            health_label = f"IM MINUS ({net_apr:.1f}% APR)"
        elif net_apr <= 5.0:
            health = "yellow"
            health_label = f"GLEICHSTAND / KNAPP ({net_apr:+.1f}% APR)"
        else:
            health = "green"
            health_label = f"IM PLUS ({net_apr:+.1f}% APR)"

        evaluated.append({
            "id": t_id,
            "coin": coin,
            "long_venue": long_v,
            "short_venue": short_v,
            "long_coins": round(l_qty, 4),
            "short_coins": round(s_qty, 4),
            "total_coins": round(total_coins, 4),
            "coin_price": round(coin_price, 6),
            "long_usd": round(long_usd, 2),
            "short_usd": round(short_usd, 2),
            "total_usd": round(total_usd, 2),
            "long_apr": round(long_apr, 2),
            "short_apr": round(short_apr, 2),
            "net_apr": net_apr,
            "pnl_8h_usd": round(pnl_8h_usd, 2),
            "pnl_24h_usd": round(pnl_24h_usd, 2),
            "long_24h_usd": round(long_24h_usd, 2),
            "short_24h_usd": round(short_24h_usd, 2),
            "health": health,
            "health_label": health_label,
            "created_at": created_at
        })

    conn.close()
    return evaluated


def format_duration(seconds: float) -> str:
    total_mins = max(int(seconds // 60), 0)
    days = total_mins // (60 * 24)
    hours = (total_mins % (60 * 24)) // 60
    mins = total_mins % 60
    if days > 0:
        return f"{days}d {hours}h"
    if hours > 0:
        return f"{hours}h {mins}m"
    return f"{mins}m"


def parse_utc_timestamp(ts_str: Optional[str]) -> Optional[datetime]:
    if not ts_str:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S UTC", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(ts_str.strip(), fmt)
            return dt.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00").strip())
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def get_closed_trades(limit: int = 30):
    conn = get_db()
    c = conn.cursor()
    c.execute('''
        SELECT id, coin, long_venue, short_venue, coins_per_leg, total_coins, total_usd,
               started_at, stopped_at, duration_str, last_net_apr, last_24h_usd, est_earned_usd, created_at
        FROM closed_trades
        ORDER BY id DESC
        LIMIT %s
    ''', (limit,))
    rows = c.fetchall()
    c.close()
    conn.close()

    return [
        {
            "id": r["id"],
            "coin": r["coin"],
            "long_venue": r["long_venue"],
            "short_venue": r["short_venue"],
            "coins_per_leg": r["coins_per_leg"],
            "total_coins": r["total_coins"],
            "total_usd": r["total_usd"],
            "started_at": r["started_at"],
            "stopped_at": r["stopped_at"],
            "duration_str": r["duration_str"],
            "last_net_apr": r["last_net_apr"],
            "last_24h_usd": r["last_24h_usd"],
            "est_earned_usd": r["est_earned_usd"],
            "created_at": r["created_at"],
        }
        for r in rows
    ]


@app.get("/", response_class=HTMLResponse)
def read_index():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()


@app.get("/api/data")
def get_data(
    venues: str = Query(default=",".join(ALL_VENUES)),
    sort: str = Query(default="spread"),
    dir: str = Query(default="desc"),
    assets: str = Query(default="crypto")
):
    selected = [v.strip() for v in venues.split(",") if v.strip() in ALL_VENUES]
    data, ts = get_latest_analyzed(selected, sort_by=sort, sort_dir=dir, asset_filter=assets)
    running = evaluate_running_trades()
    closed = get_closed_trades(30)
    return {
    "timestamp": ts,
    "data": data,
    "running": running,
    "closed_trades": closed,
    "venue_groups": VENUE_GROUPS,
}


@app.post("/api/refresh")
def refresh_data():
    update_all_data()
    return {"status": "ok"}


@app.get("/api/running")
def list_running(user: dict = Depends(get_current_user)):
    return {
        "running": evaluate_running_trades(),
        "closed_trades": get_closed_trades(30),
    }


@app.post("/api/running")
def add_running(trade: RunningTradeIn, user: dict = Depends(get_current_user)):
    coin = trade.coin.strip().upper()
    l_qty = max(float(trade.long_coins or 0.0), 0.0)
    s_qty = max(float(trade.short_coins or 0.0), 0.0)
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    conn = get_db()
    c = conn.cursor()
    c.execute(
        "SELECT id, long_coins, short_coins FROM running_trades WHERE user_id = %s AND coin = %s AND long_venue = %s AND short_venue = %s",
        (user["id"], coin, trade.long_venue, trade.short_venue)
    )
    existing = c.fetchone()
    if existing:
        new_l = l_qty if l_qty > 0 else float(existing["long_coins"] or 0.0)
        new_s = s_qty if s_qty > 0 else float(existing["short_coins"] or 0.0)
        c.execute(
            "UPDATE running_trades SET long_coins = %s, short_coins = %s WHERE id = %s",
            (new_l, new_s, existing["id"])
        )
    else:
        c.execute('''
            INSERT INTO running_trades (coin, long_venue, short_venue, long_coins, short_coins, created_at, user_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        ''', (coin, trade.long_venue, trade.short_venue, l_qty, s_qty, now_str, user["id"]))
    conn.commit()
    c.close()
    conn.close()
    return {"status": "ok", "running": evaluate_running_trades()}


@app.put("/api/running/position")
def update_running_position(pos: RunningPositionUpdate, user: dict = Depends(get_current_user)):
    coin = pos.coin.strip().upper()
    l_qty = max(float(pos.long_coins or 0.0), 0.0)
    s_qty = max(float(pos.short_coins or 0.0), 0.0)

    conn = get_db()
    c = conn.cursor()
    c.execute('''
        UPDATE running_trades
        SET long_coins = %s, short_coins = %s
        WHERE user_id = %s AND coin = %s AND long_venue = %s AND short_venue = %s
    ''', (l_qty, s_qty, user["id"], coin, pos.long_venue, pos.short_venue))
    conn.commit()
    c.close()
    conn.close()
    return {"status": "ok", "running": evaluate_running_trades()}

@app.delete("/api/running")
def delete_running(coin: str, long_venue: str, short_venue: str, user: dict = Depends(get_current_user)):
    target_coin = coin.strip().upper()
    now_dt = datetime.now(timezone.utc)
    now_str = now_dt.strftime("%Y-%m-%d %H:%M:%S UTC")

    live_trades = evaluate_running_trades()
    matched = next(
        (t for t in live_trades if t["coin"] == target_coin and t["long_venue"] == long_venue and t["short_venue"] == short_venue),
        None
    )

    conn = get_db()
    c = conn.cursor()
    c.execute(
        "SELECT long_coins, short_coins, created_at FROM running_trades WHERE user_id = %s AND coin = %s AND long_venue = %s AND short_venue = %s",
        (user["id"], target_coin, long_venue, short_venue)
    )
    rt_row = c.fetchone()

    c.execute(
    "DELETE FROM running_trades WHERE user_id = %s AND coin = %s AND long_venue = %s AND short_venue = %s",
    (user["id"], target_coin, long_venue, short_venue),
        )

    if rt_row:
        if isinstance(rt_row, dict):
            l_qty = float(rt_row.get("long_coins") or 0.0)
            s_qty = float(rt_row.get("short_coins") or 0.0)
            started_str = rt_row.get("created_at") or now_str
        else:
            try:
                l_qty = float(rt_row[0] or 0.0)
                s_qty = float(rt_row[1] or 0.0)
                started_str = rt_row[2] or now_str
            except (KeyError, IndexError, TypeError):
                l_qty = 0.0
                s_qty = 0.0
                started_str = now_str
        started_dt = parse_utc_timestamp(started_str)
        elapsed_sec = max((now_dt - started_dt).total_seconds(), 0.0) if started_dt else 0.0
        duration_str = format_duration(elapsed_sec)

        total_usd = float(matched.get("total_usd") or 0.0) if matched else 0.0
        last_net_apr = matched.get("net_apr") if matched else None
        last_24h_usd = matched.get("pnl_24h_usd") if matched else None

    est_earned_usd = None
    if last_24h_usd is not None:
        est_earned_usd = round(float(last_24h_usd) * (elapsed_sec / 86400.0), 2)
    coins_per_leg = round((l_qty + s_qty) / 2.0, 4) if (l_qty or s_qty) else 0.0
    total_coins = round(l_qty + s_qty, 4)

    c.execute('''
    INSERT INTO closed_trades (
        coin, long_venue, short_venue, coins_per_leg, total_coins, total_usd,
        started_at, stopped_at, duration_str, last_net_apr, last_24h_usd, est_earned_usd, created_at
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
''', (
    target_coin,
    long_venue,
    short_venue,
    round(coins_per_leg, 4),
    round(total_coins, 4),
    round(total_usd, 2),
    started_str,
    now_str,
    duration_str,
    last_net_apr,
    last_24h_usd,
    est_earned_usd,
    now_str,
))

    conn.commit()
    conn.close()
    return {
            "status": "ok",
            "running": evaluate_running_trades(),
            "closed_trades": get_closed_trades(30),
        }

@app.delete("/api/closed-trades/{trade_id}")
def delete_closed_trade(trade_id: int, user: dict = Depends(get_current_user)):
    conn = get_db()
    c = conn.cursor()
    c.execute("DELETE FROM closed_trades WHERE id = %s", (trade_id,))
    conn.commit()
    c.close()
    conn.close()
    return {"status": "ok", "closed_trades": get_closed_trades(30)}


@app.api_route("/ping", methods=["GET", "HEAD"])
def ping():
    return Response(content="pong", media_type="text/plain")


init_db()
threading.Thread(target=update_all_data, daemon=True).start()

scheduler = BackgroundScheduler(timezone="UTC")
scheduler.add_job(update_all_data, "interval", hours=1)
scheduler.start()
