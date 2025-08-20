import os, time, json, requests, psycopg2
from typing import Dict, Any, List, Tuple, Optional
from psycopg2.extras import execute_batch

API_URL = "https://www.alphavantage.co/query"

def _env(name: str, default: Optional[str] = None) -> str:
    v = os.getenv(name, default)
    if v is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return v

def get_conn():
    return psycopg2.connect(
        host=_env("POSTGRES_HOST", "db"),
        port=_env("POSTGRES_PORT", "5432"),
        user=_env("POSTGRES_USER", "airflow"),
        password=_env("POSTGRES_PASSWORD", "airflow"),
        dbname=_env("STOCKS_DB", "stocks"),
    )

def fetch_series(symbol: str, function: str, interval: str, api_key: str) -> Dict[str, Any]:
    params = {"function": function, "symbol": symbol, "apikey": api_key}
    if function.upper().startswith("TIME_SERIES_INTRADAY"):
        params["interval"] = interval

    for attempt in range(6):
        resp = requests.get(API_URL, params=params, timeout=30)
        if resp.status_code != 200:
            time.sleep(10); continue
        payload = resp.json()
        if "Note" in payload:
            time.sleep(15); continue
        if "Error Message" in payload:
            raise RuntimeError(f"API error for {symbol}: {payload.get('Error Message')}")
        return payload
    raise RuntimeError(f"Failed to fetch data for {symbol} after retries")

def parse_time_series(payload: Dict[str, Any]) -> Tuple[str, List[Tuple]]:
    series_key = next((k for k in payload.keys() if "Time Series" in k), None)
    if not series_key:
        raise RuntimeError("Unexpected payload format")

    meta = payload.get("Meta Data", {})
    symbol = meta.get("2. Symbol") or "UNKNOWN"

    series = payload[series_key]
    rows = []
    for ts, values in series.items():
        try:
            o = float(values.get("1. open"))
            h = float(values.get("2. high"))
            l = float(values.get("3. low"))
            c = float(values.get("4. close"))
            v = int(float(values.get("5. volume")))
            rows.append((symbol, ts, o, h, l, c, v))
        except:
            continue
    return symbol, rows

def upsert_rows(rows: List[Tuple]):
    if not rows:
        return 0
    conn = get_conn()
    try:
        with conn, conn.cursor() as cur:
            execute_batch(cur, """                INSERT INTO stock_prices (symbol, ts, open, high, low, close, volume)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (symbol, ts) DO UPDATE SET
                  open = EXCLUDED.open,
                  high = EXCLUDED.high,
                  low  = EXCLUDED.low,
                  close= EXCLUDED.close,
                  volume=EXCLUDED.volume
            """, rows, page_size=1000)
        return len(rows)
    finally:
        conn.close()

def ingest_symbols(symbols: List[str]):
    function = os.getenv("AV_FUNCTION", "TIME_SERIES_DAILY")
    interval = os.getenv("AV_INTERVAL", "5min")
    api_key = _env("ALPHA_VANTAGE_API_KEY")

    total = 0
    for idx, sym in enumerate(symbols):
        sym = sym.strip().upper()
        if not sym:
            continue
        try:
            payload = fetch_series(sym, function=function, interval=interval, api_key=api_key)
            _, rows = parse_time_series(payload)
            total += upsert_rows(rows)
            if idx < len(symbols) - 1:
                time.sleep(15)
        except Exception as e:
            print(f"[WARN] Failed for {sym}: {e}")
    return total

if __name__ == "__main__":
    symbols_env = os.getenv("SYMBOLS", "AAPL,MSFT")
    symbols = [s.strip() for s in symbols_env.split(",")]
    inserted = ingest_symbols(symbols)
    print(json.dumps({"inserted_rows": inserted, "symbols": symbols}))
