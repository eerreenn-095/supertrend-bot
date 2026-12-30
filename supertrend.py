import asyncio
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor

import requests
import websockets

PERIOD = 10
MULT = 3.0
INTERVAL = "15m"
INTERVAL_MS = 15 * 60 * 1000
REST = "https://data-api.binance.vision"
WS = "wss://data-stream.binance.vision/ws"
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "").strip()
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

# sembol -> durum
STATE = {}      # son KAPANMIS mumdan sonraki supertrend durumu
LAST_T = {}     # son kapanmis mumun acilis zamani
ALERTED = {}    # son bildirim atilan mum acilis zamani


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def load_symbols():
    text = open("coins.txt", encoding="utf-8").read()
    coins = [c.strip().upper() for c in re.split(r"[,\s]+", text) if c.strip()]
    coins = list(dict.fromkeys(coins))
    info = requests.get(REST + "/api/v3/exchangeInfo", timeout=30).json()
    ok = {s["symbol"] for s in info["symbols"] if s["status"] == "TRADING"}
    syms = [c + "USDT" for c in coins if c + "USDT" in ok]
    missing = [c for c in coins if c + "USDT" not in ok]
    log(f"{len(syms)} coin takip edilecek, Binance'te bulunamayan: {missing}")
    return syms


def step(st, h, l, c):
    tr = max(h - l, abs(h - st["pc"]), abs(l - st["pc"]))
    atr = (st["atr"] * (PERIOD - 1) + tr) / PERIOD
    hl2 = (h + l) / 2
    bu = hl2 + MULT * atr
    bl = hl2 - MULT * atr
    fu = bu if (bu < st["fu"] or st["pc"] > st["fu"]) else st["fu"]
    fl = bl if (bl > st["fl"] or st["pc"] < st["fl"]) else st["fl"]
    trend = st["trend"]
    if trend == -1 and c > fu:
        trend = 1
    elif trend == 1 and c < fl:
        trend = -1
    return {"atr": atr, "fu": fu, "fl": fl, "trend": trend, "pc": c}


def build(candles):
    """candles: [(h, l, c), ...] sadece kapanmis mumlar. trend: 1 yesil, -1 kirmizi"""
    st = None
    trs = []
    pc = None
    for i, (h, l, c) in enumerate(candles):
        if st is None:
            tr = (h - l) if pc is None else max(h - l, abs(h - pc), abs(l - pc))
            trs.append(tr)
            pc = c
            if len(trs) == PERIOD:
                atr = sum(trs) / PERIOD
                hl2 = (h + l) / 2
                st = {"atr": atr, "fu": hl2 + MULT * atr, "fl": hl2 - MULT * atr,
                      "trend": 1, "pc": c}
            continue
        st = step(st, h, l, c)
    return st


def init_symbol(sym):
    r = requests.get(REST + "/api/v3/klines",
                     params={"symbol": sym, "interval": INTERVAL, "limit": 500},
                     timeout=30)
    r.raise_for_status()
    ks = r.json()
    now = int(time.time() * 1000)
    closed = [k for k in ks if k[6] < now]
    forming = [k for k in ks if k[6] >= now]
    candles = [(float(k[2]), float(k[3]), float(k[4])) for k in closed]
    st = build(candles)
    if st is None:
        return False
    STATE[sym] = st
    LAST_T[sym] = closed[-1][0]
    return True


def init_one(s):
    for attempt in range(3):
        try:
            return s if init_symbol(s) else None
        except Exception as e:
            log("init hata", s, e)
            time.sleep(1.5)
    return None


def init_all(syms):
    with ThreadPoolExecutor(max_workers=12) as ex:
        res = list(ex.map(init_one, syms))
    good = [s for s in res if s]
    log(f"{len(good)} coin hazir")
    return good


def send_telegram(sym, price):
    if not (TG_TOKEN and TG_CHAT):
        return
    coin = sym[:-4]
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            data={"chat_id": TG_CHAT,
                  "text": f"🟢 SUPERTREND YESIL {coin}/USDT\n15dk mum yesil kapandi. Fiyat: {price}"},
            timeout=10,
        )
        log("TELEGRAM", sym, price)
    except Exception as e:
        log("telegram hata", e)


PENDING = []
FLUSH_SCHEDULED = False


def post_ntfy(title, body):
    for attempt in range(4):
        try:
            r = requests.post(
                f"https://ntfy.sh/{NTFY_TOPIC}",
                data=body.encode("utf-8"),
                headers={"Title": title, "Priority": "high", "Tags": "green_circle"},
                timeout=10,
            )
            if r.status_code == 200:
                log("BILDIRIM gonderildi:", title)
                return
            log("ntfy HTTP", r.status_code, r.text[:120])
            wait = r.headers.get("Retry-After")
            time.sleep(min(float(wait), 30) if wait and wait.isdigit() else 2 * (attempt + 1))
        except Exception as e:
            log("ntfy hata", e)
            time.sleep(2)


def send_batch(items):
    """items: [(sym, price)]. Ayni anda gelen sinyaller tek mesajda gider (limite takilmasin)."""
    for sym, price in items:
        send_telegram(sym, price)
    if not NTFY_TOPIC:
        log("NTFY_TOPIC yok!")
        return
    # her coin icin ayri bildirim, paralel gonderilir ki hepsi hizli ulassin
    def one(item):
        s, p = item
        post_ntfy(f"SUPERTREND YESIL: {s[:-4]}",
                  f"15dk mum yesil kapandi\n{s[:-4]}/USDT  {p}")

    with ThreadPoolExecutor(max_workers=4) as ex:
        list(ex.map(one, items))


async def queue_alert(sym, price):
    global FLUSH_SCHEDULED
    log("SINYAL", sym, price)
    PENDING.append((sym, price))
    if not FLUSH_SCHEDULED:
        FLUSH_SCHEDULED = True
        asyncio.create_task(flush())


async def flush():
    global FLUSH_SCHEDULED
    await asyncio.sleep(1.5)
    items = PENDING[:]
    PENDING.clear()
    FLUSH_SCHEDULED = False
    await asyncio.to_thread(send_batch, items)


async def handle(k, sym):
    t = k["t"]
    h, l, c = float(k["h"]), float(k["l"]), float(k["c"])
    if sym not in STATE:
        return
    last = LAST_T[sym]
    if t <= last:
        return
    if t > last + INTERVAL_MS:
        # arada mum kacirdik, bbu coini yeniden senkronla
        await asyncio.to_thread(init_symbol, sym)
        return
    if not k["x"]:
        # mum henuz kapanmadi, bildirim yok, bekle
        return
    st = STATE[sym]
    new = step(st, h, l, c)
    if new["trend"] == 1 and st["trend"] == -1 and ALERTED.get(sym) != t:
        ALERTED[sym] = t
        await queue_alert(sym, k["c"])
    STATE[sym] = new
    LAST_T[sym] = t


async def run(syms):
    while True:
        try:
            async with websockets.connect(WS, ping_interval=20, ping_timeout=30,
                                          max_size=None) as ws:
                params = [f"{s.lower()}@kline_{INTERVAL}" for s in syms]
                for i in range(0, len(params), 100):
                    await ws.send(json.dumps({"method": "SUBSCRIBE",
                                              "params": params[i:i + 100],
                                              "id": i + 1}))
                    await asyncio.sleep(0.5)
                log("websocket baglandi")
                async for raw in ws:
                    msg = json.loads(raw)
                    if msg.get("e") == "kline":
                        await handle(msg["k"], msg["s"])
        except Exception as e:
            log("baglanti koptu, yeniden deneniyor:", e)
            await asyncio.sleep(3)
            # baglanti kopukken kacirilan mumlar icin durumu tazele
            await asyncio.to_thread(init_all, syms)


def main():
    syms = init_all(load_symbols())
    asyncio.run(run(syms))


if __name__ == "__main__":
    main()
