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
    # acilista zaten donmus olan mum icin bildirim atma
    if forming:
        k = forming[-1]
        live = step(st, float(k[2]), float(k[3]), float(k[4]))
        if live["trend"] == 1 and st["trend"] == -1:
            ALERTED[sym] = k[0]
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


def send_ntfy(sym, price):
    if not NTFY_TOPIC:
        log("NTFY_TOPIC yok!")
        return
    coin = sym[:-4]
    try:
        requests.post(
            f"https://ntfy.sh/{NTFY_TOPIC}",
            data=f"{coin}/USDT 15dk Supertrend YESIL oldu. Fiyat: {price}".encode("utf-8"),
            headers={"Title": f"SUPERTREND YESIL {coin}",
                     "Priority": "high",
                     "Tags": "green_circle"},
            timeout=10,
        )
        log("BILDIRIM", sym, price)
    except Exception as e:
        log("ntfy hata", e)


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
    st = STATE[sym]
    live = step(st, h, l, c)
    if live["trend"] == 1 and st["trend"] == -1 and ALERTED.get(sym) != t:
        ALERTED[sym] = t
        asyncio.create_task(asyncio.to_thread(send_ntfy, sym, k["c"]))
    if k["x"]:
        STATE[sym] = live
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
