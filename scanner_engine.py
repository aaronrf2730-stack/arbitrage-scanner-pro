#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ArbitrageScanner Pro v2.0 — Motor principal
WebSockets + REST + Arbitraje Espacial + Triangular
"""

import asyncio
import aiohttp
import json
import time
import sqlite3
import threading
import logging
from datetime import datetime
from collections import defaultdict, deque
from dataclasses import dataclass, field, asdict
from typing import Dict, List, Optional
import websockets
import gc
import os

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
log = logging.getLogger(__name__)

TG_TOKEN   = os.environ.get("TG_TOKEN",   "8616170802:AAEuIP0wbgACrYY_jNkvNpuqTLVs4q-obt0")
TG_CHAT_ID = os.environ.get("TG_CHAT_ID", "6155150261")

MIN_SPATIAL_PROFIT    = 0.25
MIN_TRIANGULAR_PROFIT = 0.15
MIN_VOLUME_USD        = 10000
CAPITAL_USD           = 500
MAX_PRICE_AGE         = 5.0
ALERT_COOLDOWN        = 30
DB_PATH               = os.environ.get("DB_PATH", "arbitrage.db")
MAX_HISTORY           = 500

EXCHANGE_FEES = {
    'Binance': {'taker': 0.001,  'withdraw': 0.0005},
    'Bybit':   {'taker': 0.001,  'withdraw': 0.0005},
    'OKX':     {'taker': 0.001,  'withdraw': 0.0008},
    'MEXC':    {'taker': 0.000,  'withdraw': 0.0000},
    'Gate':    {'taker': 0.002,  'withdraw': 0.001},
    'Bitget':  {'taker': 0.001,  'withdraw': 0.0005},
    'Kucoin':  {'taker': 0.001,  'withdraw': 0.0005},
    'Kraken':  {'taker': 0.0026, 'withdraw': 0.001},
}

NETWORK_FEES = {
    'SOL': 0.0002, 'SUI': 0.0001, 'APT': 0.0001, 'XRP': 0.00001,
    'TON': 0.05,   'NEAR': 0.01,  'KAS': 0.0001, 'ALGO': 0.001,
    'VET': 0.01,   'AVAX': 0.02,  'FTM': 0.01,   'OP': 0.05,
    'ARB': 0.05,   'SEI': 0.001,  'INJ': 0.01,   'HBAR': 0.001,
    'XLM': 0.00001,'ZIL': 0.001,  'EOS': 0.001,  'ICX': 0.01,
    'THETA': 0.01, 'BNB': 0.05,   'MATIC': 0.01, 'ATOM': 0.01,
    'ETH': 0.05,   'BTC': 0.0001, 'TRX': 0.001,  'BASE': 0.01,
}

SPATIAL_PAIRS = list(dict.fromkeys([
    "SOLUSDT","JUPUSDT","RAYUSDT","PYTHUSDT","JTOUSDT","RENDERUSDT",
    "WIFUSDT","BONKUSDT","POPCATUSDT","MEWUSDT","ORCAUSDT","DRIFTUSDT",
    "ZEUSUSDT","SLERFUSDT","BOMEUSDT","MANEKIUSDT","WENUSDT","MYROUSDT",
    "HONEYUSDT","GUACUSDT","SAMOUSDT","CLOUDUSDT","WUSDT","MOTHERUSDT",
    "SUIUSDT","CETUSUSDT","NAVXUSDT","DEEPUSDT","BLUEUSDT","SCAUSDT",
    "APTUSDT","THLUSDT","CELLUSDT","MOVEMENTUSDT",
    "XRPUSDT","FLRUSDT","COREUSDT",
    "TONUSDT","NOTUSDT","DOGSUSDT","HMSTRUSDT","CATIUSDT","REDOUSDT",
    "NEARUSDT","REFUSDT","KASUSDT","ALGOUSDT","VETUSDT",
    "AVAXUSDT","JOEUSDT","GMXUSDT","PENDLEUSDT","FTMUSDT","OPUSDT",
    "ARBUSDT","MAGICUSDT","RDNTUSDT","GRAILUSDT","DPXUSDT","SEIUSDT",
    "INJUSDT","HBARUSDT","XLMUSDT",
    "BNBUSDT","CAKEUSDT","FLOKIUSDT","PEPEUSDT","GALAUSDT","MANAUSDT","TWTUSDT",
    "POLUSDT","AAVEUSDT","CRVUSDT","LINKUSDT",
    "ATOMUSDT","OSMOUSDT","AKASHUSDT",
    "KAVAUSDT","RUNEUSDT","FETUSDT","AGIXUSDT","KSMUSDT","CROUSDT",
    "MOODENGUSDT","GOATUSDT","LISTAUSDT","BNXUSDT","HOOKUSDT",
    "BABYDOGEUSDT","DEGENUSDT","BRETTUSDT",
    "BTCUSDT","ETHUSDT","ADAUSDT","DOGEUSDT","LTCUSDT",
    "DOTUSDT","UNIUSDT","SHIBUSDT","TRXUSDT","MATICUSDT",
]))

TOKEN_NETWORK = {}
_nmap = [
    (['SOL','JUP','RAY','PYTH','JTO','RENDER','WIF','BONK','POPCAT','MEW',
      'ORCA','DRIFT','ZEUS','SLERF','BOME','MANEKI','WEN','MYRO','HONEY',
      'GUAC','SAMO','CLOUD','W','MOTHER'],'SOL'),
    (['SUI','CETUS','NAVX','DEEP','BLUE','SCA'],'SUI'),
    (['APT','THL','CELL','MOVEMENT'],'APT'),
    (['XRP','FLR','CORE'],'XRP'),
    (['TON','NOT','DOGS','HMSTR','CATI','REDO'],'TON'),
    (['NEAR','REF'],'NEAR'),
    (['KAS'],'KAS'),(['ALGO'],'ALGO'),(['VET'],'VET'),
    (['AVAX','JOE','GMX','PENDLE'],'AVAX'),
    (['FTM'],'FTM'),(['OP'],'OP'),
    (['ARB','MAGIC','RDNT','GRAIL','DPX'],'ARB'),
    (['SEI'],'SEI'),(['INJ'],'INJ'),(['HBAR'],'HBAR'),(['XLM'],'XLM'),
    (['BNB','CAKE','FLOKI','PEPE','GALA','MANA','TWT','BNX','HOOK','BABYDOG'],'BNB'),
    (['POL','AAVE','CRV','LINK','MATIC'],'MATIC'),
    (['ATOM','OSMO','AKASH'],'ATOM'),
    (['BTC'],'BTC'),(['ETH','UNI'],'ETH'),(['TRX'],'TRX'),
    (['DEGEN','BRETT'],'BASE'),
]
for tokens, net in _nmap:
    for t in tokens:
        TOKEN_NETWORK[t] = net

def get_network(token): return TOKEN_NETWORK.get(token, 'SOL')
def get_net_fee(net):   return NETWORK_FEES.get(net, 0.05)

@dataclass
class PriceData:
    exchange: str
    symbol: str
    bid: float
    ask: float
    volume: float
    timestamp: float
    source: str = 'ws'

@dataclass
class SpatialOpportunity:
    type: str = 'spatial'
    symbol: str = ''
    token: str = ''
    network: str = ''
    buy_exchange: str = ''
    sell_exchange: str = ''
    buy_price: float = 0.0
    sell_price: float = 0.0
    gross_spread: float = 0.0
    real_profit_pct: float = 0.0
    real_profit_usd: float = 0.0
    total_costs: float = 0.0
    volume_usd: float = 0.0
    buy_age: float = 0.0
    sell_age: float = 0.0
    timestamp: float = field(default_factory=time.time)

@dataclass
class TriangularOpportunity:
    type: str = 'triangular'
    exchange: str = ''
    path: str = ''
    pair1: str = ''
    pair2: str = ''
    pair3: str = ''
    rate1: float = 0.0
    rate2: float = 0.0
    rate3: float = 0.0
    gross_profit_pct: float = 0.0
    real_profit_pct: float = 0.0
    real_profit_usd: float = 0.0
    volume_usd: float = 0.0
    timestamp: float = field(default_factory=time.time)

class Database:
    def __init__(self, path=DB_PATH):
        self.path = path
        self.lock = threading.Lock()
        self._init()

    def _init(self):
        with sqlite3.connect(self.path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS opportunities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    type TEXT, symbol TEXT,
                    exchange_buy TEXT, exchange_sell TEXT,
                    gross_spread REAL, real_profit_pct REAL,
                    real_profit_usd REAL, volume_usd REAL,
                    path TEXT, timestamp REAL, datetime TEXT)""")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ts ON opportunities(timestamp)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_type ON opportunities(type)")
            conn.commit()

    def save(self, op):
        try:
            with self.lock:
                with sqlite3.connect(self.path) as conn:
                    if isinstance(op, SpatialOpportunity):
                        conn.execute("""INSERT INTO opportunities
                            (type,symbol,exchange_buy,exchange_sell,gross_spread,
                             real_profit_pct,real_profit_usd,volume_usd,path,timestamp,datetime)
                            VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                            ('spatial',op.symbol,op.buy_exchange,op.sell_exchange,
                             op.gross_spread,op.real_profit_pct,op.real_profit_usd,
                             op.volume_usd,f"{op.buy_exchange}→{op.sell_exchange}",
                             op.timestamp,datetime.fromtimestamp(op.timestamp).isoformat()))
                    elif isinstance(op, TriangularOpportunity):
                        conn.execute("""INSERT INTO opportunities
                            (type,symbol,exchange_buy,exchange_sell,gross_spread,
                             real_profit_pct,real_profit_usd,volume_usd,path,timestamp,datetime)
                            VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                            ('triangular',op.pair1,op.exchange,op.exchange,
                             op.gross_profit_pct,op.real_profit_pct,op.real_profit_usd,
                             op.volume_usd,op.path,
                             op.timestamp,datetime.fromtimestamp(op.timestamp).isoformat()))
                    conn.commit()
        except Exception as e:
            log.error(f"DB save error: {e}")

    def get_recent(self, limit=100, op_type=None):
        try:
            with self.lock:
                with sqlite3.connect(self.path) as conn:
                    conn.row_factory = sqlite3.Row
                    if op_type:
                        rows = conn.execute(
                            "SELECT * FROM opportunities WHERE type=? ORDER BY timestamp DESC LIMIT ?",
                            (op_type, limit)).fetchall()
                    else:
                        rows = conn.execute(
                            "SELECT * FROM opportunities ORDER BY timestamp DESC LIMIT ?",
                            (limit,)).fetchall()
                    return [dict(r) for r in rows]
        except:
            return []

    def get_stats(self):
        try:
            with self.lock:
                with sqlite3.connect(self.path) as conn:
                    today = datetime.now().strftime('%Y-%m-%d')
                    s = {}
                    s['total']             = conn.execute("SELECT COUNT(*) FROM opportunities").fetchone()[0]
                    s['today']             = conn.execute("SELECT COUNT(*) FROM opportunities WHERE datetime LIKE ?",(f"{today}%",)).fetchone()[0]
                    s['spatial_today']     = conn.execute("SELECT COUNT(*) FROM opportunities WHERE type='spatial' AND datetime LIKE ?",(f"{today}%",)).fetchone()[0]
                    s['triangular_today']  = conn.execute("SELECT COUNT(*) FROM opportunities WHERE type='triangular' AND datetime LIKE ?",(f"{today}%",)).fetchone()[0]
                    avg = conn.execute("SELECT AVG(real_profit_pct) FROM opportunities WHERE datetime LIKE ?",(f"{today}%",)).fetchone()[0]
                    s['avg_profit_today']  = round(avg or 0, 3)
                    best = conn.execute("SELECT MAX(real_profit_pct) FROM opportunities").fetchone()[0]
                    s['best_profit_ever']  = round(best or 0, 3)
                    return s
        except:
            return {}

class PriceStore:
    def __init__(self):
        self._data: Dict[str, Dict[str, PriceData]] = defaultdict(dict)
        self._lock = threading.RLock()
        self._ws_status: Dict[str, str] = {}

    def update(self, price: PriceData):
        with self._lock:
            self._data[price.symbol][price.exchange] = price

    def get_markets(self, symbol: str) -> List[PriceData]:
        now = time.time()
        with self._lock:
            markets = list(self._data.get(symbol, {}).values())
        return [m for m in markets if now - m.timestamp < MAX_PRICE_AGE]

    def get_all_symbols(self) -> List[str]:
        with self._lock:
            return list(self._data.keys())

    def set_ws_status(self, exchange: str, status: str):
        self._ws_status[exchange] = status

    def get_ws_status(self, exchange: str) -> str:
        return self._ws_status.get(exchange, 'disconnected')

    def stats(self) -> dict:
        with self._lock:
            total_prices  = sum(len(v) for v in self._data.values())
            active_symbols = len(self._data)
        return {'total_prices': total_prices, 'active_symbols': active_symbols,
                'ws_status': dict(self._ws_status)}

class BinanceWS:
    URL = "wss://stream.binance.com:9443/stream"
    def __init__(self, store, pairs):
        self.store = store
        self.pairs = [p.lower() for p in pairs if p.endswith('USDT')]

    async def run(self):
        chunk_size = 50
        tasks = [self._stream(self.pairs[i:i+chunk_size])
                 for i in range(0, len(self.pairs), chunk_size)]
        await asyncio.gather(*tasks)

    async def _stream(self, pairs):
        streams = "/".join([f"{p}@bookTicker" for p in pairs])
        url = f"{self.URL}?streams={streams}"
        while True:
            try:
                self.store.set_ws_status('Binance', 'connecting')
                async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                    self.store.set_ws_status('Binance', 'connected')
                    async for msg in ws:
                        try:
                            d = json.loads(msg).get('data', {})
                            bid = float(d.get('b', 0))
                            ask = float(d.get('a', 0))
                            if bid > 0 and ask > 0:
                                self.store.update(PriceData('Binance', d.get('s',''),
                                    bid, ask, 0, time.time(), 'ws'))
                        except: pass
            except:
                self.store.set_ws_status('Binance', 'error')
                await asyncio.sleep(3)

class BybitWS:
    URL = "wss://stream.bybit.com/v5/public/spot"
    def __init__(self, store, pairs):
        self.store = store
        self.pairs = [p for p in pairs if p.endswith('USDT')]

    async def run(self):
        while True:
            try:
                self.store.set_ws_status('Bybit', 'connecting')
                async with websockets.connect(self.URL, ping_interval=20) as ws:
                    for i in range(0, len(self.pairs), 10):
                        chunk = self.pairs[i:i+10]
                        await ws.send(json.dumps({"op":"subscribe","args":[f"tickers.{p}" for p in chunk]}))
                        await asyncio.sleep(0.1)
                    self.store.set_ws_status('Bybit', 'connected')
                    async for msg in ws:
                        try:
                            data = json.loads(msg)
                            if data.get('topic','').startswith('tickers.'):
                                d = data.get('data', {})
                                bid = float(d.get('bid1Price', 0) or 0)
                                ask = float(d.get('ask1Price', 0) or 0)
                                vol = float(d.get('turnover24h', 0) or 0)
                                if bid > 0 and ask > 0:
                                    self.store.update(PriceData('Bybit', d.get('symbol',''),
                                        bid, ask, vol, time.time(), 'ws'))
                        except: pass
            except:
                self.store.set_ws_status('Bybit', 'error')
                await asyncio.sleep(3)

class OkxWS:
    URL = "wss://ws.okx.com:8443/ws/v5/public"
    def __init__(self, store, pairs):
        self.store = store
        self.pairs = [p.replace('USDT','-USDT') for p in pairs if p.endswith('USDT')]

    async def run(self):
        while True:
            try:
                self.store.set_ws_status('OKX', 'connecting')
                async with websockets.connect(self.URL, ping_interval=20) as ws:
                    for i in range(0, len(self.pairs), 20):
                        chunk = self.pairs[i:i+20]
                        await ws.send(json.dumps({"op":"subscribe","args":[{"channel":"tickers","instId":p} for p in chunk]}))
                        await asyncio.sleep(0.2)
                    self.store.set_ws_status('OKX', 'connected')
                    async for msg in ws:
                        try:
                            data = json.loads(msg)
                            if data.get('arg',{}).get('channel') == 'tickers':
                                for d in data.get('data', []):
                                    inst = d.get('instId','').replace('-','')
                                    bid = float(d.get('bidPx', 0) or 0)
                                    ask = float(d.get('askPx', 0) or 0)
                                    vol = float(d.get('vol24h', 0) or 0) * float(d.get('last', 1) or 1)
                                    if bid > 0 and ask > 0:
                                        self.store.update(PriceData('OKX', inst,
                                            bid, ask, vol, time.time(), 'ws'))
                        except: pass
            except:
                self.store.set_ws_status('OKX', 'error')
                await asyncio.sleep(3)

class RestPoller:
    def __init__(self, store, pairs):
        self.store = store
        self.pairs = pairs
        self.session = None

    async def run(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=3),
            headers={'User-Agent': 'Mozilla/5.0'})
        while True:
            start = time.time()
            await asyncio.gather(
                self._fetch_mexc(), self._fetch_gate(),
                self._fetch_bitget(), self._fetch_kucoin(),
                return_exceptions=True)
            await asyncio.sleep(max(0, 2.5 - (time.time() - start)))

    async def _fetch_mexc(self):
        try:
            async with self.session.get("https://api.mexc.com/api/v3/bookTicker") as r:
                if r.status == 200:
                    now = time.time()
                    for item in await r.json():
                        s = item.get('symbol','')
                        if s in self.pairs:
                            bid = float(item.get('bidPrice',0) or 0)
                            ask = float(item.get('askPrice',0) or 0)
                            if bid>0 and ask>0:
                                self.store.update(PriceData('MEXC',s,bid,ask,0,now,'rest'))
                    self.store.set_ws_status('MEXC','connected')
        except: self.store.set_ws_status('MEXC','error')

    async def _fetch_gate(self):
        try:
            async with self.session.get("https://api.gateio.ws/api/v4/spot/tickers") as r:
                if r.status == 200:
                    now = time.time()
                    for item in await r.json():
                        s = item.get('currency_pair','').replace('_','')
                        if s in self.pairs:
                            bid = float(item.get('highest_bid',0) or 0)
                            ask = float(item.get('lowest_ask',0) or 0)
                            vol = float(item.get('quote_volume',0) or 0)
                            if bid>0 and ask>0:
                                self.store.update(PriceData('Gate',s,bid,ask,vol,now,'rest'))
                    self.store.set_ws_status('Gate','connected')
        except: self.store.set_ws_status('Gate','error')

    async def _fetch_bitget(self):
        try:
            async with self.session.get("https://api.bitget.com/api/v2/spot/market/tickers") as r:
                if r.status == 200:
                    data = await r.json()
                    now = time.time()
                    for item in data.get('data',[]):
                        s = item.get('symbol','')
                        if s in self.pairs:
                            bid = float(item.get('bidPr',0) or 0)
                            ask = float(item.get('askPr',0) or 0)
                            vol = float(item.get('quoteVolume',0) or 0)
                            if bid>0 and ask>0:
                                self.store.update(PriceData('Bitget',s,bid,ask,vol,now,'rest'))
                    self.store.set_ws_status('Bitget','connected')
        except: self.store.set_ws_status('Bitget','error')

    async def _fetch_kucoin(self):
        try:
            async with self.session.get("https://api.kucoin.com/api/v1/market/allTickers") as r:
                if r.status == 200:
                    data = await r.json()
                    now = time.time()
                    for item in data.get('data',{}).get('ticker',[]):
                        s = item.get('symbol','').replace('-','')
                        if s in self.pairs:
                            bid = float(item.get('buy',0) or 0)
                            ask = float(item.get('sell',0) or 0)
                            vol = float(item.get('volValue',0) or 0)
                            if bid>0 and ask>0:
                                self.store.update(PriceData('Kucoin',s,bid,ask,vol,now,'rest'))
                    self.store.set_ws_status('Kucoin','connected')
        except: self.store.set_ws_status('Kucoin','error')

class ArbitrageEngine:
    def __init__(self, store, db):
        self.store = store
        self.db = db
        self.seen_spatial: Dict[str, float] = {}
        self.seen_triangular: Dict[str, float] = {}
        self.opportunities: deque = deque(maxlen=MAX_HISTORY)
        self.last_alert = 0.0
        self.scan_count = 0
        self.signals_today = 0
        self._lock = threading.Lock()

    def calc_spatial_profit(self, buy_ex, sell_ex, buy_price, sell_price, token):
        try:
            qty = CAPITAL_USD / buy_price
            cost = buy_price * qty
            buy_fee   = cost * EXCHANGE_FEES[buy_ex]['taker']
            after_buy = qty * (1 - EXCHANGE_FEES[buy_ex]['taker'])
            withdraw  = cost * EXCHANGE_FEES[buy_ex]['withdraw']
            net_fee   = get_net_fee(get_network(token))
            gross_sell = after_buy * sell_price
            sell_fee   = gross_sell * EXCHANGE_FEES[sell_ex]['taker']
            net_sell   = gross_sell - sell_fee - net_sell * 0.0015 if False else gross_sell - sell_fee
            slippage   = net_sell * 0.0015
            net_sell  -= slippage
            profit     = net_sell - cost
            pct        = (profit / cost) * 100 if cost > 0 else 0
            costs      = buy_fee + withdraw + net_fee + sell_fee + slippage
            return profit, pct, costs
        except:
            return 0, 0, 0

    def scan_spatial(self):
        results = []
        now = time.time()
        for symbol in SPATIAL_PAIRS:
            try:
                markets = self.store.get_markets(symbol)
                if len(markets) < 2: continue
                buy_m  = min(markets, key=lambda x: x.ask)
                sell_m = max(markets, key=lambda x: x.bid)
                if buy_m.exchange == sell_m.exchange: continue
                if buy_m.volume > 0 and buy_m.volume < MIN_VOLUME_USD: continue
                if sell_m.volume > 0 and sell_m.volume < MIN_VOLUME_USD: continue
                gross = (sell_m.bid - buy_m.ask) / buy_m.ask * 100
                if gross < MIN_SPATIAL_PROFIT * 0.8: continue
                token = symbol.replace('USDT','')
                profit_usd, profit_pct, costs = self.calc_spatial_profit(
                    buy_m.exchange, sell_m.exchange, buy_m.ask, sell_m.bid, token)
                if profit_pct < MIN_SPATIAL_PROFIT: continue
                key = f"{symbol}_{buy_m.exchange}_{sell_m.exchange}"
                if key in self.seen_spatial and now - self.seen_spatial[key] < 60: continue
                self.seen_spatial[key] = now
                results.append(SpatialOpportunity(
                    symbol=symbol, token=token, network=get_network(token),
                    buy_exchange=buy_m.exchange, sell_exchange=sell_m.exchange,
                    buy_price=buy_m.ask, sell_price=sell_m.bid,
                    gross_spread=gross, real_profit_pct=profit_pct,
                    real_profit_usd=profit_usd, total_costs=costs,
                    volume_usd=min(buy_m.volume, sell_m.volume) if buy_m.volume > 0 else 0,
                    buy_age=now - buy_m.timestamp, sell_age=now - sell_m.timestamp,
                    timestamp=now))
            except: continue
        return sorted(results, key=lambda x: x.real_profit_pct, reverse=True)

    def scan_triangular(self):
        results = []
        now = time.time()
        exchange = 'Binance'
        prices = {}
        for sym in self.store.get_all_symbols():
            for m in self.store.get_markets(sym):
                if m.exchange == exchange:
                    prices[sym] = m
                    break
        usdt_pairs = [s for s in prices.keys() if s.endswith('USDT')]
        for pair1 in usdt_pairs[:40]:
            token_a = pair1.replace('USDT','')
            p1 = prices.get(pair1)
            if not p1: continue
            for pair2 in self.store.get_all_symbols():
                if not pair2.endswith('USDT'): continue
                token_b = pair2.replace('USDT','')
                if token_b == token_a or token_b == 'USDT': continue
                cross1 = f"{token_a}{token_b}"
                cross2 = f"{token_b}{token_a}"
                p_cross = prices.get(cross1)
                direction = 'forward'
                if not p_cross:
                    p_cross = prices.get(cross2)
                    direction = 'reverse'
                if not p_cross: continue
                p2 = prices.get(pair2)
                if not p2: continue
                try:
                    fee1 = EXCHANGE_FEES[exchange]['taker']
                    step1 = (1 / p1.ask) * (1 - fee1)
                    step2 = (step1 / p_cross.ask if direction == 'forward' else step1 * p_cross.bid) * (1 - fee1)
                    step3 = step2 * p2.bid * (1 - fee1)
                    gross_pct = (step3 - 1) * 100
                    real_pct  = gross_pct - 0.15
                    if real_pct < MIN_TRIANGULAR_PROFIT: continue
                    path = f"USDT→{token_a}→{token_b}→USDT"
                    key  = f"{exchange}_{path}"
                    if key in self.seen_triangular and now - self.seen_triangular[key] < 30: continue
                    self.seen_triangular[key] = now
                    vol = min(p1.volume, p2.volume) if p1.volume > 0 and p2.volume > 0 else 0
                    results.append(TriangularOpportunity(
                        exchange=exchange, path=path,
                        pair1=pair1, pair2=cross1 if direction=='forward' else cross2, pair3=pair2,
                        rate1=p1.ask,
                        rate2=p_cross.ask if direction=='forward' else p_cross.bid,
                        rate3=p2.bid,
                        gross_profit_pct=gross_pct, real_profit_pct=real_pct,
                        real_profit_usd=CAPITAL_USD * real_pct / 100,
                        volume_usd=vol, timestamp=now))
                except: continue
        return sorted(results, key=lambda x: x.real_profit_pct, reverse=True)[:10]

    async def run_loop(self):
        while True:
            start = time.time()
            self.scan_count += 1
            spatial    = self.scan_spatial()
            triangular = self.scan_triangular()
            all_ops    = spatial + triangular
            with self._lock:
                for op in all_ops:
                    self.opportunities.appendleft(op)
                    self.db.save(op)
            now = time.time()
            self.seen_spatial    = {k:v for k,v in self.seen_spatial.items()    if now-v < 300}
            self.seen_triangular = {k:v for k,v in self.seen_triangular.items() if now-v < 120}
            if all_ops and now - self.last_alert > ALERT_COOLDOWN:
                best = max(all_ops, key=lambda x: x.real_profit_pct)
                await self.send_alert(best)
                self.last_alert = now
                self.signals_today += 1
            await asyncio.sleep(max(0, 2.0 - (time.time() - start)))

    def get_opportunities(self, limit=50):
        with self._lock:
            return [asdict(op) for op in list(self.opportunities)[:limit]]

    def get_stats(self):
        s = self.store.stats()
        d = self.db.get_stats()
        return {'scan_count': self.scan_count, 'signals_today': self.signals_today,
                'active_symbols': s['active_symbols'], 'total_prices': s['total_prices'],
                'ws_status': s['ws_status'], **d}

    async def send_alert(self, op):
        if TG_TOKEN == "TU_TOKEN_AQUI": return
        try:
            if isinstance(op, SpatialOpportunity):
                msg = f"💰 <b>ESPACIAL</b>\n<b>{op.symbol}</b> | {op.network}\n📥 {op.buy_exchange}: ${op.buy_price:.6f}\n📤 {op.sell_exchange}: ${op.sell_price:.6f}\n💰 <b>${op.real_profit_usd:.2f} ({op.real_profit_pct:.3f}%)</b>\n⏰ {datetime.now().strftime('%H:%M:%S')}"
            else:
                msg = f"🔺 <b>TRIANGULAR</b>\n{op.exchange} | {op.path}\n💰 <b>${op.real_profit_usd:.2f} ({op.real_profit_pct:.3f}%)</b>\n⏰ {datetime.now().strftime('%H:%M:%S')}"
            async with aiohttp.ClientSession() as session:
                await session.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                    json={"chat_id": TG_CHAT_ID, "text": msg, "parse_mode": "HTML"})
        except: pass

async def run_engine(store, db, engine):
    await asyncio.gather(
        BinanceWS(store, SPATIAL_PAIRS).run(),
        BybitWS(store, SPATIAL_PAIRS).run(),
        OkxWS(store, SPATIAL_PAIRS).run(),
        RestPoller(store, SPATIAL_PAIRS).run(),
        engine.run_loop())
