#!/usr/bin/env python3
from flask import Flask, jsonify, send_from_directory, request
from flask_cors import CORS
import threading
import asyncio
import time
import os
import logging
from scanner_engine import (PriceStore, Database, ArbitrageEngine,
                             run_engine, SPATIAL_PAIRS, EXCHANGE_FEES)

log = logging.getLogger(__name__)
store  = PriceStore()
db     = Database(os.environ.get("DB_PATH", "arbitrage.db"))
engine = ArbitrageEngine(store, db)
_started = False

def start_engine_thread():
    global _started
    if _started: return
    _started = True
    def _run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try: loop.run_until_complete(run_engine(store, db, engine))
        except Exception as e: log.error(f"Engine error: {e}")
        finally: loop.close()
    threading.Thread(target=_run, daemon=True).start()
    log.info("Scanner engine started")

app = Flask(__name__, static_folder='static')
CORS(app)

@app.route('/api/opportunities')
def get_opportunities():
    limit = int(request.args.get('limit', 50))
    op_type = request.args.get('type', None)
    min_profit = float(request.args.get('min_profit', 0))
    ops = engine.get_opportunities(200)
    if op_type:     ops = [o for o in ops if o.get('type') == op_type]
    if min_profit:  ops = [o for o in ops if o.get('real_profit_pct', 0) >= min_profit]
    return jsonify({'success': True, 'count': len(ops[:limit]), 'data': ops[:limit], 'timestamp': time.time()})

@app.route('/api/stats')
def get_stats():
    stats = engine.get_stats()
    stats['pairs_monitored'] = len(SPATIAL_PAIRS)
    stats['exchanges'] = list(EXCHANGE_FEES.keys())
    stats['uptime_hours'] = round(engine.scan_count * 2.0 / 3600, 2)
    return jsonify({'success': True, 'data': stats})

@app.route('/api/history')
def get_history():
    limit = int(request.args.get('limit', 100))
    op_type = request.args.get('type', None)
    return jsonify({'success': True, 'data': db.get_recent(limit, op_type)})

@app.route('/api/exchanges')
def get_exchanges():
    ws = store._ws_status
    return jsonify({'success': True, 'data': [
        {'name': ex, 'status': ws.get(ex,'disconnected'),
         'fees': EXCHANGE_FEES[ex],
         'type': 'websocket' if ex in ['Binance','Bybit','OKX'] else 'rest'}
        for ex in EXCHANGE_FEES]})

@app.route('/api/prices/<symbol>')
def get_prices(symbol):
    sym = symbol.upper()
    if not sym.endswith('USDT'): sym += 'USDT'
    markets = store.get_markets(sym)
    data = [{'exchange': m.exchange, 'bid': m.bid, 'ask': m.ask,
             'spread_pct': round((m.ask-m.bid)/m.bid*100,4),
             'volume': m.volume, 'age_seconds': round(time.time()-m.timestamp,2),
             'source': m.source} for m in markets]
    return jsonify({'success': True, 'symbol': sym, 'data': sorted(data, key=lambda x: x['ask'])})

@app.route('/health')
def health(): return jsonify({'status': 'ok', 'timestamp': time.time()})

@app.route('/')
@app.route('/<path:path>')
def serve_frontend(path=''):
    static_dir = os.path.join(os.path.dirname(__file__), 'static')
    if path and os.path.exists(os.path.join(static_dir, path)):
        return send_from_directory(static_dir, path)
    return send_from_directory(static_dir, 'index.html')

start_engine_thread()

if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    print(f"\n{'═'*50}")
    print(f"  ArbitrageScanner Pro")
    print(f"  http://localhost:{port}")
    print(f"  {len(SPATIAL_PAIRS)} tokens · 8 exchanges")
    print(f"{'═'*50}\n")
    app.run(host='0.0.0.0', port=port, debug=False, use_reloader=False)
