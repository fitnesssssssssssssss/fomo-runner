#!/usr/bin/env python3
"""Candle probe: real OHLCV (GeckoTerminal, keyless) for every token we hold, signal or are watching.

Candidates = held positions + majority-log tokens + the new-pool cohort inside its 48h window.
Selection rotates by least-recently-sampled, so coverage spreads across the whole pool instead of
re-hitting the same few tokens. Records 5m/1h/6h/24h returns plus reserve and volume.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

STATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'state')
MAX_TOKENS = 4
MAX_LOG_LINES = 40000
COHORT_WINDOW_H = 48
GT = 'https://api.geckoterminal.com/api/v2'
NET_BY_CHAIN = {'solana': 'solana'}
HORIZONS = [('r5m', 300), ('r1h', 3600), ('r6h', 21600), ('r24h', 86400)]


def _get(url, retries=1):
    req = urllib.request.Request(url, headers={'user-agent': 'fomo-candles/1.0', 'accept': 'application/json'})
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=25) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < retries:
                time.sleep(30)
                continue
            raise


def _rotate(path):
    if not os.path.exists(path):
        return
    try:
        with open(path) as f:
            lines = f.readlines()
        if len(lines) > MAX_LOG_LINES:
            with open(path, 'w') as f:
                f.writelines(lines[-MAX_LOG_LINES:])
    except Exception:
        pass


def top_pool(net, addr):
    d = _get(f"{GT}/networks/{net}/tokens/{addr}/pools?page=1")
    best = None
    for p in (d.get('data') or []):
        a = p.get('attributes') or {}
        try:
            res = float(a.get('reserve_in_usd') or 0)
        except Exception:
            res = 0.0
        if best is None or res > best['reserve']:
            best = {'pool': a.get('address'), 'reserve': res,
                    'vol24h': float((a.get('volume_usd') or {}).get('h24') or 0)}
    return best


def candles(net, pool, limit=100):
    d = _get(f"{GT}/networks/{net}/pools/{pool}/ohlcv/minute?aggregate=5&limit={limit}&currency=usd")
    return (d.get('data') or {}).get('attributes', {}).get('ohlcv_list') or []


def summarise(lst, now):
    if not lst:
        return {}
    close_now = float(lst[0][4])
    out = {'close': close_now, 'candles': len(lst)}
    for key, secs in HORIZONS:
        target = now - secs
        past = [c for c in lst if c[0] <= target]
        if past:
            base = float(past[0][4])
            if base:
                out[key] = round(100.0 * (close_now / base - 1), 2)
    if len(lst) > 1:
        out['high'] = max(float(c[2]) for c in lst)
        out['low'] = min(float(c[3]) for c in lst)
    return out


def _candidates():
    """Held positions, majority-log tokens, and the new-pool cohort still inside its window."""
    cands = {}
    p = os.path.join(STATE, 'token_depth.json')
    if os.path.exists(p):
        try:
            for addr, rec in json.load(open(p)).items():
                cands[addr] = {'chain': rec.get('chain'), 'symbol': rec.get('symbol'),
                               'source': rec.get('source'), 'pid': rec.get('pid')}
        except Exception:
            pass
    np = os.path.join(STATE, 'new_pools_latest.json')
    if os.path.exists(np):
        try:
            d = json.load(open(np))
            for key, r in (d.get('pools') or {}).items():
                addr = r.get('token') or key
                if addr and (r.get('ageH') or 0) <= COHORT_WINDOW_H:
                    cands.setdefault(addr, {'chain': 'solana', 'symbol': r.get('symbol'),
                                            'source': 'cohort', 'pid': None,
                                            'pool': r.get('pool'),
                                            'reserve': r.get('reserveUsd')})
        except Exception:
            pass
    return cands


def main():
    cands = _candidates()
    if not cands:
        print('candles: nothing to probe')
        return 0
    now = int(time.time())
    cursor_path = os.path.join(STATE, 'candle_cursor.json')
    try:
        cursor = json.load(open(cursor_path)) if os.path.exists(cursor_path) else {}
    except Exception:
        cursor = {}
    order = sorted(cands.items(), key=lambda kv: cursor.get(kv[0], 0))
    logp = os.path.join(STATE, 'candles_log.jsonl')
    ok, skipped = 0, 0
    for addr, rec in order[:MAX_TOKENS]:
        net = NET_BY_CHAIN.get(rec.get('chain') or 'solana')
        if not net:
            skipped += 1
            continue
        try:
            if rec.get('pool'):          # cohort entries carry the pool: skip the token lookup
                tp = {'pool': rec['pool'], 'reserve': float(rec.get('reserve') or 0), 'vol24h': 0.0}
            else:
                tp = top_pool(net, addr)
            if not tp or not tp.get('pool'):
                skipped += 1
                continue
            lst = candles(net, tp['pool'])
            s = summarise(lst, now)
            if not s:
                skipped += 1
                continue
            row = {'at': now, 'addr': addr, 'net': net, 'pool': tp['pool'],
                   'reserveUsd': round(tp['reserve'], 1), 'vol24h': round(tp['vol24h'], 1),
                   'symbol': rec.get('symbol'), 'source': rec.get('source'),
                   'pid': rec.get('pid'), **s}
            with open(logp, 'a') as f:
                f.write(json.dumps(row) + '\n')
            cursor[addr] = now
            ok += 1
        except Exception as e:
            print(f"candles: {addr[:8]} failed: {str(e)[:80]}", flush=True)
            skipped += 1
        time.sleep(4.0)
    try:
        json.dump(cursor, open(cursor_path, 'w'))
    except Exception:
        pass
    _rotate(logp)
    print(f"candles: {ok} captured, {skipped} skipped, {len(cands)} candidates")
    return 0


def _run_chain():
    try:
        import new_pool_probe
        new_pool_probe.main()
    except Exception as e:
        print(f"candles: pool probe skipped: {e}", flush=True)


if __name__ == '__main__':
    _run_chain()      # capture births first so this cycle's cohort is included
    sys.exit(main())
