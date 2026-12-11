"""Extra recorders (owner's go 11 Dec 2026) - data with NO free history, recorded from now on. Runs inside the collector (cloud every 30 min
24/7 + PC hourly); the PC gets the cloud rows through import_cloud. Keys: snapshot time (whole second) + row index (0-999) - unique per run.

  orderbook_depth    BTC + ETH order-book depth: Binance futures (1000 levels, ~±0.25 %), Bybit linear (500, ~±0.2 %), Binance spot (5000, ~±3 %).
                     Per side: US$ within 0.1 / 0.25 / 0.5 / 1 / 2 % of the mid (blank = the book returned does not reach that far) + how far it reaches.
  binance_announcements  Binance announcements: new listings, delistings, latest news, airdrops, maintenance (title + catalog + first-seen time).
                     Key = release time + crc32(code) % 1000; a row already recorded is never rewritten.
  polymarket_odds    Polymarket: top 8 events by 24 h volume for 'crypto' and 'economy' (Fed, central banks) - up to 6 markets each, YES price,
                     24 h volume, liquidity, end date. Once an HOUR (the cloud's :30 run skips it) to keep the files small.
"""
import os, sys, json, zlib, datetime as dt, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pos_common as P
UA = {'User-Agent': 'Mozilla/5.0 (compatible; research-collector)'}
BANDS = (0.1, 0.25, 0.5, 1.0, 2.0)


def _get(url):
    return json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30).read())


def _sum_band(levels, mid, side):
    """levels [(price, qty)] sorted best first; side +1 bids / -1 asks -> ({band: usd or None}, reach %)"""
    if not levels: return {b: None for b in BANDS}, 0.0
    reach = abs(levels[-1][0] / mid - 1) * 100
    out = {}
    for b in BANDS:
        if reach < b: out[b] = None; continue
        lim = mid * (1 - side * b / 100)
        out[b] = round(sum(p * q for p, q in levels if (p >= lim if side > 0 else p <= lim)))
    return out, round(reach, 3)


def depth():
    snap = P.now_ms() // 1000 * 1000; rows = []; msg = []
    src = {'binance_fut': lambda s: _get(f'https://fapi.binance.com/fapi/v1/depth?symbol={s}&limit=1000'),
           'bybit': lambda s: (lambda r: {'bids': r['result']['b'], 'asks': r['result']['a']})(_get(f'https://api.bybit.com/v5/market/orderbook?category=linear&symbol={s}&limit=500')),
           'binance_spot': lambda s: _get(f'https://api.binance.com/api/v3/depth?symbol={s}&limit=5000')}
    for ex, fn in src.items():
        for sym in ('BTCUSDT', 'ETHUSDT'):
            try: d = fn(sym)
            except Exception as e: msg.append(f'{ex} {sym[:3]} FAILED {type(e).__name__}'); continue
            bids = [(float(p), float(q)) for p, q in d['bids']]; asks = [(float(p), float(q)) for p, q in d['asks']]
            if not bids or not asks: continue
            mid = (bids[0][0] + asks[0][0]) / 2
            bb, rb = _sum_band(bids, mid, 1); aa, ra = _sum_band(asks, mid, -1)
            rows.append((snap + len(rows), [ex, sym, round(mid, 2)] + [bb[b] if bb[b] is not None else '' for b in BANDS] + [aa[b] if aa[b] is not None else '' for b in BANDS] + [rb, ra]))
    cols = ['exchange', 'symbol', 'mid'] + [f'bid_usd_{b}pct' for b in BANDS] + [f'ask_usd_{b}pct' for b in BANDS] + ['bid_reach_pct', 'ask_reach_pct']
    if rows: P.merge('orderbook_depth', cols, rows)
    return [f"orderbook_depth +{len(rows)} rows" + (f" ({', '.join(msg)})" if msg else '')]


def _have(name, months):
    keys = set()
    for m in months:
        _, h = P.read(f'{name}_{m}' if P.MONTHLY else name); keys |= set(h)
        if not P.MONTHLY: break
    return keys


def announcements():
    d = _get('https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&pageNo=1&pageSize=20')
    keep = {48: 'listing', 161: 'delisting', 49: 'news', 128: 'airdrop', 157: 'maintenance'}
    seen = P.iso(P.now_ms()); rows = []
    for c in d['data']['catalogs']:
        cat = keep.get(c.get('catalogId'))
        if not cat: continue
        for a in c.get('articles', []):
            t = int(a['releaseDate']); code = a.get('code', '')
            if t < P.now_ms() - 30 * 86400_000: continue      # only recent posts (old ones would come back after the cloud archives a month)
            rows.append((t + zlib.crc32(code.encode()) % 1000, [cat, seen, ' '.join(a['title'].split()), code]))
    have = _have('binance_announcements', sorted({P.iso(t)[:7] for t, _ in rows}))
    new = [r for r in rows if r[0] not in have]
    if new: P.merge('binance_announcements', ['catalog', 'first_seen_utc', 'title', 'code'], new)
    return [f'binance_announcements +{len(new)} new']


def polymarket():
    now = dt.datetime.now(dt.timezone.utc)
    if P.MONTHLY and now.minute >= 30: return ['polymarket_odds: skipped (hourly - the :00 run records it)']
    snap = P.now_ms() // 1000 * 1000; rows = []; done = set()
    for tag in ('crypto', 'economy'):
        ev = _get(f'https://gamma-api.polymarket.com/events?tag_slug={tag}&closed=false&active=true&limit=8&order=volume24hr&ascending=false')
        for e in ev:
            if e['id'] in done: continue
            done.add(e['id'])
            ms = sorted(e.get('markets', []), key=lambda m: -float(m.get('volume24hr') or 0))[:6]
            for m in ms:
                try: yes = json.loads(m.get('outcomePrices') or '[]')[0]
                except Exception: yes = ''
                rows.append((snap + len(rows), [tag, e.get('slug', '')[:80], ' '.join((m.get('question') or '').split())[:120], yes,
                                                 round(float(m.get('volume24hr') or 0)), round(float(m.get('liquidity') or 0)), (m.get('endDate') or '')[:10]]))
    if rows: P.merge('polymarket_odds', ['tag', 'event', 'question', 'yes_price', 'volume_24h_usd', 'liquidity_usd', 'end_date'], rows)
    return [f'polymarket_odds +{len(rows)} rows']


def run():
    out = []
    for f in (depth, announcements, polymarket):
        try: out += f()
        except Exception as e: out.append(f'{f.__name__} FAILED {type(e).__name__}: {e}')
    return out


if __name__ == '__main__':
    print(run())
