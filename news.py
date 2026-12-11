"""News recorder (owner's go 11 Dec 2026): crypto headlines from free RSS feeds + the Crypto Fear & Greed index.

Headlines have no free archive with exact times, so we record them ourselves from now on (raw text only - labels come later, by any
labeller: keyword rules, a local model, Claude or Jev; nothing is labelled here). Runs inside the collector: cloud every 30 min (24/7)
and the PC hourly; the PC also gets the cloud's rows through import_cloud (generic collector merge).

Files (pos_common.merge - one row per headline):
  news_headlines   key = published time (ms) + a 0-999 ms offset from the link's crc32 (keeps headlines from the same second apart)
                   columns: source, first_seen_utc (when WE first saw it - use this as "known at" in tests), title, summary (<= 300 chars), link
  fear_greed       Crypto Fear & Greed index (alternative.me), one row per day: value 0-100, label. Free full history (fetch_fear_greed(full=True)).
A headline already recorded is never rewritten here (its first_seen_utc stays the first sighting).
"""
import os, sys, re, html, zlib, datetime as dt, urllib.request
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pos_common as P

FEEDS = {
    'coindesk': 'https://feeds.feedburner.com/CoinDesk',   # the direct feed answers 429 (rate limit) - feedburner copy
    'cointelegraph': 'https://cointelegraph.com/rss',
    'theblock': 'https://www.theblock.co/rss.xml',
    'decrypt': 'https://decrypt.co/feed',
    'bitcoinmagazine': 'https://bitcoinmagazine.com/.rss/full/',
    'cryptoslate': 'https://cryptoslate.com/feed/',
}
COLS = ['source', 'first_seen_utc', 'title', 'summary', 'link']
UA = {'User-Agent': 'Mozilla/5.0 (compatible; research-collector)'}


def _clean(s, n=None):
    s = html.unescape(re.sub(r'<[^>]+>', ' ', s or '')); s = re.sub(r'\s+', ' ', s).strip()
    return s[:n] if n else s


def _when(txt):
    if not txt: return None
    try: d = parsedate_to_datetime(txt)
    except Exception:
        try: d = dt.datetime.fromisoformat(txt.replace('Z', '+00:00'))
        except Exception: return None
    if d.tzinfo is None: d = d.replace(tzinfo=dt.timezone.utc)
    return int(d.timestamp())


def _items(xml_bytes):
    root = ET.fromstring(xml_bytes)
    out = []
    for it in root.iter():
        tag = it.tag.split('}')[-1]
        if tag not in ('item', 'entry'): continue
        g = {c.tag.split('}')[-1]: c for c in it}
        title = _clean(g['title'].text if 'title' in g else '')
        link = ''
        if 'link' in g: link = (g['link'].text or g['link'].get('href') or '').strip()
        when = _when((g.get('pubDate') if g.get('pubDate') is not None else g.get('published') if g.get('published') is not None else g.get('updated')).text
                     if any(k in g for k in ('pubDate', 'published', 'updated')) else None)
        summ = _clean((g['description'].text if 'description' in g else (g['summary'].text if 'summary' in g else '')), 300)
        if title and link and when: out.append((when, title, summ, link))
    return out


def _have_keys(name, months):
    keys = set()
    for m in months:
        _, have = P.read(f'{name}_{m}' if P.MONTHLY else name)
        keys |= set(have)
        if not P.MONTHLY: break
    return keys


def headlines():
    now = P.now_ms(); seen = P.iso(now); rows = []; per = []
    for src, url in FEEDS.items():
        try:
            data = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30).read()
            items = _items(data)
        except Exception as e:  # one feed failing never stops the others
            per.append(f'{src} FAILED {type(e).__name__}'); continue
        for when, title, summ, link in items:
            if when * 1000 > now + 3600_000: continue            # feeds with future dates: skip
            rows.append((when * 1000 + zlib.crc32(link.encode()) % 1000, [src, seen, title, summ, link]))
        per.append(f'{src} {len(items)}')
    months = sorted({P.iso(t)[:7] for t, _ in rows})
    have = _have_keys('news_headlines', months)
    new = [(t, v) for t, v in rows if t not in have]
    if new: P.merge('news_headlines', COLS, new)
    return [f"news_headlines +{len(new)} new ({', '.join(per)})"]


def fear_greed(full=False):
    url = f"https://api.alternative.me/fng/?limit={0 if full else 10}&format=json"
    import json
    d = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30).read())['data']
    a, n = P.merge('fear_greed', ['value', 'label'], [(int(x['timestamp']) * 1000, [x['value'], x['value_classification']]) for x in d])
    return [f'fear_greed +{a} ({n} days)']


def run():
    out = []
    for f in (headlines, fear_greed):
        try: out += f()
        except Exception as e: out.append(f'{f.__name__} FAILED {type(e).__name__}: {e}')
    return out


if __name__ == '__main__':
    if '--full-fear-greed' in sys.argv: print(fear_greed(full=True))
    print(run())
