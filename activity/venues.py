"""Public execution history with explicit pagination coverage and resumable cursors."""
from __future__ import annotations

import json
import os
import time
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .core import epoch, normalize_trade

POLY = "https://data-api.polymarket.com/v2"
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"


def session():
    s = requests.Session()
    s.headers["User-Agent"] = "EventRisk-Activity/1.0 public-market-research"
    s.mount("https://", HTTPAdapter(max_retries=Retry(total=3, backoff_factor=1,
                  status_forcelist=[429, 500, 502, 503, 504], respect_retry_after_header=True)))
    return s


def trade_page(http, market, cursor=None, historical=False):
    venue = market["venue"]
    if venue == "polymarket":
        params = dict(condition=market["condition_id"], limit=500)
        if cursor:
            params["cursor"] = cursor
        response = http.get(f"{POLY}/trades", params=params, timeout=30)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError("unexpected Polymarket trades envelope")
        rows = payload["data"]
        page = payload.get("pagination")
        if not isinstance(page, dict) or "next_cursor" not in page:
            raise ValueError("missing Polymarket pagination; coverage cannot be established")
        next_cursor = page["next_cursor"]
    else:
        params = dict(ticker=market["market_id"], limit=1000)
        if cursor:
            params["cursor"] = cursor
        route = "/historical/trades" if historical else "/markets/trades"
        response = http.get(KALSHI + route, params=params, timeout=30)
        response.raise_for_status()
        payload = response.json()
        rows = payload.get("trades")
        if not isinstance(rows, list) or "cursor" not in payload:
            raise ValueError("unexpected Kalshi trades envelope")
        next_cursor = payload["cursor"] or None
    normalized, invalid = [], 0
    for row in rows:
        try:
            normalized.append(normalize_trade(row, venue, market["market_id"], market.get("condition_id")))
        except (ValueError, TypeError, KeyError):
            invalid += 1
    if cursor and next_cursor == cursor:
        raise ValueError("venue repeated cursor without advancing")
    return normalized, next_cursor, dict(rows=len(rows), invalid=invalid, payload=payload)


def backfill_market(store, http, market, max_pages=10, archive=None, mode="history"):
    """Bounded work slice; cursor never reset on a failed request. Both Kalshi partitions read."""
    venue, mid = market["venue"], market["market_id"]
    partitions = [False, True] if venue == "kalshi" and mode == "history" else [False]
    total = 0
    for historical in partitions:
        kind = mode + ("_archive" if historical else "")
        cid = f"{venue}:{mid}:{kind}"
        previous = store.rows("SELECT * FROM activity_coverage WHERE coverage_id=?", (cid,))
        fields = {"cursor", "pages", "rows_seen", "first_ts", "last_ts", "state", "error"}
        state = {k:v for k,v in previous[0].items() if k in fields} if previous else dict(cursor=None, pages=0, rows_seen=0, first_ts=None, last_ts=None)
        if mode == "history" and state.get("state") in {"complete", "complete_with_rejected_rows"}:
            continue
        cursor = state["cursor"] if mode == "history" else None
        stop_ts = state["last_ts"] - 2 if mode == "live" and state["last_ts"] is not None else None
        if mode == "live" and state["cursor"]:
            try:
                backlog = json.loads(state["cursor"])
                cursor, stop_ts = backlog["cursor"], backlog["stop_ts"]
            except (ValueError, TypeError, KeyError):
                cursor = None
        for _ in range(max_pages):
            try:
                rows, next_cursor, info = trade_page(http, market, cursor, historical)
                observed = time.time()
                if archive:
                    archive.write(dict(source=f"{venue}_trades", market_id=mid, received_at=observed,
                                       request_cursor=cursor, historical=historical, payload=info["payload"]))
                known={r["trade_id"] for r in store.rows("SELECT trade_id FROM activity_trades WHERE trade_id IN ("+",".join("?" for _ in rows)+")",[r["trade_id"] for r in rows])} if rows else set()
                unseen=[r for r in rows if r["trade_id"] not in known]
                if unseen:store.mark_dirty(venue,mid,min(r["ts"] for r in unseen),max(r["ts"] for r in unseen))
                count = store.put("activity_trades", [r | dict(source="historical_api" if mode == "history" else "live_api", updated_at=observed) for r in unseen], ignore=True)
                total += count
                timestamps = [r["ts"] for r in rows]
                done = next_cursor is None
                coverage_state = ("complete_with_rejected_rows" if info["invalid"] else "complete") if done else "partial"
                checkpoint = next_cursor
                if mode == "live":
                    done = done or stop_ts is None or bool(timestamps and min(timestamps) <= stop_ts)
                    coverage_state = ("initial_tail_only" if stop_ts is None else "caught_up_since_checkpoint") if done else "partial"
                    checkpoint = None if done else json.dumps(dict(cursor=next_cursor, stop_ts=stop_ts))
                state.update(cursor=checkpoint, pages=state["pages"]+1,
                             rows_seen=state["rows_seen"]+info["rows"],
                             first_ts=min([x for x in [state["first_ts"], *timestamps] if x is not None], default=None),
                             last_ts=max([x for x in [state["last_ts"], *timestamps] if x is not None], default=None),
                             state=coverage_state,
                             error=f"rejected_rows_this_page={info['invalid']}" if info["invalid"] else None)
                store.put("activity_coverage", [dict(coverage_id=cid, venue=venue, market_id=mid, mode=kind,
                                                     updated_at=observed, **state)])
                cursor = next_cursor
                if done:
                    break
                time.sleep(.1)
            except Exception as exc:
                state.update(state="error", error=f"{type(exc).__name__}: {str(exc)[:250]}")
                store.put("activity_coverage", [dict(coverage_id=cid, venue=venue, market_id=mid, mode=kind,
                                                     updated_at=time.time(), **state)])
                break
    return total


def discover(remote, store, limit=2000):
    # Graph membership supplies scope; leadership gets priority, without volume filtering.
    cursor = remote.execute("""SELECT venue,market_id,event_id,event_title,title,condition_id,
          clob_token_ids,epoch(close_time) FROM v_market_latest
        WHERE ((venue='polymarket' AND condition_id IS NOT NULL) OR venue='kalshi')
          AND (('mkt:'||venue||':'||market_id) IN
                (SELECT node_id FROM nodes_asof(current_timestamp,current_timestamp) WHERE node_type='market')
               OR regexp_matches(lower(event_title||' '||title),'ceo|resign|rejoin|reinstat|jensen|nvidia'))
        ORDER BY CASE WHEN lower(event_title||' '||title) LIKE '%jensen%'
                        OR lower(event_title||' '||title) LIKE '%nvidia%' THEN 0
                      WHEN regexp_matches(lower(event_title||' '||title), 'ceo|resign|rejoin|reinstat') THEN 1
                      ELSE 2 END, first_seen_at DESC LIMIT ?""", [limit])
    candidates = cursor.fetchall()
    graph_ids = {r[0] for r in remote.execute("SELECT node_id FROM nodes_asof(current_timestamp,current_timestamp) WHERE node_type='market'").fetchall()}
    try:
        resolved={(v,m):t or 0 for v,m,t in remote.execute("SELECT venue,market_id,min(epoch(resolved_at)) FROM market_resolutions GROUP BY venue,market_id").fetchall()}
    except Exception:
        resolved={}
    records = []
    for venue, mid, event, event_title, title, condition, assets, close in candidates:
        text = f"{event_title} {title}".lower()
        priority = 0 if any(s in text for s in ("jensen", "nvidia")) else 1 if any(s in text for s in ("ceo", "resign", "rejoin", "reinstat")) else 2
        if priority == 2 and f"mkt:{venue}:{mid}" not in graph_ids:
            continue
        records.append(dict(market_key=f"{venue}:{mid}", venue=venue,market_id=mid,
                         event_id=event, title=title or event_title, condition_id=condition,
                         assets_json=assets or "[]", close_ts=resolved.get((venue,mid),close),priority=priority, updated_at=time.time()))
    return store.put("activity_markets", records)


def is_live_market(http,market):
    """Scheduled close isn't sufficient: contracts can resolve early, including CEO returns."""
    if market["venue"]=="polymarket":
        r=http.get(f"https://gamma-api.polymarket.com/markets/{market['market_id']}",timeout=20)
        r.raise_for_status();m=r.json()
        return bool(m.get("active") and not m.get("closed") and m.get("enableOrderBook",True))
    r=http.get(f"{KALSHI}/markets/{market['market_id']}",timeout=20);r.raise_for_status()
    return r.json().get("market",{}).get("status") in {"open","active"}
