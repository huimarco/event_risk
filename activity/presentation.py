"""Read-side contract labels, venue links and source execution timestamps."""
from datetime import datetime, timezone
from functools import lru_cache
import json
import math
import re
import time
import unicodedata
from urllib.parse import quote, urlencode

import duckdb
import requests


def utc_time(value):
    if value is None or not math.isfinite(float(value)):
        return None
    dt=datetime.fromtimestamp(float(value),timezone.utc)
    text=dt.strftime("%Y-%m-%dT%H:%M:%S")
    if dt.microsecond:text+="."+f"{dt.microsecond:06d}".rstrip("0")
    return text+"Z"


def parsed(value):
    if isinstance(value,str):
        try:return json.loads(value)
        except (ValueError,TypeError):return []
    return value or []


def references(cur,rows):
    keys=sorted({(r["venue"],r["market_id"]) for r in rows if r.get("venue") and r.get("market_id")})
    result={}
    for offset in range(0,len(keys),500):
        part=keys[offset:offset+500]
        try:
            cur.execute("SELECT venue,market_id,event_id,series_id,title,event_title,clob_token_ids,outcomes FROM v_market_latest WHERE (venue,market_id) IN ("+",".join("(?,?)" for _ in part)+")",[v for pair in part for v in pair])
            names=[d[0] for d in cur.description]
            for values in cur.fetchall():
                row=dict(zip(names,values));result[(row["venue"],row["market_id"])]=row
        except duckdb.CatalogException:
            break  # independent activity fixtures/archives may not have the source catalog
    return result


def outcome(venue,asset,reference=None,assets_json=None):
    if venue=="kalshi":return "YES"  # public tape is normalized on the YES book
    reference=reference or {}
    assets=parsed(reference.get("clob_token_ids") or assets_json)
    labels=parsed(reference.get("outcomes"))
    asset=str(asset or "")
    if asset in [str(a) for a in assets]:
        index=[str(a) for a in assets].index(asset)
        if index<len(labels):return str(labels[index]).upper()
    # Literal fixture/legacy outcome identifiers are unambiguous; opaque token ids are not.
    return asset.upper() if asset.upper() in {"YES","NO"} else "UNKNOWN"


def decorate(row,reference=None,assets_json=None):
    row["outcome"]=outcome(row["venue"],row.get("asset_id"),reference,assets_json)
    features=parsed(row.get("features"))
    fraction=features.get("buy_fraction") if isinstance(features,dict) else None
    side=row.get("side")
    direction=row.get("direction") or 0
    row["action"]=side if side in {"BUY","SELL"} else "MIXED" if fraction is not None and 0<fraction<1 else "BUY" if direction>0 else "SELL" if direction<0 else "UNKNOWN"
    position=row["outcome"]
    if row["action"]=="SELL" and position in {"YES","NO"}:position="NO" if position=="YES" else "YES"
    if row["action"] in {"MIXED","UNKNOWN"}:position=row["action"]
    row["exposure"]=position
    row["trade_description"]=("Mixed BUY/SELL " if row["action"]=="MIXED" else row["action"]+" ")+row["outcome"]
    row["execution_at"]=utc_time(row.get("ts",row.get("start_ts")))
    if "cutoff_ts" in row:row["feature_cutoff_at"]=utc_time(row["cutoff_ts"])
    return row


def _get(url):
    r=requests.get(url,timeout=5,headers={"User-Agent":"EventRisk-contract-links/1.0"})
    r.raise_for_status()
    return r.json()


def slug(value):
    text=unicodedata.normalize("NFKD",str(value)).encode("ascii","ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+","-",text).strip("-")


@lru_cache(maxsize=2048)
def _venue_link(venue,market_id,event_id,series_id,bucket):
    if venue=="polymarket":
        market=_get("https://gamma-api.polymarket.com/markets/"+quote(market_id,safe=""))
        events=market.get("events") or []
        event_slug=next((e.get("slug") for e in events if e.get("slug")),None)
        if not event_slug and event_id:
            event_slug=_get("https://gamma-api.polymarket.com/events/"+quote(event_id,safe="")).get("slug")
        market_slug=market.get("slug")
        if event_slug and market_slug:
            return "https://polymarket.com/event/"+quote(event_slug,safe="")+"/"+quote(market_slug,safe="")
    elif venue=="kalshi":
        if not event_id or not series_id:
            market=_get("https://api.elections.kalshi.com/trade-api/v2/markets/"+quote(market_id,safe="")).get("market",{})
            event_id=event_id or market.get("event_ticker")
        if not series_id and event_id:
            event=_get("https://api.elections.kalshi.com/trade-api/v2/events/"+quote(event_id,safe="")).get("event",{})
            series_id=event.get("series_ticker")
        if series_id and event_id:
            series=_get("https://api.elections.kalshi.com/trade-api/v2/series/"+quote(series_id,safe="")).get("series",{})
            name=slug(series.get("title") or series_id)
            return f"https://kalshi.com/markets/{quote(series_id.lower(),safe='')}/{name}/{quote(event_id.lower(),safe='')}?"+urlencode({"market":market_id})
    return None


def venue_link(venue,market_id,reference=None,event_id=None):
    reference=reference or {}
    try:
        return _venue_link(venue,str(market_id),str(reference.get("event_id") or event_id or ""),
                           str(reference.get("series_id") or ""),int(time.time()//3600))
    except (requests.RequestException,ValueError,TypeError):
        return None
