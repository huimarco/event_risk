"""Auditable, point-in-time descriptive risk metrics; independent of model scores."""
from __future__ import annotations

import bisect
from collections import Counter, defaultdict
import json
import math
import statistics
import time

from .core import digest

METRIC_VERSION = "activity-risk-v1"
WINDOW = 300
LOOKBACK = 30 * 86400
MAX_PRICE_AGE = 60
MIN_SAMPLES = 100
MIN_DAYS = 3
MAX_BOOK_AGE = 60
BAND = .05
DEFINITIONS = dict(
    version=METRIC_VERSION,
    shock=dict(name="Probability-shock percentile",window_seconds=WINDOW,lookback_days=30,
        minimum_samples=MIN_SAMPLES,minimum_utc_days=MIN_DAYS,max_price_age_seconds=MAX_PRICE_AGE,
        formula="100 × (earlier absolute moves strictly smaller + half equal moves) / sample count",
        baseline="Same venue, market and outcome token; non-overlapping UTC five-minute windows ending at or before the current window starts",
        source="Median execution price at the latest observed timestamp at each endpoint; trade-price proxy, not quoted probability",
        limitations="Captured history only; bid/ask bounce can affect execution prices. Not conditioned on probability level or time to expiry. Percentile is not a forecast probability."),
    liquidity=dict(name="Liquidity consumption",band_probability_points=5,max_book_age_seconds=MAX_BOOK_AGE,
        formula="BUY contract quantity / ask quantity within five points of best ask; SELL quantity / bid quantity within five points of best bid",
        snapshot="Latest captured book strictly before the first episode execution",
        mixed="BUY and SELL computed separately; headline is the larger available ratio only when every used side is valid",
        limitations="Trade size relative to displayed depth, not proven depletion or aggressor flow. One preceding snapshot; replenishment, hidden orders and cancellations are unobserved. Ratios may exceed 100%."))


def finite(value):
    try:return math.isfinite(float(value))
    except (TypeError,ValueError):return False


def fetch(cur,sql,params=()):
    cur.execute(sql,params);cols=[d[0] for d in cur.description]
    return [dict(zip(cols,r)) for r in cur.fetchall()]


class ShockHistory:
    def __init__(self,trades):
        rows=sorted((r for r in trades if finite(r.get("ts")) and finite(r.get("price")) and 0<float(r["price"])<1),key=lambda r:(r["ts"],r["trade_id"]))
        prices=defaultdict(list)
        for r in rows:prices[float(r["ts"])].append(float(r["price"]))
        self.times=sorted(prices);self.prices=[statistics.median(prices[t]) for t in self.times]
        # Only candidate grid endpoints close to real observations; never generate long gaps.
        ends=sorted({math.ceil(t/WINDOW)*WINDOW for t in self.times if math.ceil(t/WINDOW)*WINDOW-t<=MAX_PRICE_AGE})
        self.samples=[]
        for end in ends:
            a,b=self.at(end-WINDOW),self.at(end)
            if a and b:self.samples.append((end,round(abs(b[1]-a[1]),12)))
        self.ends=[p[0] for p in self.samples]
        self.lo=self.hi=0;self.values=[];self.days=Counter();self.last_cutoff=None;self.last_result=None

    def at(self,target,exclusive=False):
        i=(bisect.bisect_left(self.times,target) if exclusive else bisect.bisect_right(self.times,target))-1
        return (self.times[i],self.prices[i]) if i>=0 and target-self.times[i]<=MAX_PRICE_AGE else None

    def measure(self,cutoff):
        if cutoff==self.last_cutoff:return self.last_result
        result=self._measure(cutoff)
        self.last_cutoff=cutoff;self.last_result=result
        return result

    def _measure(self,cutoff):
        start=cutoff-WINDOW
        lo=bisect.bisect_left(self.ends,cutoff-LOOKBACK+WINDOW)
        hi=bisect.bisect_right(self.ends,start)
        samples=self.samples[lo:hi]
        if lo<self.lo or hi<self.hi:
            self.values=sorted(v for _,v in samples);self.days=Counter(int(t//86400) for t,_ in samples)
        else:
            for t,v in self.samples[self.lo:min(lo,self.hi)]:
                self.values.pop(bisect.bisect_left(self.values,v));self.days[int(t//86400)]-=1
                if not self.days[int(t//86400)]:del self.days[int(t//86400)]
            for t,v in self.samples[max(self.hi,lo):hi]:
                bisect.insort(self.values,v);self.days[int(t//86400)]+=1
        self.lo,self.hi=lo,hi;days=len(self.days)
        a,b=self.at(start),self.at(cutoff,exclusive=True)
        details=dict(window_seconds=WINDOW,source="execution_price_proxy",sample_count=len(samples),
                     sample_utc_days=days,baseline_first_end=samples[0][0] if samples else None,
                     baseline_last_end=samples[-1][0] if samples else None,
                     start_price=a[1] if a else None,end_price=b[1] if b else None,
                     start_observed_ts=a[0] if a else None,end_observed_ts=b[0] if b else None)
        change=round(b[1]-a[1],12) if a and b else None
        if not a or not b:return None,change,"missing_window_prices",details
        if len(samples)<MIN_SAMPLES or days<MIN_DAYS:return None,change,"insufficient_history",details
        values=self.values;move=round(abs(change),12)
        left,right=bisect.bisect_left(values,move),bisect.bisect_right(values,move)
        details.update(baseline_median_abs_move=statistics.median(values),smaller_samples=left,equal_samples=right-left)
        return 100*(left+.5*(right-left))/len(values),change,"available",details


def valid_levels(value):
    if isinstance(value,str):value=json.loads(value)
    result={}
    for level in value or []:
        p,q=(level.get("price"),level.get("size")) if isinstance(level,dict) else level[:2]
        if not finite(p) or not finite(q) or not 0<=float(p)<=1 or float(q)<0:raise ValueError("invalid level")
        if float(q)>0:result[float(p)]=result.get(float(p),0)+float(q)
    return sorted(result.items())


def liquidity(episode,fills,books,book_times=None):
    start=episode["start_ts"]
    details=dict(band_probability_points=5,book_ts=None,book_age_seconds=None,book_source=None,sides={})
    times=book_times if book_times is not None else [b["ts"] for b in books]
    i=bisect.bisect_left(times,start)-1
    if i<0:return None,"no_preceding_book",details
    book=books[i];details.update(book_ts=book["ts"],book_age_seconds=start-book["ts"],book_source=book.get("source"))
    if start-book["ts"]>MAX_BOOK_AGE:return None,"stale_book",details
    if len(fills)!=episode["n_fills"]:return None,"incomplete_execution_data",details
    quantities={"BUY":0.,"SELL":0.}
    for fill in fills:
        if fill.get("side") not in quantities or not finite(fill.get("size")) or float(fill["size"])<=0:
            return None,"invalid_execution_data",details
        quantities[fill["side"]]+=float(fill["size"])
        if not finite(quantities[fill["side"]]):return None,"invalid_execution_data",details
    try:
        bids,asks=valid_levels(book["bids"]),valid_levels(book["asks"])
    except (ValueError,TypeError,KeyError,IndexError):return None,"invalid_book",details
    if not bids or not asks:return None,"empty_book_side",details
    bid,ask=bids[-1][0],asks[0][0]
    if bid>ask:return None,"crossed_book",details
    for side,quantity in quantities.items():
        if not quantity:continue
        depth=sum(q for p,q in asks if p<=ask+BAND+1e-12) if side=="BUY" else sum(q for p,q in bids if p>=bid-BAND-1e-12)
        if not depth:return None,"empty_book_side",details
        details["sides"][side]=dict(executed_quantity=quantity,depth_quantity=depth,ratio=quantity/depth,
                                      book_side="ask" if side=="BUY" else "bid",best_price=ask if side=="BUY" else bid)
    if not details["sides"]:return None,"incomplete_execution_data",details
    return max(s["ratio"] for s in details["sides"].values()),"available",details


def calculate(episodes,trades,books):
    by_asset=defaultdict(list);book_assets=defaultdict(list)
    for t in trades:by_asset[t["asset_id"]].append(t)
    for b in books:book_assets[b["asset_id"]].append(b)
    histories={a:ShockHistory(rows) for a,rows in by_asset.items()}
    fills=defaultdict(list)
    for t in trades:fills[(t["asset_id"],t.get("wallet") or "",int(t["ts"]//60))].append(t)
    for bs in book_assets.values():bs.sort(key=lambda b:(b["ts"],b["book_id"]))
    book_times={a:[b["ts"] for b in rows] for a,rows in book_assets.items()}
    empty=ShockHistory([])
    result=[]
    for e in sorted(episodes,key=lambda r:(r["cutoff_ts"],r["episode_id"])):
        percentile,change,shock_status,shock_details=histories.get(e["asset_id"],empty).measure(e["cutoff_ts"])
        selected=fills[(e["asset_id"],e.get("wallet") or "",int((e["cutoff_ts"]-60)//60))]
        ratio,liquidity_status,liquidity_details=liquidity(e,selected,book_assets[e["asset_id"]],book_times.get(e["asset_id"],[]))
        result.append(dict(episode_id=e["episode_id"],venue=e["venue"],market_id=e["market_id"],metric_version=METRIC_VERSION,
                           shock_percentile=percentile,shock_change=change,shock_status=shock_status,shock_details=shock_details,
                           liquidity_ratio=ratio,liquidity_status=liquidity_status,liquidity_details=liquidity_details))
    return result


def metric_queue(pending):
    """Share each batch between live refreshes and untouched history; favor rich history first."""
    history=sorted((x for x in pending if not x[2]),key=lambda x:(-(x[0].get("tn") or 0),-x[0]["latest"]))
    changed=sorted((x for x in pending if x[2]),key=lambda x:x[2]["updated_at"])
    result=[]
    for offset in range(0,max(len(history),len(changed)),5):
        result.extend(changed[offset:offset+5]);result.extend(history[offset:offset+5])
    return result


def metric_batches(queue):
    """Bound aggregate source memory; a large market is loaded on its own."""
    part=[];size=0
    for item in queue:
        c=item[0];rows=2*c.get("n",0)+(c.get("tn") or 0)+(c.get("bn") or 0)
        if part and (len(part)>=10 or size+rows>50000):
            yield part;part=[];size=0
        part.append(item);size+=rows
    if part:yield part


def refresh_metrics(store,remote,max_markets=100,budget_seconds=30):
    """Resumable, bounded backfill from FULL published history, not the compacted worker cache."""
    started=time.monotonic();now=time.time()
    candidates=fetch(remote,"""WITH e AS (
       SELECT venue,market_id,count(*) n,max(updated_at) u,max(cutoff_ts) latest FROM activity_episodes GROUP BY 1,2),
       t AS (SELECT venue,market_id,count(*) n,max(updated_at) u FROM activity_trades GROUP BY 1,2),
       b AS (SELECT venue,market_id,count(*) n,max(updated_at) u FROM activity_books GROUP BY 1,2)
       SELECT e.*,t.n tn,t.u tu,b.n bn,b.u bu FROM e LEFT JOIN t USING(venue,market_id)
       LEFT JOIN b USING(venue,market_id) ORDER BY latest DESC""")
    progress={(r["venue"],r["market_id"]):r for r in store.rows("SELECT * FROM activity_metric_progress")}
    pending=[]
    for c in candidates:
        signature=digest([METRIC_VERSION,c])
        old=progress.get((c["venue"],c["market_id"]))
        if not old or signature!=old["signature"]:pending.append((c,signature,old))
    pending=metric_queue(pending)
    done=rows=0
    for part in metric_batches(pending[:max_markets]):
        if done and time.monotonic()-started>=budget_seconds:break
        predicate="(venue,market_id) IN ("+",".join("(?,?)" for _ in part)+")"
        params=[v for c,_,_ in part for v in (c["venue"],c["market_id"])]
        groups={name:defaultdict(list) for name in ("episodes","trades","books","metrics")}
        for name in groups:
            for r in fetch(remote,"SELECT * FROM activity_"+name+" WHERE "+predicate,params):
                groups[name][(r["venue"],r["market_id"])].append(r)
        updates=[]
        for c,signature,_ in part:
            key=(c["venue"],c["market_id"])
            previous={r["episode_id"]:r for r in groups["metrics"][key]}
            episode_updates={e["episode_id"]:e.get("updated_at") or 0 for e in groups["episodes"][key]}
            for r in calculate(groups["episodes"][key],groups["trades"][key],groups["books"][key]):
                old=previous.get(r["episode_id"])
                if not old or old["updated_at"]<episode_updates[r["episode_id"]] or any((json.dumps(v,sort_keys=True) if isinstance(v,dict) else v)!=old[k] for k,v in r.items()):
                    updates.append(r|dict(updated_at=time.time()))
            rows+=store.put("activity_metrics",updates);updates=[]
            # Mirror before advancing the checkpoint: interrupted publications are safely retried.
            done+=1
        store.mirror(remote)
        for c,signature,_ in part:
            store.con.execute("INSERT OR REPLACE INTO activity_metric_progress VALUES (?,?,?,?)",(c["venue"],c["market_id"],signature,now))
        store.con.commit()
        store.compact()
    return dict(markets_processed=done,markets_pending=max(0,len(pending)-done),rows_updated=rows,
                metric_version=METRIC_VERSION,seconds=round(time.monotonic()-started,2))
