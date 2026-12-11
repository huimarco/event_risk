"""Activity API: existing application authentication applies to every route."""
from __future__ import annotations

import json
import base64
import math
import time
import uuid
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from .presentation import decorate,references,utc_time,venue_link
from .metrics import DEFINITIONS,METRIC_VERSION


def records(cur,sql,params=()):
    cur.execute(sql,params)
    cols=[d[0] for d in cur.description]
    return [dict(zip(cols,r)) for r in cur.fetchall()]


def decode(row,fields):
    for f in fields:
        if isinstance(row.get(f),str):row[f]=json.loads(row[f])
    return row


def metrics_ready(cur):
    return bool(cur.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='activity_metrics'").fetchone()[0])


def attach_metrics(cur,rows):
    found={}
    if rows and metrics_ready(cur):
        for offset in range(0,len(rows),500):
            part=rows[offset:offset+500]
            for r in records(cur,"SELECT * FROM activity_metrics WHERE metric_version=? AND episode_id IN ("+",".join("?" for _ in part)+")",[METRIC_VERSION]+[r["episode_id"] for r in part]):
                found[r["episode_id"]]=decode(r,["shock_details","liquidity_details"])
    for row in rows:
        metric=found.get(row["episode_id"])
        if metric and metric["updated_at"]<(row.get("updated_at") or 0):metric=None
        row["risk_metrics"]=metric or dict(metric_version=METRIC_VERSION,shock_percentile=None,shock_change=None,
            shock_status="pending",shock_details={},liquidity_ratio=None,liquidity_status="pending",liquidity_details={},updated_at=None)


class Review(BaseModel):
    label: Literal["worth_reviewing","public_information","inconclusive","external_finding"]
    note: str=Field(default="",max_length=4000)
    evidence_url: str=Field(default="",max_length=2000)
    reviewer: str=Field(default="analyst",max_length=100)


def install(app,db):
    router=APIRouter(prefix="/activity",tags=["Unusual activity"])

    def ready(cur):
        return cur.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='activity_episodes'").fetchone()[0]>0

    @router.get("/status")
    def status(cur=Depends(db)):
        if not ready(cur):return dict(initialized=False,status="waiting_for_worker",counts={})
        counts={name:cur.execute(f"SELECT count(*) FROM activity_{name}").fetchone()[0]
                for name in ("markets","trades","books","episodes","models","reviews")}
        labels=cur.execute("SELECT count(*),sum(CASE WHEN label=1 THEN 1 ELSE 0 END) FROM activity_episodes WHERE label IS NOT NULL").fetchone()
        counts.update(labelled=labels[0],positive_labels=labels[1] or 0)
        hb=records(cur,"SELECT * FROM activity_heartbeat ORDER BY updated_at DESC LIMIT 1")
        heartbeat=decode(hb[0],["details"]) if hb else None
        age=time.time()-heartbeat["updated_at"] if heartbeat else None
        coverage=records(cur,"SELECT venue,mode,state,count(*) markets FROM activity_coverage GROUP BY ALL ORDER BY venue,mode,state")
        runs=[decode(r,["stats"]) for r in records(cur,"SELECT * FROM activity_runs ORDER BY started_at DESC LIMIT 12")]
        return dict(initialized=True,status=heartbeat["details"].get("status","running") if age is not None and age<600 else "stale_or_starting",
                    heartbeat=heartbeat,heartbeat_age_seconds=age,counts=counts,coverage=coverage,runs=runs,
                    interpretation="Anomaly is a training-population percentile, not probability of insider trading. Repricing scores are experimental and uncalibrated.",
                    news_coverage="not collected",historical_depth="Only actual imported or captured books; no reconstructed history from trades alone.")

    @router.get("/models")
    def models(cur=Depends(db)):
        if not ready(cur):return dict(items=[])
        return dict(items=[decode(r,["metrics"]) for r in records(cur,"SELECT model_id,model_type,status,dataset_hash,feature_version,metrics,artifact_sha,updated_at FROM activity_models ORDER BY updated_at DESC LIMIT 20")])

    @router.get("/metrics")
    def metric_status(cur=Depends(db)):
        coverage=[];total=0
        if ready(cur):
            total=cur.execute("SELECT count(*) FROM activity_episodes").fetchone()[0]
            if metrics_ready(cur):
                coverage=records(cur,"""SELECT m.shock_status,m.liquidity_status,count(*) episodes,max(m.updated_at) computed_at
                 FROM activity_metrics m JOIN activity_episodes e USING(episode_id)
                 WHERE m.metric_version=? AND m.updated_at>=e.updated_at GROUP BY 1,2""",[METRIC_VERSION])
        return dict(definitions=DEFINITIONS,coverage=coverage,episodes=total,pending=max(0,total-sum(r["episodes"] for r in coverage)))

    @router.get("/coverage")
    def coverage(q:str="",limit:int=Query(100,ge=1,le=1000),cur=Depends(db)):
        if not ready(cur):return dict(items=[],archives=[])
        items=records(cur,"""SELECT m.*,c.mode,c.state,c.pages,c.rows_seen,c.first_ts,c.last_ts,c.error,c.updated_at AS coverage_updated
               FROM activity_markets m LEFT JOIN activity_coverage c USING(venue,market_id)
               WHERE lower(m.title) LIKE ? ORDER BY m.priority,m.title,c.mode LIMIT ?""",[f"%{q.lower()}%",limit])
        for row in items:
            row["first_execution_at"]=utc_time(row["first_ts"])
            row["last_execution_at"]=utc_time(row["last_ts"])
        return dict(items=items,archives=records(cur,"SELECT * FROM activity_archive ORDER BY updated_at DESC LIMIT 20"))

    @router.get("/episodes")
    def episodes(q:str="",venue:Literal["all","polymarket","kalshi"]="all",days:int=Query(365,ge=1,le=3650),
                 minimum:float=Query(0,ge=0,le=100),limit:int=Query(100,ge=1,le=500),
                 min_notional:float=Query(0,ge=0),
                 sort:Literal["anomaly","recent","shock","liquidity"]="anomaly",
                 min_shock:float=Query(0,ge=0,le=100),min_liquidity:float=Query(0,ge=0),cur=Depends(db)):
        if not ready(cur):return dict(items=[])
        model=cur.execute("SELECT model_id FROM activity_models ORDER BY updated_at DESC LIMIT 1").fetchone()
        has_metrics=metrics_ready(cur)
        metric_join=("LEFT JOIN activity_metrics rm ON rm.episode_id=e.episode_id AND rm.metric_version='"+METRIC_VERSION+"' AND rm.updated_at>=e.updated_at") if has_metrics else "LEFT JOIN (SELECT NULL::VARCHAR episode_id,NULL::DOUBLE shock_percentile,NULL::DOUBLE liquidity_ratio) rm ON false"
        order={"anomaly":"s.anomaly DESC NULLS LAST,e.notional DESC,e.cutoff_ts DESC","recent":"e.cutoff_ts DESC",
               "shock":"rm.shock_percentile DESC NULLS LAST,e.cutoff_ts DESC","liquidity":"rm.liquidity_ratio DESC NULLS LAST,e.cutoff_ts DESC"}[sort]
        sql=f"""SELECT e.episode_id,e.venue,e.market_id,e.asset_id,e.wallet,e.start_ts,e.cutoff_ts,e.direction,
            e.notional,e.n_fills,e.price,e.quality,e.features,e.label,e.label_details,m.title,
            s.model_id,s.anomaly,s.repricing_score,s.forecast_status,s.reasons,m.assets_json,e.updated_at
          FROM activity_episodes e JOIN activity_markets m USING(venue,market_id)
          LEFT JOIN activity_scores s ON s.episode_id=e.episode_id AND s.model_id=?
          {metric_join}
          WHERE lower(m.title) LIKE ? AND (?='all' OR e.venue=?) AND e.cutoff_ts>=?
            AND (coalesce(s.anomaly,0)>=?) AND e.notional>=?
            AND (?=0 OR rm.shock_percentile>=?) AND (?=0 OR rm.liquidity_ratio>=?) ORDER BY {order} LIMIT ?"""
        rows=records(cur,sql,[model[0] if model else "",f"%{q.lower()}%",venue,venue,time.time()-days*86400,minimum,min_notional,min_shock,min_shock,min_liquidity,min_liquidity,limit])
        attach_metrics(cur,rows)
        refs=references(cur,rows)
        for r in rows:
            decorate(r,refs.get((r["venue"],r["market_id"])),r.pop("assets_json"))
            r.pop("features",None)
        return dict(items=[decode(r,["quality","label_details","reasons"]) for r in rows],model_id=model[0] if model else None)

    @router.get("/episodes/{episode_id}")
    def detail(episode_id:str,cur=Depends(db)):
        if not ready(cur):raise HTTPException(404,"activity not initialized")
        rows=records(cur,"SELECT e.*,m.title,m.event_id,m.assets_json FROM activity_episodes e JOIN activity_markets m USING(venue,market_id) WHERE episode_id=?",[episode_id])
        if not rows:raise HTTPException(404,"episode not found")
        e=decode(rows[0],["features","quality","label_details"])
        attach_metrics(cur,[e])
        ref=references(cur,[e]).get((e["venue"],e["market_id"]),{})
        decorate(e,ref,e.pop("assets_json"))
        e["contract_url"]=venue_link(e["venue"],e["market_id"],ref,e["event_id"])
        params=[e["venue"],e["market_id"],e["asset_id"],e["wallet"],e["cutoff_ts"]-60,e["cutoff_ts"]]
        predicate="venue=? AND market_id=? AND asset_id=? AND coalesce(wallet,'')=coalesce(?,'') AND ts>=? AND ts<?"
        summary=records(cur,"SELECT count(*) AS n,max(ts) AS last_ts FROM activity_trades WHERE "+predicate,params)[0]
        executions=records(cur,"SELECT * FROM activity_trades WHERE "+predicate+" ORDER BY ts,trade_id LIMIT 1000",params)
        for t in executions:decorate(t,ref)
        e["first_execution_at"]=utc_time(e["start_ts"])
        e["last_execution_at"]=utc_time(summary["last_ts"])
        trades=records(cur,"SELECT * FROM activity_trades WHERE venue=? AND market_id=? AND asset_id=? AND ts BETWEEN ? AND ? ORDER BY ts LIMIT 1000",
                       [e["venue"],e["market_id"],e["asset_id"],e["start_ts"]-300,e["cutoff_ts"]+4800])
        scores=[decode(r,["reasons"]) for r in records(cur,"SELECT * FROM activity_scores WHERE episode_id=? ORDER BY updated_at DESC LIMIT 5",[episode_id])]
        reviews=records(cur,"SELECT * FROM activity_reviews WHERE episode_id=? ORDER BY updated_at DESC",[episode_id])
        return dict(episode=e,trades=trades,executions=executions,execution_count=summary["n"],executions_truncated=summary["n"]>len(executions),scores=scores,reviews=reviews,
                    market_node=f"mkt:{e['venue']}:{e['market_id']}")

    @router.get("/contracts/{venue}/{market_id}")
    def external_contract(venue:Literal["polymarket","kalshi"],market_id:str,cur=Depends(db)):
        if not ready(cur):raise HTTPException(404,"activity not initialized")
        markets=records(cur,"SELECT * FROM activity_markets WHERE venue=? AND market_id=?",[venue,market_id])
        if not markets:raise HTTPException(404,"market not found")
        ref=references(cur,markets).get((venue,market_id),{})
        url=venue_link(venue,market_id,ref,markets[0]["event_id"])
        if not url:raise HTTPException(502,"venue link temporarily unavailable")
        return dict(venue=venue,market_id=market_id,url=url)

    @router.post("/episodes/{episode_id}/reviews")
    def review(episode_id:str,body:Review,cur=Depends(db)):
        if not ready(cur) or not cur.execute("SELECT 1 FROM activity_episodes WHERE episode_id=?",[episode_id]).fetchone():
            raise HTTPException(404,"episode not found")
        if body.evidence_url and not body.evidence_url.startswith(("https://","http://")):
            raise HTTPException(422,"evidence URL must be http or https")
        if body.label=="external_finding" and not body.evidence_url:
            raise HTTPException(422,"external findings require an evidence URL")
        rid=uuid.uuid4().hex
        cur.execute("INSERT INTO activity_reviews VALUES (?,?,?,?,?,?,?)",[rid,episode_id,body.label,body.note,body.evidence_url,body.reviewer,time.time()])
        return dict(review_id=rid,episode_id=episode_id,label=body.label)

    @router.get("/dataset")
    def dataset(limit:int=Query(1000,ge=1,le=100000),cursor:str=Query("",max_length=2048),cur=Depends(db)):
        if not ready(cur):return dict(items=[])
        params=[];where=""
        if cursor:
            try:
                ts,eid=json.loads(base64.urlsafe_b64decode(cursor+"="*(-len(cursor)%4)))
                if not isinstance(ts,(int,float)) or not math.isfinite(ts) or not isinstance(eid,str) or len(eid)>128:raise ValueError()
            except Exception:raise HTTPException(422,"invalid dataset cursor")
            where=" WHERE cutoff_ts>? OR (cutoff_ts=? AND episode_id>?)";params=[ts,ts,eid]
        rows=records(cur,"SELECT * FROM activity_episodes"+where+" ORDER BY cutoff_ts,episode_id LIMIT ?",params+[limit+1])
        more=len(rows)>limit;rows=rows[:limit]
        next_cursor=base64.urlsafe_b64encode(json.dumps([rows[-1]["cutoff_ts"],rows[-1]["episode_id"]]).encode()).decode().rstrip("=") if more else None
        refs=references(cur,rows)
        for r in rows:decorate(r,refs.get((r["venue"],r["market_id"])))
        attach_metrics(cur,rows)
        return dict(items=[decode(r,["features","quality","label_details"]) for r in rows],next_cursor=next_cursor,
                    target="Observed persistent repricing; no inferred insider ground truth")

    app.include_router(router)
