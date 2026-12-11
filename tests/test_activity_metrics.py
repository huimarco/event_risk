"""Derived metrics: sample selection, leakage, depth units, durability and API behavior."""
import time

import duckdb
import pytest
from fastapi import FastAPI,Depends,Header,HTTPException
from fastapi.testclient import TestClient

from activity.metrics import ShockHistory,calculate,liquidity,refresh_metrics,metric_queue,metric_batches,METRIC_VERSION,MAX_PRICE_AGE
from activity.store import Store
from activity.api import install
from activity.stream import BookStream


def trade(i,ts,price=.2,side="BUY",size=10,asset="YES",wallet="w"):
    return dict(trade_id=str(i),venue="kalshi",market_id="m",asset_id=asset,wallet=wallet,ts=ts,
                price=price,side=side,size=size,notional=price*size,updated_at=time.time())


def episode(ts,n=1,asset="YES",id="e"):
    return dict(episode_id=id,venue="kalshi",market_id="m",asset_id=asset,wallet="w",start_ts=ts,
                cutoff_ts=(ts//60+1)*60,n_fills=n,updated_at=time.time())


def book(ts,bids=None,asks=None):
    return dict(book_id=str(ts),venue="kalshi",market_id="m",asset_id="YES",ts=ts,source="fixture",
                bids=bids if bids is not None else [[.18,50],[.13,50],[.129,10000]],
                asks=asks if asks is not None else [[.20,100],[.25,100],[.251,10000]],updated_at=time.time())


def history(n=900,price=.2):
    return [trade(i,(i+1)*300-1,price=price) for i in range(n)]


def test_shock_requires_independent_windows_and_days_then_ranks_absolute_moves():
    rows=history();cutoff=rows[-1]["ts"]+1
    rows[-1]["price"]=.35
    percentile,change,status,d=ShockHistory(rows).measure(cutoff)
    assert status=="available" and percentile==100 and change==pytest.approx(.15)
    assert d["sample_count"]>=100 and d["sample_utc_days"]>=3
    assert d["baseline_last_end"]<=cutoff-300
    assert ShockHistory(history(120)).measure(36000)[2]=="insufficient_history"  # 120 windows on just one date
    falling=history();falling[-1]["price"]=.05
    result=ShockHistory(falling).measure(cutoff)
    assert result[0]==100 and result[1]==pytest.approx(-.15)


def test_percentile_ties_are_midrank_not_all_100_and_future_data_cannot_change_past():
    rows=history();cutoff=rows[-1]["ts"]+1
    before=ShockHistory(rows).measure(cutoff)
    assert before[0]==50
    after=ShockHistory(rows+[trade("future",cutoff+1,.99)]).measure(cutoff)
    assert after==before


def test_same_timestamp_prices_use_median_without_arbitrary_execution_id_order():
    rows=history();cutoff=rows[-1]["ts"]+1
    ts=rows[-1]["ts"]
    a=ShockHistory(rows+[trade("z",ts,.8)]).measure(cutoff)
    b=ShockHistory(rows+[trade("000",ts,.8)]).measure(cutoff)
    assert a==b and a[3]["end_price"]==.5


def test_shock_missing_and_stale_endpoints_are_unavailable_not_zero():
    rows=history();cutoff=rows[-1]["ts"]+1
    result=ShockHistory(rows[:-1]).measure(cutoff)
    assert result[0] is None and result[1] is None and result[2]=="missing_window_prices"
    result=ShockHistory(rows).measure(cutoff+MAX_PRICE_AGE+1)
    assert result[2]=="missing_window_prices"


def test_rolling_baseline_is_30_days_and_matches_fresh_recalculation_in_either_order():
    rows=history(10000);h=ShockHistory(rows)
    for cutoff in [300*9000,300*9900,300*9999,300*9500]:
        actual=h.measure(cutoff);expected=ShockHistory([t for t in rows if t["ts"]<cutoff]).measure(cutoff)
        assert actual==expected
        assert actual[3]["baseline_first_end"]-300>=cutoff-30*86400


def test_liquidity_uses_quantity_and_correct_side_with_inclusive_five_point_band():
    e=episode(12001);fill=trade("a",12001,size=120)
    ratio,status,d=liquidity(e,[fill],[book(12000)])
    assert ratio==pytest.approx(.6) and status=="available"
    assert d["sides"]["BUY"]["depth_quantity"]==200
    fill["side"]="SELL";fill["size"]=60
    ratio,status,d=liquidity(e,[fill],[book(12000)])
    assert ratio==pytest.approx(.6) and d["sides"]["SELL"]["depth_quantity"]==100


def test_mixed_fills_keep_two_ratios_and_ratios_above_one_are_not_capped():
    e=episode(12001,n=2)
    ratio,status,d=liquidity(e,[trade("a",12001,size=500),trade("b",12002,side="SELL",size=50)],[book(12000)])
    assert ratio==2.5 and d["sides"]["BUY"]["ratio"]==2.5 and d["sides"]["SELL"]["ratio"]==.5


@pytest.mark.parametrize("books,reason",[
    ([],"no_preceding_book"),([book(12001)],"no_preceding_book"),([book(11940)],"stale_book"),
    ([book(12000,bids=[[.3,1]])],"crossed_book"),([book(12000,asks=[])],"empty_book_side"),
    ([book(12000,asks=[[.2,float('nan')]])],"invalid_book"),([book(12000,asks='bad json')],"invalid_book")])
def test_unavailable_liquidity_has_explicit_reason(books,reason):
    ratio,status,_=liquidity(episode(12001),[trade("a",12001)],books)
    assert ratio is None and status==reason


def test_later_book_and_other_wallet_asset_fills_do_not_leak_into_metric():
    e=episode(12001)
    rows=calculate([e],[trade("a",12001,size=100),trade("b",12002,size=10000,wallet="other"),trade("c",12003,size=20000,asset="NO")],[book(12000),book(12002,asks=[[.2,1]])])
    assert rows[0]["liquidity_ratio"]==.5
    assert rows[0]["liquidity_details"]["book_ts"]==12000
    assert liquidity(e,[],[book(12000)])[1]=="incomplete_execution_data"


def seed():
    s=Store(":memory:");now=time.time();base=int(now//300)*300-300*901
    trades=[trade(i,base+(i+1)*300-1) for i in range(900)]
    e=episode(trades[-1]["ts"]);e.update(direction=1,notional=2,price=.2,features={},quality={},label_details={})
    s.put("activity_markets",[dict(market_key="kalshi:m",venue="kalshi",market_id="m",title="Metric fixture",updated_at=now)])
    s.put("activity_trades",trades);s.put("activity_episodes",[e])
    remote=duckdb.connect();s.mirror(remote)
    return s,remote,e


def test_backfill_uses_full_published_history_is_idempotent_and_survives_hot_eviction():
    s,remote,e=seed()
    s.con.execute("DELETE FROM activity_trades");s.con.commit()
    result=refresh_metrics(s,remote)
    assert result["rows_updated"]==1 and result["markets_pending"]==0
    metric=remote.execute("SELECT shock_percentile,liquidity_status FROM activity_metrics").fetchone()
    assert metric==(50,"no_preceding_book")
    assert refresh_metrics(s,remote)["rows_updated"]==0
    s.put("activity_books",[book(e["start_ts"]-1)]);s.mirror(remote)
    assert refresh_metrics(s,remote)["rows_updated"]==1
    assert remote.execute("SELECT liquidity_ratio FROM activity_metrics").fetchone()[0]==.05
    assert refresh_metrics(s,remote)["rows_updated"]==0
    # A later episode publication (e.g. a matured outcome label) refreshes the metric timestamp
    # even when its descriptive values are unchanged, so the API does not stay pending.
    remote.execute("UPDATE activity_episodes SET updated_at=?",[time.time()])
    assert refresh_metrics(s,remote)["rows_updated"]==1
    assert remote.execute("SELECT m.updated_at>=e.updated_at FROM activity_metrics m JOIN activity_episodes e USING(episode_id)").fetchone()[0]
    s.con.close();remote.close()


def test_backfill_publishes_every_batch_after_advancing_mirror_watermark():
    s,remote,e=seed()
    remote.execute("DELETE FROM activity_episodes")
    for i in range(23):
        remote.execute("INSERT INTO activity_episodes (episode_id,venue,market_id,asset_id,wallet,start_ts,cutoff_ts,n_fills,updated_at) VALUES (?,'kalshi',?,'YES','w',12001,12060,1,?)",[str(i),str(i),time.time()])
    result=refresh_metrics(s,remote,max_markets=12)
    assert result["markets_processed"]==12 and result["markets_pending"]==11
    assert remote.execute("SELECT count(*) FROM activity_metrics").fetchone()[0]==12
    result=refresh_metrics(s,remote,max_markets=100)
    assert result["markets_processed"]==11 and result["markets_pending"]==0
    assert remote.execute("SELECT count(*) FROM activity_metrics").fetchone()[0]==23
    s.con.close();remote.close()


def test_failed_publication_does_not_advance_metric_checkpoint(monkeypatch):
    s,remote,e=seed()
    def fail(remote):raise RuntimeError("offline")
    monkeypatch.setattr(s,"mirror",fail)
    with pytest.raises(RuntimeError):refresh_metrics(s,remote)
    assert s.con.execute("SELECT count(*) FROM activity_metric_progress").fetchone()[0]==0
    s.con.close();remote.close()


def test_api_sort_filter_export_details_auth_and_unmigrated_database(monkeypatch):
    from activity import api
    s,remote,e=seed();refresh_metrics(s,remote)
    monkeypatch.setattr(api,"venue_link",lambda *args:None)
    def db():
        c=remote.cursor()
        try:yield c
        finally:c.close()
    def key(x_api_key:str=Header(default="")):
        if x_api_key!="test":raise HTTPException(401)
    app=FastAPI(dependencies=[Depends(key)]);install(app,db)
    client=TestClient(app,headers={"X-API-Key":"test"})
    for route in ["/activity/episodes?sort=shock","/activity/dataset"]:
        r=client.get(route).json()["items"][0]["risk_metrics"]
        assert r["shock_percentile"]==50 and r["liquidity_ratio"] is None
        assert r["shock_details"]["sample_count"]>=100 and r["metric_version"]==METRIC_VERSION
    assert client.get("/activity/episodes?min_shock=51").json()["items"]==[]
    assert client.get("/activity/episodes?min_liquidity=.1").json()["items"]==[]
    assert client.get("/activity/episodes?min_shock=101").status_code==422
    assert client.get("/activity/episodes/"+e["episode_id"]).json()["episode"]["risk_metrics"]["shock_percentile"]==50
    assert client.get("/activity/metrics").json()["pending"]==0
    assert client.get("/activity/metrics",headers={"X-API-Key":""}).status_code==401
    remote.execute("UPDATE activity_episodes SET updated_at=?",[time.time()+10])
    assert client.get("/activity/dataset").json()["items"][0]["risk_metrics"]["shock_status"]=="pending"
    assert client.get("/activity/metrics").json()["pending"]==1
    remote.execute("DROP TABLE activity_metrics")
    assert len(client.get("/activity/episodes?sort=liquidity").json()["items"])==1
    assert client.get("/activity/metrics").json()["pending"]==1
    s.con.close();remote.close()


def test_stream_samples_preceding_states_during_long_worker_cycles():
    class Archive:
        def write(self,row):pass
    stream=BookStream([dict(assets_json='["yes"]',market_id="m")],Archive())
    stream.handle(dict(event_type="book",asset_id="yes",bids=[[.1,100]],asks=[[.2,100]]),received=100)
    change=lambda size:dict(event_type="price_change",price_changes=[dict(asset_id="yes",side="SELL",price=".2",size=str(size))])
    stream.handle(change(200),received=120);stream.handle(change(300),received=131)
    stream.invalidate("disconnect")
    saved=stream.drain()
    assert [r["ts"] for r in saved]==[100,131]
    assert saved[0]["asks"]==[(.2,100)] and saved[1]["asks"]==[(.2,300)]
    assert not stream.drain() and not stream.snapshots()


def test_metric_sorting_and_thresholds_apply_before_page_limit():
    s,remote,e=seed()
    second=e|dict(episode_id="second",notional=1,updated_at=time.time())
    s.put("activity_episodes",[second])
    metrics=calculate([e,second],[],[])
    for r in metrics:
        r.update(shock_status="available",liquidity_status="available",updated_at=time.time(),
                 shock_percentile=99 if r["episode_id"]=="second" else 20,
                 liquidity_ratio=.1 if r["episode_id"]=="second" else 2)
    s.put("activity_metrics",metrics);s.mirror(remote)
    def db():yield remote.cursor()
    app=FastAPI();install(app,db);client=TestClient(app)
    assert client.get("/activity/episodes?sort=shock&limit=1").json()["items"][0]["episode_id"]=="second"
    assert client.get("/activity/episodes?sort=liquidity&limit=1").json()["items"][0]["episode_id"]==e["episode_id"]
    assert [r["episode_id"] for r in client.get("/activity/episodes?min_shock=90").json()["items"]]==["second"]
    assert [r["episode_id"] for r in client.get("/activity/episodes?min_liquidity=1").json()["items"]]==[e["episode_id"]]
    s.con.close();remote.close()


def test_queue_keeps_live_refresh_and_historical_backfill_moving_together():
    historical=[(dict(market_id=str(i),tn=i,latest=100),"signature",None) for i in range(20)]
    live=[(dict(market_id="live"+str(i),tn=100,latest=200),"signature",dict(updated_at=i)) for i in range(20)]
    queue=metric_queue(historical+live)
    assert len(queue)==40 and len({r[0]["market_id"] for r in queue})==40
    assert sum(r[2] is None for r in queue[:10])==5
    assert [r[0]["market_id"] for r in queue[:5]]==["live"+str(i) for i in range(5)]
    assert [r[0]["tn"] for r in queue[5:10]]==[19,18,17,16,15]


def test_large_partitions_are_isolated_to_bound_backfill_memory():
    queue=[(dict(n=n,tn=n),"signature",None) for n in [10,30000,20000,10,10]]
    batches=list(metric_batches(queue))
    assert [len(b) for b in batches]==[1,1,1,2]
    assert [r for b in batches for r in b]==queue
