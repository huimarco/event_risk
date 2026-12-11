"""Meaningful leakage, coverage, durability and API regression tests; fixtures are synthetic."""
import json
import time

import duckdb
import pytest
from fastapi import FastAPI,Depends,HTTPException,Header
from fastapi.testclient import TestClient

from activity.core import normalize_trade,build_episodes,label_episode,PriceSeries,FEATURE_VERSION,FEATURES
from activity.models import temporal_split,train,score,make_dataset
from activity.store import Store,SCHEMA
from activity.stream import BookStream
from activity.venues import backfill_market,discover
from activity.api import install


def trade(i,ts,price=.2,wallet="a",size=10):
    return normalize_trade(dict(id=str(i),timestamp=ts,price=price,size=size,side="BUY",token_id="yes",wallet=wallet),"polymarket","m","c")


def test_token_and_outcome_identity_preserved():
    a=trade(1,100)
    b=normalize_trade(dict(timestamp=100,price=.8,size=10,side="BUY",token_id="no",wallet="a"),"polymarket","m")
    assert a["asset_id"]=="yes" and b["asset_id"]=="no" and a["trade_id"]!=b["trade_id"]


@pytest.mark.parametrize("price,size",[(0,10),(1,10),(.5,0),(.5,float("nan"))])
def test_bad_execution_rejected(price,size):
    with pytest.raises(ValueError):trade(1,100,price=price,size=size)


def test_future_trades_never_change_prior_features():
    past=[trade(i,10000+i*60) for i in range(30)]
    first=build_episodes(past,now=20000)
    extended=build_episodes(past+[trade(100,30000,price=.95,size=100000)],now=40000)
    assert [r["features"] for r in first]==[r["features"] for r in extended[:len(first)]]


def test_future_book_not_available_and_fills_form_one_episode():
    ts=12000
    book=dict(venue="polymarket",market_id="m",asset_id="yes",ts=ts+10,bids=[[.1,100]],asks=[[.2,100]])
    episodes=build_episodes([trade(1,ts),trade(2,ts+2)],books=[book],now=ts+120)
    assert len(episodes)==1 and episodes[0]["n_fills"]==2
    assert episodes[0]["features"]["book_available"]==0


def test_depth_uses_pretrade_book():
    book=dict(venue="polymarket",market_id="m",asset_id="yes",ts=11999,bids=[[.1,100]],asks=[[.2,100]])
    e=build_episodes([trade(1,12000)],books=[book],now=13000)[0]
    assert e["features"]["book_available"]==1
    assert e["features"]["depth_fraction"]==pytest.approx(.1)


def test_missing_future_prices_unlabelled_not_negative():
    e=build_episodes([trade(1,12000)],now=13000)[0]
    assert label_episode(e,[],30000)["label"] is None
    assert label_episode(e,[],13000)["reason"]=="horizon_not_mature"


def test_label_requires_continuation_and_persistence():
    e=build_episodes([trade(1,12000)],now=13000)[0];t=e["cutoff_ts"]
    assert label_episode(e,PriceSeries([(t+300,.2),(t+3600,.3),(t+4500,.28)]),t+5000)["label"]==1
    assert label_episode(e,[(t+300,.3),(t+3600,.3),(t+4500,.3)],t+5000)["label"]==0
    assert label_episode(e,[(t+300,.2),(t+3600,.3),(t+4500,.19)],t+5000)["label"]==0


def test_live_incomplete_minute_not_scored():
    assert not build_episodes([trade(1,12000)],now=12001)


def test_temporal_label_windows_do_not_overlap_splits():
    rows=[dict(episode_id=str(i),cutoff_ts=i*3600) for i in range(100)]
    a,b,c=temporal_split(rows)
    assert max(r["cutoff_ts"] for r in a)+4800<min(r["cutoff_ts"] for r in b)
    assert max(r["cutoff_ts"] for r in b)+4800<min(r["cutoff_ts"] for r in c)


def test_store_upsert_and_mirror_idempotent():
    s=Store(":memory:");r=duckdb.connect();now=time.time()
    row=dict(worker_id="test",details={"status":"okay"},updated_at=now)
    s.put("activity_heartbeat",[row]);s.put("activity_heartbeat",[row]);s.mirror(r);s.mirror(r)
    assert r.execute("SELECT count(*) FROM activity_heartbeat").fetchone()[0]==1


def test_discovery_preserves_candidate_result():
    remote=duckdb.connect()
    remote.execute("CREATE TABLE v_market_latest(venue VARCHAR,market_id VARCHAR,event_id VARCHAR,event_title VARCHAR,title VARCHAR,condition_id VARCHAR,clob_token_ids VARCHAR,close_time TIMESTAMPTZ,first_seen_at TIMESTAMPTZ)")
    remote.execute("INSERT INTO v_market_latest VALUES ('polymarket','1','e','Jensen return','Will Jensen return?','c','[\"yes\",\"no\"]',NULL,current_timestamp)")
    remote.execute("CREATE MACRO nodes_asof(a,b) AS TABLE SELECT 'mkt:polymarket:1' node_id,'market' node_type")
    s=Store(":memory:");assert discover(remote,s)==1
    assert s.rows("SELECT market_id FROM activity_markets")[0]["market_id"]=="1"


def test_failed_page_preserves_resume_cursor(monkeypatch):
    from activity import venues
    s=Store(":memory:");m=dict(venue="polymarket",market_id="m",condition_id="c")
    calls=[]
    def page(http,market,cursor,historical):
        calls.append(cursor)
        if cursor is None:return [trade(1,12000)],"next",dict(rows=1,invalid=0,payload={})
        raise RuntimeError("network")
    monkeypatch.setattr(venues,"trade_page",page)
    backfill_market(s,None,m,max_pages=2)
    assert s.rows("SELECT cursor,state FROM activity_coverage")[0]==dict(cursor="next",state="error")
    backfill_market(s,None,m,max_pages=1)
    assert calls==[None,"next","next"]


def test_stream_requires_snapshot_and_invalidates_after_gap():
    class Archive:
        def write(self,x):pass
    stream=BookStream([dict(assets_json='["yes"]',market_id="m")],Archive())
    delta=dict(event_type="price_change",price_changes=[dict(asset_id="yes",side="BUY",price=".2",size="10")])
    stream.handle(delta);assert not stream.books
    stream.handle(dict(event_type="book",asset_id="yes",bids=[dict(price=".1",size="10")],asks=[dict(price=".2",size="10")]))
    assert stream.snapshots()
    stream.invalidate("gap");assert not stream.snapshots()


def test_real_training_path_on_test_fixture_and_no_automatic_insider_labels():
    s=Store(":memory:")
    rows=[]
    for i in range(400):
        f={k:0.0 for k in FEATURES};f.update(log_notional=i%10,relative_notional=1+i%20,probability=.2,warmup=1)
        rows.append(dict(episode_id=str(i),cutoff_ts=100000+i*3600,features=f,label=i%2,
                 label_details="{}",family_id="e"+str(i%8),n_fills=1,feature_version=FEATURE_VERSION,updated_at=time.time()))
    s.put("activity_episodes",rows)
    result=train(s)
    assert result["status"]=="trained" and result["book_training_rows"]==0
    assert "book_available" not in result["feature_names"]
    assert "not insider labels" in result["label_source"]
    assert score(s)["scored"]==400
    assert score(s)["scored"]==0


def test_activity_api_auth_reviews_and_empty_state():
    con=duckdb.connect();con.execute(SCHEMA)
    def db():yield con.cursor()
    def key(x_api_key:str=Header(default="")):
        if x_api_key!="test":raise HTTPException(401)
    app=FastAPI(dependencies=[Depends(key)]);install(app,db);client=TestClient(app)
    assert client.get("/activity/status").status_code==401
    headers={"X-API-Key":"test"}
    assert client.get("/activity/status",headers=headers).json()["initialized"]
    con.execute("INSERT INTO activity_episodes (episode_id) VALUES ('e')")
    r=client.post("/activity/episodes/e/reviews",headers=headers,json={"label":"external_finding"})
    assert r.status_code==422
    r=client.post("/activity/episodes/e/reviews",headers=headers,json={"label":"inconclusive","note":"missing book"})
    assert r.status_code==200
    assert con.execute("SELECT label FROM activity_reviews").fetchone()[0]=="inconclusive"


def test_review_labels_train_a_separate_target_and_do_not_replace_outcomes():
    s=Store(":memory:");episodes=[];reviews=[]
    for i in range(400):
        f={k:0.0 for k in FEATURES};f.update(relative_notional=i%15,probability=.3,warmup=1)
        episodes.append(dict(episode_id=str(i),cutoff_ts=100000+i*3600,features=f,label=i%2,
              label_details="{}",family_id="e"+str(i%10),n_fills=1,feature_version=FEATURE_VERSION,updated_at=time.time()))
        reviews.append(dict(review_id=str(i),episode_id=str(i),label="worth_reviewing" if i%3 else "public_information",
                            note="test fixture only",evidence_url="",reviewer="fixture",updated_at=time.time()))
    s.put("activity_episodes",episodes);s.put("activity_reviews",reviews)
    result=train(s)
    assert result["review_status"]=="experimental_analyst_review_ranking"
    assert result["review_labels"]==400
    assert s.con.execute("SELECT sum(label) FROM activity_episodes").fetchone()[0]==200
    score(s)
    assert s.con.execute("SELECT count(review_score) FROM activity_scores").fetchone()[0]==400


def test_live_burst_resumes_backlog_without_losing_checkpoint(monkeypatch):
    from activity import venues
    s=Store(":memory:");m=dict(venue="polymarket",market_id="m",condition_id="c");calls=[]
    def page(http,market,cursor,historical):
        calls.append(cursor)
        if len(calls)==1:return [trade(1,100)],"old",dict(rows=1,invalid=0,payload={})
        if cursor is None:return [trade(2,400)],"next",dict(rows=1,invalid=0,payload={})
        if cursor=="next":return [trade(3,300)],"next2",dict(rows=1,invalid=0,payload={})
        return [trade(4,90)],"older",dict(rows=1,invalid=0,payload={})
    monkeypatch.setattr(venues,"trade_page",page)
    for _ in range(4):backfill_market(s,None,m,max_pages=1,mode="live")
    assert calls==[None,None,"next","next2"]
    state=s.rows("SELECT state,cursor FROM activity_coverage")[0]
    assert state==dict(state="caught_up_since_checkpoint",cursor=None)
    assert len(s.rows("SELECT * FROM activity_trades"))==4


def test_hot_cache_compaction_preserves_remote_history_and_unpublished_rows(monkeypatch):
    monkeypatch.setenv("ACTIVITY_HOT_TRADES","2")
    s=Store(":memory:");remote=duckdb.connect();now=time.time()
    rows=[dict(trade_id=str(i),ts=float(i),updated_at=now) for i in range(5)]
    s.put("activity_trades",rows)
    assert s.compact()=={}
    s.mirror(remote)
    s.put("activity_trades",[dict(trade_id="unpublished",ts=-1,updated_at=now+100)])
    s.compact()
    assert remote.execute("SELECT count(*) FROM activity_trades").fetchone()[0]==5
    assert {r["trade_id"] for r in s.rows("SELECT trade_id FROM activity_trades")}=={"3","4","unpublished"}


def test_unchanged_dataset_does_not_rewrite_previous_features():
    s=Store(":memory:");now=1000000
    s.put("activity_markets",[dict(market_key="polymarket:m",venue="polymarket",market_id="m",event_id="e",updated_at=now)])
    s.put("activity_trades",[trade(i,now-20000+i*60)|dict(source="fixture",updated_at=now) for i in range(40)])
    assert make_dataset(s,now=now)["episodes"]==40
    assert make_dataset(s,now=now+1)["episodes"]==0


def test_worker_restore_is_bounded_while_research_restore_can_read_full_history(monkeypatch):
    from activity.store import hydrate
    remote=duckdb.connect();source=Store(":memory:");now=time.time()
    source.put("activity_trades",[dict(trade_id=str(i),ts=float(i),updated_at=now) for i in range(5)])
    source.mirror(remote)
    monkeypatch.setenv("ACTIVITY_WORKER","1");monkeypatch.setenv("ACTIVITY_HOT_TRADES","2")
    target=Store(":memory:");hydrate(target,remote)
    assert {r["trade_id"] for r in target.rows("SELECT trade_id FROM activity_trades")}=={"3","4"}
    monkeypatch.setenv("ACTIVITY_WORKER","0")
    research=Store(":memory:");hydrate(research,remote)
    assert len(research.rows("SELECT trade_id FROM activity_trades"))==5


def test_dataset_cursor_exports_all_rows_with_same_cutoff_without_duplicates():
    con=duckdb.connect();con.execute(SCHEMA)
    for i in range(5):con.execute("INSERT INTO activity_episodes (episode_id,cutoff_ts) VALUES (?,100)",[str(i)])
    def db():yield con.cursor()
    app=FastAPI();install(app,db);client=TestClient(app);ids=[];cursor=""
    while True:
        r=client.get("/activity/dataset",params={"limit":2,"cursor":cursor}).json()
        ids.extend(x["episode_id"] for x in r["items"])
        cursor=r["next_cursor"]
        if cursor is None:break
    assert ids==["0","1","2","3","4"]
    assert client.get("/activity/dataset",params={"cursor":"broken"}).status_code==422


def test_incremental_processing_does_not_repopulate_evicted_ancient_episodes():
    s=Store(":memory:");now=20000000;old=now-20*86400
    s.put("activity_markets",[dict(market_key="polymarket:m",venue="polymarket",market_id="m",event_id="e",updated_at=now)])
    s.put("activity_trades",[trade(i,old+i*60)|dict(source="fixture",updated_at=now) for i in range(30)])
    s.mark_dirty("polymarket","m",old,old+1800)
    assert make_dataset(s,now=now,incremental=True)["episodes"]==30
    s.con.execute("DELETE FROM activity_episodes");s.con.commit()
    s.put("activity_trades",[trade(100,now-3600)|dict(source="fixture",updated_at=now)])
    s.mark_dirty("polymarket","m",now-3600,now-3600)
    assert make_dataset(s,now=now,incremental=True)["episodes"]==1
    assert len(s.rows("SELECT * FROM activity_episodes"))==1


def test_incomplete_live_minute_is_processed_next_cycle_even_without_another_trade():
    s=Store(":memory:")
    s.put("activity_markets",[dict(market_key="polymarket:m",venue="polymarket",market_id="m",event_id="e",updated_at=12002)])
    s.put("activity_trades",[trade(1,12001)|dict(source="fixture",updated_at=12002)])
    s.mark_dirty("polymarket","m",12001,12001)
    assert make_dataset(s,now=12002,incremental=True)["episodes"]==0
    assert s.rows("SELECT * FROM activity_dirty")
    assert make_dataset(s,now=12061,incremental=True)["episodes"]==1
    assert not s.rows("SELECT * FROM activity_dirty")


def test_observed_outcome_survives_future_prices_leaving_hot_cache():
    s=Store(":memory:");cutoff=12060
    s.put("activity_markets",[dict(market_key="polymarket:m",venue="polymarket",market_id="m",event_id="e",updated_at=cutoff)])
    points=[(12000,.2),(cutoff+300,.2),(cutoff+3600,.3),(cutoff+4500,.28)]
    s.put("activity_trades",[trade(i,t,price=p)|dict(source="fixture",updated_at=cutoff+5000) for i,(t,p) in enumerate(points)])
    make_dataset(s,now=cutoff+5000)
    assert s.con.execute("SELECT label FROM activity_episodes WHERE cutoff_ts=?",(cutoff,)).fetchone()[0]==1
    s.con.execute("DELETE FROM activity_trades WHERE ts>?",(cutoff,));s.con.commit()
    make_dataset(s,now=cutoff+5001)
    assert s.con.execute("SELECT label FROM activity_episodes WHERE cutoff_ts=?",(cutoff,)).fetchone()[0]==1
