"""Contract outcomes, venue links and episode execution evidence at the API boundary."""
import time

import duckdb
import pytest
import requests
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.testclient import TestClient

from activity.api import install
from activity.core import build_episodes
from activity.presentation import decorate, outcome, utc_time, venue_link, _venue_link
from activity.store import Store


def test_authoritative_outcomes_and_exposure_are_separate_from_action():
    ref=dict(clob_token_ids='["token-no","token-yes"]',outcomes='["No","Yes"]')
    assert outcome("polymarket","token-no",ref)=="NO"
    assert outcome("polymarket","token-yes",ref)=="YES"
    assert outcome("polymarket","unknown",ref)=="UNKNOWN"
    assert outcome("polymarket","opaque",assets_json='["opaque","other"]')=="UNKNOWN"
    for side,expected in [("BUY","NO"),("SELL","YES")]:
        r=decorate(dict(venue="polymarket",asset_id="token-no",side=side,ts=12000),ref)
        assert r["trade_description"]==side+" NO"
        assert r["exposure"]==expected
    r=decorate(dict(venue="kalshi",asset_id="YES",side="SELL",ts=12000))
    assert (r["trade_description"],r["exposure"])==("SELL YES","NO")
    mixed=decorate(dict(venue="polymarket",asset_id="token-yes",direction=1,features={"buy_fraction":.6}),ref)
    assert mixed["trade_description"]=="Mixed BUY/SELL YES" and mixed["exposure"]=="MIXED"
    assert decorate(dict(venue=None,direction=None))["action"]=="UNKNOWN"


def test_execution_timestamp_preserves_source_precision_and_separate_cutoff():
    assert utc_time(12000)=="1970-01-01T03:20:00Z"
    assert utc_time(12000.123456)=="1970-01-01T03:20:00.123456Z"
    assert utc_time(None) is None and utc_time(float("nan")) is None
    r=decorate(dict(venue="kalshi",start_ts=12001.25,cutoff_ts=12060,direction=1))
    assert r["execution_at"]=="1970-01-01T03:20:01.25Z"
    assert r["feature_cutoff_at"]=="1970-01-01T03:21:00Z"


def test_polymarket_link_uses_event_metadata_when_market_has_no_events(monkeypatch):
    from activity import presentation
    calls=[]
    def get(url):
        calls.append(url)
        return {"slug":"jensen-returns","events":[]} if "/markets/" in url else {"slug":"nvidia-ceo"}
    monkeypatch.setattr(presentation,"_get",get);_venue_link.cache_clear()
    assert venue_link("polymarket","6998285",event_id="1374448")=="https://polymarket.com/event/nvidia-ceo/jensen-returns"
    assert venue_link("polymarket","6998285",event_id="1374448")=="https://polymarket.com/event/nvidia-ceo/jensen-returns"
    assert len(calls)==2


def test_kalshi_link_uses_canonical_series_and_event(monkeypatch):
    from activity import presentation
    monkeypatch.setattr(presentation,"_get",lambda url:{"series":{"title":"Nvidia CEO leaving"}})
    _venue_link.cache_clear()
    link=venue_link("kalshi","KXCEONVDA-01JAN33-26",dict(series_id="KXCEONVDA",event_id="KXCEONVDA-01JAN33"))
    assert link=="https://kalshi.com/markets/kxceonvda/nvidia-ceo-leaving/kxceonvda-01jan33?market=KXCEONVDA-01JAN33-26"


def test_venue_metadata_failure_returns_unavailable(monkeypatch):
    from activity import presentation
    def fail(url):raise requests.Timeout("temporary")
    monkeypatch.setattr(presentation,"_get",fail);_venue_link.cache_clear()
    assert venue_link("polymarket","missing") is None


@pytest.fixture
def evidence(monkeypatch):
    from activity import api
    monkeypatch.setattr(api,"venue_link",lambda *args:"https://polymarket.com/event/ceo/returns")
    now=int(time.time()//60)*60-120
    def fill(id,offset,wallet="w",asset="token-no",side="BUY"):
        return dict(trade_id=id,venue="polymarket",market_id="m",asset_id=asset,wallet=wallet,
                    ts=now+offset,side=side,price=.2,size=10,notional=2,source="fixture",updated_at=now+120)
    selected=[fill("a",1.123456),fill("b",12.5,side="SELL")]
    s=Store(":memory:")
    s.put("activity_markets",[dict(market_key="polymarket:m",venue="polymarket",market_id="m",event_id="event",title="CEO returning?",updated_at=now+120,assets_json='["token-no","token-yes"]')])
    s.put("activity_trades",selected+[fill("other-wallet",5,wallet="other"),fill("other-asset",6,asset="token-yes"),fill("next-minute",60),fill("previous-minute",-1)])
    e=build_episodes(selected,now=now+120)[0];e.update(updated_at=now+120,label_details={"reason":"fixture"});s.put("activity_episodes",[e])
    s.put("activity_coverage",[dict(coverage_id="polymarket:m",venue="polymarket",market_id="m",first_ts=selected[0]["ts"],last_ts=selected[1]["ts"],updated_at=now+120)])
    con=duckdb.connect();s.mirror(con)
    con.execute("CREATE TABLE v_market_latest (venue VARCHAR,market_id VARCHAR,event_id VARCHAR,series_id VARCHAR,title VARCHAR,event_title VARCHAR,clob_token_ids VARCHAR,outcomes VARCHAR)")
    con.execute("INSERT INTO v_market_latest VALUES ('polymarket','m','event',NULL,'CEO returning?','CEO','[\"token-no\",\"token-yes\"]','[\"No\",\"Yes\"]')")
    def db():
        cur=con.cursor()
        try:yield cur
        finally:cur.close()
    def key(x_api_key:str=Header(default="")):
        if x_api_key!="test":raise HTTPException(401)
    app=FastAPI(dependencies=[Depends(key)]);install(app,db)
    with TestClient(app,headers={"X-API-Key":"test"}) as client:
        yield client,con,e,selected
    con.close();s.con.close()


def test_episode_detail_includes_only_its_fills_with_outcomes_and_exact_times(evidence):
    client,con,e,fills=evidence
    d=client.get("/activity/episodes/"+e["episode_id"]).json()
    assert d["episode"]["trade_description"]=="Mixed BUY/SELL NO"
    assert d["episode"]["contract_url"].startswith("https://polymarket.com/event/")
    assert d["execution_count"]==2 and not d["executions_truncated"]
    assert [r["trade_id"] for r in d["executions"]]==["a","b"]
    assert [r["trade_description"] for r in d["executions"]]==["BUY NO","SELL NO"]
    assert d["executions"][0]["execution_at"]==utc_time(fills[0]["ts"])
    assert d["episode"]["first_execution_at"]==utc_time(fills[0]["ts"])
    assert d["episode"]["last_execution_at"]==utc_time(fills[1]["ts"])
    assert d["episode"]["feature_cutoff_at"]!=d["episode"]["first_execution_at"]
    assert {r["trade_id"] for r in d["trades"]}>={"a","b","other-wallet","next-minute","previous-minute"}
    con.execute("DELETE FROM activity_trades WHERE trade_id='a'")
    d=client.get("/activity/episodes/"+e["episode_id"]).json()
    assert d["execution_count"]==1
    assert d["episode"]["first_execution_at"]==utc_time(fills[0]["ts"])  # retain original start after compaction


def test_lists_and_training_exports_include_same_action_outcome_and_execution(evidence):
    client,con,e,fills=evidence
    for route in ["/activity/episodes","/activity/dataset"]:
        r=client.get(route).json()["items"][0]
        assert r["outcome"]=="NO" and r["action"]=="MIXED"
        assert r["execution_at"]==utc_time(fills[0]["ts"])
        assert r["feature_cutoff_at"]==utc_time(e["cutoff_ts"])
    assert client.get("/activity/contracts/polymarket/m").json()["url"].startswith("https://polymarket.com/")
    assert client.get("/activity/contracts/polymarket/missing").status_code==404
    assert client.get("/activity/contracts/other/m").status_code==422
    assert client.get("/activity/contracts/polymarket/m",headers={"X-API-Key":""}).status_code==401
    coverage=client.get("/activity/coverage").json()["items"][0]
    assert coverage["first_execution_at"]==utc_time(fills[0]["ts"])
    assert coverage["last_execution_at"]==utc_time(fills[1]["ts"])


def test_detail_evidence_survives_unavailable_venue_link(evidence,monkeypatch):
    from activity import api
    client,con,e,fills=evidence
    monkeypatch.setattr(api,"venue_link",lambda *args:None)
    d=client.get("/activity/episodes/"+e["episode_id"]).json()
    assert d["episode"]["contract_url"] is None and len(d["executions"])==2
    assert client.get("/activity/contracts/polymarket/m").status_code==502
