"""Continuous bounded work queue: capture -> recover -> label -> train -> score -> publish."""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import threading
import time
import uuid

from .archive import Archive, import_parquet
from .models import MODEL_VERSION, make_dataset, score, train
from .metrics import refresh_metrics
from .store import Store, hydrate, remote_connection
from .stream import BookStream
from .venues import backfill_market, discover, is_live_market, session

log=logging.getLogger("activity")


def recorded(store,job,fn):
    rid=uuid.uuid4().hex;start=time.time()
    log.info("starting %s",job)
    try:
        stats=fn();status="ok";error=None
    except Exception as exc:
        log.exception("%s failed",job);stats={};status="failed";error=f"{type(exc).__name__}: {str(exc)[:300]}"
    store.put("activity_runs",[dict(run_id=rid,job=job,status=status,started_at=start,finished_at=time.time(),
                                    stats=stats,error=error,updated_at=time.time())])
    log.info("%s %s %s",job,status,json.dumps(stats,default=str)[:2000])
    return stats


class Worker:
    def __init__(self,root=None):
        self.root=Path(root or os.getenv("ACTIVITY_DATA_DIR",".activity-data"))
        self.stop=threading.Event();self.state={"status":"starting"};self.stream=None

    def run(self):
        self.root.mkdir(parents=True,exist_ok=True)
        # Prevent overlapping volume writers, including deployment overlaps.
        import fcntl
        lock=(self.root/"worker.lock").open("w")
        while not self.stop.is_set():
            try:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
            except BlockingIOError:
                self.state={"status":"waiting_for_volume_lease"};self.stop.wait(5)
        if self.stop.is_set():return
        store=Store(self.root/"activity.sqlite");archive=Archive(self.root/"raw");http=session()
        remote=None;last_discover=last_publish=last_train=last_archive=0;cycles=0
        changed=set()
        live_checks={}
        manifest=json.loads((Path(__file__).parent/"bootstrap_markets.json").read_text())
        research_keys={m["venue"]+":"+m["market_id"] for m in manifest["markets"]}
        while not self.stop.is_set():
            cycle=time.time()
            try:
                if remote is None:
                    remote=remote_connection()
                    recorded(store,"restore",lambda:hydrate(store,remote))
                    store.heartbeat(status="initializing",at=time.time())
                    store.mirror(remote)
                if cycle-last_discover>3600:
                    recorded(store,"discover",lambda:dict(markets=discover(remote,store,int(os.getenv("ACTIVITY_CATALOG_LIMIT","3000")))))
                    existing={r["market_key"] for r in store.rows("SELECT market_key FROM activity_markets")}
                    store.put("activity_markets",[m|dict(market_key=m["venue"]+":"+m["market_id"],updated_at=time.time()) for m in manifest["markets"] if m["venue"]+":"+m["market_id"] not in existing])
                    last_discover=cycle
                if cycles==0:
                    for url in json.loads(os.getenv("ACTIVITY_ARCHIVE_URLS","[]")):
                        recorded(store,"historical_book_import",lambda url=url:import_parquet(store,http,url))
                markets=store.rows("SELECT * FROM activity_markets ORDER BY priority,market_id")
                # One reference market per family in each selection round; prevents Jensen siblings
                # from consuming the entire research budget while retaining their queue entries.
                def diverse(values,limit):
                    picked=[];seen=set()
                    for m in values:
                        family=(m["venue"],m["event_id"] or m["market_id"])
                        if family not in seen:picked.append(m);seen.add(family)
                        if len(picked)>=limit:break
                    return picked
                current=[m for m in markets if not m["close_ts"] or m["close_ts"]>cycle]
                live=[]
                limit=int(os.getenv("ACTIVITY_LIVE_MARKETS","20"))
                for m in diverse(current,max(80,limit*4)):
                    cached=live_checks.get(m["market_key"])
                    if cached is None or cycle-cached[1]>3600:
                        try:cached=(is_live_market(http,m),cycle)
                        except Exception:cached=(False,cycle-3300)
                        live_checks[m["market_key"]]=cached
                    if cached[0]:live.append(m)
                    if len(live)>=limit:break
                poly=[m for m in live if m["venue"]=="polymarket"]
                desired={str(a) for m in poly for a in json.loads(m["assets_json"])}
                if self.stream and set(self.stream.assets)!=desired:
                    store.put("activity_books",self.stream.drain(),ignore=True)
                    self.stream.close();self.stream=None
                if self.stream is None and live:
                    if poly:
                        self.stream=BookStream(poly,archive)
                        threading.Thread(target=self.stream.run,daemon=True,name="activity-books").start()
                for m in live:
                    n=backfill_market(store,http,m,max_pages=5,archive=archive,mode="live")
                    if n:changed.add(m["market_key"])
                if self.stream:
                    snapshots=self.stream.drain()+self.stream.snapshots()
                    store.put("activity_books",snapshots,ignore=True)
                # Round robin resumable history. Completed partitions leave the queue.
                coverage={r["coverage_id"]:r for r in store.rows("SELECT * FROM activity_coverage WHERE mode LIKE 'history%'")}
                def unfinished(m):
                    keys=[m["market_key"]+":history"]+([m["market_key"]+":history_archive"] if m["venue"]=="kalshi" else [])
                    states=[coverage.get(k,{}) for k in keys]
                    return any(s.get("state") not in {"complete","complete_with_rejected_rows"} for s in states) and not any(s.get("state")=="error" and cycle-s.get("updated_at",0)<3600 for s in states)
                pending=[m for m in markets if unfinished(m)]
                pending.sort(key=lambda m:(0 if m["market_key"] in research_keys else m["priority"]+1,coverage.get(m["market_key"]+":history",{}).get("updated_at",0),m["market_id"]))
                for m in diverse(pending,int(os.getenv("ACTIVITY_HISTORY_MARKETS_PER_CYCLE","6"))):
                    n=backfill_market(store,http,m,max_pages=int(os.getenv("ACTIVITY_HISTORY_PAGES","10")),archive=archive)
                    if n:changed.add(m["market_key"])
                for p in store.rows("SELECT venue,market_id,min(cutoff_ts) lo,max(cutoff_ts) hi FROM activity_episodes WHERE label IS NULL AND label_details LIKE '%horizon_not_mature%' AND cutoff_ts<=? GROUP BY venue,market_id",(time.time()-4800,)):
                    store.mark_dirty(p["venue"],p["market_id"],p["lo"],p["hi"])
                changed={r["venue"]+":"+r["market_id"] for r in store.rows("SELECT * FROM activity_dirty")}
                if changed:
                    recorded(store,"dataset",lambda:make_dataset(store,changed,incremental=True))
                    changed.clear()
                reviewed=remote.execute("SELECT * FROM activity_reviews").fetchall()
                if reviewed:
                    columns=[r[0] for r in remote.description]
                    store.put("activity_reviews",[dict(zip(columns,r)) for r in reviewed])
                latest=store.rows("SELECT updated_at,metrics FROM activity_models ORDER BY updated_at DESC LIMIT 1")
                metrics=json.loads(latest[0]["metrics"]) if latest else {}
                population=store.con.execute("SELECT count(*) FROM activity_episodes").fetchone()[0]
                grown=population>max(100,metrics.get("eligible_rows",0)*1.5)
                new_reviews=bool(reviewed and max(r[-1] for r in reviewed)>latest[0]["updated_at"]) if latest else False
                changed_code=metrics.get("model_version")!=MODEL_VERSION
                if cycle-last_train>int(os.getenv("ACTIVITY_TRAIN_SECONDS","21600")) or not latest or changed_code or (cycle-last_train>300 and (grown or new_reviews)):
                    recorded(store,"train",lambda:train(store))
                    last_train=cycle
                recorded(store,"score",lambda:score(store))
                recorded(store,"risk_metrics",lambda:refresh_metrics(store,remote))
                if cycle-last_archive>300:
                    recorded(store,"archive",lambda:archive.upload(store));last_archive=cycle
                self.state=dict(status="running",cycle_finished=time.time(),cycles=cycles,
                      live_markets=len(live),catalog_markets=len(markets),pending_history=len(pending),
                      stream=dict(status=self.stream.status,last_message=self.stream.last_message,gaps=self.stream.gaps,error=self.stream.error,
                                  capture_dropped=self.stream.capture_dropped) if self.stream else None)
                store.heartbeat(**self.state)
                if cycle-last_publish>int(os.getenv("ACTIVITY_PUBLISH_SECONDS","120")):
                    recorded(store,"publish",lambda:store.mirror(remote));last_publish=cycle
                    recorded(store,"compact_hot_cache",store.compact)
                cycles+=1
            except Exception as exc:
                log.exception("activity cycle failed")
                self.state=dict(status="degraded",error=f"{type(exc).__name__}: {str(exc)[:250]}",at=time.time())
                store.heartbeat(**self.state)
                try:
                    if remote:remote.close()
                except Exception:pass
                remote=None
            self.stop.wait(max(5,int(os.getenv("ACTIVITY_POLL_SECONDS","60"))-(time.time()-cycle)))
        if self.stream:self.stream.close()
        archive.close();store.con.close()
        if remote:remote.close()


def main():
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(name)s %(message)s")
    Worker().run()


if __name__=="__main__":main()
