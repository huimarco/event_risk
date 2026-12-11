"""Train real-data models, retain chronological evidence, and score without future inputs."""
from __future__ import annotations

import base64
import hashlib
import json
import pickle
import time
from collections import defaultdict
from pathlib import Path

from .core import FEATURES, FEATURE_VERSION, LABEL_VERSION, PriceSeries, build_episodes, digest, explain, label_episode

MODEL_VERSION="activity-v1.3"


def make_dataset(store, market_keys=None, now=None, incremental=False):
    now = now or time.time()
    markets = store.rows("SELECT * FROM activity_markets")
    count, labels = 0, 0
    dirty={r["venue"]+":"+r["market_id"]:r for r in store.rows("SELECT * FROM activity_dirty")}
    for m in markets:
        if market_keys is not None and m["market_key"] not in market_keys:
            continue
        window=dirty.get(m["market_key"])
        if incremental and not window:continue
        trades = store.rows("SELECT * FROM activity_trades WHERE venue=? AND market_id=? ORDER BY ts,trade_id", (m["venue"],m["market_id"]))
        if not trades:
            continue
        books = store.rows("SELECT * FROM activity_books WHERE venue=? AND market_id=? ORDER BY ts", (m["venue"],m["market_id"]))
        episodes = build_episodes(trades, books, now=now)
        existing={r["episode_id"]:r for r in store.rows("SELECT episode_id,features,quality,label,label_details FROM activity_episodes WHERE venue=? AND market_id=?",(m["venue"],m["market_id"]))}
        price_by_asset = defaultdict(list)
        for t in trades:
            price_by_asset[t["asset_id"]].append((t["ts"],t["price"]))
        price_by_asset = {a: PriceSeries(p) for a,p in price_by_asset.items()}
        records = []
        for e in episodes:
            if incremental and not window["start_ts"]-4800<=e["cutoff_ts"]<=window["end_ts"]+86400:
                continue
            old=existing.get(e["episode_id"])
            if old:
                previous=json.loads(old["features"])
                if (previous["book_available"] and not e["features"]["book_available"]) or (previous["warmup"] and not e["features"]["warmup"]):
                    e["features"]=previous;e["quality"]=json.loads(old["quality"])
            lab = label_episode(e, price_by_asset[e["asset_id"]], now)
            if lab["label"] is None and old and old["label"] is not None:
                lab=json.loads(old["label_details"])  # cache eviction cannot erase an observed outcome
            labels += lab["label"] is not None
            if old and old["features"]==json.dumps(e["features"],sort_keys=True) and old["quality"]==json.dumps(e["quality"],sort_keys=True) and old["label"]==lab["label"] and old["label_details"]==json.dumps(lab,sort_keys=True):
                continue
            records.append(e | dict(label=lab["label"], label_details=lab,
                                   family_id=f"{m['venue']}:{m['event_id'] or m['market_id']}",updated_at=now))
        count += store.put("activity_episodes",records)
        store.con.execute("DELETE FROM activity_dirty WHERE venue=? AND market_id=?",(m["venue"],m["market_id"]))
        store.con.commit()
        open_minute=int(now//60)*60
        pending=[t["ts"] for t in trades if t["ts"]>=open_minute]
        if pending:store.mark_dirty(m["venue"],m["market_id"],open_minute,max(pending))
    return dict(episodes=count,labelled=labels)


def unpack(rows):
    return [r | dict(features=json.loads(r["features"]) if isinstance(r["features"],str) else r["features"]) for r in rows]


def temporal_split(rows):
    """Chronological 70/15/15 boundaries with 80m embargo; unseen-family test reported separately.
    All rows at one timestamp are assigned together; no overlapping label windows across cuts.
    """
    rows = sorted(rows,key=lambda r:(r["cutoff_ts"],r["episode_id"]))
    if len(rows)<10:
        return [],[],[]
    # Split distinct UTC dates so a single burst cannot consume an entire validation slice.
    days=sorted({int(r["cutoff_ts"]//86400) for r in rows})
    if len(days)<4:
        return [],[],[]
    a,b=days[int(len(days)*.7)]*86400,days[int(len(days)*.85)]*86400
    train = [r for r in rows if r["cutoff_ts"]+4800<a]
    validation = [r for r in rows if a<=r["cutoff_ts"] and r["cutoff_ts"]+4800<b]
    test = [r for r in rows if r["cutoff_ts"]>=b]
    return train,validation,test


def evaluation(y, scores, baseline):
    import numpy as np
    from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score
    n=len(y)
    if not n:
        return dict(n=0)
    y=np.asarray(y); scores=np.asarray(scores); baseline=np.asarray(baseline)
    k=min(50,max(1,n//10))
    result=dict(n=n,positives=int(y.sum()),base_rate=float(y.mean()),
                brier=float(brier_score_loss(y,scores)),top_k=k,
                precision_top_k=float(y[np.argsort(-scores,kind="stable")[:k]].mean()),
                baseline_precision_top_k=float(y[np.argsort(-baseline,kind="stable")[:k]].mean()))
    if len(set(y))>1:
        result.update(pr_auc=float(average_precision_score(y,scores)),
                      baseline_pr_auc=float(average_precision_score(y,baseline)),
                      roc_auc=float(roc_auc_score(y,scores)))
    return result


def train(store, minimum=100):
    import numpy as np
    import sklearn
    from sklearn.ensemble import IsolationForest, HistGradientBoostingClassifier
    rows=unpack(store.rows("SELECT * FROM activity_episodes ORDER BY cutoff_ts DESC,episode_id LIMIT 100000"))
    rows.sort(key=lambda r:(r["cutoff_ts"],r["episode_id"]))
    eligible=[r for r in rows if r["features"]["warmup"]]
    if len(eligible)<minimum:
        return dict(status="waiting_for_data",eligible=len(eligible),required=minimum)
    # A market family contributes at most 5k episodes to the prototype training population.
    counts=defaultdict(int); sample=[]
    for r in eligible:
        counts[r["family_id"]]+=1
        if counts[r["family_id"]]<=5000:
            sample.append(r)
    if len(sample)>100000:
        step=max(1,len(sample)//100000)
        sample=sample[::step][-100000:]
    labelled=[r for r in sample if r["label"] is not None]
    train_rows,val,test=temporal_split(labelled)
    all_train,_,all_test=temporal_split(sample)
    if len(all_train)<minimum:
        return dict(status="waiting_for_time_span",eligible=len(eligible))
    books=sum(r["features"]["book_available"] for r in all_train)
    names=[f for f in FEATURES if books>=200 or f not in {"spread","log_ask_depth","depth_fraction","book_available"}]
    x=lambda rs: np.asarray([[r["features"][f] for f in names] for r in rs],dtype=float)
    latest_reviews={}
    for review in store.rows("SELECT * FROM activity_reviews ORDER BY updated_at DESC"):
        latest_reviews.setdefault(review["episode_id"],review)
    dataset_hash=digest([[(r["episode_id"],r["features"],r["label"],r["label_details"]) for r in sample],latest_reviews])
    mid=digest([dataset_hash,FEATURE_VERSION,LABEL_VERSION,MODEL_VERSION,sklearn.__version__])[:24]
    old=store.rows("SELECT model_id FROM activity_models WHERE model_id=? LIMIT 1",(mid,))
    if old:
        return dict(status="unchanged",model_id=old[0]["model_id"])
    dataset_uri=None
    if store.path != ":memory:":
        import gzip
        root=Path(store.path).parent/"datasets";root.mkdir(parents=True,exist_ok=True)
        path=root/(dataset_hash+"-"+MODEL_VERSION+".jsonl.gz")
        with gzip.open(path,"wt") as out:
            out.write(json.dumps(dict(record_type="manifest",model_version=MODEL_VERSION,reviews=latest_reviews),sort_keys=True)+"\n")
            for row in sample:out.write(json.dumps(row,sort_keys=True,default=str)+"\n")
        dataset_uri=f"activity/datasets/{path.name}"
    anomaly=IsolationForest(n_estimators=100,max_samples=min(512,len(all_train)),random_state=42,n_jobs=1)
    anomaly.fit(x(all_train))
    reference=np.sort(-anomaly.score_samples(x(all_train)))
    metrics=dict(training_rows=len(all_train),eligible_rows=len(eligible),sample_rows=len(sample),
                 family_count=len({r["family_id"] for r in all_train}),book_training_rows=books,
                 feature_names=names,feature_version=FEATURE_VERSION,label_version=LABEL_VERSION,
                 training_cutoff=max(r["cutoff_ts"] for r in all_train),
                 test_start=min((r["cutoff_ts"] for r in all_test),default=None),
                 test_rows=len(all_test),sklearn_version=sklearn.__version__,
                 model_version=MODEL_VERSION,split="chronological distinct UTC dates with 80-minute embargo",
                 dataset_archive_key=dataset_uri,
                 label_definition="additional directional repricing +5m to +60m, held at +75m",
                 label_source="automatic observed trade-price outcome; not insider labels",
                 wallet_history_scope="captured market only",news_context="unavailable",
                 supervised_status="insufficient_labelled_training_or_validation")
    classifier=None
    classes={r["label"] for r in train_rows}
    if len(train_rows)>=200 and classes=={0,1} and len(val)>=30 and len({r["label"] for r in val})==2:
        classifier=HistGradientBoostingClassifier(max_iter=100,max_leaf_nodes=15,l2_regularization=5,
                                                 learning_rate=.05,random_state=42)
        classifier.fit(x(train_rows),[r["label"] for r in train_rows])
        for name,rs in [("validation",val),("test",test)]:
            if rs:
                metrics[name]=evaluation([r["label"] for r in rs],classifier.predict_proba(x(rs))[:,1],
                                          [r["features"]["relative_notional"] for r in rs])
        seen={r["family_id"] for r in train_rows}
        unseen=[r for r in test if r["family_id"] not in seen]
        metrics["unseen_family_test"]=evaluation([r["label"] for r in unseen],
                 classifier.predict_proba(x(unseen))[:,1] if unseen else [],
                 [r["features"]["relative_notional"] for r in unseen])
        metrics["supervised_status"]="experimental_uncalibrated_shadow"
        metrics["supervised_training_rows"]=len(train_rows)
        metrics["supervised_training_cutoff"]=max(r["cutoff_ts"] for r in train_rows)
        metrics["supervised_training_positives"]=sum(r["label"] for r in train_rows)
        v=metrics.get("validation",{})
        metrics["forecast_gate"]="insufficient_validation_examples" if v.get("positives",0)<10 else "above_validation_baseline" if v.get("pr_auc",0)>v.get("baseline_pr_auc",1)+.02 and v.get("precision_top_k",0)>=v.get("baseline_precision_top_k",1) else "not_above_validation_baseline"
        # Research challengers remain shadow outputs even when the validation baseline is exceeded.
        metrics["forecast_use"]="shadow_only"
        metrics["limitations"]=["No independent insider-status labels", "No public-news timeline", "Historical trade-price targets can contain bid/ask bounce"]
        if metrics["supervised_training_positives"]<25:
            metrics["limitations"].append("Fewer than 25 positive training episodes; forecast is a weak experimental challenger")
    reviewed=[]
    for row in sample:
        review=latest_reviews.get(row["episode_id"])
        if review and review["label"] in {"worth_reviewing","external_finding","public_information"}:
            reviewed.append(row | dict(label=int(review["label"]!="public_information")))
    review_classifier=None
    metrics["review_labels"]=len(reviewed)
    metrics["review_status"]="waiting_for_independent_review_labels"
    ra,rv,rt=temporal_split(reviewed)
    if len(ra)>=100 and sum(r["label"] for r in ra)>=20 and sum(1-r["label"] for r in ra)>=20:
        review_classifier=HistGradientBoostingClassifier(max_iter=100,max_leaf_nodes=10,l2_regularization=5,random_state=42)
        review_classifier.fit(x(ra),[r["label"] for r in ra])
        metrics["review_status"]="experimental_analyst_review_ranking"
        metrics["review_training_cutoff"]=max(r["cutoff_ts"] for r in ra)
        metrics["review_test"]=evaluation([r["label"] for r in rt],review_classifier.predict_proba(x(rt))[:,1] if rt else [],[r["features"]["relative_notional"] for r in rt])
    bundle=dict(anomaly=anomaly,reference=reference,classifier=classifier,review_classifier=review_classifier,features=names,
                feature_version=FEATURE_VERSION,metrics=metrics)
    artifact=pickle.dumps(bundle,protocol=5)
    store.put("activity_models",[dict(model_id=mid,model_type="isolation_forest+repricing_challenger",
              status="research",dataset_hash=dataset_hash,feature_version=FEATURE_VERSION,metrics=metrics,
              artifact=base64.b64encode(artifact).decode(),artifact_sha=hashlib.sha256(artifact).hexdigest(),updated_at=time.time())])
    return dict(status="trained",model_id=mid,**metrics)


def load_latest(store):
    rows=store.rows("SELECT * FROM activity_models ORDER BY updated_at DESC LIMIT 1")
    if not rows:
        return None,None
    model=rows[0]
    artifact=base64.b64decode(model["artifact"])
    if hashlib.sha256(artifact).hexdigest()!=model["artifact_sha"]:
        raise ValueError("model artifact digest mismatch")
    # Only artifacts produced by our worker and restored from the trusted analytical store.
    return model,pickle.loads(artifact)


def score(store, since=None):
    import numpy as np
    model,bundle=load_latest(store)
    if not model:
        return dict(status="waiting_for_model",scored=0)
    sql="SELECT e.* FROM activity_episodes e LEFT JOIN activity_scores s ON s.episode_id=e.episode_id AND s.model_id=? WHERE (s.episode_id IS NULL OR e.updated_at>s.updated_at)"
    params=[model["model_id"]]
    if since is not None:
        sql+=" AND e.cutoff_ts>=?";params.append(since)
    rows=unpack(store.rows(sql+" ORDER BY e.cutoff_ts DESC LIMIT 20000",params))
    records=[]
    for offset in range(0,len(rows),5000):
        part=rows[offset:offset+5000]
        x=np.asarray([[r["features"][f] for f in bundle["features"]] for r in part])
        raw=-bundle["anomaly"].score_samples(x)
        percentile=np.searchsorted(bundle["reference"],raw,side="right")/len(bundle["reference"])*100
        forecast=bundle["classifier"].predict_proba(x)[:,1] if bundle["classifier"] is not None else [None]*len(part)
        review_score=bundle.get("review_classifier").predict_proba(x)[:,1] if bundle.get("review_classifier") is not None else [None]*len(part)
        for e,a,p,rp in zip(part,percentile,forecast,review_score):
            warm=bool(e["features"]["warmup"])
            records.append(dict(score_id=digest([e["episode_id"],model["model_id"]]),episode_id=e["episode_id"],
                model_id=model["model_id"],anomaly=float(a) if warm else None,repricing_score=float(p) if p is not None and warm else None,
                forecast_status="insufficient_baseline" if not warm else ("historical_training_row" if e["cutoff_ts"]<=bundle["metrics"].get("supervised_training_cutoff",bundle["metrics"]["training_cutoff"]) else "shadow_only: "+bundle["metrics"].get("forecast_gate","unvalidated")) if p is not None else "insufficient_training_labels",
                review_score=float(rp) if rp is not None and warm else None,
                review_status=bundle["metrics"].get("review_status","waiting_for_independent_review_labels"),
                reasons=explain(e),updated_at=time.time()))
    store.put("activity_scores",records)
    return dict(status="scored",scored=len(records),model_id=model["model_id"])
