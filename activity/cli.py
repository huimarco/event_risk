"""Re-runnable historical research commands. Uses a separate local durable spool by default."""
import argparse
import json
import os
from pathlib import Path
from .archive import Archive,import_parquet
from .models import make_dataset,train,score
from .metrics import refresh_metrics
from .store import Store,remote_connection,hydrate
from .venues import session,discover,backfill_market

def main():
    p=argparse.ArgumentParser()
    p.add_argument("command",choices=["discover","backfill","dataset","train","score","publish","restore","import-parquet","export","metrics"])
    p.add_argument("--root",default=os.getenv("ACTIVITY_DATA_DIR",".activity-data"))
    p.add_argument("--markets",type=int,default=30);p.add_argument("--pages",type=int,default=20)
    p.add_argument("--url");p.add_argument("--output",default="activity-training.jsonl")
    a=p.parse_args();s=Store(Path(a.root)/"activity.sqlite");http=session();archive=Archive(Path(a.root)/"raw")
    if a.command in {"discover","publish","restore","metrics"}:
        remote=remote_connection()
        try:
            if a.command=="metrics":
                s.mirror(remote);result=refresh_metrics(s,remote,max_markets=a.markets)
            else:result=discover(remote,s,a.markets) if a.command=="discover" else s.mirror(remote) if a.command=="publish" else hydrate(s,remote)
        finally:remote.close()
    elif a.command=="backfill":
        result={"trades":sum(backfill_market(s,http,m,a.pages,archive) for m in s.rows("SELECT * FROM activity_markets ORDER BY priority LIMIT ?",(a.markets,)))}
    elif a.command=="dataset":result=make_dataset(s)
    elif a.command=="train":result=train(s)
    elif a.command=="score":result=score(s)
    elif a.command=="import-parquet":
        if not a.url:p.error("--url required")
        result=import_parquet(s,http,a.url)
    else:
        records=s.rows("SELECT * FROM activity_episodes ORDER BY cutoff_ts")
        with open(a.output,"w") as out:
            for r in records:out.write(json.dumps(r)+"\n")
        result={"rows":len(records),"output":a.output}
    archive.close();print(json.dumps(result,default=str));s.con.close()

if __name__=="__main__":main()
