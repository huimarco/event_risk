"""Durable original-message archive, plus explicit public Parquet archive imports."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
from pathlib import Path
import threading
import time
from urllib.parse import urlparse
import uuid


class Archive:
    def __init__(self, root):
        self.root=Path(root);self.root.mkdir(parents=True,exist_ok=True)
        self.lock=threading.Lock();self.file=None;self.path=None;self.n=0
        self.last_flush=time.time()
        self.last_sync=time.time()
        for path in self.root.glob("*.gz.open"):
            path.rename(str(path).removesuffix(".gz.open")+".partial.gz")

    def write(self, event):
        with self.lock:
            if self.file is None:
                # Refuse further capture visibly before exhausting the persistent spool.
                free=__import__('shutil').disk_usage(self.root).free
                if free<100*1024*1024:
                    raise OSError("archive volume below 100 MiB free; collection paused")
                self.path=self.root/f"{int(time.time())}-{uuid.uuid4().hex}.jsonl.gz.open"
                self.file=gzip.open(self.path,"at",encoding="utf-8");self.n=0
            self.file.write(json.dumps(event,separators=(",",":"),default=str)+"\n");self.n+=1
            if time.time()-self.last_sync>1:
                self.file.flush();os.fsync(self.file.buffer.fileobj.fileno());self.last_sync=time.time()
            if self.n>=10000 or time.time()-self.last_flush>60:
                self._close()

    def _close(self):
        if self.file:
            self.file.close()
            self.path.rename(str(self.path).removesuffix(".open"))
            self.file=None;self.last_flush=time.time()

    def close(self):
        with self.lock:self._close()

    def upload(self, store):
        self.close()
        if not os.getenv("ACTIVITY_S3_BUCKET"):
            return dict(status="local_persistent_volume",pending=len(list(self.root.glob("*.gz"))))
        import boto3
        client=boto3.client("s3",endpoint_url=os.environ["ACTIVITY_S3_ENDPOINT"],
             aws_access_key_id=os.environ["ACTIVITY_S3_ACCESS_KEY"],
             aws_secret_access_key=os.environ["ACTIVITY_S3_SECRET_KEY"],region_name=os.getenv("ACTIVITY_S3_REGION","auto"))
        n=0
        paths=list(self.root.glob("*.gz"))+list((self.root.parent/"datasets").glob("*.gz"))
        for path in sorted(paths)[:100]:
            sha=hashlib.sha256(path.read_bytes()).hexdigest()
            kind="datasets" if path.parent.name=="datasets" else "raw"
            key=f"activity/{kind}/{path.name}"
            client.upload_file(str(path),os.environ["ACTIVITY_S3_BUCKET"],key,ExtraArgs={"Metadata":{"sha256":sha}})
            store.put("activity_archive",[dict(archive_id=sha,source="frozen_training_dataset" if kind=="datasets" else "live_and_api_raw",
                 uri=f"s3://{os.environ['ACTIVITY_S3_BUCKET']}/{key}",sha256=sha,size_bytes=path.stat().st_size,
                 rows_seen=None,state="uploaded_partial_after_restart" if ".partial." in path.name else "uploaded",updated_at=time.time())])
            path.unlink();n+=1
        return dict(status="uploaded",files=n)


def import_parquet(store,http,url,max_bytes=512*1024*1024,max_rows=500000):
    """Read a specified archive slice. No guessed depth; imported source times preserved.
    Supported PMXT v2 columns. A capped import is explicitly partial.
    """
    from .core import digest, epoch
    import pyarrow.parquet as pq
    host=urlparse(url).hostname or ""
    if host not in {"r2.pmxt.dev","r2v2.pmxt.dev","archive.pmxt.dev"}:
        raise ValueError("unsupported historical archive host")
    aid=digest(url);root=Path(os.getenv("ACTIVITY_DATA_DIR",".activity-data"))/"imports";root.mkdir(parents=True,exist_ok=True)
    target=root/(aid+".parquet")
    try:
        response=http.get(url,stream=True,timeout=30);response.raise_for_status()
        if int(response.headers.get("content-length",0))>max_bytes:
            raise ValueError("archive slice exceeds configured byte budget")
        size=0
        with target.open("wb") as out:
            for chunk in response.iter_content(1024*1024):
                size+=len(chunk)
                if size>max_bytes:raise ValueError("archive slice exceeds configured byte budget")
                out.write(chunk)
        mapping={a:(m["venue"],m["market_id"]) for m in store.rows("SELECT * FROM activity_markets") for a in json.loads(m["assets_json"])}
        n=0;scanned=0;capped=False
        for batch in pq.ParquetFile(target).iter_batches(batch_size=10000):
            books=[]
            for row in batch.to_pylist():
                scanned+=1
                if scanned>max_rows:capped=True;break
                asset=str(row.get("asset_id",""))
                if asset not in mapping or row.get("event_type")!="book":continue
                ts=epoch(row.get("timestamp_received",row.get("timestamp")))
                venue,mid=mapping[asset]
                if row.get("bids") is None or row.get("asks") is None:continue
                books.append(dict(book_id=digest([url,asset,ts]),venue=venue,market_id=mid,asset_id=asset,
                  ts=ts,bids=row["bids"],asks=row["asks"],source=url,updated_at=time.time()))
            n+=store.put("activity_books",books,ignore=True)
            if capped:break
        sha=hashlib.sha256(target.read_bytes()).hexdigest()
        result=dict(archive_id=aid,source="pmxt_parquet",uri=url,sha256=sha,size_bytes=size,
                    rows_seen=scanned,state="partial_row_budget" if capped else "complete_slice",updated_at=time.time())
        store.put("activity_archive",[result]);target.unlink(missing_ok=True)
        return dict(books=n,**result)
    except Exception as exc:
        target.unlink(missing_ok=True)
        store.put("activity_archive",[dict(archive_id=aid,source="pmxt_parquet",uri=url,sha256=None,size_bytes=None,
                  rows_seen=0,state=f"unavailable: {type(exc).__name__}: {str(exc)[:180]}",updated_at=time.time())])
        return dict(books=0,status="unavailable",error=str(exc)[:180])
