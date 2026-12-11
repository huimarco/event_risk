"""Public Polymarket book stream. Book state is invalidated at every disconnect."""
from __future__ import annotations

import json
import threading
import time
from collections import deque

from .core import digest, epoch, levels


class BookStream:
    def __init__(self, markets, archive):
        self.assets={str(a):m for m in markets for a in json.loads(m["assets_json"])}
        self.archive=archive;self.lock=threading.Lock();self.books={};self.stop=threading.Event()
        self.status="starting";self.last_message=None;self.error=None;self.gaps=0;self.ws=None
        self.pending=deque();self.last_capture={};self.capture_dropped=0

    def handle(self,payload,received=None):
        received=received or time.time()
        self.archive.write(dict(source="polymarket_ws",received_at=received,payload=payload))
        messages=payload if isinstance(payload,list) else [payload]
        with self.lock:
            self.last_message=received
            touched=set()
            for message in messages:
                event=message.get("event_type",message.get("type"))
                data=message.get("payload",message)
                if event=="book":
                    asset=str(data.get("asset_id",data.get("assetId","")))
                    if asset not in self.assets:continue
                    self.books[asset]=dict(bids=dict(levels(data.get("bids"))),asks=dict(levels(data.get("asks"))),
                                          ts=received,venue_ts=data.get("timestamp"))
                    touched.add(asset)
                elif event=="price_change":
                    for change in data.get("price_changes",data.get("priceChanges",[])):
                        asset=str(change.get("asset_id",change.get("assetId","")))
                        if asset not in self.books:continue  # don't construct a book from a delta alone
                        side="bids" if change.get("side")=="BUY" else "asks"
                        price,size=float(change["price"]),float(change["size"])
                        if size>0:self.books[asset][side][price]=size
                        else:self.books[asset][side].pop(price,None)
                        self.books[asset]["ts"]=received
                        touched.add(asset)
            # Preserve preceding states while the worker is busy recovering trades or training.
            # Only observed updates are sampled; no synthetic snapshots during quiet/gapped periods.
            for asset in touched:
                if received-self.last_capture.get(asset,float("-inf"))<30:continue
                b=self.books[asset];m=self.assets[asset]
                if len(self.pending)>=1000:self.pending.popleft();self.capture_dropped+=1
                self.pending.append(dict(book_id=digest([asset,"sampled",received]),venue="polymarket",market_id=m["market_id"],
                    asset_id=asset,ts=received,bids=sorted(b["bids"].items(),reverse=True),asks=sorted(b["asks"].items()),
                    source="live_ws_sampled_30s",updated_at=received))
                self.last_capture[asset]=received
            self.status="connected"

    def invalidate(self,error):
        with self.lock:
            self.books.clear();self.gaps+=1;self.status="disconnected";self.error=str(error)[:200]
            self.last_capture.clear()

    def drain(self):
        with self.lock:
            rows=list(self.pending);self.pending.clear();return rows

    def snapshots(self):
        now=time.time();out=[]
        with self.lock:
            for asset,b in self.books.items():
                if now-b["ts"]>60:continue
                m=self.assets[asset]
                out.append(dict(book_id=digest([asset,int(now//30)]),venue="polymarket",market_id=m["market_id"],
                   asset_id=asset,ts=b["ts"],bids=sorted(b["bids"].items(),reverse=True),asks=sorted(b["asks"].items()),
                   source="live_ws_reconstructed",updated_at=now))
        return out

    def run(self):
        import websocket
        while not self.stop.is_set():
            def opened(ws):
                ws.send(json.dumps({"assets_ids":list(self.assets),"type":"market"}))
                def heartbeat():
                    while not self.stop.wait(10):
                        try:ws.send("PING")
                        except Exception:return
                threading.Thread(target=heartbeat,daemon=True).start()
            def message(ws,text):
                if text in {"PONG","PING"}:return
                try:self.handle(json.loads(text))
                except Exception as exc:
                    self.invalidate(exc);ws.close()
            self.ws=websocket.WebSocketApp("wss://ws-subscriptions-clob.polymarket.com/ws/market",
                         on_open=opened,on_message=message,on_error=lambda ws,e:self.invalidate(e),
                         on_close=lambda ws,*_:self.invalidate("connection_closed"))
            self.ws.run_forever(ping_interval=20,ping_timeout=10)
            self.stop.wait(5)

    def close(self):
        self.stop.set()
        if self.ws:self.ws.close()
