"""Railway worker health endpoint. Research data remain behind the existing web API key."""
import logging
import threading
from contextlib import asynccontextmanager
from fastapi import FastAPI
from .worker import Worker

worker=Worker()

@asynccontextmanager
async def lifespan(app):
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(name)s %(message)s")
    thread=threading.Thread(target=worker.run,daemon=True,name="activity-worker");thread.start()
    yield
    worker.stop.set();thread.join(timeout=20)

app=FastAPI(lifespan=lifespan,docs_url=None,redoc_url=None)

@app.get("/health")
@app.get("/")
def health():
    return {"service":"activity-worker","status":worker.state.get("status","starting")}
