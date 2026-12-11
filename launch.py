"""Shared Railway entrypoint; activity runs in its own service and persistent volume."""
import os

target="activity.service:app" if os.getenv("ACTIVITY_WORKER")=="1" else "api:app"
os.execvp("uvicorn",["uvicorn",target,"--host","0.0.0.0","--port",os.getenv("PORT","8000"),"--workers","1"])
