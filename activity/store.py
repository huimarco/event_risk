"""Durable local spool plus batched analytical replication into MotherDuck.

The worker is the single writer of its SQLite spool on a persistent volume.
Books and raw feed history live in the archive; only selected snapshots are mirrored.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import time
import weakref

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()
TABLES = ["activity_markets", "activity_trades", "activity_books", "activity_coverage", "activity_episodes",
          "activity_models", "activity_scores", "activity_runs", "activity_heartbeat", "activity_archive", "activity_metrics"]
_prepared=weakref.WeakKeyDictionary()


def ensure_remote_schema(remote):
    if remote in _prepared:return
    remote.execute(SCHEMA)
    remote.execute("ALTER TABLE activity_scores ADD COLUMN IF NOT EXISTS review_score DOUBLE")
    remote.execute("ALTER TABLE activity_scores ADD COLUMN IF NOT EXISTS review_status VARCHAR")
    _prepared[remote]=True


class Store:
    def __init__(self, path):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.con = sqlite3.connect(self.path, timeout=30)
        self.con.row_factory = sqlite3.Row
        self.con.execute("PRAGMA journal_mode=WAL")
        self.con.executescript(SCHEMA)
        present={r[1] for r in self.con.execute("PRAGMA table_info(activity_scores)")}
        for col,kind in [("review_score","DOUBLE"),("review_status","VARCHAR")]:
            if col not in present:self.con.execute(f"ALTER TABLE activity_scores ADD COLUMN {col} {kind}")
        self.con.executescript("""
         CREATE INDEX IF NOT EXISTS activity_trade_market_time ON activity_trades(venue,market_id,ts);
         CREATE INDEX IF NOT EXISTS activity_book_market_time ON activity_books(venue,market_id,ts);
         CREATE INDEX IF NOT EXISTS activity_episode_time ON activity_episodes(cutoff_ts);
         CREATE TABLE IF NOT EXISTS mirror_state (name TEXT PRIMARY KEY, watermark REAL);
         CREATE TABLE IF NOT EXISTS activity_dirty (venue TEXT,market_id TEXT,start_ts REAL,end_ts REAL,PRIMARY KEY(venue,market_id));
         CREATE TABLE IF NOT EXISTS activity_metric_progress (venue TEXT,market_id TEXT,signature TEXT,updated_at REAL,PRIMARY KEY(venue,market_id));
        """)
        self.con.commit()

    def rows(self, sql, params=()):
        return [dict(r) for r in self.con.execute(sql, params).fetchall()]

    def put(self, table, rows, ignore=False):
        if table not in TABLES + ["activity_reviews"]:
            raise ValueError("unknown activity table")
        if not rows:
            return 0
        cols = list(rows[0])
        known = {r[1] for r in self.con.execute(f"PRAGMA table_info({table})")}
        if not set(cols) <= known:
            raise ValueError("unknown columns")
        statement = f"INSERT OR {'IGNORE' if ignore else 'REPLACE'} INTO {table} ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)})"
        before = self.con.total_changes
        self.con.executemany(statement, [[json.dumps(r.get(c), sort_keys=True) if isinstance(r.get(c), (dict, list)) else r.get(c) for c in cols] for r in rows])
        self.con.commit()
        return self.con.total_changes - before

    def heartbeat(self, **details):
        self.put("activity_heartbeat", [dict(worker_id="activity", details=details, updated_at=time.time())])

    def mark_dirty(self,venue,market_id,start,end):
        self.con.execute("""INSERT INTO activity_dirty VALUES (?,?,?,?) ON CONFLICT(venue,market_id)
          DO UPDATE SET start_ts=min(start_ts,excluded.start_ts),end_ts=max(end_ts,excluded.end_ts)""",(venue,market_id,start,end))
        self.con.commit()

    def compact(self):
        """Bound the hot spool only after successful publication. Full history remains remote.
        SQLite reuses freed pages; checkpoint bounds the WAL without a blocking VACUUM.
        """
        row=self.con.execute("SELECT watermark FROM mirror_state WHERE name='motherduck'").fetchone()
        if not row:return {}
        watermark=row[0];counts={}
        limits={"activity_metrics":(75000,"updated_at"),"activity_trades":(int(os.getenv("ACTIVITY_HOT_TRADES","200000")),"ts"),
                "activity_episodes":(int(os.getenv("ACTIVITY_HOT_EPISODES","75000")),"cutoff_ts"),
                "activity_scores":(150000,"updated_at"),"activity_books":(20000,"ts")}
        for table,(limit,column) in limits.items():
            before=self.con.total_changes
            self.con.execute(f"DELETE FROM {table} WHERE updated_at<=? AND rowid NOT IN (SELECT rowid FROM {table} ORDER BY {column} DESC,rowid DESC LIMIT ?)",(watermark,limit))
            counts[table]=self.con.total_changes-before
        # Mirrored model versions and dataset snapshots remain archived; keep five hot artifacts.
        self.con.execute("DELETE FROM activity_models WHERE updated_at<=? AND model_id NOT IN (SELECT model_id FROM activity_models ORDER BY updated_at DESC LIMIT 5)",(watermark,))
        self.con.commit();self.con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        return counts

    def mirror(self, remote):
        """Publish committed local changes atomically per batch; retry safely after interruption."""
        import pyarrow as pa
        ensure_remote_schema(remote)
        watermark = self.con.execute("SELECT watermark FROM mirror_state WHERE name='motherduck'").fetchone()
        since = watermark[0] if watermark else 0
        until = time.time()
        counts = {}
        for table in TABLES:
            # Mirror all selected snapshots, including actual imported historical books.
            rows = self.rows(f"SELECT * FROM {table} WHERE updated_at > ? AND updated_at <= ?", (since,until))
            counts[table] = len(rows)
            for i in range(0, len(rows), 5000):
                batch = rows[i:i+5000]
                desc = {r[1]: r[2] for r in self.con.execute(f"PRAGMA table_info({table})")}
                types = {"VARCHAR": pa.string(), "DOUBLE": pa.float64(), "INTEGER": pa.int32(), "BIGINT": pa.int64()}
                schema = pa.schema([(c, types.get(desc[c], pa.string())) for c in batch[0]])
                remote.register("activity_batch", pa.Table.from_pylist(batch, schema=schema))
                try:
                    remote.execute(f"INSERT OR REPLACE INTO {table} BY NAME SELECT * FROM activity_batch")
                finally:
                    remote.unregister("activity_batch")
        self.con.execute("INSERT OR REPLACE INTO mirror_state VALUES ('motherduck',?)", (until,))
        self.con.commit()
        return counts


def remote_connection():
    import duckdb
    from collector import DB
    return duckdb.connect(DB)


def hydrate(store, remote):
    """Restore analytical history after volume replacement without executing model artifacts."""
    ensure_remote_schema(remote)
    counts = {}
    for table in TABLES + ["activity_reviews"]:
        if store.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]:
            continue
        limits={"activity_metrics":(75000,"updated_at"),"activity_trades":(int(os.getenv("ACTIVITY_HOT_TRADES","200000")),"ts"),
                "activity_episodes":(int(os.getenv("ACTIVITY_HOT_EPISODES","75000")),"cutoff_ts"),
                "activity_scores":(150000,"updated_at"),"activity_books":(20000,"ts"),"activity_models":(5,"updated_at")}
        bounded=limits.get(table) if os.getenv("ACTIVITY_WORKER")=="1" else None
        suffix=f" ORDER BY {bounded[1]} DESC LIMIT {bounded[0]}" if bounded else ""
        cursor = remote.execute(f"SELECT * FROM {table}{suffix}")
        cols = [d[0] for d in cursor.description]
        total = 0
        while batch := cursor.fetchmany(5000):
            total += store.put(table, [dict(zip(cols, r)) for r in batch], ignore=True)
        counts[table] = total
    return counts
