"""
Database benchmarks for the report. Run from repo root:  python benchmarks/bench_db.py
Writes CSV files (and PNG charts if matplotlib is installed) to benchmarks/results/.

Metric 1: insert throughput  (journal mode x commit strategy)
Metric 2: history-query latency vs table size  (with / without index)
Metric 3: sync time for N missed messages  (db.get_missed)
"""
import csv
import os
import sqlite3
import sys
import tempfile
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "server"))
import db  # noqa: E402

OUT = os.path.join(HERE, "results")
os.makedirs(OUT, exist_ok=True)
INSERT = ("INSERT INTO messages(message_id,sender,recipient,recipient_type,text,timestamp) "
          "VALUES (?,?,?,?,?,?)")


def new_path():
    return os.path.join(tempfile.mkdtemp(), "bench.db")


def rows(n, sender="user0", recipient="user1"):
    return [(str(uuid.uuid4()), sender, recipient, "user", "hello world", db.utc_now()) for _ in range(n)]


def save_csv(name, header, data):
    with open(os.path.join(OUT, name), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(data)
    print(f"\n{name}")
    print(" | ".join(header))
    for r in data:
        print(" | ".join(str(x) for x in r))


def bench_insert(n=2000):
    data = []
    for mode in ("DELETE", "WAL"):
        for batched in (False, True):
            conn = sqlite3.connect(new_path())
            conn.execute(f"PRAGMA journal_mode={mode}")
            conn.executescript(db.SCHEMA)
            batch = rows(n)
            t = time.perf_counter()
            for r in batch:
                conn.execute(INSERT, r)
                if not batched:
                    conn.commit()  # one commit (one fsync) per message
            conn.commit()
            dt = time.perf_counter() - t
            conn.close()
            data.append((mode, "batched" if batched else "per-message", n, round(n / dt)))
    save_csv("insert_throughput.csv", ["journal", "commit", "messages", "msgs_per_sec"], data)


def bench_history(sizes=(1000, 10000, 100000), repeats=50):
    data = []
    for n in sizes:
        for indexed in (True, False):
            conn = sqlite3.connect(new_path())
            conn.executescript(db.SCHEMA)
            # 50 users chatting: the conversation we query is a tiny slice of the table
            conn.executemany(INSERT, [(str(uuid.uuid4()), f"user{i % 50}", f"user{(i * 7 + 1) % 50}",
                                       "user", "hello", db.utc_now()) for i in range(n)])
            conn.commit()
            if not indexed:
                conn.execute("DROP INDEX idx_msg_recipient")
                conn.execute("DROP INDEX idx_msg_pair")
            q = ("SELECT * FROM messages WHERE recipient_type='user' AND "
                 "((sender=? AND recipient=?) OR (sender=? AND recipient=?)) ORDER BY seq")
            t = time.perf_counter()
            for _ in range(repeats):
                conn.execute(q, ("user0", "user1", "user1", "user0")).fetchall()
            ms = (time.perf_counter() - t) / repeats * 1000
            conn.close()
            data.append((n, "index" if indexed else "no index", round(ms, 3)))
    save_csv("history_latency.csv", ["table_rows", "indexes", "avg_query_ms"], data)


def bench_sync(sizes=(100, 1000, 10000)):
    db.DB_PATH = new_path()
    db.init_db()
    total = max(sizes) + 1
    with db.get_conn() as c:
        batch = rows(total, "alice", "bob")
        c.executemany(INSERT, batch)
    ids = [r[0] for r in batch]
    data = []
    for n in sizes:
        after_id = ids[total - n - 1]  # client already has everything before the last n
        t = time.perf_counter()
        missed = db.get_missed("bob", after_id)
        ms = (time.perf_counter() - t) * 1000
        assert len(missed) == n
        data.append((n, round(ms, 2)))
    save_csv("sync_time.csv", ["missed_messages", "get_missed_ms"], data)


def plots():
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("\n(matplotlib not installed: pip install matplotlib to get PNG charts)")
        return
    # history latency chart
    rows_ = list(csv.DictReader(open(os.path.join(OUT, "history_latency.csv"))))
    for label in ("index", "no index"):
        pts = [(int(r["table_rows"]), float(r["avg_query_ms"])) for r in rows_ if r["indexes"] == label]
        plt.plot(*zip(*pts), marker="o", label=label)
    plt.xscale("log"); plt.yscale("log")
    plt.xlabel("rows in messages table"); plt.ylabel("avg query time (ms)")
    plt.title("History query latency vs table size"); plt.legend(); plt.grid(True, alpha=.3)
    plt.savefig(os.path.join(OUT, "history_latency.png"), dpi=150, bbox_inches="tight")
    plt.clf()
    # sync chart
    rows_ = list(csv.DictReader(open(os.path.join(OUT, "sync_time.csv"))))
    plt.bar([r["missed_messages"] for r in rows_], [float(r["get_missed_ms"]) for r in rows_])
    plt.xlabel("missed messages"); plt.ylabel("get_missed time (ms)"); plt.title("Reconnect sync time")
    plt.savefig(os.path.join(OUT, "sync_time.png"), dpi=150, bbox_inches="tight")


if __name__ == "__main__":
    bench_insert()
    bench_history()
    bench_sync()
    plots()
