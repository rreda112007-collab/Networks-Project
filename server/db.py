"""
db.py - SQLite persistence layer (Member 4).

Owns: users, groups, messages, delivery tracking (offline queue), history sync.
Design choices (be ready to explain these in the oral defense):
  * One short-lived connection per call -> safe from any thread. Asyncio code
    should call these via `await asyncio.to_thread(db.fn, ...)`.
  * WAL journal mode -> readers do not block the single writer.
  * `seq` (AUTOINCREMENT) gives a total server-side order; `message_id` (UUID)
    has no order, so sync_request's `after_id` is translated to a `seq`.
  * `message_id UNIQUE` + INSERT OR IGNORE -> duplicate protection.
  * Passwords: scrypt + random per-user salt, never stored in plaintext.
  * All SQL is parameterized (no string-built queries from user input).
"""
import dataclasses
import hashlib
import hmac
import os
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

DB_PATH = os.environ.get("CHAT_DB", "chat.db")
GROUP_PREFIX = "g_"  # group ids start with this; usernames may not, so ids never collide

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    username      TEXT PRIMARY KEY,
    password_hash TEXT NOT NULL,
    salt          TEXT NOT NULL,
    created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS chat_groups(
    group_id   TEXT PRIMARY KEY,
    name       TEXT UNIQUE NOT NULL,
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS group_members(
    group_id TEXT NOT NULL,
    username TEXT NOT NULL,
    PRIMARY KEY(group_id, username)
);
CREATE TABLE IF NOT EXISTS messages(
    seq            INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id     TEXT UNIQUE NOT NULL,
    sender         TEXT NOT NULL,
    recipient      TEXT NOT NULL,
    recipient_type TEXT NOT NULL,
    text           TEXT NOT NULL,
    timestamp      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deliveries(
    message_id   TEXT NOT NULL,
    recipient    TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending',
    delivered_at TEXT,
    PRIMARY KEY(message_id, recipient)
);
CREATE INDEX IF NOT EXISTS idx_msg_recipient ON messages(recipient, seq);
CREATE INDEX IF NOT EXISTS idx_msg_pair      ON messages(sender, recipient, seq);
CREATE INDEX IF NOT EXISTS idx_deliv_pending ON deliveries(recipient, status);
"""


def utc_now() -> str:
    """ISO 8601 UTC with milliseconds, ending in Z (same format as protocols.py)."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _as_dict(msg) -> dict:
    """Accept either a protocols.Message object or a plain dict."""
    if dataclasses.is_dataclass(msg) and not isinstance(msg, type):
        return dataclasses.asdict(msg)
    return dict(msg)


@contextmanager
def get_conn():
    """Open a connection, commit on success, roll back on error, always close."""
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA synchronous=NORMAL")  # safe with WAL, much faster
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    """Create tables and switch the database file to WAL mode."""
    with get_conn() as c:
        c.execute("PRAGMA journal_mode=WAL")  # persists in the db file
        c.executescript(SCHEMA)


# ---------------------------------------------------------------- users
def _hash(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1)


def register_user(username: str, password: str) -> bool:
    """True if created, False if the name is invalid or already taken."""
    # "server" is the reserved sender name in PROTOCOLS.md; g_ is reserved for group ids
    if not username or not password or username.startswith(GROUP_PREFIX) or username.lower() == "server":
        return False
    salt = os.urandom(16)
    try:
        with get_conn() as c:
            c.execute(
                "INSERT INTO users VALUES (?,?,?,?)",
                (username, _hash(password, salt).hex(), salt.hex(), utc_now()),
            )
        return True
    except sqlite3.IntegrityError:
        return False


def verify_user(username: str, password: str) -> bool:
    with get_conn() as c:
        row = c.execute(
            "SELECT password_hash, salt FROM users WHERE username=?", (username,)
        ).fetchone()
    if row is None:
        return False
    expected = bytes.fromhex(row["password_hash"])
    actual = _hash(password, bytes.fromhex(row["salt"]))
    return hmac.compare_digest(expected, actual)  # constant-time compare


def user_exists(username: str) -> bool:
    with get_conn() as c:
        return c.execute("SELECT 1 FROM users WHERE username=?", (username,)).fetchone() is not None


def list_users():
    with get_conn() as c:
        return [r["username"] for r in c.execute("SELECT username FROM users ORDER BY username")]


# --------------------------------------------------------------- groups
def create_group(name: str, creator: str):
    """Returns the new group_id, or None if the name is taken. Creator is auto-added."""
    gid = GROUP_PREFIX + uuid.uuid4().hex[:8]
    try:
        with get_conn() as c:
            c.execute("INSERT INTO chat_groups VALUES (?,?,?,?)", (gid, name, creator, utc_now()))
            c.execute("INSERT INTO group_members VALUES (?,?)", (gid, creator))
        return gid
    except sqlite3.IntegrityError:
        return None


def add_member(group_id: str, username: str) -> bool:
    """True if added, False if already a member / group or user does not exist."""
    if not user_exists(username):
        return False
    with get_conn() as c:
        if c.execute("SELECT 1 FROM chat_groups WHERE group_id=?", (group_id,)).fetchone() is None:
            return False
        cur = c.execute("INSERT OR IGNORE INTO group_members VALUES (?,?)", (group_id, username))
        return cur.rowcount == 1


def is_group(recipient: str) -> bool:
    with get_conn() as c:
        return c.execute("SELECT 1 FROM chat_groups WHERE group_id=?", (recipient,)).fetchone() is not None


def get_group_members(group_id: str):
    with get_conn() as c:
        return [r["username"] for r in c.execute(
            "SELECT username FROM group_members WHERE group_id=? ORDER BY username", (group_id,))]


def get_user_groups(user: str):
    """[{group_id, name}, ...] for every group the user belongs to."""
    with get_conn() as c:
        return [dict(r) for r in c.execute(
            "SELECT g.group_id, g.name FROM chat_groups g "
            "JOIN group_members m ON m.group_id=g.group_id WHERE m.username=? ORDER BY g.name",
            (user,))]


# ------------------------------------------------------------- messages
def store_message(msg: dict):
    """
    Persist a message and create one 'pending' delivery row per recipient,
    in ONE transaction. `msg` needs: message_id, sender, recipient, text.

    Returns the stored message dict (with authoritative `timestamp`, `seq`,
    `recipient_type`, and `recipients` = who should receive it) if NEW,
    or None if `message_id` was already stored (duplicate).
    Raises ValueError if the type is not "message" (acks, sync_requests and
    errors are never stored), the recipient is empty, or the sender is not a
    member of the target group.
    """
    msg = _as_dict(msg)
    if msg.get("type", "message") != "message":
        raise ValueError("only messages of type 'message' are stored")
    if not msg.get("recipient"):
        raise ValueError("a message needs a recipient")
    msg.setdefault("text", "")
    with get_conn() as c:
        is_grp = c.execute("SELECT 1 FROM chat_groups WHERE group_id=?", (msg["recipient"],)).fetchone()
        if is_grp:
            members = [r["username"] for r in c.execute(
                "SELECT username FROM group_members WHERE group_id=?", (msg["recipient"],))]
            if msg["sender"] not in members:
                raise ValueError("sender is not a member of this group")
            recipients = [m for m in members if m != msg["sender"]]
            rtype = "group"
        else:
            recipients = [msg["recipient"]]
            rtype = "user"

        ts = utc_now()  # authoritative server time
        cur = c.execute(
            "INSERT OR IGNORE INTO messages(message_id,sender,recipient,recipient_type,text,timestamp) "
            "VALUES (?,?,?,?,?,?)",
            (msg["message_id"], msg["sender"], msg["recipient"], rtype, msg["text"], ts),
        )
        if cur.rowcount == 0:
            return None  # duplicate: nothing stored, no deliveries created
        seq = cur.lastrowid
        c.executemany(
            "INSERT INTO deliveries(message_id, recipient, status) VALUES (?,?, 'pending')",
            [(msg["message_id"], r) for r in recipients],
        )
    return {**msg, "type": "message", "seq": seq, "timestamp": ts, "recipient_type": rtype, "recipients": recipients}


def get_message(message_id: str):
    with get_conn() as c:
        r = c.execute("SELECT * FROM messages WHERE message_id=?", (message_id,)).fetchone()
        return dict(r) if r else None


def get_history(user: str, peer: str):
    """Full conversation between `user` and `peer` (a username or group_id), oldest first."""
    with get_conn() as c:
        if peer.startswith(GROUP_PREFIX):
            rows = c.execute("SELECT * FROM messages WHERE recipient=? ORDER BY seq", (peer,))
        else:
            rows = c.execute(
                "SELECT * FROM messages WHERE recipient_type='user' AND "
                "((sender=? AND recipient=?) OR (sender=? AND recipient=?)) ORDER BY seq",
                (user, peer, peer, user),
            )
        return [dict(r) for r in rows]


def get_missed(user: str, after_id: str = ""):
    """
    For sync_request: every message visible to `user` (sent by them, sent to
    them, or sent to one of their groups) stored AFTER `after_id`, in order.
    Empty/unknown after_id -> all history.
    """
    with get_conn() as c:
        after_seq = 0
        if after_id:
            r = c.execute("SELECT seq FROM messages WHERE message_id=?", (after_id,)).fetchone()
            after_seq = r["seq"] if r else 0
        rows = c.execute(
            "SELECT * FROM messages WHERE seq>? AND (sender=? OR recipient=? OR recipient IN "
            "(SELECT group_id FROM group_members WHERE username=?)) ORDER BY seq",
            (after_seq, user, user, user),
        )
        return [dict(r) for r in rows]


def sync_for_user(user: str, after_id: str = ""):
    """
    Handle a sync_request: return everything after `after_id` AND mark this
    user's pending deliveries for those messages as delivered, so the same
    message is never sent again by the offline queue (no duplication).
    """
    missed = get_missed(user, after_id)
    with get_conn() as c:
        c.executemany(
            "UPDATE deliveries SET status='delivered', delivered_at=? "
            "WHERE message_id=? AND recipient=? AND status='pending'",
            [(utc_now(), m["message_id"], user) for m in missed],
        )
    return missed


# ------------------------------------------------------ delivery tracking
def mark_delivered(message_id: str, user: str) -> bool:
    with get_conn() as c:
        cur = c.execute(
            "UPDATE deliveries SET status='delivered', delivered_at=? "
            "WHERE message_id=? AND recipient=? AND status='pending'",
            (utc_now(), message_id, user),
        )
        return cur.rowcount == 1


def get_pending(user: str):
    """Messages still queued for `user` (offline queue), oldest first."""
    with get_conn() as c:
        rows = c.execute(
            "SELECT m.* FROM deliveries d JOIN messages m ON m.message_id=d.message_id "
            "WHERE d.recipient=? AND d.status='pending' ORDER BY m.seq",
            (user,),
        )
        return [dict(r) for r in rows]


def get_stats():
    """Counts for the server's metrics page."""
    with get_conn() as c:
        q = lambda s: c.execute(s).fetchone()[0]
        return {
            "users": q("SELECT COUNT(*) FROM users"),
            "groups": q("SELECT COUNT(*) FROM chat_groups"),
            "messages": q("SELECT COUNT(*) FROM messages"),
            "pending_deliveries": q("SELECT COUNT(*) FROM deliveries WHERE status='pending'"),
        }
