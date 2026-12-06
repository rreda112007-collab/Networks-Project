"""Run from the repo root:  pytest tests/test_db.py -v"""
import os
import sys
import uuid

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))  # repo root: protocols.py
import db  # noqa: E402
from protocols import Message  # noqa: E402


@pytest.fixture(autouse=True)
def fresh_db(tmp_path, monkeypatch):
    """Every test gets its own empty database file."""
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "test.db"))
    db.init_db()
    for u in ("alice", "bob", "carol"):
        db.register_user(u, "pw-" + u)


def msg(sender, recipient, text="hi"):
    return {"message_id": str(uuid.uuid4()), "sender": sender, "recipient": recipient, "text": text}


def test_register_and_login():
    assert db.verify_user("alice", "pw-alice")
    assert not db.verify_user("alice", "wrong")
    assert not db.verify_user("nobody", "x")


def test_duplicate_username_rejected():
    assert not db.register_user("alice", "other")


def test_password_not_stored_in_plaintext():
    with db.get_conn() as c:
        row = c.execute("SELECT * FROM users WHERE username='alice'").fetchone()
    assert "pw-alice" not in tuple(row)


def test_duplicate_message_id_not_stored_twice():
    m = msg("alice", "bob")
    assert db.store_message(m) is not None
    assert db.store_message(m) is None  # same message_id = retry
    assert len(db.get_history("alice", "bob")) == 1
    assert len(db.get_pending("bob")) == 1  # still only one delivery row


def test_server_sets_timestamp():
    stored = db.store_message({**msg("alice", "bob"), "timestamp": "1999-01-01T00:00:00Z"})
    assert stored["timestamp"].endswith("Z") and not stored["timestamp"].startswith("1999")


def test_history_is_ordered_and_two_way():
    for s, r, t in [("alice", "bob", "1"), ("bob", "alice", "2"), ("alice", "bob", "3")]:
        db.store_message(msg(s, r, t))
    db.store_message(msg("alice", "carol", "other chat"))
    assert [m["text"] for m in db.get_history("alice", "bob")] == ["1", "2", "3"]
    assert [m["text"] for m in db.get_history("bob", "alice")] == ["1", "2", "3"]


def test_get_missed_returns_only_later_messages_in_order():
    ids = []
    for i in range(5):
        m = msg("alice", "bob", str(i))
        db.store_message(m)
        ids.append(m["message_id"])
    missed = db.get_missed("bob", ids[1])
    assert [m["text"] for m in missed] == ["2", "3", "4"]
    assert len(db.get_missed("bob", "")) == 5  # empty after_id = everything


def test_get_missed_ignores_other_peoples_chats():
    db.store_message(msg("alice", "carol", "secret"))
    assert db.get_missed("bob", "") == []


def test_group_message_one_delivery_per_member_except_sender():
    gid = db.create_group("team", "alice")
    db.add_member(gid, "bob")
    db.add_member(gid, "carol")
    stored = db.store_message(msg("alice", gid, "hello team"))
    assert sorted(stored["recipients"]) == ["bob", "carol"]
    assert len(db.get_pending("bob")) == 1
    assert len(db.get_pending("carol")) == 1
    assert db.get_pending("alice") == []


def test_non_member_cannot_post_to_group():
    gid = db.create_group("team", "alice")
    with pytest.raises(ValueError):
        db.store_message(msg("bob", gid))


def test_group_history_visible_across_devices_to_members_only():
    gid = db.create_group("team", "alice")
    db.add_member(gid, "bob")
    db.store_message(msg("alice", gid, "hi"))
    assert len(db.get_missed("bob", "")) == 1
    assert db.get_missed("carol", "") == []


def test_pending_delivered_once_then_cleared():
    m = msg("alice", "bob")
    db.store_message(m)
    assert len(db.get_pending("bob")) == 1
    assert db.mark_delivered(m["message_id"], "bob") is True
    assert db.mark_delivered(m["message_id"], "bob") is False  # second time: no-op
    assert db.get_pending("bob") == []


def test_group_names_unique_and_user_groups_listed():
    gid = db.create_group("team", "alice")
    assert db.create_group("team", "bob") is None
    assert [g["group_id"] for g in db.get_user_groups("alice")] == [gid]
    assert db.get_user_groups("bob") == []


# ---- compatibility with protocols.py ----
def test_store_accepts_protocols_message_object():
    m = Message(type="message", sender="alice", recipient="bob", text="Hi | 100%\nline2")
    stored = db.store_message(m)
    assert stored["recipients"] == ["bob"]
    assert db.get_history("alice", "bob")[0]["text"] == "Hi | 100%\nline2"  # stored decoded
    assert db.store_message(m) is None  # same message_id = duplicate


def test_ack_and_sync_request_are_never_stored():
    ack = Message(type="ack", sender="bob", ack_for="x")
    sync = Message(type="sync_request", sender="bob", after_id="")
    for m in (ack, sync):
        with pytest.raises(ValueError):
            db.store_message(m)


def test_message_without_recipient_rejected():
    with pytest.raises(ValueError):
        db.store_message(Message(type="message", sender="alice", text="x"))


def test_timestamp_format_matches_protocols_py():
    ts = db.store_message(msg("alice", "bob"))["timestamp"]
    assert ts.endswith("Z") and "." in ts  # e.g. 2026-12-04T15:00:00.123Z


def test_server_is_a_reserved_username():
    assert not db.register_user("server", "pw")


def test_sync_marks_pending_delivered_so_no_double_send():
    m = msg("alice", "bob")
    db.store_message(m)
    assert len(db.sync_for_user("bob", "")) == 1
    assert db.get_pending("bob") == []
