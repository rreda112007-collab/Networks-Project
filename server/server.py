import asyncio
import base64
import dataclasses
import hashlib
import json
import os
import secrets
import sys
import time
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import db
import protocols
from protocols import Message, ProtocolError

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

clients = set()
sessions = {}
user_protocol = {}
auth_tokens = {}
message_times = []
total_messages = 0


async def read_frame(reader):
    head = await reader.readexactly(2)
    opcode = head[0] & 0x0F
    masked = head[1] & 0x80
    length = head[1] & 0x7F
    if length == 126:
        length = int.from_bytes(await reader.readexactly(2), "big")
    elif length == 127:
        length = int.from_bytes(await reader.readexactly(8), "big")
    mask = b""
    if masked:
        mask = await reader.readexactly(4)
    payload = await reader.readexactly(length)
    if masked:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return opcode, payload


def make_frame(opcode, payload):
    frame = bytes([0x80 | opcode])
    length = len(payload)
    if length < 126:
        frame += bytes([length])
    elif length < 65536:
        frame += bytes([126]) + length.to_bytes(2, "big")
    else:
        frame += bytes([127]) + length.to_bytes(8, "big")
    return frame + payload


async def send_message(writer, message, protocol):
    try:
        text = protocols.encode(message, protocol)
        writer.write(make_frame(1, text.encode("utf-8")))
        await writer.drain()
        return True
    except Exception:
        print("could not send, socket is closed")
        return False


async def send_error(writer, user, protocol, text):
    error = Message(type="error", sender="server", recipient=user, text=text)
    await send_message(writer, error, protocol)


def to_message(row):
    return Message(
        type="message",
        sender=row["sender"],
        message_id=row["message_id"],
        recipient=row["recipient"],
        text=row["text"],
        timestamp=row["timestamp"],
    )


async def handle_message(writer, user, protocol, message):
    global total_messages

    try:
        stored = await asyncio.to_thread(db.store_message, dataclasses.asdict(message))
    except ValueError as error:
        await send_error(writer, user, protocol, str(error))
        return

    ack = Message(type="ack", sender="server", recipient=user, ack_for=message.message_id)

    if stored is None:
        await send_message(writer, ack, protocol)
        return

    total_messages += 1
    message_times.append(time.time())

    await send_message(writer, ack, protocol)

    final = dataclasses.replace(message, timestamp=stored["timestamp"])
    for name in stored["recipients"]:
        if name in sessions:
            sent = await send_message(sessions[name], final, user_protocol[name])
            if sent:
                await asyncio.to_thread(db.mark_delivered, message.message_id, name)


async def handle_sync(writer, user, protocol, message):
    if hasattr(db, "sync_for_user"):
        results = await asyncio.to_thread(db.sync_for_user, message.sender, message.after_id)
    else:
        results = await asyncio.to_thread(db.get_missed, message.sender, message.after_id)
    for item in results:
        await send_message(writer, to_message(item), protocol)


def get_metrics():
    now = time.time()
    while len(message_times) > 0 and now - message_times[0] > 10:
        message_times.pop(0)
    return {
        "active_connections": len(clients),
        "online_users": list(sessions.keys()),
        "total_messages": total_messages,
        "messages_per_second": len(message_times) / 10
    }


async def send_metrics(writer):
    body = json.dumps(get_metrics()).encode()
    header = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
    header += "Access-Control-Allow-Origin: *\r\n"
    header += "Content-Length: " + str(len(body)) + "\r\nConnection: close\r\n\r\n"
    writer.write(header.encode() + body)
    await writer.drain()


async def send_http(writer, status, payload=None):
    reasons = {
        200: "OK", 201: "Created", 204: "No Content", 400: "Bad Request",
        401: "Unauthorized", 403: "Forbidden", 404: "Not Found",
        405: "Method Not Allowed", 409: "Conflict",
    }
    body = b"" if payload is None else json.dumps(payload).encode("utf-8")
    header = f"HTTP/1.1 {status} {reasons.get(status, 'Error')}\r\n"
    header += "Content-Type: application/json; charset=utf-8\r\n"
    header += "Access-Control-Allow-Origin: *\r\n"
    header += "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n"
    header += "Access-Control-Allow-Headers: Content-Type, Authorization\r\n"
    header += f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
    writer.write(header.encode("ascii") + body)
    await writer.drain()


async def read_json_body(reader, headers):
    try:
        length = int(headers.get("content-length", "0"))
        if length < 0 or length > 65536:
            raise ValueError
        body = await reader.readexactly(length) if length else b"{}"
        value = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError, asyncio.IncompleteReadError) as error:
        raise ValueError("Request body must be valid JSON") from error
    if not isinstance(value, dict):
        raise ValueError("Request body must be a JSON object")
    return value


def authenticated_user(headers):
    authorization = headers.get("authorization", "")
    if not authorization.startswith("Bearer "):
        return None
    return auth_tokens.get(authorization[7:])


async def handle_api(reader, writer, method, path, headers):
    if method == "OPTIONS":
        await send_http(writer, 204)
        return True

    if path in ("/register", "/login"):
        if method != "POST":
            await send_http(writer, 405, {"error": "Use POST for this request"})
            return True
        try:
            body = await read_json_body(reader, headers)
        except ValueError as error:
            await send_http(writer, 400, {"error": str(error)})
            return True
        username = body.get("username")
        password = body.get("password")
        if not isinstance(username, str) or not isinstance(password, str) or not username.strip() or not password:
            await send_http(writer, 400, {"error": "Enter a username and password"})
            return True
        username = username.strip()
        if path == "/register":
            created = await asyncio.to_thread(db.register_user, username, password)
            if not created:
                await send_http(writer, 409, {"error": "That username is unavailable"})
                return True
        else:
            valid = await asyncio.to_thread(db.verify_user, username, password)
            if not valid:
                await send_http(writer, 401, {"error": "Username or password is incorrect"})
                return True
        token = secrets.token_urlsafe(32)
        auth_tokens[token] = username
        await send_http(writer, 200, {"username": username, "token": token})
        return True

    if path == "/groups" or path == "/groups/members":
        username = authenticated_user(headers)
        if username is None:
            await send_http(writer, 401, {"error": "Please log in first"})
            return True
        if path == "/groups" and method == "GET":
            groups = await asyncio.to_thread(db.get_user_groups, username)
            await send_http(writer, 200, {"groups": groups})
            return True
        if method != "POST":
            await send_http(writer, 405, {"error": "Use POST for this request"})
            return True
        try:
            body = await read_json_body(reader, headers)
        except ValueError as error:
            await send_http(writer, 400, {"error": str(error)})
            return True
        if path == "/groups":
            name = body.get("name")
            if not isinstance(name, str) or not name.strip():
                await send_http(writer, 400, {"error": "Enter a group name"})
                return True
            group_id = await asyncio.to_thread(db.create_group, name.strip(), username)
            if group_id is None:
                await send_http(writer, 409, {"error": "That group name is already in use"})
                return True
            await send_http(writer, 201, {"group": {"group_id": group_id, "name": name.strip()}})
            return True

        group_id = body.get("group_id")
        member = body.get("username")
        if not isinstance(group_id, str) or not isinstance(member, str) or not member.strip():
            await send_http(writer, 400, {"error": "Choose a group and enter a username"})
            return True
        members = await asyncio.to_thread(db.get_group_members, group_id)
        if username not in members:
            await send_http(writer, 403, {"error": "Only a group member can add people"})
            return True
        added = await asyncio.to_thread(db.add_member, group_id, member.strip())
        if not added and member.strip() not in members:
            exists = await asyncio.to_thread(db.user_exists, member.strip())
            await send_http(writer, 404, {"error": "Username or group was not found" if exists else "That person must register first"})
            return True
        await send_http(writer, 200, {"added": added, "username": member.strip()})
        return True

    return False


async def handle(reader, writer):
    user = None
    try:
        request = await reader.readuntil(b"\r\n\r\n")
        lines = request.decode().split("\r\n")
        url = urlparse(lines[0].split(" ")[1])
        query = parse_qs(url.query)
        headers = {}
        for line in lines[1:]:
            if ": " in line:
                key, value = line.split(": ", 1)
                headers[key.lower()] = value

        method = lines[0].split(" ", 1)[0]
        if url.path == "/metrics" and method == "GET":
            await send_metrics(writer)
            return

        if await handle_api(reader, writer, method, url.path, headers):
            return

        name = query.get("user", [""])[0]
        protocol = query.get("protocol", ["json"])[0]
        token = query.get("token", [""])[0]

        if "sec-websocket-key" not in headers or name == "" or protocol not in protocols.SUPPORTED_PROTOCOLS:
            writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()
            return
        if auth_tokens.get(token) != name:
            writer.write(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()
            return

        key = headers["sec-websocket-key"]
        accept = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
        reply = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
        reply += "Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n"
        writer.write(reply.encode())
        await writer.drain()

        user = name
        clients.add(writer)
        old = sessions.get(user)
        sessions[user] = writer
        user_protocol[user] = protocol
        if old is not None and old != writer:
            try:
                old.close()
            except Exception:
                pass
        print(user, "connected using", protocol)

        while True:
            opcode, payload = await read_frame(reader)

            if opcode == 8:
                break
            if opcode == 9:
                writer.write(make_frame(10, payload))
                await writer.drain()
                continue
            if opcode != 1:
                continue

            try:
                message = protocols.decode(payload.decode("utf-8"), protocol)
            except (ProtocolError, UnicodeDecodeError):
                await send_error(writer, user, protocol, "bad message")
                continue

            if message.sender != user:
                await send_error(writer, user, protocol, "wrong sender")
            elif message.type == "message":
                await handle_message(writer, user, protocol, message)
            elif message.type == "sync_request":
                await handle_sync(writer, user, protocol, message)
    except (asyncio.IncompleteReadError, ConnectionError, OSError):
        pass
    finally:
        clients.discard(writer)
        if user is not None and sessions.get(user) == writer:
            del sessions[user]
            del user_protocol[user]
            print(user, "disconnected")
        try:
            writer.close()
        except Exception:
            pass


async def main():
    db.init_db()
    server = await asyncio.start_server(handle, "0.0.0.0", 8080)
    print("Running on http://0.0.0.0:8080")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
