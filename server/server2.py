import asyncio
import base64
import dataclasses
import hashlib
import json
import os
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

        if url.path == "/metrics":
            await send_metrics(writer)
            return

        name = query.get("user", [""])[0]
        protocol = query.get("protocol", ["json"])[0]

        if "sec-websocket-key" not in headers or name == "" or protocol not in protocols.SUPPORTED_PROTOCOLS:
            writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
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
