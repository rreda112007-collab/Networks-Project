import asyncio
import base64
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import protocols
from protocols import Message

HOST = "localhost"
PORT = 8080


async def open_socket(name, protocol):
    reader, writer = await asyncio.open_connection(HOST, PORT)
    key = base64.b64encode(os.urandom(16)).decode()
    request = "GET /ws?user=" + name + "&protocol=" + protocol + " HTTP/1.1\r\nHost: localhost\r\n"
    request += "Upgrade: websocket\r\nConnection: Upgrade\r\n"
    request += "Sec-WebSocket-Key: " + key + "\r\nSec-WebSocket-Version: 13\r\n\r\n"
    writer.write(request.encode())
    await writer.drain()
    await reader.readuntil(b"\r\n\r\n")
    return reader, writer


async def send(writer, message, protocol):
    payload = protocols.encode(message, protocol).encode()
    mask = os.urandom(4)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    if len(payload) < 126:
        head = bytes([0x81, 0x80 | len(payload)])
    else:
        head = bytes([0x81, 0x80 | 126]) + len(payload).to_bytes(2, "big")
    writer.write(head + mask + masked)
    await writer.drain()


async def send_raw(writer, text):
    payload = text.encode()
    mask = os.urandom(4)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    writer.write(bytes([0x81, 0x80 | len(payload)]) + mask + masked)
    await writer.drain()


async def receive(reader, protocol):
    head = await asyncio.wait_for(reader.readexactly(2), 5)
    length = head[1] & 0x7F
    if length == 126:
        length = int.from_bytes(await reader.readexactly(2), "big")
    payload = await reader.readexactly(length)
    return protocols.decode(payload.decode(), protocol)


async def get_metrics():
    reader, writer = await asyncio.open_connection(HOST, PORT)
    writer.write(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
    await writer.drain()
    answer = await reader.read()
    writer.close()
    return answer.split(b"\r\n\r\n", 1)[1].decode()


def make(sender, to, text, message_id):
    return Message(type="message", sender=sender, recipient=to, text=text, message_id=message_id)


async def main():
    tag = str(os.getpid())
    adam_name = "adam" + tag
    sara_name = "sara" + tag
    omar_name = "omar" + tag
    adam = await open_socket(adam_name, "json")
    sara = await open_socket(sara_name, "custom")
    omar = await open_socket(omar_name, "json")
    assert '"active_connections":3' in (await get_metrics()).replace(" ", "")
    print("test 1 passed: 3 clients connected")

    first = make(adam_name, sara_name, "hi sara", "a1-" + tag)
    await send(adam[1], first, "json")
    ack = await receive(adam[0], "json")
    assert ack.type == "ack" and ack.ack_for == first.message_id
    got = await receive(sara[0], "custom")
    assert got.text == "hi sara" and got.sender == adam_name
    print("test 2 passed: ack to sender, message to receiver (json to custom)")

    await send(adam[1], first, "json")
    ack = await receive(adam[0], "json")
    assert ack.type == "ack"
    try:
        await asyncio.wait_for(sara[0].readexactly(2), 1)
        assert False
    except asyncio.TimeoutError:
        pass
    print("test 3 passed: duplicate gets an ack but is not forwarded again")

    await send_raw(adam[1], "not a message")
    assert (await receive(adam[0], "json")).type == "error"
    print("test 4 passed: bad message handled")

    omar[1].close()
    await asyncio.sleep(1)
    second = make(adam_name, omar_name, "are you there", "a2-" + tag)
    await send(adam[1], second, "json")
    await receive(adam[0], "json")
    omar = await open_socket(omar_name, "json")
    await send(omar[1], Message(type="sync_request", sender=omar_name), "json")
    got = await receive(omar[0], "json")
    assert got.text == "are you there"
    print("test 5 passed: offline message arrives after sync_request")

    print("metrics:", await get_metrics())

    adam[1].close()
    sara[1].close()
    omar[1].close()


asyncio.run(main())
