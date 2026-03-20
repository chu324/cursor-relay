#!/usr/bin/env python3
"""
Cursor Remote Relay — WebSocket relay for cross-network access.
Deploy on Render.com (free tier) or any cloud platform.

Protocol:
  - Server connects and sends: {t:"register", token:"...", html:"..."}
  - Client connects and sends: {t:"join", token:"..."}
  - After registration, all messages are forwarded transparently:
      client -> server, server -> broadcast to clients.
"""

import asyncio
import json
import os

import websockets
from websockets.http11 import Response
from websockets.datastructures import Headers

rooms = {}  # token -> {server: ws, clients: set, html: str}


async def process_request(connection, request):
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return None

    path = request.path or ""
    params = {}
    if "?" in path:
        for kv in path.split("?", 1)[1].split("&"):
            if "=" in kv:
                k, v = kv.split("=", 1)
                params[k] = v

    token = params.get("token")

    if token and token in rooms and rooms[token].get("html"):
        body = rooms[token]["html"].encode("utf-8")
        return Response(
            200, "OK",
            Headers({
                "Content-Type": "text/html; charset=utf-8",
                "Content-Length": str(len(body)),
            }),
            body,
        )

    if not token:
        return Response(200, "OK", Headers({"Content-Type": "text/plain"}), b"Cursor Relay OK")

    return Response(404, "Not Found", Headers({"Content-Type": "text/plain"}), b"Room not found")


async def handler(ws):
    token = role = None
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            t = msg.get("t", "")

            if not role:
                if t == "register":
                    token = msg.get("token")
                    role = "server"
                    rooms[token] = {
                        "server": ws,
                        "clients": set(),
                        "html": msg.get("html", ""),
                    }
                    await ws.send(json.dumps({"t": "registered"}))
                    continue
                elif t == "join":
                    token = msg.get("token")
                    if token not in rooms:
                        await ws.send(json.dumps({"t": "err", "x": "Server offline. Start qoder_remote.py first."}))
                        return
                    role = "client"
                    rooms[token]["clients"].add(ws)
                    continue

            if t in ("register", "join"):
                continue

            if role == "client" and token in rooms:
                srv = rooms[token].get("server")
                if srv:
                    try:
                        await srv.send(raw)
                    except Exception:
                        pass

            elif role == "server" and token in rooms:
                dead = set()
                for c in rooms[token]["clients"]:
                    try:
                        await c.send(raw)
                    except Exception:
                        dead.add(c)
                rooms[token]["clients"] -= dead

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if token and token in rooms:
            if role == "server":
                for c in rooms[token].get("clients", set()):
                    try:
                        await c.send(json.dumps({"t": "err", "x": "Server disconnected"}))
                    except Exception:
                        pass
                rooms.pop(token, None)
            elif role == "client":
                rooms[token]["clients"].discard(ws)


async def main():
    port = int(os.environ.get("PORT", 10000))
    async with websockets.serve(
        handler, "0.0.0.0", port,
        process_request=process_request,
        ping_interval=30,
        ping_timeout=10,
    ):
        print(f"Cursor Relay running on port {port}", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
