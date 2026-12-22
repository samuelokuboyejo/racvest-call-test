import asyncio
import json
import os
import sys
import urllib.error
import urllib.request

import websockets

API = os.environ.get("API", "https://api.racvest.xyz").rstrip("/")
WS = os.environ["WS"]
SENDER = os.environ["SENDER_TOKEN"]
CARRIER = os.environ["CARRIER_TOKEN"]
STRANGER = os.environ.get("STRANGER_TOKEN")
DELIVERY = os.environ["DELIVERY_ID"]
USE_LIVEKIT = os.environ.get("LIVEKIT") == "1"

results = []


def ok(name, passed, detail=""):
    results.append((name, passed))
    print(f"{'PASS' if passed else 'FAIL'}  {name}  {detail}")


def http(method, path, token, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method)
    req.add_header("Authorization", "Bearer " + token)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=15) as res:
            raw = res.read().decode()
            return res.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, raw


async def call_api(method, path, token, body=None):
    return await asyncio.to_thread(http, method, path, token, body)


async def signal(token, kind, call_id, reason=None):
    body = {"type": kind, "callId": call_id}
    if reason:
        body["reason"] = reason
    status, _ = await call_api("POST", "/calls/signal", token, body)
    return status


class Socket:
    def __init__(self, name, token):
        self.name = name
        self.token = token
        self.events = asyncio.Queue()
        self.ws = None
        self.tasks = []

    async def open(self):
        self.ws = await websockets.connect(WS)
        await self.ws.send(
            json.dumps(
                {"t": "auth", "d": {"token": self.token, "deviceId": f"call-test-{self.name}"}}
            )
        )
        first = json.loads(await self.ws.recv())
        if first.get("t") != "auth.ok":
            raise SystemExit(f"{self.name} socket login failed: {first}")
        print(f"[{self.name}] socket connected")
        self.tasks = [asyncio.create_task(self._read()), asyncio.create_task(self._ping())]

    async def _read(self):
        try:
            async for raw in self.ws:
                frame = json.loads(raw)
                if frame.get("t") != "push":
                    continue
                if frame.get("eid"):
                    await self.ws.send(json.dumps({"t": "ack", "eid": frame["eid"]}))
                d = frame.get("d") or {}
                if d.get("channel") != "/user/queue/call":
                    continue
                data = d.get("data") or {}
                payload = data.get("payload") or {}
                print(
                    f"[{self.name}] got {data.get('type')}"
                    f" callId={payload.get('callId')} reason={payload.get('reason')}"
                )
                await self.events.put(data)
        except websockets.ConnectionClosed:
            pass

    async def _ping(self):
        while True:
            await asyncio.sleep(15)
            await self.ws.send(json.dumps({"t": "ping"}))

    async def expect(self, kind, call_id, timeout=10):
        try:
            while True:
                data = await asyncio.wait_for(self.events.get(), timeout)
                payload = data.get("payload") or {}
                if data.get("type") == kind and payload.get("callId") == call_id:
                    return payload
        except asyncio.TimeoutError:
            return None

    def clear(self):
        while not self.events.empty():
            self.events.get_nowait()

    async def close(self):
        for task in self.tasks:
            task.cancel()
        if self.ws:
            await self.ws.close()
        print(f"[{self.name}] socket closed")


async def invite():
    status, body = await call_api("POST", f"/calls/{DELIVERY}/invite", SENDER)
    if status != 200:
        raise SystemExit(f"invite failed {status}: {body}")
    return body["callId"]


async def join_livekit(url, token):
    from livekit import rtc

    room = rtc.Room()
    await room.connect(url, token)
    return room


async def main():
    sender = Socket("sender", SENDER)
    carrier = Socket("carrier", CARRIER)
    await sender.open()
    await carrier.open()

    print("\n1. invite reaches the carrier")
    call_id = await invite()
    ok("carrier gets INVITE", await carrier.expect("INVITE", call_id) is not None, call_id)

    print("\n2. a second call is blocked")
    status, _ = await call_api("POST", f"/calls/{DELIVERY}/invite", SENDER)
    ok("second invite gives 409", status == 409, str(status))

    if STRANGER:
        print("\n3. a stranger can't end the call")
        status = await signal(STRANGER, "END", call_id)
        ok("stranger END gives 403", status == 403, str(status))
    else:
        print("\n3. skipped (no STRANGER_TOKEN)")

    print("\n4. the caller can't accept their own call")
    status = await signal(SENDER, "ACCEPT", call_id)
    ok("caller ACCEPT gives 403", status == 403, str(status))

    print("\n5. the carrier accepts")
    sender.clear()
    carrier.clear()
    status = await signal(CARRIER, "ACCEPT", call_id)
    to_sender = await sender.expect("ACCEPT", call_id)
    to_carrier = await carrier.expect("ACCEPT", call_id)
    ok("accept gives 200", status == 200, str(status))
    ok(
        "both get ACCEPT with a LiveKit token",
        bool(to_sender and to_carrier and to_sender.get("livekitToken") and to_carrier.get("livekitToken")),
    )

    print("\n6. the call ends")
    sender.clear()
    if USE_LIVEKIT and to_sender and to_carrier:
        url = to_sender["livekitUrl"]
        sender_room = await join_livekit(url, to_sender["livekitToken"])
        carrier_room = await join_livekit(url, to_carrier["livekitToken"])
        print("both joined LiveKit, carrier now drops off")
        await asyncio.sleep(3)
        await carrier_room.disconnect()
        ended = await sender.expect("END", call_id, timeout=40)
        ok("LiveKit webhook ends the call for the sender", ended is not None, str(ended and ended.get("reason")))
        await sender_room.disconnect()
    else:
        status = await signal(CARRIER, "END", call_id)
        ended = await sender.expect("END", call_id)
        ok("carrier END reaches the sender", status == 200 and ended is not None)

    print("\n7. nobody answers (waits up to 70s)")
    sender.clear()
    carrier.clear()
    call_id = await invite()
    missed_sender = await sender.expect("MISSED", call_id, timeout=70)
    missed_carrier = await carrier.expect("MISSED", call_id, timeout=10)
    ok("both get MISSED", missed_sender is not None and missed_carrier is not None)

    print("\n8. carrier offline gets a phone push")
    await carrier.close()
    await asyncio.sleep(3)
    call_id = await invite()
    print(f"check the live logs for: [Calls] Pushed type=INVITE callId={call_id}")
    await signal(SENDER, "CANCEL", call_id)

    await sender.close()
    passed = sum(1 for _, p in results if p)
    print(f"\n{passed}/{len(results)} passed")
    sys.exit(0 if passed == len(results) else 1)


if __name__ == "__main__":
    asyncio.run(main())
