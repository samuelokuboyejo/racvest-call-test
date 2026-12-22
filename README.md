# Racvest call test

A two-person test page for Racvest voice calls. It talks to the live API and realtime service directly.

## Deploy

Import this repo in Vercel. No build step or settings are needed.

## Use

1. Open the Vercel URL on two machines (or two browser windows).
2. Each person pastes their access token. The caller also pastes the delivery id.
3. Click Connect, then Call on the caller's side and Accept on the other.
4. Allow the microphone. Use headphones if both are on one machine.

The log at the bottom shows every request and call event.

## Script

`scripts/call_test.py` runs the same checks without a browser:

```bash
pip install -r scripts/requirements.txt
WS="wss://realtime.racvest.xyz/ws?v=1" SENDER_TOKEN=... CARRIER_TOKEN=... DELIVERY_ID=... python scripts/call_test.py
```
