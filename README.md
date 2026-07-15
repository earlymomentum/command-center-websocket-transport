# Command Center Railway WebSocket Transport

Purpose: hosted secure WebSocket shadow transport for Market Leaders parity testing.

## Canonical Deployment

Deploy this repository through:

```text
GitHub Repository -> Railway
```

Do not use local Railway CLI deployment unless explicitly requested.

## Scope

- Market Leaders only for the first hosted shadow test.
- Existing HTTP Market Leaders remains untouched and authoritative.
- No screener logic, ranking, thresholds, cadence, or Wix HTTP endpoints are changed.

## Railway Environment Variables

Set these in Railway:

```text
HOST=0.0.0.0
EMS_WS_ALLOWED_CHANNELS=market_leaders
EMS_WS_PUBLISH_KEY=<create-a-long-random-secret>
```

Railway supplies `PORT` automatically.

## Start Command

```text
python websocket_transport_server.py
```

## After Deployment

Railway will provide an HTTPS domain. Use the same host as a secure WebSocket URL:

```text
wss://<your-railway-domain>
```

Then configure the local Market Leaders bridge:

```text
EMS_WS_TRANSPORT_URL=wss://<your-railway-domain>
EMS_WS_PUBLISH_KEY=<same-secret-as-railway>
```

## Acceptance Check

The Market Leaders bridge should show:

```text
POST SUCCESS ...
WS SHADOW SUCCESS ...
PARITY CHECK ... HTTP=SUCCESS ... WS=SUCCESS ...
```

The Wix members iframe should show:

```text
WS: CONNECTED
```
