# AnaChat Realtime Relay Server

Zero-dependency Node.js WebSocket server that connects **AnaChat** (multiple phones in different states/countries) and **AnaChat Admin** in real time.

## Features
- Cross-country realtime messaging, typing, read receipts, reactions, heartbeats & stories
- Automatic offline message queue (delivers queued messages when the other phone opens AnaChat)
- Automatic WebRTC call signaling (`rtc_offer`, `rtc_answer`, `rtc_ice`)
- Persistent Admin Directory sync (`admin_dir_sync`) & live announcements (`admin_broadcast`)
- Health check endpoint: `GET /health`

## Option 1: Run Locally (Same Wi-Fi / Testing)
```bash
node server.js
```
Use `ws://<YOUR_IP>:8080` in both `AnaChat` and `AnaChat Admin`.

## Option 2: Deploy Free 24/7 (Works Across States & Countries)
1. Push this `anachat-server` folder to a GitHub repo.
2. Go to [render.com](https://render.com) → **New → Web Service** → select the repo.
3. Start command: `node server.js` (Free plan works!).
4. Render gives you a permanent HTTPS URL like `https://anachat-relay.onrender.com`.
5. Replace `https://` with `wss://` → **`wss://anachat-relay.onrender.com`**.

## Link Admin + Both Phones in 30 Seconds
1. Open **AnaChat Admin → Settings → Live Sync Relay**:
   - Paste `wss://anachat-relay.onrender.com`
   - Enter Room Code (e.g. `couple-01`)
   - Tap **Save & Connect Relay** → tap **Copy Link Code**
2. Open **AnaChat** on **both phones**:
   - Tap **`Live`** pill (top header)
   - Tap **Paste Link Code** → **Connect**
   - Done! Admin sync, broadcasts, live messages & calls now work anywhere in the world!
