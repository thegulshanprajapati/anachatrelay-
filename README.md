# AnaChat Stateless Realtime Relay Server

Zero-dependency Node.js WebSocket pass-through relay that connects **AnaChat** (multiple phones across states/countries) and **AnaChat Admin** in real time.

## Zero Server Storage Guarantee
- **No database, no disk writes, no `data/` folder, no offline queue.**
- Messages, media, stories, registrations, and backups are **never stored on the server**.
- Packets are forwarded purely in memory between currently connected WebSocket peers and immediately discarded.
- Health check endpoint: `GET /health` → `{ ok: true, mode: "stateless-relay", storage: "none", rooms, clients }`.

## Run Locally
```bash
node server.js
```
Use `ws://<YOUR_IP>:8080` while testing on the same Wi-Fi.

## Deploy Free 24/7 (Render / Railway / VPS)
1. Push this `anachat-server` folder to GitHub.
2. On [render.com](https://render.com) → **New → Web Service** → select the repo.
3. Start command: `node server.js`.
4. Copy your HTTPS URL (e.g. `https://anachat-relay.onrender.com`) and replace `https://` with `wss://` → **`wss://anachat-relay.onrender.com`**.
5. Paste that final `wss://` link into `HARDCODED_RELAY_URL` in both `anachat/assets/app.js` and `anachat-admin/assets/app.js` (and rebuild the APKs) so every phone auto-connects with zero setup.
