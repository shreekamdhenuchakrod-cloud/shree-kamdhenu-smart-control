# Shree Kamdhenu Smart Control (v1.3.0)

Mobile-first Tasmota relay controller for **Flespi MQTT** (`wss://mqtt.flespi.io:443`) — works both as a **live HTTPS web app (GitHub Pages)** and as a **full installable native Android APK** (built automatically via Capacitor + GitHub Actions).

## Features
- **Single Flespi Token** (masked, stored locally on each phone, never hardcoded or logged)
- **Unlimited Devices & Multi-Relay Support** (`POWER`, `POWER1`–`POWER4`), unique Tasmota topic per device (`%prefix%/%topic%/`)
- **Multi-User Safe** — every phone gets its own unique MQTT Client ID and syncs live relay state across phones
- **Strict Offline Lock** — switches, timers, and Wi-Fi actions stay disabled whenever internet, broker, or relay (`LWT`) is offline; commands are never retained or queued
- **Hidden Delete Option** — Delete is hidden inside **Edit → Advanced / Danger Zone** (and Remove Token inside Settings → Advanced) so nobody deletes a relay accidentally
- **Tasmota Hardware Timers (`Timer1`–`Timer16`)** — ON/OFF pair mode for automatic motor/fan schedules + IST (`+5:30`) sync (runs on ESP-01 even if phone is off)
- **Remote Wi-Fi Manager** — live signal/IP/channel, Wi-Fi scan (`WiFiScan 1`), and safe backup hotspot (`SSId2`) or primary Wi-Fi (`SSId1`) updates over MQTT
- **Auto Diagnostics & Repair** — detects & fixes corrupt device entries, stuck pending states, stalled connections, missing subscriptions, and stale caches
- **Hindi & English** toggle, **Light (Cream) & Dark (Forest)** themes, **Export / Import** (without token), **Tasmota Setup Guide** (`YOUR_TOKEN` placeholder)

## Live Web App & APK Build (GitHub)
1. Push this repo to GitHub (`main` branch).
2. **GitHub Pages (Live HTTPS Link):**
   - Go to **Settings → Pages → Source → GitHub Actions**.
   - Every push deploys automatically via `.github/workflows/deploy-pages.yml`.
3. **Full Android APK (`.apk` Download):**
   - Go to **Actions → Build Android APK** or **Releases → v1.3.0**.
   - Download **`Shree-Kamdhenu-Smart-Control.apk`** and install directly on Android!

## Local Validation
```bash
node --check app.js
node --check i18n.js
node --check sw.js
node scripts/prepare-www.js
```
