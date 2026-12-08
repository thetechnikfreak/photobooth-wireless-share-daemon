# photobooth-share (Companion Daemon)

Standalone local HTTP daemon bridging **Google Quick Share** ([`rqs_lib`](https://github.com/ignotusbucius/open-quickshare)) and **Apple AirDrop** (`owly` CLI) to **PhotoboothProject/photobooth**.

> **License:** GPL-3.0-or-later (linked against `open-quickshare`'s GPLv3 `rqs_lib`). Keeping this daemon outside Photobooth's MIT repository allows `Photobooth` to call it over localhost HTTP cleanly.

## Features

- Exposes local HTTP/JSON API on `127.0.0.1:8788` (proxied by Photobooth's `api/wirelessShare.php`)
- Android Quick Share via BLE + Wi-Fi Direct / mDNS (`rqs_lib`)
- Apple iPhone AirDrop via external `owly` CLI (`radio up`, `browse`, `send`, optional `--no-ble`)
- Live runtime updates for `device_name` (`rqs.set_device_name` + `owly --name`) and `prefer_ble`
- Idle discovery watchdog (`60s` without polls) and transfer timeout guard (`180s`)
- Includes H.264 guide animations (`assets/quickshare.mp4`, `assets/airdrop.mp4`)

## Quick Install on Raspberry Pi / Debian

### Prerequisites

```bash
sudo apt-get update
sudo apt-get install -y protobuf-compiler libdbus-1-dev pkg-config
```

For AirDrop support, install `owly` on `PATH` (e.g. `/usr/local/bin/owly`) and attach a compatible secondary USB Wi-Fi adapter (e.g. TP-Link Archer T3U Nano / `rtw88_8822bu`) plus a Bluetooth LE adapter for wake-up.

### Build & Install as systemd Service

```bash
bash scripts/install.sh --systemd
curl -s http://127.0.0.1:8788/api/health
```

If using a prebuilt release tarball (`photobooth-share-v*-*.tar.gz`), extract it and run:

```bash
bash scripts/install.sh --systemd --no-build
```

To uninstall:

```bash
bash scripts/install.sh --uninstall
```

## HTTP API (`127.0.0.1:8788`)

| Method & Path | Purpose |
|---|---|
| `GET /api/health` | Health check + current `device_name` |
| `GET /api/state` | Live `discovering`, `prefer_ble`, `endpoints`, `transfer`, and `airdrop` state |
| `POST /api/discovery/start` | Starts Quick Share discovery; accepts optional `force`, `device_name`, `prefer_ble` |
| `POST /api/discovery/stop` | Stops Quick Share discovery |
| `POST /api/send` | Starts Quick Share transfer (`{ file, endpoint_id }`) |
| `POST /api/airdrop/scan` | Ensures `owly radio up` and scans 6s via `owly browse` |
| `POST /api/airdrop/send` | Sends photo asynchronously via `owly send` (`{ file, to, name, device_name, prefer_ble }`) |
| `POST /api/cancel` | Cancels active transfer |
| `POST /api/transfer/clear` | Resets completed/failed transfer state |
| `POST /api/mode` | Sets `prefer_ble` (`true`/`false`) |

## Photobooth Setup

1. Enable **Admin Panel -> AirDrop & Quick Share -> Enable wireless photo sharing**.
2. Keep **Daemon URL** as `http://127.0.0.1:8788`.
3. The installer copies the guide MP4 files to `/var/www/html/private/videos/wireless-share/`, matching Photobooth's default video path settings.

## Headless / SSH / systemd AirDrop Permission (`polkit`)

If `owly` fails with `polkit allows it from a local session ... (action io.github.t4t5.Owly.acquire)`, allow your daemon user (for example `pi`) in `/etc/polkit-1/rules.d/50-owly-photobooth.rules` (`scripts/install.sh` writes this automatically):

```javascript
polkit.addRule(function(action, subject) {
    if (action.id.indexOf("io.github.t4t5.Owly.") === 0 && subject.user === "pi") {
        return polkit.Result.YES;
    }
});
```
