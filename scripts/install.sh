#!/usr/bin/env bash
set -euo pipefail

# Installer for photobooth-share (Quick Share + AirDrop companion daemon)
# Usage:
#   bash scripts/install.sh [--systemd] [--no-build] [--uninstall]

if [[ "${EUID}" -eq 0 ]]; then
    echo "Please run as your normal user (e.g. pi), not with sudo:"
    echo "  bash $0 $*"
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PHOTOBOOTH_DIR="${PHOTOBOOTH_DIR:-/var/www/html}"
BIN_DEST="/usr/local/bin/photobooth-share"
SERVICE_NAME="photobooth-share.service"
VIDEO_DEST_DIR="$PHOTOBOOTH_DIR/private/videos/wireless-share"
POLKIT_RULE="/etc/polkit-1/rules.d/50-owly-photobooth.rules"

UNINSTALL=0
INSTALL_SYSTEMD=0
NO_BUILD=0

for arg in "$@"; do
    case "$arg" in
        --uninstall) UNINSTALL=1 ;;
        --systemd) INSTALL_SYSTEMD=1 ;;
        --no-build) NO_BUILD=1 ;;
        -h|--help)
            echo "Usage: bash $0 [--systemd] [--no-build] [--uninstall]"
            exit 0
            ;;
        *)
            echo "Unknown option: $arg"
            exit 2
            ;;
    esac
done

if [[ "$UNINSTALL" -eq 1 ]]; then
    echo "==> Uninstalling photobooth-share..."
    if systemctl list-unit-files | grep -q "^${SERVICE_NAME}"; then
        sudo systemctl stop "$SERVICE_NAME" || true
        sudo systemctl disable "$SERVICE_NAME" || true
        sudo rm -f "/etc/systemd/system/${SERVICE_NAME}"
        sudo systemctl daemon-reload || true
    fi
    sudo rm -f "$BIN_DEST"
    sudo rm -f "$POLKIT_RULE"
    sudo rm -f \
        "$VIDEO_DEST_DIR/quickshare.mp4" \
        "$VIDEO_DEST_DIR/airdrop.mp4"
    echo "Uninstall complete."
    exit 0
fi

BIN_SRC=""
if [[ "$NO_BUILD" -eq 1 ]]; then
    for candidate in \
        "$REPO_ROOT/photobooth-share" \
        "$SCRIPT_DIR/photobooth-share" \
        "$REPO_ROOT/target/release/photobooth-share"
    do
        if [[ -x "$candidate" ]]; then
            BIN_SRC="$candidate"
            break
        fi
    done
    if [[ -z "$BIN_SRC" ]]; then
        echo "ERROR: --no-build passed, but no prebuilt photobooth-share binary was found."
        exit 1
    fi
    echo "==> 1/3 Using prebuilt binary: $BIN_SRC"
else
    if ! command -v cargo >/dev/null 2>&1; then
        if [[ -f "$HOME/.cargo/env" ]]; then
            # shellcheck disable=SC1091
            source "$HOME/.cargo/env"
        else
            echo "ERROR: cargo not found in PATH. Install Rust or use a prebuilt release tarball with --no-build."
            exit 1
        fi
    fi
    if ! command -v protoc >/dev/null 2>&1; then
        echo "ERROR: protoc (protobuf-compiler) not found. Install with:"
        echo "  sudo apt-get update && sudo apt-get install -y protobuf-compiler libdbus-1-dev pkg-config"
        exit 1
    fi
    echo "==> 1/3 Building photobooth-share release binary..."
    (cd "$REPO_ROOT" && cargo build --release)
    BIN_SRC="$REPO_ROOT/target/release/photobooth-share"
fi

echo "==> 2/3 Installing binary to $BIN_DEST and guide videos..."
sudo install -m 0755 "$BIN_SRC" "$BIN_DEST"

if [[ -d "$PHOTOBOOTH_DIR" ]]; then
    sudo install -d -o www-data -g www-data -m 0755 "$VIDEO_DEST_DIR"
    for vid in quickshare.mp4 airdrop.mp4; do
        if [[ -f "$REPO_ROOT/assets/$vid" ]]; then
            sudo install -o www-data -g www-data -m 0644 \
                "$REPO_ROOT/assets/$vid" \
                "$VIDEO_DEST_DIR/$vid"
        fi
    done
else
    echo "Note: $PHOTOBOOTH_DIR not found; skipping video asset installation."
fi

if [[ -d /etc/polkit-1/rules.d ]]; then
    TMP_POLKIT="$(mktemp)"
    cat > "$TMP_POLKIT" <<EOF
polkit.addRule(function(action, subject) {
    if (action.id.indexOf("io.github.t4t5.Owly.") === 0 && subject.user === "${USER}") {
        return polkit.Result.YES;
    }
});
EOF
    sudo install -m 0644 "$TMP_POLKIT" "$POLKIT_RULE"
    rm -f "$TMP_POLKIT"
    echo "Installed Polkit rule for headless owly access: $POLKIT_RULE"
fi

if [[ "$INSTALL_SYSTEMD" -eq 1 ]]; then
    echo "==> 3/3 Installing, enabling & starting $SERVICE_NAME..."
    WIFI_IFACE="${RQS_WIFI_IFACE:-}"
    if [[ -z "$WIFI_IFACE" && -d /sys/class/net/wlan1 ]]; then
        WIFI_IFACE="wlan1"
    fi
    TMP_SVC="$(mktemp)"
    sed \
        -e "s|__USER__|$USER|g" \
        -e "s|__PHOTOBOOTH_DIR__|$PHOTOBOOTH_DIR|g" \
        -e "s|__WIFI_IFACE__|$WIFI_IFACE|g" \
        "$REPO_ROOT/systemd/photobooth-share.service" > "$TMP_SVC"
    sudo install -m 0644 "$TMP_SVC" "/etc/systemd/system/${SERVICE_NAME}"
    rm -f "$TMP_SVC"
    sudo systemctl daemon-reload
    sudo systemctl enable "$SERVICE_NAME"
    sudo systemctl restart "$SERVICE_NAME"
    echo "Systemd service active: sudo systemctl status $SERVICE_NAME"
elif systemctl is-active --quiet "$SERVICE_NAME" 2>/dev/null; then
    echo "==> 3/3 Restarting running $SERVICE_NAME..."
    sudo systemctl restart "$SERVICE_NAME"
else
    echo "==> 3/3 Done installing binary (pass --systemd to install/enable $SERVICE_NAME)."
fi

echo ""
echo "Verify health endpoint:"
echo "  curl -s http://127.0.0.1:8788/api/health"
