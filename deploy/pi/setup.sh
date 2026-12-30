#!/bin/bash
# Sets up a Raspberry Pi as the scanning station (M3a). Run on the Pi, from the checkout, as the
# desktop user (not root; it asks for sudo where needed):
#
#     cd ~/mtg_scanner && deploy/pi/setup.sh
#
# Safe to run again (after a git pull, or on the spare Pi). It:
#   1. installs the system packages (Chromium, the camera library, Python's venv);
#   2. builds ./venv (with the system packages visible, for picamera2) from requirements.txt;
#   3. checks .env: dev mode, the development copy, the Pi's own login, no ManaPool token;
#   4. installs and starts the station service (systemd), started at every boot;
#   5. logs in to the desktop at boot, turns screen blanking off and opens the station page full
#      screen (deploy/pi/kiosk.sh from the desktop's autostart).
set -euo pipefail

REPO="$(cd "$(dirname "$0")/../.." && pwd)"
USER_NAME="$(id -un)"
cd "$REPO"

say() { printf '\n== %s\n' "$*"; }
fail() { printf '\nSetup stopped: %s\n' "$*" >&2; exit 1; }

[ "$(id -u)" -ne 0 ] || fail "run it as the desktop user, not root (it uses sudo itself)."
[ "$(uname -m)" = "aarch64" ] || fail "this needs 64-bit Raspberry Pi OS (uname -m says $(uname -m))."

say "1/5 System packages"
CHROMIUM=chromium
apt-cache show chromium >/dev/null 2>&1 || CHROMIUM=chromium-browser
sudo apt-get update
sudo apt-get install -y git curl python3-venv python3-dev python3-picamera2 "$CHROMIUM"

say "2/5 Python environment (venv)"
if [ ! -x venv/bin/python ]; then
    python3 -m venv --system-site-packages venv
fi
venv/bin/pip install --upgrade pip
venv/bin/pip install -r requirements.txt

say "3/5 Checking .env"
[ -f .env ] || fail ".env is missing. On the home computer run
    python -m tools.dev_db pi-login --db-host <home computer address> --write-env dev/pi.env
and copy dev/pi.env to $REPO/.env on this Pi."
chmod 600 .env
env_value() { sed -n "s/^$1=//p" .env | tail -n 1; }
[ "$(env_value MTG_MODE)" = "dev" ] || fail ".env must say MTG_MODE=dev until go-live."
[ "$(env_value DB_NAME)" = "mtg_inventory_dev" ] || fail ".env must use DB_NAME=mtg_inventory_dev."
[ "$(env_value DB_USER)" = "mtg_station" ] || fail ".env must use the Pi's own login, DB_USER=mtg_station."
if grep -qi '^[A-Z_]*MANAPOOL[A-Z_]*=.' .env; then
    fail ".env holds a ManaPool key; the Pi gets none until go-live. Remove it."
fi
venv/bin/python - <<'PY' || fail "the database cannot be reached with .env (see above)."
from station import db, mode
mode.check_pairing(db.DB_NAME)
with db.get_db_cursor(commit=False) as cur:
    cur.execute("SELECT current_database(), current_user;")
    row = cur.fetchone()
print(f"Database OK: {row['current_database']} as {row['current_user']}")
PY
CAMERA="$(env_value STATION_CAMERA)"
case "$CAMERA" in
    files:*) [ -f "${CAMERA#files:}/deck.json" ] || echo "Note: ${CAMERA#files:} has no deck yet; copy it from the home computer (README)." ;;
    "") fail ".env needs STATION_CAMERA (files:dev/decks/NEO-40 until the camera arrives)." ;;
esac

say "4/5 Station service"
sed -e "s|@USER@|$USER_NAME|g" -e "s|@REPO@|$REPO|g" deploy/pi/mtg-station.service \
    | sudo tee /etc/systemd/system/mtg-station.service >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable mtg-station.service
sudo systemctl restart mtg-station.service
sleep 3
systemctl --no-pager --lines=5 status mtg-station.service || true

say "5/5 Desktop login, no screen blanking, full-screen page"
if command -v raspi-config >/dev/null; then
    sudo raspi-config nonint do_boot_behaviour B4   # boot to the desktop, logged in
    sudo raspi-config nonint do_blanking 1          # never blank the screen
fi
AUTOSTART="$HOME/.config/labwc/autostart"
mkdir -p "$(dirname "$AUTOSTART")"
touch "$AUTOSTART"
LINE="$REPO/deploy/pi/kiosk.sh &"
grep -qxF "$LINE" "$AUTOSTART" || echo "$LINE" >> "$AUTOSTART"

say "Done"
echo "The station runs now (systemctl status mtg-station) and starts at every boot."
echo "Reboot to see it full screen on the display:  sudo reboot"
echo "Other devices on the network can open http://$(hostname -I | awk '{print $1}'):8000/"
