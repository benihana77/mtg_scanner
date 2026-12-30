#!/bin/sh
# Full-screen station page on the Touch Display 2 (started from the desktop's autostart by
# setup.sh). Waits for the station service, then keeps Chromium open in kiosk mode; if the
# browser closes or crashes it opens again.
URL="${STATION_URL:-http://127.0.0.1:8000/}"
BROWSER="$(command -v chromium || command -v chromium-browser)"
if [ -z "$BROWSER" ]; then
    echo "kiosk.sh: Chromium is not installed" >&2
    exit 1
fi
until curl -fs -o /dev/null "$URL"; do sleep 2; done
while true; do
    "$BROWSER" --kiosk "$URL" \
        --noerrdialogs --disable-infobars --no-first-run --password-store=basic \
        --disable-session-crashed-bubble --disable-features=Translate \
        --overscroll-history-navigation=0 --disable-pinch \
        --ozone-platform-hint=auto
    sleep 2
done
