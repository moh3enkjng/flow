#!/bin/sh
# One-time login INSIDE the container (image built with --build-arg WITH_LOGIN_DESKTOP=1).
# روی VPS ساده‌ترین راه docker-compose.yml است:
#
#   docker compose stop flow
#   VNC_PASSWORD=abc12345 FLOW_LOGIN_EMAIL=you@gmail.com \
#     docker compose run --rm --service-ports login cookies1 [--native]
#
# سپس از کامپیوتر خودت تونل SSH بزن (پورت VNC فقط روی 127.0.0.1 سرور باز است، نه اینترنت):
#   ssh -L 5900:localhost:5900 user@IP-VPS
# و VNC viewer را به localhost:5900 وصل کن (پسورد = VNC_PASSWORD؛ VNC فقط ۸ کاراکتر اول را می‌خواند).
# داخل پنجره‌ی مرورگر لاگین کن؛ تا پیام «لاگین ذخیره شد» چیزی را نبند.
# با docker run خام هم حتماً به‌صورت  -p 127.0.0.1:5900:5900  منتشرش کن، نه  -p 5900:5900.
set -e
: "${VNC_PASSWORD:?Set VNC_PASSWORD (e.g. -e VNC_PASSWORD=abc12345)}"
export DISPLAY=:99
Xvfb :99 -screen 0 1366x900x24 -nolisten tcp >/dev/null 2>&1 &
sleep 1
fluxbox >/dev/null 2>&1 &
x11vnc -storepasswd "$VNC_PASSWORD" /tmp/vncpass >/dev/null 2>&1
x11vnc -display :99 -forever -shared -rfbauth /tmp/vncpass -rfbport 5900 -quiet >/dev/null 2>&1 &
exec python login_profile.py "$@"
