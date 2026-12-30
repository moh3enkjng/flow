# -*- coding: utf-8 -*-
# =============================================================================
# ██████████████████████████████████████████████████████████████████████████████
# █  ⚠️  برای هوش‌مصنوعی‌ها / FOR OTHER AI ASSISTANTS — اول این بخش را بخوان  ⚠️  █
# ██████████████████████████████████████████████████████████████████████████████
#
# لاگ‌های جدید و عیب‌یابیِ این سرویس به «پیوی (چت خصوصی) رباتِ تلگرام» ارسال می‌شوند.
# NEW LOGS / DIAGNOSTICS ARE SENT TO THE TELEGRAM BOT'S PRIVATE CHAT (ADMIN PV).
#
#   • وقتی ساخت عکس شکست بخورد، ربات در پیوی دو چیز می‌فرستد:
#       ۱) «🎨 Flow ← ساخت ❌ ناموفق ...»  (متن خطا؛ شامل field=... یعنی کادر تایپ‌شده)
#       ۲) «🔬 وضعیت صفحهٔ Flow» = JSON خروجیِ GET /debug/info
#   • کلیدهای مهم JSON (عمداً در ابتدای JSON آمده‌اند تا بریده نشوند):
#       - prompt_field : HTML کادری که پرامپت داخلش تایپ شده (باید کادر چتِ پایین/راست باشد،
#                        نه «عنوان پروژه» در هدر)
#       - recent_logs  : آخرین خط‌های لاگ [GEN-UI] و هشدارها (مثل `prompt field:`، `timeout:`)
#       - last_gen     : خلاصهٔ آخرین تایم‌اوت (submitted/ids/done/dom_new + مسیر درخواست‌ها)
#   • هر خطای جدیدی را کاربر از همان پیوی کپی می‌کند و برای شما می‌فرستد.
#     پس به‌جای حدس‌زدن، از کاربر بخواه متنِ «🔬 وضعیت صفحهٔ Flow» (یا فقط prompt_field و
#     recent_logs) را بفرستد. به سرور/لاگ فایل دسترسی مستقیم نیست.
#   • اگر کلیدی کم است، ابتدا همین‌جا (در debug_info و _LOG_RING) اضافه‌اش کن تا دفعهٔ بعد
#     در همان پیوی بیاید.
# =============================================================================
"""
main.py — میکروسرویس تولید تصویر Google Flow (استخر چند اکانت)
FastAPI + Playwright (async) | Python 3.11+

معماری:
  - یک Browser مشترک؛ برای هر اکانت یک BrowserContext + Page مجزا
  - هر اکانت: lock، project_id، image_count، boot_cache، فایل live و keepalive اختصاصی
  - /generate: توزیع بین اکانت‌ها (اول بیکارترین، بعد Round-Robin) + failover خودکار روی خطای سهمیه/احراز هویت
    اکانتی که به سقف ساخت (سهمیه) بخورد QUOTA_COOLDOWN_S (پیش‌فرض ۳ ساعت) کنار می‌رود و با ری‌استارت هم برمی‌گردد
  - /edit: آپلود عکس (maseQ) + تولید با referenceImageMediaIds، همان pool و failover
  - /generate (پیش‌فرض FLOW_GEN_MODE=ui): پرامپت داخل UI تایپ و submit می‌شود و URL تصویر از
    پاسخ شبکه‌ی batchexecute (ogiZ0b) که خود صفحه می‌فرستد گرفته می‌شود (listener روی page)
  - FLOW_GEN_MODE=rpc و /edit: pipeline قدیمی داخل مرورگر (reCAPTCHA Enterprise + window.fetch)

کوکی‌ها (در COOKIES_DIR، پیش‌فرض کنار main.py):
  cookies.json / cookies1.json / cookies_foo.json ...   ← فایل پایه (Cookie-Editor یا export_cookies.py)
  cookies1.live.json                                    ← نسخه‌ی تمدیدشده؛ خودکار نوشته می‌شود
  هر stem یک اکانت است. اگر فایل پایه از live جدیدتر باشد (کوکی تازه گذاشته‌ای) پایه برنده است.
  COOKIES_JSON (env) هم به‌عنوان اکانت اضافه «cookies.env» شمرده می‌شود.

ماندگاریِ LIVE_DIR بدون ولوم (DATABASE_URL، اختیاری):
  اگر ولوم قابل‌نوشتن در دسترس نیست، یک DATABASE_URL (Postgres) بده. هر فایل LIVE_DIR
  (کوکی live، fp.json، project_id، basesha، boot marker) بعد از نوشتنِ محلی در جدول
  flow_kv هم ذخیره می‌شود و موقع بالاآمدن، قبل از discover_accounts()، از دیتابیس در
  LIVE_DIR بازیابی می‌شود — پس با هر ری‌استارت/دیپلوی روی دیسک موقتی هم چیزی گم نمی‌شود.
  بدون DATABASE_URL رفتار دقیقاً مثل قبل (فقط فایل) است.

ضدِ منقضی‌شدن کوکی (v3.1):
  - RotateCookies: هر چند تیکِ keepalive یک‌بار به accounts.google.com/RotateCookiesPage
    می‌رویم (origin=flow) تا خودِ سرویس «چرخانندهٔ» نشست باشد و کوکی تازه ذخیره شود —
    چرخشِ مرورگرِ دیگری (همان‌جایی که کوکی را از آن صادر کرده‌ای) دیگر کوکی‌های ما را
    باطل نمی‌کند. FLOW_ROTATE_COOKIES=0 خاموشش می‌کند.
  - Cookie-watcher: هر Set-Cookie گوگل روی صفحه، بلافاصله (debounce ~3s) در فایل live
    ذخیره می‌شود؛ چرخش وسطِ تولید عکس هم از دست نمی‌رود.
  - فینگرپرینت ثابتِ هر اکانت ({stem}.fp.json در LIVE_DIR): UA/viewport/locale/TZ یک‌بار
    انتخاب و برای همیشه ثابت می‌شود (تغییرِ UA وسطِ عمرِ کوکی = سیگنال automation).
    FLOW_USER_AGENT (env) UA را دستی تعیین می‌کند؛ UA موبایل ⇒ context موبایل با تاچ.
    ⚠️ اگر کوکی‌ها از Safari/iPhone صادر شده‌اند (مثل FLOW-REC v1)، ماندگاری با صادرکردن
    از Chrome بیشتر است؛ با موتور Chromium فقط UA کافی نیست.
  - رفتار انسانی: تایپ حرف‌به‌حرف با تأخیر تصادفی، موس منحنی‌مانند، jitter گستردهٔ
    keepalive (۰.۷۵-۱.۳۵×) و مکث‌های تصادفی بین کارها.
  - /cookies (loopback یا FLOW_DEBUG_KEY): کوکی‌های تازهٔ هر اکانت را JSON برمی‌گرداند.
  - FLOW_BL_FALLBACK / FLOW_MODEL: مقادیر RPC قابل‌تنظیم از env شدند.

آرشیو ایموجی پرمیوم تلگرام (اختیاری، داخل همین فایل):
  اگر ARCHIVE_BOT_TOKEN و ARCHIVE_CHAT_ID (env) ست شوند، موقع بالاآمدن سرویس یک ربات
  pyTelegramBotAPI در یک thread پس‌زمینه اجرا می‌شود و پیام‌های «#save <key>» حاوی
  ایموجی پرمیوم را در emoji_bank.db ذخیره می‌کند. توابع: register_archive_handlers،
  send_archived_premium، fetch_emoji_files. بدون آن دو متغیر هیچ اتفاقی نمی‌افتد.
  (BOT_TOKEN هم به‌عنوان جایگزین ARCHIVE_BOT_TOKEN پذیرفته می‌شود.)
  دستورهای ربات: /sticker <id> ، /banner <id ...> <text> ، /promo <key> ، /getid (ریپلای).

تعداد عکس:
  - FLOW_IMAGE_COUNT (پیش‌فرض 1): قبل از هر ساخت، شمارندهٔ x1..x4 داخل UI فلو روی این عدد گذاشته می‌شود
    (یک‌بار هم موقع بالاآمدن سرویس). /edit هم count را به همین عدد محدود می‌کند.
  - سقف روزانهٔ کاربر داخل خود ربات است (IMG_DAILY_LIMIT + ADMIN_ID)؛ این سرویس سقفی اعمال نمی‌کند.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import logging
import os
import random
import re
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager, closing, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Iterator, Optional

import secrets

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from playwright.async_api import (
    Browser,
    BrowserContext,
    Page,
    Response as PlaywrightResponse,
    async_playwright,
)
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import TimeoutError as PlaywrightTimeout
try:
    import asyncpg
except ImportError:  # DATABASE_URL ست نشود یا پکیج نصب نباشد → KV دائمی غیرفعال، فقط فایل
    asyncpg = None  # type: ignore[assignment]

_STEALTH_JS_TEMPLATE = """
((cfg) => {
    Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
    window.chrome = window.chrome || { runtime: {}, app: { isInstalled: false }, csi: () => {}, loadTimes: () => {} };
    try { Object.defineProperty(navigator, 'languages', { get: () => cfg.languages }); } catch (e) {}
    try { Object.defineProperty(navigator, 'plugins', { get: () => {
        const mk = (name, desc, fn) => ({ name, description: desc, filename: fn, length: 1,
            0: { type: 'application/pdf', suffixes: 'pdf', description: desc } });
        const arr = [mk('Chrome PDF Viewer', 'Portable Document Format', 'internal-pdf-viewer'),
                     mk('Chromium PDF Viewer', 'Portable Document Format', 'internal-pdf-viewer'),
                     mk('Microsoft Edge PDF Viewer', 'Portable Document Format', 'internal-pdf-viewer'),
                     mk('WebKit built-in PDF', 'Portable Document Format', 'internal-pdf-viewer')];
        arr.refresh = () => {};
        return arr;
    } }); } catch (e) {}
    try { Object.defineProperty(navigator, 'platform', { get: () => cfg.platform }); } catch (e) {}
    try { Object.defineProperty(navigator, 'hardwareConcurrency', { get: () => cfg.cores }); } catch (e) {}
    try { Object.defineProperty(navigator, 'deviceMemory', { get: () => cfg.memory }); } catch (e) {}
    const origQuery = window.navigator.permissions && window.navigator.permissions.query;
    if (origQuery) {
        window.navigator.permissions.query = (p) => origQuery(p).then((r) =>
            (p && p.name === 'notifications' ? Object.defineProperty(r, 'state', { get: () => Notification.permission }) : r));
    }
    try {
        const getParameter = WebGLRenderingContext.prototype.getParameter;
        WebGLRenderingContext.prototype.getParameter = function (p) {
            if (p === 37445) return 'Intel Inc.';
            if (p === 37446) return 'Intel Iris OpenGL Engine';
            return getParameter.apply(this, arguments);
        };
    } catch (e) {}
})
"""


def _stealth_js_for(ua: str, languages: list[str]) -> str:
    platform = "Win32"
    if "Macintosh" in ua or "iPhone" in ua or "iPad" in ua:
        platform = "iPhone" if "iPhone" in ua else "MacIntel"
    elif "Android" in ua:
        platform = "Linux armv8l"
    elif "Linux" in ua and "Android" not in ua:
        platform = "Linux x86_64"
    cfg = {
        "languages": languages or ["en-US", "en"],
        "platform": platform,
        "cores": 8,
        "memory": 8,
    }
    # IIFE: ((cfg) => {...})({...});  — یک statement معتبر برای add_init_script
    return _STEALTH_JS_TEMPLATE + "(" + json.dumps(cfg) + ");"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("flow_service")


_LIVE_TAGS = ("[GEN-UI]", "[GEN]", "[EDIT]", "[IMG-PROXY]", "[HTTP]")
# FLOW_LIVE_LOGS=1 (پیش‌فرض): خط‌های لاگِ ساخت/ادیت همان لحظه (دسته‌ای هر ~۲ ثانیه) به پیوی ادمین در تلگرام
# فرستاده می‌شود (نیاز: BOT_TOKEN/FLOW_NOTIFY_BOT_TOKEN و ADMIN_ID/FLOW_NOTIFY_CHAT_ID). 0 = خاموش.
LIVE_LOGS_ON = os.environ.get("FLOW_LIVE_LOGS", "1").strip() != "0"


class _RingHandler(logging.Handler):
    """آخرین خط‌های [GEN-UI]/[EDIT]/[IMG-PROXY]/... و هشدارها را در حافظه نگه می‌دارد
    (/debug/info و /debug/logs) و اختیاری زنده به تلگرام می‌فرستد."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        from collections import deque
        import queue
        self.buf: "deque[tuple[int, str]]" = deque(maxlen=300)
        self.seq = 0
        self._q: "queue.Queue[str]" = queue.Queue(maxsize=500)
        self._thread: Optional[threading.Thread] = None

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = record.getMessage()
            if record.levelno >= logging.WARNING or any(t in msg for t in _LIVE_TAGS):
                line = f"{time.strftime('%H:%M:%S')} {record.levelname[:4]} {msg}"[:400]
                self.seq += 1
                self.buf.append((self.seq, line))
                if LIVE_LOGS_ON and "[HTTP]" not in msg and "[COOKIE-ALERT]" not in msg and any(t in msg for t in _LIVE_TAGS):
                    self._push(line)
        except Exception:  # noqa: BLE001
            pass

    def _push(self, line: str) -> None:
        import queue
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(target=self._pump, name="live-log-pump", daemon=True)
            self._thread.start()
        with suppress(queue.Full):
            self._q.put_nowait(line)

    def _pump(self) -> None:
        import queue
        while True:
            lines = [self._q.get()]
            time.sleep(2.0)                       # دسته‌ای: چند خط پشت‌سرهم در یک پیام
            while True:
                try:
                    lines.append(self._q.get_nowait())
                except queue.Empty:
                    break
            with suppress(Exception):
                _notify_telegram_sync("📡 لاگ زنده\n" + "\n".join(lines)[-3500:])


_LOG_RING = _RingHandler()
logging.getLogger().addHandler(_LOG_RING)
# اگر لاگر ریشه روی WARNING باشد خط‌های INFO اصلاً به هندلر نمی‌رسند (دلیل خالی‌بودن لاگ زنده)
if logging.getLogger().getEffectiveLevel() > logging.INFO:
    logging.getLogger().setLevel(logging.INFO)


def _recent_logs(n: int = 25) -> list[str]:
    return [ln for _, ln in list(_LOG_RING.buf)[-n:]]


_PROMPT_FIELD_SEEN: dict[str, str] = {}   # acct_id → HTML کادری که آخرین بار پرامپت در آن تایپ شد

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
APP_DIR = os.path.dirname(os.path.abspath(__file__))
# NEED: در Docker/Railway/Render این مسیر باید روی volume دائمی باشد، وگرنه با redeploy
#       project_id ها (*.project) پاک می‌شوند. کوکی‌های live حالا در LIVE_DIR (پیش‌فرض /tmp) هستند
#       و با ری‌استارت کانتینر پاک می‌شوند؛ برای ماندگاری LIVE_COOKIES_DIR را روی volume قابل‌نوشتن بگذار.
COOKIES_DIR = os.environ.get("COOKIES_DIR", APP_DIR)
# فایل‌های runtime (*.live.json و *.live.json.tmp) همیشه در یک پوشه‌ی قابل‌نوشتن ساخته می‌شوند
# تا روی کانتینر با فایل‌سیستم read-only خطای Errno 30 ندهند. tmp و فایل نهایی در همین
# پوشه‌اند، پس os.replace اتمیک می‌ماند (بدون جابجایی بین فایل‌سیستم‌ها).
# ⚠️ پیش‌فرض دیگر /tmp نیست (با ری‌استارت پاک می‌شد و کوکی‌های چرخیده از دست می‌رفتند):
# اول زیرپوشهٔ «live» کنار کوکی‌ها (دائمی)، اگر نوشتنی نبود فقط همان‌وقت /tmp.


def _dir_writable(path: str) -> bool:
    try:
        os.makedirs(path, mode=0o700, exist_ok=True)
        probe = os.path.join(path, ".write_probe")
        with open(probe, "w") as f:
            f.write("ok")
        os.unlink(probe)
        return True
    except OSError:
        return False


def _find_persistent_volume() -> str | None:
    """ولوم دائمیِ mount‌شده را خودکار پیدا می‌کند (Render disk، Railway volume، Fly، Docker volume...).
    ترتیب: FLOW_DATA_DIR / RAILWAY_VOLUME_MOUNT_PATH → مسیرهای رایج که واقعاً mount هستند →
    اسکن /proc/mounts برای دیسک‌های واقعی (ext4/xfs/btrfs...) خارج از مسیرهای سیستمی."""
    for env in ("FLOW_DATA_DIR", "RAILWAY_VOLUME_MOUNT_PATH"):
        v = os.environ.get(env, "").strip()
        if v and _dir_writable(v):
            return v
    for cand in ("/data", "/var/data", "/persistent", "/mnt/data", "/mnt/volume", "/app/data", "/storage"):
        if os.path.ismount(cand) and _dir_writable(cand):
            return cand
    try:
        with open("/proc/mounts", encoding="utf-8") as f:
            rows = [ln.split() for ln in f if ln.strip()]
    except OSError:
        return None
    skip = ("/etc", "/dev", "/proc", "/sys", "/run", "/tmp", "/usr", "/bin", "/lib", "/boot")
    for parts in rows:
        if len(parts) < 3:
            continue
        mp, fstype = parts[1].replace("\\040", " "), parts[2]
        if mp == "/" or mp.startswith(skip):
            continue
        if fstype in ("ext4", "ext3", "xfs", "btrfs", "zfs", "virtiofs", "fuse.rclone") and _dir_writable(mp):
            return mp
    return None


def _default_live_dir() -> str:
    # ۱) ولوم دائمی (خودکار)  ۲) زیرپوشهٔ live کنار کوکی‌ها  ۳) /tmp فقط به‌عنوان آخرین چاره
    vol = _find_persistent_volume()
    if vol:
        cand = os.path.join(vol, "flow_live")
        if _dir_writable(cand):
            return cand
    cand = os.path.join(COOKIES_DIR, "live")
    if _dir_writable(cand):
        return cand
    return os.path.join(tempfile.gettempdir(), "flow_cookies_live")


LIVE_DIR = os.environ.get("LIVE_COOKIES_DIR") or _default_live_dir()
# COOKIES_FORCE_ENV=1 → همه‌ی فایل‌های *.live.json نادیده گرفته می‌شوند
COOKIES_FORCE_ENV = os.environ.get("COOKIES_FORCE_ENV", "").strip() == "1"
ENV_STEM = "cookies.env"

# پروژه‌ی قدیمی تک‌اکانتی؛ فقط از env — دیگر UUID هاردکد داخل سورس نیست.
LEGACY_PROJECT_ID = os.environ.get("FLOW_PROJECT_ID", "").strip()
FLOW_ORIGIN = "https://flow.google.com"
BATCH_PATH = "/_/AiSandboxAngularFrontend/data/batchexecute"

SITE_KEY = "6LdsFiUsAAAAAIjVDZcuLhaHiDn5nnHVXVRQGeMV"
RECAPTCHA_ACTION = "IMAGE_GENERATION"

RPC_ID = "ogiZ0b"
MODEL_KEY = os.environ.get("FLOW_MODEL", "BELUGA")
# از کپچر واقعی (FLOW-REC v1): bl زندهٔ فلو در زمان ضبط. صفحهٔ زنده معمولاً cfb2h تازه
# می‌دهد؛ این فقط فالبکِ اولین بوت است که باگ نباشد.
BL_FALLBACK = os.environ.get(
    "FLOW_BL_FALLBACK", "boq_labs-ai-sandbox-frontend_20261213.08_p0"
)

# --- Cookie keepalive (anti-expiry) -----------------------------------------
# گوگل نشست‌ها را با accounts.google.com/RotateCookiesPage هر ۱۰-۱۵ دقیقه می‌چرخاند و
# هر چرخش، کوکی‌های قبلی را باطل می‌کند. اگر ما خودمان «چرخاننده» باشیم و کوکی تازه را
# ذخیره کنیم، کوکی‌ها عملاً بی‌نهایت زنده می‌مانند (مستندسازی‌شده در Bard-API issue #231).
ROTATE_COOKIES_ON = os.environ.get("FLOW_ROTATE_COOKIES", "1").strip().lower() not in ("0", "false", "off", "no")
ROTATE_COOKIES_URL = (
    "https://accounts.google.com/RotateCookiesPage?og_pid=0&rot=1"
    "&origin=" + urllib.parse.quote(FLOW_ORIGIN, safe="") + "&exp_id=0"
)
# ذخیرهٔ فوری کوکی‌ها وقتی گوگل Set-Cookie می‌فرستد (debounce ثانیه)
COOKIE_SYNC_DEBOUNCE_S = float(os.environ.get("FLOW_COOKIE_SYNC_DEBOUNCE_S", "3"))
# هر این‌قدر ثانیه کوکی‌های زندهٔ صفحه خوانده و (اگر عوض شده باشد) ذخیره می‌شوند —
# بدون ناوبری، فقط برداشت از context. ناوبری/چرخشِ واقعی با keepalive می‌ماند چون
# درخواستِ هر ۳۰ ثانیه به گوگل خودش سیگنال bot است.
COOKIE_SYNC_INTERVAL_S = float(os.environ.get("FLOW_COOKIE_SYNC_INTERVAL_S", "30"))
# توکن اختیاری سرویس: اگر ست شود، همهٔ اندپوینت‌های حساس هدر X-Flow-Token می‌خواهند.
# کوکی گوگل = دسترسی کامل اکانت؛ سرویسِ بی‌توکن روی IP عمومی یعنی هر کسی عکس می‌سازد.
FLOW_API_TOKEN = os.environ.get("FLOW_API_TOKEN", "").strip()

# --- Per-account fingerprint --------------------------------------------------
# اکانت‌ها با UA ثابت اجرا می‌شوند و اثر انگشت (UA/viewport/locale/TZ) در فایل
# {stem}.fp.json کنار فایل live ذخیره می‌شود تا بین ری‌استارت‌ها هیچ‌وقت عوض نشود.
# تغییر UA وسط عمرِ یک کوکی، سیگنال قوی «automation» برای گوگل است (UA ↔ client-hints
# ↔ navigator.platform باید همیشه هم‌خوان بمانند).
FLOW_USER_AGENT = os.environ.get("FLOW_USER_AGENT", "").strip()
_DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)
_MOBILE_RE = re.compile(r"iPhone|iPad|Android|Mobile", re.I)

def _ua_is_mobile(ua: str) -> bool:
    return bool(_MOBILE_RE.search(ua or ""))

# --- Project rotation ------------------------------------------------------
MAX_IMAGES_PER_PROJECT = int(os.environ.get("MAX_IMAGES_PER_PROJECT", "10"))
BUGGED_RESPONSE_MAX_LEN = 300          # پاسخ کوتاه‌تر از این = پروژه باگ‌خورده (len≈226)
ROTATE_TIMEOUT_MS = 45_000
# NEED: selector دکمه «New project» در صفحه‌ی خانه‌ی Flow.
#   ریکاوری: flow.google.com را در Chrome باز کن → DevTools → روی دکمه راست‌کلیک
#   → Inspect → یک CSS selector پایدار بساز → FLOW_NEW_PROJECT_SELECTOR=...
NEW_PROJECT_SELECTOR = os.environ.get("FLOW_NEW_PROJECT_SELECTOR", "").strip()
PROJECT_ID_RE = re.compile(r"/project/([0-9a-fA-F\-]{36})")

# --- Keepalive / pool ------------------------------------------------------
KEEPALIVE_INTERVAL_S = int(os.environ.get("KEEPALIVE_INTERVAL_S", "600"))
AUTH_COOLDOWN_S = int(os.environ.get("AUTH_COOLDOWN_S", "900"))
# اکانتی که به سقف ساخت (سهمیه) خورد این‌قدر ثانیه کنار می‌رود (پیش‌فرض ۳ ساعت). با env قابل‌تغییر است.
QUOTA_COOLDOWN_S = int(os.environ.get("QUOTA_COOLDOWN_S", "10800"))
PAGE_COOLDOWN_S = int(os.environ.get("PAGE_COOLDOWN_S", "120"))
# همهٔ اکانت‌ها مشغول بودند؟ این‌قدر برای آزاد شدن صبر کن (backpressure) بعد 503.
BUSY_WAIT_S = float(os.environ.get("FLOW_BUSY_WAIT_S", "90"))
# NEED: الگوی دقیق پاسخ «سهمیه تمام شد». ریکاوری: یک اکانت را عمداً به سقف برسان،
#   LOG_LEVEL را DEBUG کن، خط [GEN-RAW] یا detail پاسخ 502 را کپی کن و
#   کلمه‌ی کلیدی‌اش را در QUOTA_PATTERN بگذار. HTTP 429 همیشه سهمیه حساب می‌شود.
# عمداً سخت‌گیر: عبارت‌های عمومی مثل «policy/sensitive/blocked» قبلاً پاسخ خراب را
# به‌جای rotate پروژه، سهمیه/422 می‌کردند.
QUOTA_RE = re.compile(
    os.environ.get(
        "QUOTA_PATTERN",
        r"RESOURCE_EXHAUSTED"
        r"|quota\s+(?:exceeded|exhausted|reached)"
        r"|rate.?limit"
        r"|too\s+many\s+requests"
        r"|(?:generation|daily|image)\s+limit"
        r"|limit\s+(?:has\s+been\s+)?(?:reached|exceeded)",
    ),
    re.IGNORECASE,
)

JS_TIMEOUT_MS = 30_000
GENERATE_TIMEOUT_MS = 120_000  # 2 minutes for full generation

# --- UI-driven generation (/generate) -------------------------------------
# "ui": type prompt into the page, click generate, sniff the page's own ogiZ0b response.
# "rpc": legacy path (window.fetch + reCAPTCHA token). Only this one honors seed / aspect_ratio.
GEN_MODE = os.environ.get("FLOW_GEN_MODE", "ui").strip().lower()
UI_GEN_TIMEOUT_MS = int(os.environ.get("FLOW_UI_GEN_TIMEOUT_MS", "180000"))  # معمولاً 15-60s؛ صف Flow گاهی کندتر است
UI_ELEMENT_TIMEOUT_MS = int(os.environ.get("FLOW_UI_ELEMENT_TIMEOUT_MS", "15000"))
UI_SUBMIT_TIMEOUT_MS = 4_000
# Flow (Angular) بعد از networkidle هم می‌تواند client-side به صفحه‌ی خانه ریدایرکت کند (پروژه‌ی نامعتبر)
PROJECT_SETTLE_MS = int(os.environ.get("FLOW_PROJECT_SETTLE_MS", "3000"))
# NEED: prompt field selector. Recipe: flow.google.com/project/<id> -> DevTools -> Inspect the
#   prompt box -> pick a stable attribute (aria-label / role / placeholder) -> FLOW_PROMPT_SELECTOR=...
_PLACEHOLDER_CSS = '[placeholder*="What do you want to create" i]'
PROMPT_SELECTOR = os.environ.get(
    "FLOW_PROMPT_SELECTOR",
    f'{_PLACEHOLDER_CSS}, [data-placeholder*="What do you want to create" i], '
    '[aria-placeholder*="What do you want to create" i], textarea, '
    '[contenteditable]:not([contenteditable="false"]), [role="textbox"], input[type="text"]',
).strip()
# NEED: generate button selector. Same recipe -> FLOW_SUBMIT_SELECTOR=... Unset = role=button by
#   name (generate|create|send|submit), then Enter key in the prompt field.
# Icon-only arrow button (<svg>, no text) at the bottom-right of the prompt box. `.last` is applied in
#   _submit_prompt: the arrow is the right-most svg button near the box. Build: not run against live Flow.
SUBMIT_SELECTOR = os.environ.get(
    "FLOW_SUBMIT_SELECTOR",
    f'button[aria-label*="send" i], button[aria-label*="generate" i], '
    f'button:has(svg):right-of({_PLACEHOLDER_CSS}):near({_PLACEHOLDER_CSS}, 160)',
).strip()
_SUBMIT_NAME_RE = re.compile(r"^\s*(generate|create|send|submit|start generation)\s*$", re.IGNORECASE)
# Only accept the RPC whose payload carries this prompt (1 = on). Turn off if Flow rewrites prompts.
MATCH_PROMPT_IN_RPC = os.environ.get("FLOW_MATCH_PROMPT", "1").strip() != "0"
# NEED: exact safety-refusal wording. Recipe: send a prompt that trips the filter with
#   LOG_LEVEL=DEBUG, copy the [GEN-RAW] line, put its keyword into SAFETY_PATTERN.
# سخت‌گیر: فقط جملاتِ صریحِ ردِ ایمنی؛ کلماتِ تنها (policy/sensitive/blocked) رد نمی‌شوند.
SAFETY_RE = re.compile(
    os.environ.get(
        "SAFETY_PATTERN",
        r"safety\s+(?:filter|system|reason)"
        r"|content\s+(?:policy|filter)"
        r"|policy\s+violation"
        r"|violat\w+\s+(?:our\s+)?(?:policies|the\s+terms)"
        r"|prohibited\s+(?:content|request)"
        r"|unsafe\s+(?:content|request|image)"
        r"|blocked\s+by\s+(?:safety|policy)"
        r"|sensitive\s+(?:content|request)"
        r"|not\s+(?:allowed|permitted)\s+to\s+generate",
    ),
    re.IGNORECASE,
)
XSSI_PREFIX = ")]}'"
# signed CDN image URL: https://flow-content.google/image/<id>[?<signed query>]
_FLOW_IMG_RE = re.compile(
    r"https://flow-content\.google/image/[A-Za-z0-9_-]+(?:\?[^\"'\s\\<>)\[\]]+)?"
)

# --- Edit (upload عکس + تولید با referenceImageMediaIds) --------------------
UPLOAD_RPC_ID = "maseQ"
UPLOAD_TIMEOUT_MS = int(os.environ.get("UPLOAD_TIMEOUT_MS", "60000"))
EDIT_MAX_IMAGE_BYTES = int(os.environ.get("EDIT_MAX_IMAGE_BYTES", str(8 * 1024 * 1024)))
EDIT_MAX_REFS = int(os.environ.get("EDIT_MAX_REFS", "3"))   # عکس مرجع اضافه (غیر از عکس اصلی)
# NEED: action reCAPTCHA که وب‌اپ موقع آپلود (maseQ) می‌فرستد؛ در capture دیده نمی‌شود.
#   ریکاوری: flow.google.com → DevTools → Network → فیلتر «recaptcha/enterprise/reload» یا
#   «clr» → هنگام آپلود، پارامتر action در payload ریلود را بخوان → FLOW_UPLOAD_RECAPTCHA_ACTION=...
UPLOAD_RECAPTCHA_ACTION = os.environ.get("FLOW_UPLOAD_RECAPTCHA_ACTION", RECAPTCHA_ACTION)
# NEED: چیدمان پوزیشنال ogiZ0b برای ویرایش — در capture نیست (فقط لاگ WuwhI هست).
#   ریکاوری: Flow → یک عکس آپلود کن + پرامپت ویرایش بزن → DevTools → Network → rpcids=ogiZ0b
#   → Payload → f.req → رشته‌ی دوم (inner) را parse کن، مقادیر را با placeholder عوض کن
#   (__PID__ __PROMPT__ __TOKEN__ __SEED__ __ASPECT__ __COUNT__ __THINK__ __REFS__
#   __REFS_WRAPPED__ __U1__ __U2__ __U3__) و در FLOW_EDIT_TEMPLATE_FILE ذخیره کن.
EDIT_TEMPLATE_FILE = os.environ.get(
    "FLOW_EDIT_TEMPLATE_FILE", os.path.join(COOKIES_DIR, "edit_template.json")
)

ASPECT_MAP = {
    "1:1": 1,
    "4:3": 2,
    "16:9": 3,
    "9:16": 4,
    "3:4": 5,
}

# ---------------------------------------------------------------------------
# Cookie sanitizer (unchanged)
# ---------------------------------------------------------------------------

_INVALID_FIELDS = frozenset(
    {
        "hostOnly", "storeId", "expirationDate", "session", "id",
        "firstPartyDomain", "partitionKey", "sameSiteCookiesEnabled",
        "sourcePort", "sourceScheme",
    }
)

_VALID_FIELDS = frozenset(
    {"name", "value", "domain", "path", "expires", "httpOnly", "secure", "sameSite", "url"}
)

_SAMESITE_MAP = {
    "strict": "Strict",
    "lax": "Lax",
    "no_restriction": "None",
    "none": "None",
    "unspecified": "Lax",
    "": "Lax",
}


def _sanitize_cookie(raw: dict[str, Any]) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        return None
    name = raw.get("name", "")
    value = raw.get("value")
    if not name or value is None:
        return None

    out: dict[str, Any] = {}
    for fld in _VALID_FIELDS - {"sameSite", "secure", "expires"}:
        if fld in raw:
            out[fld] = raw[fld]

    if "expires" in raw and isinstance(raw["expires"], (int, float)):
        out["expires"] = float(raw["expires"])
    elif "expirationDate" in raw and isinstance(raw["expirationDate"], (int, float)):
        out["expires"] = float(raw["expirationDate"])
    if raw.get("session") is True:
        out.pop("expires", None)

    raw_ss = str(raw.get("sameSite") or raw.get("same_site") or "").lower().strip()
    out["sameSite"] = _SAMESITE_MAP.get(raw_ss, "Lax")

    force_secure = (
        name.startswith("__Secure-")
        or name.startswith("__Host-")
        or out["sameSite"] == "None"
    )
    if force_secure:
        out["secure"] = True
    elif "secure" in raw:
        out["secure"] = bool(raw["secure"])
    else:
        out["secure"] = False

    if "domain" not in out and "url" not in out:
        return None

    out["name"] = str(name)
    out["value"] = str(value)
    return out


# ---------------------------------------------------------------------------
# Account discovery
# ---------------------------------------------------------------------------

# cookies.json | cookies1.json | cookies_x.json  و  *.live.json متناظر
# \w* فقط حرف/عدد/زیرخط — تا «cookies1.fp.json» یا «cookies.tmp.json» اکانت حساب نشوند
# (قبلاً stem «cookies1.fp» ساخته می‌شد و یک اکانتِ خالی به استخر اضافه می‌شد).
_COOKIE_FILE_RE = re.compile(r"^(cookies\w*)(\.live)?\.json$")


@dataclass(frozen=True)
class AccountSpec:
    stem: str                    # مثلاً "cookies1"
    base_path: str | None        # cookies1.json (ممکن است نباشد)
    live_path: str               # cookies1.live.json (مسیر نوشتن، ممکن است هنوز نباشد)
    env_raw: str | None = None   # فقط برای اکانت COOKIES_JSON


# ---------------------------------------------------------------------------
# KV دائمی (Postgres) — جایگزینِ ولوم قابل‌نوشتن برای LIVE_DIR
# ---------------------------------------------------------------------------
# وقتی ولوم پولی/در دسترس نیست: DATABASE_URL را به یک Postgres بده (Neon، Supabase،
# افزونه‌ی Postgres ریلوی/رندر و... رایگان هم دارند). هر فایلی که در LIVE_DIR نوشته می‌شود
# (کوکی live، فینگرپرینت fp.json، project_id، basesha، boot marker) بعد از نوشتنِ محلی،
# نسخه‌اش هم در جدول flow_kv ذخیره می‌شود؛ موقعِ بالا آمدن، قبل از discover_accounts()
# همه از دیتابیس در LIVE_DIR بازنویسی می‌شوند — پس با هر دیپلوی/ری‌استارت (حتی روی دیسک
# موقتی/افمرال) چیزی گم نمی‌شود. بدون DATABASE_URL دقیقاً مثل قبل (فقط فایل) کار می‌کند.
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
_KV_POOL: asyncpg.pool.Pool | None = None
_KV_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS flow_kv (
    key        TEXT PRIMARY KEY,
    value      BYTEA NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


_KV_PENDING: "set[asyncio.Task[Any]]" = set()   # pushهای در حال انجام (قبل از بستن pool باید تمام شوند)
_KV_FAILED: set[str] = set()                     # مسیرهایی که push‌شان شکست خورده و باید دوباره امتحان شوند


def _kv_clean_dsn(dsn: str) -> str:
    """DSN را برای asyncpg سازگار می‌کند.
    Neon معمولاً «?sslmode=require&channel_binding=require» می‌دهد؛ asyncpg پارامترهای ناشناس
    (channel_binding / options) را به‌عنوان تنظیمِ سرور می‌فرستد و سرور اتصال را رد می‌کند ⇒ KV بی‌صدا
    غیرفعال می‌شد و کوکی‌ها با هر ری‌استارت می‌پریدند. اینجا آن‌ها را برمی‌داریم."""
    try:
        u = urllib.parse.urlsplit(dsn)
        q = [(k, v) for k, v in urllib.parse.parse_qsl(u.query, keep_blank_values=True)
             if k.lower() not in ("channel_binding", "options")]
        return urllib.parse.urlunsplit((u.scheme, u.netloc, u.path, urllib.parse.urlencode(q), u.fragment))
    except ValueError:
        return dsn


async def _kv_init() -> None:
    """Pool را می‌سازد و جدول را (اگر نبود) می‌سازد. بدون DATABASE_URL کاری نمی‌کند."""
    global _KV_POOL
    if not DATABASE_URL:
        log.warning(
            "[KV] DATABASE_URL ست نشده — کوکی/فینگرپرینت/project_id فقط روی دیسک "
            "می‌مانند (با ری‌استارت/دیپلوی روی دیسک موقتی ممکن است بپرند)."
        )
        return
    if asyncpg is None:
        log.warning("[KV] DATABASE_URL هست ولی پکیج asyncpg نصب نیست (pip install asyncpg). KV غیرفعال ماند.")
        return
    last_exc: Exception | None = None
    for attempt in range(1, 3):   # حداکثر دو تلاش کوتاه تا بوت پشت Postgres کند قفل نشود
        try:
            # statement_cache_size=0 → سازگار با pgbouncer/pooler نئون؛ max_inactive کوتاه → اتصال مرده نگه نمی‌دارد
            _KV_POOL = await asyncpg.create_pool(
                _kv_clean_dsn(DATABASE_URL), min_size=1, max_size=3,
                statement_cache_size=0, command_timeout=10,
                max_inactive_connection_lifetime=60, timeout=10,
            )
            async with _KV_POOL.acquire() as conn:
                await conn.execute(_KV_TABLE_SQL)
            log.info("[KV] اتصال به Postgres برقرار شد — کوکی/فینگرپرینت/project_id دائمی خواهند بود.")
            return
        except Exception as exc:
            last_exc = exc
            if _KV_POOL is not None:
                with suppress(Exception):
                    await _KV_POOL.close()
            _KV_POOL = None
            log.warning("[KV] تلاش %d/2 برای اتصال به DATABASE_URL ناموفق: %s", attempt, exc)
            await asyncio.sleep(2.0 * attempt)
    log.error("[KV] ⚠️ اتصال به DATABASE_URL ناموفق ماند: %s — فقط فایل محلی استفاده می‌شود؛ "
              "با ری‌استارت/دیپلوی کوکی‌های چرخیده می‌پرند!", last_exc)


async def _kv_hydrate_live_dir() -> None:
    """قبل از discover_accounts(): هرچه قبلاً در دیتابیس ذخیره شده را در LIVE_DIR می‌نویسد."""
    if _KV_POOL is None:
        return
    try:
        os.makedirs(LIVE_DIR, mode=0o700, exist_ok=True)
        async with _KV_POOL.acquire() as conn:
            rows = await conn.fetch("SELECT key, value FROM flow_kv")
    except Exception as exc:
        log.warning("[KV] خواندن اولیه از دیتابیس ناموفق: %s", exc)
        return
    restored = 0
    for row in rows:
        key = row["key"]
        if "/" in key or "\\" in key or key in (".", ".."):
            continue  # امنیت: کلید نباید از LIVE_DIR بیرون بزند
        dst = os.path.join(LIVE_DIR, key)
        try:
            tmp = dst + ".kvtmp"
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(row["value"])
            os.replace(tmp, dst)
            restored += 1
        except OSError as exc:
            log.warning("[KV] نوشتنِ %s روی دیسک ناموفق: %s", key, exc)
    if restored:
        log.info("[KV] %d فایل از دیتابیس در LIVE_DIR بازیابی شد.", restored)


def _kv_push_file(path: str) -> None:
    """بعد از نوشتن موفقِ یک فایل در LIVE_DIR، کپی‌اش را (در پس‌زمینه) در KV دائمی می‌کند."""
    if _KV_POOL is None:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    task = loop.create_task(_kv_push_file_async(path))
    _KV_PENDING.add(task)
    task.add_done_callback(_KV_PENDING.discard)


async def _kv_push_file_async(path: str) -> bool:
    try:
        with open(path, "rb") as f:
            data = f.read()
    except OSError:
        _KV_FAILED.discard(path)
        return False
    key = os.path.basename(path)
    for attempt in range(1, 4):
        try:
            if _KV_POOL is None:
                break
            async with _KV_POOL.acquire() as conn:
                await conn.execute(
                    "INSERT INTO flow_kv (key, value, updated_at) VALUES ($1, $2, now()) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
                    key, data,
                )
            _KV_FAILED.discard(path)
            return True
        except Exception as exc:
            log.warning("[KV] sync دیتابیس برای %s ناموفق (تلاش %d/3): %s", key, attempt, exc)
            await asyncio.sleep(0.7 * attempt)
    _KV_FAILED.add(path)     # در دور بعدیِ برداشتِ کوکی یا موقع خاموشی دوباره امتحان می‌شود
    return False


async def _kv_delete_key(key: str) -> None:
    """کلید را از KV دائمی پاک می‌کند (مثلاً کوکیِ منقضی‌شده)."""
    if _KV_POOL is None:
        return
    try:
        async with _KV_POOL.acquire() as conn:
            await conn.execute("DELETE FROM flow_kv WHERE key = $1", key)
    except Exception as exc:
        log.warning("[KV] حذف %s از دیتابیس ناموفق: %s", key, exc)


async def _kv_flush(timeout: float = 20.0) -> None:
    """صبر می‌کند همهٔ pushهای در حال انجام تمام شوند و شکست‌خورده‌ها را دوباره می‌فرستد.
    ⚠️ قبلاً push با create_task بدونِ انتظار بود و بلافاصله بعدش pool بسته می‌شد؛ پس آخرین (و مهم‌ترین)
    کوکیِ چرخیده هنگام ری‌استارت هیچ‌وقت در دیتابیس نمی‌نشست و بعد از بالا آمدن، نسخهٔ قدیمیِ باطل‌شده بازیابی می‌شد."""
    pending = [t for t in list(_KV_PENDING) if not t.done()]
    if pending:
        with suppress(Exception):
            await asyncio.wait(pending, timeout=timeout)
    for path in list(_KV_FAILED):
        await _kv_push_file_async(path)


async def _kv_close() -> None:
    global _KV_POOL
    await _kv_flush()
    if _KV_POOL is not None:
        with suppress(Exception):
            await _KV_POOL.close()
        _KV_POOL = None


def _natural_key(text: str) -> list[Any]:
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", text)]


def discover_accounts() -> list[AccountSpec]:
    groups: dict[str, dict[str, str]] = {}
    try:
        names = os.listdir(COOKIES_DIR)
    except OSError as exc:
        raise RuntimeError(f"خواندن COOKIES_DIR ممکن نیست ({COOKIES_DIR}): {exc}") from exc

    try:
        os.makedirs(LIVE_DIR, mode=0o700, exist_ok=True)
    except OSError as exc:
        log.warning("ساخت LIVE_DIR (%s) ناموفق: %s", LIVE_DIR, exc)

    for name in names:
        m = _COOKIE_FILE_RE.match(name)
        if not m:
            continue
        stem = m.group(1)
        if m.group(2):
            # live قدیمی کنار main.py: یک‌بار به LIVE_DIR کپی می‌شود (mtime حفظ می‌شود)
            dst = os.path.join(LIVE_DIR, name)
            if not os.path.exists(dst):
                with suppress(OSError):
                    shutil.copy2(os.path.join(COOKIES_DIR, name), dst)
            groups.setdefault(stem, {})
        else:
            groups.setdefault(stem, {})["base"] = os.path.join(COOKIES_DIR, name)

    # stem هایی که فقط live دارند (مثلاً بعد از ری‌استارت بدون پایه) هم اکانت حساب می‌شوند
    with suppress(OSError):
        for name in os.listdir(LIVE_DIR):
            m = _COOKIE_FILE_RE.match(name)
            if m and m.group(2):
                groups.setdefault(m.group(1), {})

    env_raw = os.environ.get("COOKIES_JSON", "").strip()
    if env_raw:
        groups.setdefault(ENV_STEM, {})

    specs: list[AccountSpec] = []
    for stem in sorted(groups, key=_natural_key):
        files = groups[stem]
        specs.append(
            AccountSpec(
                stem=stem,
                base_path=files.get("base"),
                live_path=os.path.join(LIVE_DIR, f"{stem}.live.json"),
                env_raw=env_raw if stem == ENV_STEM else None,
            )
        )
    return specs


def _parse_cookie_json(raw_json: str) -> list[dict[str, Any]]:
    try:
        data = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"JSON کوکی قابل parse نیست: {exc}") from exc
    if isinstance(data, dict):
        return [{"name": k, "value": v} for k, v in data.items()]
    if isinstance(data, list):
        return data
    raise RuntimeError("فرمت کوکی ناشناخته است (نه list نه dict).")


def _read_text(path: str) -> str:
    with open(path, encoding="utf-8") as f:
        return f.read().strip()


# ⚠️ باگِ «کوکی بعد از هر دیپلوی می‌پرد»: قبلاً برنده‌ی base/live با مقایسهٔ mtime تعیین می‌شد.
# بعد از هر دیپلوی (git clone / COPY / unzip) mtimeِ cookies.json = زمانِ دیپلوی می‌شود، پس
# «پایه از live جدیدتر است» و کوکیِ قدیمیِ صادرشده (که گوگل چرخانده و باطل کرده) همیشه روی
# live تازه برنده می‌شد. حالا: هشِ محتوای فایل پایه‌ای که آخرین بار «پذیرفته‌ایم» کنار live
# نگه داشته می‌شود؛ پایه فقط وقتی برنده است که محتوایش واقعاً عوض شده باشد (کوکی تازه گذاشته‌ای).
_PENDING_BASE_SHA: dict[str, str] = {}   # stem → هشی که بعد از اولین ذخیرهٔ موفقِ live تثبیت می‌شود
_COOKIE_SOURCE: dict[str, str] = {}      # tag(account_id) → live|base|env (برای /debug/info)


def _base_sha_path(spec: AccountSpec) -> str:
    return os.path.join(os.path.dirname(spec.live_path), f"{spec.stem}.basesha")


def _sha_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# انقضای کوکی: وقتی گوگل نشست را قطعاً کشته (چند بار پشت‌سرهم ریدایرکت به صفحهٔ ورود)،
#   ۱) کوکی‌های قدیمی از حافظه/دیسک/دیتابیس پاک می‌شوند،
#   ۲) هشِ کوکی‌های پایه (همانی که در گیت‌هاب/COOKIES_JSON است) در {stem}.dead ثبت می‌شود تا با
#      ری‌استارت دوباره همان کوکی مرده بارگذاری نشود،
#   ۳) به ادمین در تلگرام خبر داده می‌شود که کوکی جدید بگذارد.
# کوکیِ جدید = محتوایی که هشش در .dead نیست؛ با دیپلوی/ری‌استارتِ بعدی خودکار پذیرفته می‌شود.
# ---------------------------------------------------------------------------
COOKIE_DEAD_STRIKES = max(1, int(os.environ.get("FLOW_COOKIE_DEAD_STRIKES", "2")))
COOKIE_EXPIRED_COOLDOWN_S = int(os.environ.get("FLOW_COOKIE_EXPIRED_COOLDOWN_S", "600"))
COOKIE_ALERT_REPEAT_S = float(os.environ.get("FLOW_COOKIE_ALERT_REPEAT_H", "6")) * 3600
_ALERT_LAST: dict[str, float] = {}


def _dead_path(spec: AccountSpec) -> str:
    return os.path.join(os.path.dirname(spec.live_path), f"{spec.stem}.dead")


def _dead_shas(spec: AccountSpec) -> set[str]:
    try:
        data = json.loads(_read_text(_dead_path(spec)))
        return {str(x) for x in (data.get("shas") or []) if x}
    except (OSError, ValueError, AttributeError):
        return set()


def _current_source_shas(spec: AccountSpec) -> set[str]:
    out: set[str] = set()
    if spec.base_path and os.path.isfile(spec.base_path):
        with suppress(OSError):
            out.add(_sha_text(_read_text(spec.base_path)))
    if spec.env_raw:
        out.add(_sha_text(spec.env_raw.strip()))
    return out


def _commit_base_sha(spec: AccountSpec) -> None:
    """بعد از اولین ذخیرهٔ موفقِ live: «این پایه مصرف شد؛ از این به بعد live برنده است»."""
    sha = _PENDING_BASE_SHA.pop(spec.stem, None)
    if not sha:
        return
    try:
        path = _base_sha_path(spec)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(sha)
        os.replace(tmp, path)
        _kv_push_file(path)
    except OSError as exc:
        log.warning("ذخیرهٔ هشِ پایهٔ کوکی (%s) ناموفق: %s", spec.stem, exc)


def _load_account_cookies(spec: AccountSpec, tag: str) -> list[dict[str, Any]]:
    """
    اولویت: live (اگر پایه تغییر نکرده باشد یا پایه نباشد) ← پایه ← COOKIES_JSON.
    «پایه تغییر کرده» = هشِ محتوایش با هشِ ثبت‌شده در {stem}.basesha فرق دارد (نه mtime).
    فایلی که خراب باشد رد می‌شود و منبع بعدی امتحان می‌شود.
    """
    sources: list[tuple[str, str | None]] = []
    dead = _dead_shas(spec)

    live_ok = (not COOKIES_FORCE_ENV) and os.path.isfile(spec.live_path)
    base_ok = spec.base_path is not None and os.path.isfile(spec.base_path)

    base_sha = ""
    if base_ok and spec.base_path is not None:
        with suppress(OSError):
            base_sha = _sha_text(_read_text(spec.base_path))
    if base_ok and base_sha and base_sha in dead:
        log.warning("[%s] کوکیِ پایه همان کوکیِ منقضی‌شدهٔ قبلی است؛ نادیده گرفته شد (کوکی تازه بگذار).", tag)
        base_ok = False
        base_sha = ""
    env_dead = bool(spec.env_raw) and _sha_text(spec.env_raw.strip()) in dead

    if live_ok and base_ok and spec.base_path is not None:
        seen = ""
        with suppress(OSError):
            seen = _read_text(_base_sha_path(spec))
        if seen:
            base_newer = bool(base_sha) and seen != base_sha
        else:
            # deployِ قبل از این نسخه (sidecar نداریم): یک‌بار با منطق قدیمی تصمیم بگیر
            base_newer = os.path.getmtime(spec.base_path) > os.path.getmtime(spec.live_path)
        order = ["base", "live"] if base_newer else ["live", "base"]
        log.info("[%s] کوکی: پایه %s → اول «%s»", tag, "تغییر کرده/تازه است" if base_newer else "همان قبلی است", order[0])
    else:
        order = [k for k, ok in (("live", live_ok), ("base", base_ok)) if ok]

    if base_sha:
        _PENDING_BASE_SHA[spec.stem] = base_sha

    for kind in order:
        path = spec.live_path if kind == "live" else spec.base_path
        sources.append((kind, path))
    if spec.env_raw and not env_dead:
        sources.append(("env", None))

    if not sources and dead:
        raise _CookiesExpired(f"کوکی‌های {spec.stem} منقضی شده‌اند؛ منتظر کوکی جدید.")

    for kind, path in sources:
        try:
            raw = spec.env_raw if kind == "env" else _read_text(path or "")
            if not raw:
                continue
            cookies = _parse_cookie_json(raw)
            log.info("[%s] کوکی‌ها از منبع «%s» خوانده شد (%d)", tag, kind, len(cookies))
            _COOKIE_SOURCE[tag] = kind
            return cookies
        except (OSError, RuntimeError) as exc:
            log.warning("[%s] منبع «%s» رد شد: %s", tag, kind, exc)

    raise RuntimeError(f"هیچ منبع کوکی معتبری برای {spec.stem} پیدا نشد.")


# ---------------------------------------------------------------------------
# Errors that drive pool failover
# ---------------------------------------------------------------------------

class _AccountUnavailable(Exception):
    """اکانت فعلاً قابل استفاده نیست؛ pool باید سراغ اکانت بعدی برود."""

    def __init__(self, message: str, reason: str, cooldown_s: int) -> None:
        super().__init__(message)
        self.reason = reason
        self.cooldown_s = cooldown_s


class _CookiesExpired(_AccountUnavailable):
    """کوکی‌ها قطعاً مرده‌اند و تا گذاشتنِ کوکی جدید هیچ تلاشی به گوگل زده نمی‌شود."""

    def __init__(self, message: str) -> None:
        super().__init__(message, "expired", COOKIE_EXPIRED_COOLDOWN_S)


class _AuthError(_AccountUnavailable):
    def __init__(self, message: str) -> None:
        super().__init__(message, "auth", AUTH_COOLDOWN_S)


class _QuotaError(_AccountUnavailable):
    def __init__(self, message: str) -> None:
        super().__init__(message, "quota", QUOTA_COOLDOWN_S)


class _AccountDown(_AccountUnavailable):
    def __init__(self, message: str) -> None:
        super().__init__(message, "page", PAGE_COOLDOWN_S)


class _BuggedProject(Exception):
    """پاسخ کوتاه (~226B) از گوگل — پروژه‌ی فعلی گیر کرده."""


# ---------------------------------------------------------------------------
# Account + app state
# ---------------------------------------------------------------------------

@dataclass(eq=False)
class Account:
    id: str
    spec: AccountSpec
    index: int
    context: BrowserContext | None = None
    page: Page | None = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    project_id: str | None = None
    image_count: int = 0                       # در پروژه‌ی فعلی
    total_images: int = 0                      # از ابتدای عمر پروسه
    boot_cache: dict[str, str] = field(default_factory=dict)   # at, bl, sid
    cookie_sig: str = ""
    fingerprint: dict[str, Any] = field(default_factory=dict)
    _cookie_sync_task: "asyncio.Task[None] | None" = None
    keepalive_tick: int = 0
    cookie_harvest_task: "asyncio.Task[None] | None" = None
    disabled_until: float = 0.0                # time.monotonic()
    disabled_reason: str = ""
    last_error: str = ""
    keepalive_task: "asyncio.Task[None] | None" = None
    dead_strikes: int = 0                      # دفعاتِ پشت‌سرهمِ ریدایرکت به صفحهٔ ورود
    known_urls: set = field(default_factory=set)   # آدرسِ همهٔ عکس‌هایی که قبلاً روی صفحه/پاسخ‌های این اکانت دیده شده‌اند
    late_task: "asyncio.Task[None] | None" = None   # ساختِ قبلیِ همین اکانت که تایم‌اوت خورده و هنوز در پس‌زمینه است
    crashed: bool = False                      # رندررِ صفحه کرش کرده (is_closed در این حالت False می‌ماند)
    needs_full_reload: bool = False            # بعد از ناوبریِ بدون عکس/فونت، قبل از تولید ریلود کامل
    needs_cookies: bool = False                # کوکی منقضی شده؛ منتظر کوکی جدید
    cookies_expired_at: float = 0.0
    pending: int = 0                           # درخواست‌هایی که به این اکانت اختصاص یافته‌اند و هنوز تمام نشده‌اند

    @property
    def load(self) -> int:
        """بارِ اکانت: ۰ = کاملاً بیکار. lock گرفته‌شده (مثلاً keepalive) هم یعنی مشغول."""
        return max(self.pending, 1 if self.lock.locked() else 0)

    @property
    def cooldown_path(self) -> str:
        return os.path.join(LIVE_DIR, f"{self.spec.stem}.cooldown")

    @property
    def fp_path(self) -> str:
        return os.path.join(LIVE_DIR, f"{self.spec.stem}.fp.json")

    @property
    def project_path(self) -> str:
        return os.path.join(LIVE_DIR, f"{self.spec.stem}.project")

    @property
    def project_path_legacy(self) -> str:
        """مسیر قدیمی کنار COOKIES_DIR — فقط برای خواندن (deployهای قبلی)."""
        return os.path.join(COOKIES_DIR, f"{self.spec.stem}.project")

    def is_enabled(self) -> bool:
        return time.monotonic() >= self.disabled_until

    def disabled_for(self) -> int:
        return max(0, int(self.disabled_until - time.monotonic()))

    def disable(self, reason: str, cooldown_s: int, detail: str) -> None:
        new_until = time.monotonic() + cooldown_s
        if reason != "quota" and self.disabled_reason == "quota" and self.disabled_until > new_until:
            # کنارگذاریِ سهمیه (چند ساعته) را خطای کوتاه‌ترِ دیگر (auth/page/...) کوتاه نکند
            self.last_error = detail[:300]
            log.warning("[%s] خطای %s نادیده‌ی cooldown سهمیه ماند — %s", self.id, reason, detail[:120])
            return
        self.disabled_until = new_until
        self.disabled_reason = reason
        self.last_error = detail[:300]
        log.warning(
            "[%s] غیرفعال شد (%s) برای %ds — %s", self.id, reason, cooldown_s, detail[:200]
        )
        if reason == "quota":
            self._save_cooldown(cooldown_s)

    def enable(self, force: bool = False) -> None:
        # cooldown سهمیه فقط با گذر زمان (یا force=True دستی) تمام می‌شود، نه با ری‌اینیتِ اکانت
        if not force and self.disabled_reason == "quota" and not self.is_enabled():
            return
        if self.disabled_reason:
            log.info("[%s] دوباره فعال شد.", self.id)
        if force and self.disabled_reason == "quota":
            self._clear_cooldown()
        self.disabled_until = 0.0
        self.disabled_reason = ""

    # --- ماندگاریِ cooldown سهمیه (تا ری‌استارت سرویس اکانتِ پر را دوباره وسط نیندازد) ---
    def _save_cooldown(self, cooldown_s: int) -> None:
        try:
            with open(self.cooldown_path, "w", encoding="utf-8") as f:
                f.write(str(int(time.time() + cooldown_s)))     # epoch؛ monotonic بعد از ری‌استارت بی‌معناست
            _kv_push_file(self.cooldown_path)
        except OSError as exc:
            log.warning("[%s] ذخیره‌ی cooldown ناموفق: %s", self.id, exc)

    def _clear_cooldown(self) -> None:
        try:
            with open(self.cooldown_path, "w", encoding="utf-8") as f:
                f.write("0")
            _kv_push_file(self.cooldown_path)
        except OSError:
            pass

    def restore_cooldown(self) -> None:
        """موقع بالاآمدن: اگر cooldown سهمیه هنوز تمام نشده، دوباره اعمال می‌شود."""
        try:
            until = float(_read_text(self.cooldown_path).strip() or 0)
        except (OSError, ValueError):
            return
        remaining = int(until - time.time())
        if remaining > 0 and remaining > self.disabled_for():
            self.disabled_until = time.monotonic() + remaining
            self.disabled_reason = "quota"
            self.last_error = "quota (cooldown بعد از ری‌استارت بازیابی شد)"
            log.warning("[%s] cooldown سهمیه بازیابی شد: %ds مانده.", self.id, remaining)


class AppState:
    browser: Browser | None = None
    accounts: list[Account]
    _rr: int

    def __init__(self) -> None:
        self.accounts = []
        self._rr = 0

    def get(self, account_id: str) -> Account | None:
        for acct in self.accounts:
            if acct.id == account_id:
                return acct
        return None

    def pick(self, exclude: set[str]) -> Account | None:
        """
        انتخاب اکانت (فقط انتخاب؛ رزرو در _acquire_account انجام می‌شود):
          ۱) فقط اکانت‌های فعال (کنارگذاشته‌های سهمیه/auth حذف می‌شوند)
          ۲) کم‌بارترین اکانت — بیکارِ کامل (load=0) همیشه اولویت دارد
          ۳) بین اکانت‌های هم‌بار، Round-Robin از نقطهٔ _rr (درخواست‌های هم‌زمان پخش می‌شوند)
        """
        n = len(self.accounts)
        best: Account | None = None
        best_idx = -1
        best_load = 0
        for step in range(n):
            idx = (self._rr + step) % n
            acct = self.accounts[idx]
            if acct.id in exclude or not acct.is_enabled():
                continue
            load = acct.load
            if best is None or load < best_load:
                best, best_idx, best_load = acct, idx, load
                if load == 0:
                    break
        if best is not None:
            self._rr = (best_idx + 1) % n
        return best


state = AppState()


def _project_url(acct: Account, pid: str | None = None) -> str:
    target = pid or acct.project_id
    return f"{FLOW_ORIGIN}/project/{target}" if target else FLOW_ORIGIN


# صفحهٔ پروژهٔ Flow مدام درخواست می‌زند و روی سرور کند (Render رایگان) هیچ‌وقت به networkidle
# نمی‌رسد؛ goto(wait_until="networkidle") بعد از ۶۰ثانیه می‌ترکید و اکانت با «init» غیرفعال می‌شد.
# اینجا فقط به domcontentloaded سخت‌گیریم و networkidle فقط «تا جایی که شد» (بدون خطا) صبر می‌شود.
# FLOW_SW_RASTER=1 → فلگ --disable-software-rasterizer حذف می‌شود (SwiftShader فعال می‌ماند).
# با هر دو فلگ --disable-gpu و --disable-software-rasterizer بعضی صفحات سنگین فقط «سیاه» رسم می‌شوند.
# پیش‌فرض: روشن. با --disable-gpu + --disable-software-rasterizer صفحهٔ Flow «سیاه» رندر می‌شد
# (اسکرین‌شات مشکی، هیچ textarea/contenteditable در DOM → «prompt field not found»).
# برای خاموش‌کردن: FLOW_SW_RASTER=0
SW_RASTER_ON = os.environ.get("FLOW_SW_RASTER", "1").strip() != "0"
# ابزار عیب‌یابی (فقط با env): FLOW_STEALTH=0 → init-script داخلی (_stealth_js_for) خاموش
#   (اگر یکی از evasionها اسکریپت Flow را بکشد، صفحه خالی/سیاه می‌ماند).
# FLOW_NEW_HEADLESS=1 → Chromium کامل با headless جدید (channel="chromium")؛ به Chrome واقعی نزدیک‌تر.
STEALTH_ON = os.environ.get("FLOW_STEALTH", "1").strip() != "0"
NEW_HEADLESS = os.environ.get("FLOW_NEW_HEADLESS", "").strip() == "1"
NAV_TIMEOUT_MS = int(os.environ.get("FLOW_NAV_TIMEOUT_MS", "90000"))
NAV_IDLE_MS = int(os.environ.get("FLOW_NAV_IDLE_MS", "20000"))


# بنر «flow.google.com uses cookies ... OK, got it» روی سرورهای جدید (بدون کوکی رضایت) ظاهر می‌شود
# و تا کلیک نشود صفحه/کادر پرامپت کار نمی‌کند.
_CONSENT_BTN_RE = re.compile(
    r"^\s*(ok,?\s*got it|got it|accept all|i agree|agree|accept|allow all)\s*[.!]?\s*$", re.IGNORECASE
)


_CONSENT_JS = """
(src) => {
    const re = new RegExp(src, 'i');
    let n = 0;
    for (const el of document.querySelectorAll('button,[role=button],a,input[type=button],input[type=submit]')) {
        const t = (el.innerText || el.value || el.getAttribute('aria-label') || '').trim();
        if (t && re.test(t)) { el.click(); n++; }
    }
    return n;
}
"""


async def _click_consent_in_frame(frame: Any) -> bool:
    """همهٔ دکمه‌های رضایت یک frame: کلیک عادی → force=True → el.click() با JS → اسکن JS خام DOM."""
    clicked = False
    try:
        loc = frame.get_by_role("button", name=_CONSENT_BTN_RE)
        for i in range(min(await loc.count(), 5)):
            btn = loc.nth(i)
            try:
                if await btn.is_visible():
                    await btn.click(timeout=3_000)
                else:
                    await btn.click(timeout=3_000, force=True)
                clicked = True
            except Exception as exc:
                log.warning("[UI] کلیک عادی روی بنر رضایت نشد (%s)؛ تلاش با force/JS", str(exc)[:120])
                try:
                    await btn.click(timeout=3_000, force=True)
                    clicked = True
                except Exception:
                    with suppress(Exception):
                        await btn.evaluate("el => el.click()")
                        clicked = True
    except Exception as exc:
        log.debug("[UI] get_by_role رضایت در frame ناموفق: %s", str(exc)[:120])
    if not clicked:  # دکمه‌ای که role/نام قابل‌دسترس ندارد یا زیر لایه‌ای گیر کرده
        with suppress(Exception):
            if await frame.evaluate(_CONSENT_JS, _CONSENT_BTN_RE.pattern):
                clicked = True
    return clicked


async def _dismiss_overlays(page: Page) -> bool:
    """بنر رضایت/کوکی («OK, got it» و ...) را در صفحهٔ اصلی و همهٔ iframeها می‌بندد؛ True = حداقل یکی بسته شد.
    هرگز خطا نمی‌دهد."""
    closed = False
    try:
        for frame in list(page.frames):
            try:
                if frame.is_detached():
                    continue
                if await _click_consent_in_frame(frame):
                    closed = True
            except Exception as exc:
                log.debug("[UI] frame رضایت رد شد: %s", str(exc)[:120])
        if closed:
            log.info("[UI] بنر کوکی/رضایت بسته شد (OK, got it)")
            await asyncio.sleep(random.uniform(0.6, 1.4))
    except Exception as exc:
        log.warning("[UI] dismiss overlay ناموفق: %s", str(exc)[:160])
    return closed


async def _goto_settled(page: Page, url: str, timeout: int | None = None) -> None:
    await page.goto(url, wait_until="domcontentloaded", timeout=timeout or NAV_TIMEOUT_MS)
    with suppress(PlaywrightTimeout):
        await page.wait_for_load_state("networkidle", timeout=NAV_IDLE_MS)
    await _dismiss_overlays(page)


def _session_ok(url: str) -> bool:
    low = url.lower()
    return not ("/about" in low or "accounts.google.com" in low or "signin" in low)


# ---------------------------------------------------------------------------
# Project-id persistence
# ---------------------------------------------------------------------------

def _resolve_initial_project(acct: Account) -> str | None:
    env_key = f"FLOW_PROJECT_ID_{acct.id.upper()}"
    from_env = os.environ.get(env_key, "").strip()
    if from_env:
        return from_env
    for path in (acct.project_path, acct.project_path_legacy):
        try:
            saved = _read_text(path)
            if PROJECT_ID_RE.search(f"/project/{saved}"):
                return saved
        except OSError:
            pass
    if acct.spec.stem == "cookies" and LEGACY_PROJECT_ID:
        return LEGACY_PROJECT_ID
    return None


def _save_project_id(acct: Account) -> None:
    if not acct.project_id:
        return
    try:
        with open(acct.project_path, "w", encoding="utf-8") as f:
            f.write(acct.project_id)
        _kv_push_file(acct.project_path)
    except OSError as exc:
        log.warning("[%s] ذخیره‌ی project_id ناموفق: %s", acct.id, exc)


# ---------------------------------------------------------------------------
# Cookie injection + live sync
# ---------------------------------------------------------------------------

async def inject_cookies(
    context: BrowserContext, cookies_raw: list[dict[str, Any]], tag: str
) -> tuple[int, int]:
    ok = 0
    fail = 0
    for raw in cookies_raw:
        cookie = _sanitize_cookie(raw)
        if cookie is None:
            fail += 1
            continue
        try:
            await context.add_cookies([cookie])  # type: ignore[list-item]
            ok += 1
        except Exception as exc:
            fail += 1
            log.warning("[%s] ❌ کوکی '%s' رد شد: %s", tag, cookie.get("name", "?"), exc)

    log.info("[%s] تزریق کوکی تمام شد — موفق: %d | رد‌شده: %d", tag, ok, fail)
    return ok, fail


def _session_dead_url(url: str) -> bool:
    low = (url or "").lower()
    return "/about" in low or "signin" in low or "servicelogin" in low


async def _save_live_cookies(acct: Account, force: bool = False) -> None:
    """
    کوکی‌های تمدیدشده‌ی این اکانت را در فایل live خودش می‌نویسد.
    فقط وقتی نشست معتبر است و مجموعه تغییر کرده؛ نوشتن اتمیک با مجوز 0600.
    force=True (فقط هنگام خاموشی): اگر وسطِ چرخشِ RotateCookiesPage هستیم (URL = accounts.google.com)
    هم ذخیره کن — وگرنه تازه‌ترین کوکی در دیپلوی گم می‌شد؛ صفحهٔ signin/about همچنان رد می‌شود.
    """
    page = acct.page
    try:
        if acct.needs_cookies:
            return  # کوکی منقضی اعلام شده؛ هرگز کوکی‌های logged-out را جای کوکی سالم ننویس
        if page is None or page.is_closed():
            return
        dead = _session_dead_url(page.url) if force else (not _session_ok(page.url))
        if dead:
            return  # نشست پریده — فایل سالم را با کوکی‌های logged-out بازنویسی نکن
        cookies = await page.context.cookies()
        if not cookies:
            return

        sig = hashlib.sha256(
            json.dumps(
                sorted((c.get("domain", ""), c.get("name", ""), c.get("value", "")) for c in cookies)
            ).encode("utf-8")
        ).hexdigest()
        if sig == acct.cookie_sig:
            return

        path = acct.spec.live_path
        tmp = path + ".tmp"  # هم‌پوشه با path → os.replace اتمیک و بدون EXDEV
        os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(cookies, f, ensure_ascii=False, indent=2)
            os.replace(tmp, path)
            _kv_push_file(path)
        except BaseException:
            with suppress(OSError):
                os.unlink(tmp)
            raise

        acct.cookie_sig = sig
        _commit_base_sha(acct.spec)
        acct.dead_strikes = 0
        _dp = _dead_path(acct.spec)
        if os.path.exists(_dp):          # نشستِ تازه ذخیره شد ⇒ علامتِ «منقضی» دیگر لازم نیست
            with suppress(OSError):
                os.unlink(_dp)
            asyncio.get_running_loop().create_task(_kv_delete_key(os.path.basename(_dp)))
        log.info("[%s] [COOKIE-SYNC] ✅ %d کوکی در %s ذخیره شد.", acct.id, len(cookies), os.path.basename(path))
    except Exception as exc:
        log.warning("[%s] [COOKIE-SYNC] خطا در ذخیره کوکی‌ها: %s", acct.id, exc)


# ---------------------------------------------------------------------------
# Human-like mouse simulation (منحنی‌مانند + مکث‌های تصادفی)
# ---------------------------------------------------------------------------

async def _simulate_human_activity(page: Page) -> None:
    try:
        w = page.viewport_size or {}
        w, h = int(w.get("width", 1366)), int(w.get("height", 768))
        # حرکت در چند گام کوچک (منحنی، نه پرش) + مکث‌های تصادفی بین گام‌ها
        for _ in range(random.randint(2, 4)):
            x1, y1 = random.randint(50, w - 50), random.randint(50, h - 50)
            steps = random.randint(4, 9)
            for s in range(1, steps + 1):
                await page.mouse.move(
                    x1 + random.randint(-14, 14), y1 + random.randint(-10, 10)
                )
                await asyncio.sleep(random.uniform(0.01, 0.06))
            await asyncio.sleep(random.uniform(0.15, 0.9))
        await page.mouse.wheel(0, random.randint(60, 240))
        await asyncio.sleep(random.uniform(0.2, 0.8))
        await page.mouse.wheel(0, -random.randint(20, 120))
        await asyncio.sleep(random.uniform(0.1, 0.5))
    except Exception as exc:
        log.warning("هشدار: mouse simulation ناموفق بود: %s", exc)


# ---------------------------------------------------------------------------
# Cookie watcher — ذخیرهٔ فوری هر Set-Cookie گوگل (debounce)
# ---------------------------------------------------------------------------

_COOKIE_WATCH_HOSTS = ("flow.google.com", "aisandbox-pa.googleapis.com", "accounts.google.com")


def _attach_cookie_watcher(acct: Account) -> None:
    """
    روی responseهای صفحه listener می‌گذارد: هر پاسخی که از دامنه‌های گوگل Set-Cookie
    داشته باشد (چرخشِ SID/HSID/__Secure-*) یک ذخیرهٔ debounceشدهٔ کوکی‌های زنده راند
    می‌کند تا نسخهٔ تازه همیشه روی دیسک باشد — حتی وسط تولید عکس یا قبل از کرش.
    پاسخهای 401/403 از فلو فقط لاگ می‌شوند (تشخیص اصلی با _session_ok است).
    ⚠️ resp.headers در Playwright «هدرهای فشردهٔ بدون Set-Cookie» است؛ برای کوکی باید
    await resp.all_headers() صدا زده شود (async) — listener sync است پس کار با
    create_task انجام می‌شود.
    """
    page = acct.page
    if page is None:
        return

    def _on_response(resp: PlaywrightResponse) -> None:
        try:
            url = (resp.url or "").lower()
            if "google" not in url:
                return
            if resp.status in (401, 403):
                parts = urllib.parse.urlsplit(url)
                if "/recaptcha/enterprise/pat" not in parts.path and parts.hostname in _COOKIE_WATCH_HOSTS:
                    log.warning("[%s] [COOKIE-WATCH] HTTP %d از %s", acct.id, resp.status, resp.url[:120])
                return
            task = acct._cookie_sync_task
            if task is not None and not task.done():
                return  # debounce از قبل زنده است
            loop = asyncio.get_running_loop()
            acct._cookie_sync_task = loop.create_task(
                _cookie_watcher_check(acct, resp)
            )
        except Exception:
            pass

    page.on("response", _on_response)


async def _cookie_watcher_check(acct: Account, resp: PlaywrightResponse) -> None:
    """Set-Cookie را async از all_headers می‌خواند؛ بود → debounce و ذخیره."""
    try:
        headers = await resp.all_headers()
    except Exception:
        return
    # all_headers کلیدها را ترکیب می‌کند؛ set-cookie اگر باشد چندتایی هم می‌شود
    if not any(k.lower() == "set-cookie" for k in headers):
        return
    try:
        await asyncio.sleep(COOKIE_SYNC_DEBOUNCE_S)
        await _save_live_cookies(acct)
        log.info("[%s] [COOKIE-WATCH] چرخش کوکی روی دیسک ذخیره شد.", acct.id)
    except Exception as exc:
        log.debug("[%s] [COOKIE-WATCH] ذخیرهٔ debounce ناموفق: %s", acct.id, exc)


# ---------------------------------------------------------------------------
# RotateCookies — خودِ سرویس «چرخانندهٔ» نشست گوگل می‌شود
# ---------------------------------------------------------------------------

async def _rotate_google_cookies(acct: Account) -> bool:
    """
    به accounts.google.com/RotateCookiesPage (origin=flow) می‌رود تا گوگل کوکی‌های
    SID/HSID/__Secure-* را بچرخاند، بعد به صفحهٔ پروژه برمی‌گردد و کوکی‌های تازه را
    ذخیره می‌کند. این همان مکانیزمی است که تبِ مرورگرِ واقعی هر ۱۰-۱۵ دقیقه انجام
    می‌دهد و باطل‌کردنِ کوکی‌های صادرشده ریشهٔ «منقضی‌شدن بعد از چند عکس» است.
    باید داخل acct.lock صدا زده شود. True = چرخش موفق.
    """
    if acct.page is None:
        return False
    if acct.page.is_closed() and not acct.crashed:
        return False

    async def _op() -> bool:
        async with _light_resources(acct):
            return await _rotate_once(acct)

    try:
        return await _with_page_recovery(acct, "[ROTATE-COOKIE]", _op)
    except _AccountUnavailable:
        raise
    except Exception as exc:
        log.warning("[%s] [ROTATE-COOKIE] ناموفق: %s", acct.id, exc)
        return False


async def _rotate_once(acct: Account) -> bool:
    page = acct.page
    await page.goto(ROTATE_COOKIES_URL, wait_until="domcontentloaded", timeout=30_000)
    await asyncio.sleep(random.uniform(0.8, 2.0))
    if "accounts.google.com/signin" in (page.url or "").lower():
        log.warning("[%s] [ROTATE-COOKIE] به صفحهٔ ورود redirect شد — نشست مرده است.", acct.id)
        return False
    await page.goto(_project_url(acct), wait_until="domcontentloaded", timeout=60_000)
    await asyncio.sleep(random.uniform(1.0, 2.5))
    if not _session_ok(page.url):
        log.warning("[%s] [ROTATE-COOKIE] بعد از چرخش نشست معتبر نیست: %s", acct.id, page.url)
        return False
    await _save_live_cookies(acct)
    # توکن‌های bootstrap (at/bl/sid) بعد از چرخش کوکی تازه شوند
    with suppress(Exception):
        await _refresh_boot_tokens(acct)
    log.info("[%s] [ROTATE-COOKIE] ✅ کوکی‌های گوگل چرخانده و ذخیره شدند.", acct.id)
    return True


# ---------------------------------------------------------------------------
# Bootstrap — extract at / bl / sid from live page
# ---------------------------------------------------------------------------

async def _refresh_boot_tokens(acct: Account) -> dict[str, str]:
    """
    SNlM0e (at), cfb2h (bl), FdrFJe (sid) را از محتوای زنده‌ی صفحه‌ی اکانت استخراج می‌کند.
    در پایان کوکی‌های تمدیدشده را هم ذخیره می‌کند.
    """
    page = acct.page
    if page is None or page.is_closed():
        raise RuntimeError("صفحه‌ی اکانت آماده نیست.")

    html = await page.content()

    m_at = re.search(r'"SNlM0e"\s*:\s*"([^"]+)"', html)
    m_bl = re.search(r'"cfb2h"\s*:\s*"([^"]+)"', html)
    m_sid = re.search(r'"FdrFJe"\s*:\s*"([^"]+)"', html)

    if not m_at:
        log.warning("[%s] [BOOT] SNlM0e پیدا نشد، در حال ریلود صفحه...", acct.id)
        await _goto_settled(page, _project_url(acct))
        await _simulate_human_activity(page)
        html = await page.content()
        m_at = re.search(r'"SNlM0e"\s*:\s*"([^"]+)"', html)
        m_bl = re.search(r'"cfb2h"\s*:\s*"([^"]+)"', html)
        m_sid = re.search(r'"FdrFJe"\s*:\s*"([^"]+)"', html)

    if not m_at:
        raise RuntimeError("توکن SNlM0e حتی بعد از ریلود هم پیدا نشد — کوکی‌ها نامعتبر هستند.")

    boot = {
        "at": m_at.group(1),
        "bl": m_bl.group(1) if m_bl else BL_FALLBACK,
        "sid": m_sid.group(1) if m_sid else "",
    }
    acct.boot_cache = boot
    log.info("[%s] [BOOT] توکن‌های bootstrap استخراج شدند (bl=%s)", acct.id, boot["bl"])
    await _save_live_cookies(acct)
    return boot


# ---------------------------------------------------------------------------
# Project rotation
# ---------------------------------------------------------------------------

_BTN_SNAP_JS = """() => [...document.querySelectorAll('button,[role=button],a,[aria-label]')].slice(0, 40).map(e =>
  [e.tagName.toLowerCase(), (e.getAttribute('role') || ''), (e.getAttribute('aria-label') || '').slice(0, 30),
   (e.innerText || '').replace(/\\s+/g, ' ').trim().slice(0, 24)].join('|'))"""


async def _buttons_snapshot(page: Page) -> str:
    """لیست کوتاه دکمه‌های صفحه (tag|role|aria-label|text) برای ساختنِ selector درست از روی پیوی."""
    try:
        items = await asyncio.wait_for(page.evaluate(_BTN_SNAP_JS), timeout=4)
        return f"url={page.url[:70]} buttons={items}"
    except Exception as exc:  # noqa: BLE001
        return f"snapshot failed: {exc}"


async def _rotate_project(acct: Account, reason: str) -> str:
    """
    پروژه‌ی جدید برای همین اکانت می‌سازد، project_id را عوض می‌کند، bootstrap را از نو
    می‌گیرد و شمارنده را صفر می‌کند. باید داخل acct.lock صدا زده شود.
    ۱) کلیک روی «+» همین صفحه (سریع)؛ اگر URL عوض نشد
    ۲) رفتن به صفحه‌ی خانه و کلیک دکمه‌ی ساخت پروژه.
    در صورت شکست، به پروژه‌ی قبلی (اگر بود) برمی‌گردد و RuntimeError می‌دهد.
    """
    page = acct.page
    if page is None or page.is_closed():
        raise RuntimeError("صفحه‌ی اکانت آماده نیست.")

    old_id = acct.project_id
    log.info("[%s] [ROTATE] %s — ساخت پروژه‌ی جدید (قبلی: %s)", acct.id, reason, old_id)

    def _is_new_project(url: str) -> bool:
        m = PROJECT_ID_RE.search(url)
        return bool(m) and m.group(1) != old_id

    plus_css = (
        'header button:has-text("+"), button:has-text("+"), '
        '[aria-label*="new project" i], [aria-label*="create project" i]'
    )

    try:
        created = False
        try:
            quick = page.locator(NEW_PROJECT_SELECTOR or plus_css).first
            await quick.click(timeout=3_000)
            await page.wait_for_url(_is_new_project, timeout=8_000)
            created = True
        except Exception as exc:
            log.info("[%s] [ROTATE] کلیک سریع به پروژه‌ی جدید نرسید (%s)؛ مسیر صفحه‌ی خانه", acct.id, exc)

        if not created:
            await _goto_settled(page, FLOW_ORIGIN, timeout=60_000)
            if not _session_ok(page.url):
                raise _AuthError(f"نشست منقضی: {page.url}")
            await _simulate_human_activity(page)
            if NEW_PROJECT_SELECTOR:
                btn = page.locator(NEW_PROJECT_SELECTOR)
            else:
                _np = re.compile(r"(new|create|start)\s+(a\s+)?(new\s+)?project", re.I)
                btn = (
                    page.get_by_role("button", name=_np)
                    .or_(page.get_by_role("link", name=_np))
                    .or_(page.get_by_text(_np))
                    .or_(page.locator(plus_css))
                )
            await btn.first.click(timeout=10_000)
            await page.wait_for_url(_is_new_project, timeout=ROTATE_TIMEOUT_MS)

        with suppress(PlaywrightTimeout):
            await page.wait_for_load_state("networkidle", timeout=15_000)
        found = PROJECT_ID_RE.search(page.url)
        if not found:
            raise RuntimeError(f"project_id در URL نیست: {page.url}")
        new_id = found.group(1)

        acct.project_id = new_id
        acct.image_count = 0
        acct.boot_cache = {}
        _save_project_id(acct)
        await _refresh_boot_tokens(acct)
        log.info("[%s] [ROTATE] پروژه‌ی جدید فعال شد: %s", acct.id, new_id)
        return new_id
    except _AccountUnavailable:
        acct.project_id = old_id
        raise
    except Exception as exc:
        _snap = await _buttons_snapshot(page)
        log.error("[%s] [ROTATE] شکست: %s — بازگشت به پروژه‌ی %s | %s", acct.id, str(exc)[:160], old_id, _snap[:700])
        acct.project_id = old_id
        if old_id:
            with suppress(Exception):
                await _goto_settled(page, _project_url(acct, old_id), timeout=60_000)
        raise RuntimeError(f"rotate ناموفق: {str(exc)[:160]} | {_snap[:700]}") from exc


# ---------------------------------------------------------------------------
# Session open / keepalive / lifecycle
# ---------------------------------------------------------------------------

_NOTIFY_WARNED = False


def _notify_telegram_sync(text: str) -> bool:
    """پیام را مستقیم به ادمین در تلگرام می‌فرستد (اختیاری؛ با env). ربات اصلی هم از /health خبر می‌گیرد."""
    token = ""
    for name in ("FLOW_NOTIFY_BOT_TOKEN", "BOT_TOKEN", "TOKEN", "ARCHIVE_BOT_TOKEN"):
        token = os.environ.get(name, "").strip()
        if token:
            break
    chat = (os.environ.get("FLOW_NOTIFY_CHAT_ID", "") or os.environ.get("ADMIN_ID", "")).strip()
    if not token or not chat:
        global _NOTIFY_WARNED
        if not _NOTIFY_WARNED:
            _NOTIFY_WARNED = True
            log.warning("[NOTIFY] ارسال مستقیم به تلگرام خاموش است: BOT_TOKEN(یا FLOW_NOTIFY_BOT_TOKEN) و ADMIN_ID(یا FLOW_NOTIFY_CHAT_ID) روی خودِ سرویس ست نیست. "
                        "(توکن ربات فقط در پروسهٔ ربات بود؟) خروجی کاوش در /debug/info → count_probe و recent_logs می‌آید.")
        return False
    try:
        import urllib.request
        body = urllib.parse.urlencode({"chat_id": chat, "text": text[:3900], "disable_web_page_preview": "true"}).encode()
        req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=body, method="POST")
        with urllib.request.urlopen(req, timeout=15) as resp:
            return 200 <= resp.status < 300
    except Exception as exc:  # noqa: BLE001
        log.warning("[COOKIE-ALERT] ارسال به تلگرام ناموفق: %s", type(exc).__name__)
        return False


async def _alert_cookies_expired(acct: Account, force: bool = False) -> None:
    now = time.time()
    last = _ALERT_LAST.get(acct.spec.stem, 0.0)
    if not force and last and now - last < COOKIE_ALERT_REPEAT_S:
        return
    _ALERT_LAST[acct.spec.stem] = now
    others = sum(1 for a in state.accounts if a is not acct and not a.needs_cookies)
    tail = ("هنوز %d اکانت دیگه کار می‌کنه." % others) if others else "⛔️ ساخت و ادیت عکس تا گذاشتنِ کوکی جدید کار نمی‌کنه."
    text = (
        f"🍪⚠️ کوکی‌های اکانت «{acct.spec.stem}» منقضی شد.\n"
        "کوکی‌های قدیمی از حافظهٔ سرویس پاک شدن.\n\n"
        "👉 کوکی جدید رو از مرورگر export کن و جای cookies.json (یا COOKIES_JSON) بذار، بعد دیپلوی/ری‌استارت کن. "
        "کوکی‌ای که با قبلی یکسان باشه رد می‌شه.\n\n" + tail
    )
    await asyncio.get_running_loop().run_in_executor(None, _notify_telegram_sync, text)


async def _declare_cookies_expired(acct: Account, url: str) -> None:
    """کوکی‌های اکانت را «مرده» اعلام می‌کند: پاک‌کردن از حافظه/دیسک/دیتابیس + ثبت هش + اطلاع به ادمین."""
    spec = acct.spec
    log.error("[%s] ❌ کوکی‌ها منقضی شده‌اند (url=%s). کوکی‌های قدیمی پاک می‌شوند؛ کوکی جدید لازم است.", acct.id, url)
    acct.needs_cookies = True          # از این لحظه _save_live_cookies هیچ چیزی نمی‌نویسد
    acct.cookies_expired_at = time.time()
    acct.cookie_sig = ""
    acct.boot_cache = {}
    # ۱) حافظه
    if acct.context is not None:
        with suppress(Exception):
            await acct.context.clear_cookies()
    # ۲) هشِ منابعِ فعلی ⇒ با ری‌استارت دوباره بارگذاری نشوند
    shas = _current_source_shas(spec) | _dead_shas(spec)
    try:
        dp = _dead_path(spec)
        os.makedirs(os.path.dirname(dp), mode=0o700, exist_ok=True)
        tmp = dp + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"shas": sorted(shas), "at": int(time.time())}, f)
        os.replace(tmp, dp)
        _kv_push_file(dp)
    except OSError as exc:
        log.warning("[%s] نوشتن %s.dead ناموفق: %s", acct.id, spec.stem, exc)
    # ۳) فایل live (دیسک + دیتابیس)
    with suppress(OSError):
        if os.path.isfile(spec.live_path):
            os.unlink(spec.live_path)
    await _kv_delete_key(os.path.basename(spec.live_path))
    # ۴) اطلاع به ادمین (در پس‌زمینه)
    asyncio.get_running_loop().create_task(_alert_cookies_expired(acct, force=True))


async def _note_session_dead(acct: Account, url: str) -> None:
    """هر بار که صفحه به ورود ریدایرکت شد صدا زده می‌شود؛ بعد از COOKIE_DEAD_STRIKES بار پشت‌سرهم، انقضا قطعی است."""
    acct.dead_strikes += 1
    if acct.dead_strikes < COOKIE_DEAD_STRIKES:
        log.warning("[%s] نشست به صفحهٔ ورود رفت (%d/%d) — یک بار دیگر چک می‌شود.", acct.id, acct.dead_strikes, COOKIE_DEAD_STRIKES)
        return
    await _declare_cookies_expired(acct, url)
    with suppress(Exception):
        await _teardown_account(acct)
    raise _CookiesExpired(f"کوکی‌های {acct.spec.stem} منقضی شدند. URL: {url}")


async def _open_session(acct: Account) -> None:
    """
    صفحه را به پروژه‌ی اکانت می‌برد، اعتبار نشست را چک می‌کند، در صورت نبودن پروژه
    یکی می‌سازد و bootstrap/کوکی‌ها را تازه می‌کند. داخل acct.lock صدا زده شود.
    """
    page = acct.page
    if page is None or page.is_closed():
        raise _AccountDown("صفحه بسته است.")

    await _goto_settled(page, _project_url(acct))
    if acct.project_id:
        await page.wait_for_timeout(PROJECT_SETTLE_MS)
    if not _session_ok(page.url):
        await _note_session_dead(acct, page.url)        # بعد از چند بار پشت‌سرهم: _CookiesExpired
        raise _AuthError(f"نشست منقضی شده. URL: {page.url}")
    acct.dead_strikes = 0

    if acct.project_id and acct.project_id not in page.url:
        log.warning("[%s] پروژه‌ی %s وجود ندارد (ریدایرکت به %s)", acct.id, acct.project_id, page.url)
        acct.project_id = None

    if acct.project_id is None:
        await _rotate_project(acct, "ساخت پروژه‌ی اولیه")
    else:
        await _simulate_human_activity(page)
        try:
            await _refresh_boot_tokens(acct)
        except RuntimeError as exc:
            raise _AuthError(str(exc)) from exc


def _load_fingerprint(acct: Account) -> dict[str, Any]:
    """
    اثر انگشت ثابتِ هر اکانت (UA / viewport / locale / TZ / موبایل‌بودن) را می‌خواند یا
    اولین‌بار می‌سازد و در {stem}.fp.json ذخیره می‌کند تا تا ابد ثابت بماند.
    اولویت: فایل fp.json (باقی‌مانده از اجرای قبل) → FLOW_USER_AGENT → UA پیش‌فرض دسکتاپ.
    """
    fp: dict[str, Any] = {}
    try:
        with open(acct.fp_path, encoding="utf-8") as f:
            fp = json.load(f)
        if isinstance(fp, dict) and fp.get("ua"):
            if FLOW_USER_AGENT and fp["ua"] != FLOW_USER_AGENT:
                # FLOW_USER_AGENT عوض شده (مثلاً به UA آیفون) → فینگرپرینت قدیمی دور ریخته و دوباره ساخته می‌شود
                log.warning("[%s] [FP] FLOW_USER_AGENT با fp.json فرق دارد؛ فینگرپرینت دوباره ساخته می‌شود.", acct.id)
                fp = {}
            else:
                log.info("[%s] [FP] فینگرپرینت ثابت از %s (ua=%.60s)", acct.id, os.path.basename(acct.fp_path), fp["ua"])
                return fp
    except (OSError, ValueError):
        pass

    ua = FLOW_USER_AGENT or _DEFAULT_UA
    mobile = _ua_is_mobile(ua)
    if mobile:
        # UA موبایل (مثل کپچر iPhone) ⇒ context موبایل: تاچ + viewport گوشی
        viewport = {"width": 390, "height": 844} if "iPhone" in ua else {"width": 412, "height": 915}
    else:
        # رزولوشن رایج دسکتاپ با کمی jitter ثابت (یک‌بار انتخاب می‌شود و ذخیره می‌ماند)
        w = random.choice([1366, 1440, 1536, 1600])
        h = random.choice([768, 900, 864, 1080])
        viewport = {"width": w, "height": h}
    fp = {
        "ua": ua,
        "viewport": viewport,
        "mobile": mobile,
        "locale": "en-US",
        "timezone": "America/New_York",
    }
    try:
        os.makedirs(LIVE_DIR, mode=0o700, exist_ok=True)
        tmp = acct.fp_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(fp, f, ensure_ascii=False, indent=2)
        os.replace(tmp, acct.fp_path)
        _kv_push_file(acct.fp_path)
        log.info("[%s] [FP] فینگرپرینت جدید ذخیره شد (ua=%.60s mobile=%s)", acct.id, ua, mobile)
    except OSError as exc:
        log.warning("[%s] [FP] ذخیرهٔ فینگرپرینت ناموفق (حافظه‌ای استفاده می‌شود): %s", acct.id, exc)
    return fp


async def _new_context(browser: Browser, fp: dict[str, Any]) -> BrowserContext:
    ua = str(fp.get("ua") or _DEFAULT_UA)
    mobile = bool(fp.get("mobile"))
    locale = str(fp.get("locale") or "en-US")
    languages = [locale, "en"] if locale != "en" else ["en-US", "en"]
    context = await browser.new_context(
        user_agent=ua,
        viewport=fp.get("viewport") or {"width": 1366, "height": 768},
        locale=locale,
        timezone_id=str(fp.get("timezone") or "America/New_York"),
        java_script_enabled=True,
        is_mobile=mobile,
        has_touch=mobile,
        device_scale_factor=3 if mobile else 1,
        extra_http_headers={
            "Accept-Language": ", ".join(f"{l};q={0.9 - i * 0.1:.1f}" for i, l in enumerate(languages)),
            "Accept-Encoding": "gzip, deflate, br",
        },
    )
    if mobile:
        log.warning(
            "[FP] UA موبایل با موتور Chromium اجرا می‌شود — اگر کوکی‌ها از Safari/iPhone آمده‌اند، "
            "برای ماندگاری بیشتر کوکی را از Chrome صادر کن (UA هم‌خوان با موتور)."
        )
    return context


async def _teardown_account(acct: Account) -> None:
    task = acct._cookie_sync_task
    if task is not None and not task.done():
        task.cancel()
    acct._cookie_sync_task = None
    if acct.page is not None and not acct.page.is_closed():
        with suppress(Exception):
            await _save_live_cookies(acct, force=True)   # آخرین کوکی سالم قبل از بسته‌شدن
        with suppress(Exception):
            await acct.page.close()
    acct.page = None
    if acct.context is not None:
        with suppress(Exception):
            await acct.context.close()
    acct.context = None


async def _new_account_page(acct: Account) -> None:
    """page تازه روی context فعلی + listenerها + stealth."""
    page = await acct.context.new_page()
    acct.page = page
    acct.crashed = False
    acct.needs_full_reload = False

    def _mark_crashed(*_: Any) -> None:
        if acct.page is page:
            acct.crashed = True

    page.on("crash", _mark_crashed)
    _attach_debug_listeners(acct)
    _attach_cookie_watcher(acct)
    if not STEALTH_ON:
        log.warning(
            "[%s] FLOW_STEALTH=0 → هیچ stealth/init-scriptی اعمال نمی‌شود (حالت عیب‌یابی). "
            "⚠️ reCAPTCHA Enterprise روی Flow ممکن است در این حالت امتیاز پایین بدهد و ایجنت «Something went wrong» برگرداند؛ "
            "اگر برای عیب‌یابیِ صفحهٔ سیاه نیست، متغیر FLOW_STEALTH را حذف کن.", acct.id)
    else:
        # فقط init-script داخلی (_stealth_js_for)؛ کتابخانهٔ playwright-stealth کاملاً حذف شده چون
        # ReferenceErrorهای utils/opts/generateMagicArray اپ Angular را می‌کشت (صفحهٔ سیاه).
        # init-script روی page ثبت می‌شود و با هر goto/reload دوباره اجرا می‌شود؛ قبل از اولین ناوبری.
        await acct.page.add_init_script(
            _stealth_js_for(str(acct.fingerprint.get("ua", _DEFAULT_UA)),
                            [str(acct.fingerprint.get("locale", "en-US")), "en"])
        )


_BROWSER_LOCK = asyncio.Lock()   # دو اکانت هم‌زمان مرورگر را دوباره لانچ نکنند
_SUBMITTED: set[str] = set()     # درخواستِ تولید ارسال شده → بعد از کرش دوباره ارسال نشود (سهمیه)


def _is_crash(exc: BaseException, acct: Account) -> bool:
    if acct.crashed:
        return True
    seen: set[int] = set()
    cur: Optional[BaseException] = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        msg = str(cur).lower()
        if (type(cur).__name__ == "TargetClosedError" or "page crashed" in msg
                or "target crashed" in msg or "has been closed" in msg):
            return True
        cur = cur.__cause__ or cur.__context__
    return False


async def _recover_account_page(acct: Account) -> bool:
    """صفحهٔ مرده را می‌بندد و page تازه می‌سازد؛ اگر context/browser هم مرده بود، اکانت را از نو راه می‌اندازد.
    داخل acct.lock صدا زده شود."""
    log.warning("[%s] [RECOVER] صفحه کرش کرده/بسته شده؛ ساخت page تازه...", acct.id)
    for task in (acct.late_task, acct._cookie_sync_task):
        if task is not None and not task.done():
            task.cancel()
    acct.late_task = acct._cookie_sync_task = None
    old, acct.page = acct.page, None
    if old is not None:
        try:
            await asyncio.wait_for(old.close(), timeout=10)
        except Exception as exc:  # noqa: BLE001
            log.debug("[%s] [RECOVER] بستن صفحهٔ مرده ناموفق: %s", acct.id, exc)
    try:
        if acct.context is None:
            raise RuntimeError("context موجود نیست")
        await asyncio.wait_for(_new_account_page(acct), timeout=30)
        log.info("[%s] [RECOVER] ✅ ریکاوری موفق (new_page).", acct.id)
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] [RECOVER] new_page ناموفق (%s)؛ راه‌اندازی مجدد اکانت", acct.id, str(exc)[:160])
    try:
        async with _BROWSER_LOCK:
            if state.browser is None or not state.browser.is_connected():
                state.browser = await _launch_browser()
        await _teardown_account(acct)
        await _init_account(acct, state.browser)
        log.info("[%s] [RECOVER] ✅ ریکاوری موفق (context تازه).", acct.id)
        return True
    except _AccountUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        log.error("[%s] [RECOVER] ناموفق: %s", acct.id, str(exc)[:200])
        return False


async def _with_page_recovery(acct: Account, what: str, op: Any) -> Any:
    """op را اجرا می‌کند؛ با کرش صفحه، ریکاوری و فقط یک بار تکرار روی page تازه."""
    try:
        result = await op()
        if not acct.crashed:
            return result
        cause: Exception = RuntimeError("Page crashed")
    except Exception as exc:
        if not _is_crash(exc, acct):
            raise
        cause = exc
    log.warning("[%s] %s Page crashed: %s", acct.id, what, str(cause)[:160])
    if not await _recover_account_page(acct):
        raise _AccountDown(f"{what} page recovery failed: {cause}") from cause
    result = await op()
    log.info("[%s] %s ✅ بعد از ریکاوری موفق شد.", acct.id, what)
    return result


@asynccontextmanager
async def _light_resources(acct: Account) -> AsyncIterator[None]:
    """برای ناوبریِ پس‌زمینه: image/media/font بارگذاری نمی‌شود."""
    page = acct.page
    if page is None or (acct.late_task is not None and not acct.late_task.done()):
        yield   # تولیدِ دیرهنگام هنوز عکس را از DOM می‌خواند
        return

    async def _block(route: Any) -> None:
        if route.request.resource_type in ("image", "media", "font"):
            await route.abort()
        else:
            await route.continue_()

    await page.route("**/*", _block)
    acct.needs_full_reload = True
    try:
        yield
    finally:
        with suppress(Exception):
            await page.unroute("**/*", _block)


async def _init_account(acct: Account, browser: Browser) -> None:
    """context + کوکی + page + باز کردن نشست. داخل acct.lock یا قبل از شروع تسک‌ها."""
    cookies_raw = _load_account_cookies(acct.spec, acct.id)
    acct.fingerprint = _load_fingerprint(acct)
    acct.context = await _new_context(browser, acct.fingerprint)
    ok, _fail = await inject_cookies(acct.context, cookies_raw, acct.id)
    if ok == 0:
        raise _AuthError("هیچ کوکی‌ای با موفقیت تزریق نشد.")
    acct.needs_cookies = False   # کوکیِ تازه پذیرفته شد؛ اگر باز هم مرده باشد دوباره اعلام می‌شود

    acct.project_id = _resolve_initial_project(acct)
    await _new_account_page(acct)
    log.info("[%s] باز کردن صفحه: %s", acct.id, _project_url(acct))
    await _open_session(acct)
    with suppress(Exception):
        await _ensure_image_count(acct.page, acct.id)   # یک‌بار موقع بالاآمدن: روی عدد ثابت
    # چرخش فعال کوکی عمداً در بوت انجام نمی‌شود؛ _keepalive_loop آن را بعداً انجام می‌دهد.
    acct.enable()
    acct.needs_cookies = False
    acct.dead_strikes = 0
    log.info("[%s] ✅ آماده (project=%s)", acct.id, acct.project_id)


DEBUG_KEY = os.environ.get("FLOW_DEBUG_KEY", "").strip()   # خالی = /debug/page فقط از loopback
_PAGE_EVENTS: dict[str, list[str]] = {}


def _attach_debug_listeners(acct: Account) -> None:
    """آخرین pageerror / console.error / requestfailed هر اکانت (سقف 30) برای /debug/page."""
    buf = _PAGE_EVENTS.setdefault(acct.id, [])

    def _push(msg: str) -> None:
        buf.append(msg[:240])
        del buf[:-30]

    page = acct.page
    if page is None:
        return
    page.on("pageerror", lambda e: _push(f"pageerror: {e}"))
    page.on("console", lambda m: _push(f"console.{m.type}: {m.text}") if m.type in ("error", "warning") else None)
    page.on("requestfailed", lambda r: _push(f"reqfailed: {r.url[:120]} {r.failure}"))
    page.on("crash", lambda *_: _push("PAGE CRASH: renderer crashed (احتمالاً کمبود RAM)"))
    page.on("response", lambda r: _push(f"http {r.status}: {r.url[:140]}") if r.status >= 400 and "google-analytics" not in r.url else None)


async def _startup_account(acct: Account, browser: Browser) -> None:
    acct.restore_cooldown()          # اگر قبل از ری‌استارت به سقف خورده بود، هنوز کنار بماند
    try:
        async with acct.lock:
            await _init_account(acct, browser)
    except _AccountUnavailable as exc:
        acct.disable(exc.reason, exc.cooldown_s, str(exc))
    except Exception as exc:
        acct.disable("init", AUTH_COOLDOWN_S, f"راه‌اندازی ناموفق: {exc}")


async def _keepalive_once(acct: Account) -> None:
    if acct.crashed and acct.context is not None:
        if not await _recover_account_page(acct):
            raise _AccountDown("ریکاوری صفحهٔ کرش‌شده ناموفق بود.")
    if acct.context is None or acct.page is None or acct.page.is_closed():
        if state.browser is None:
            raise _AccountDown("browser موجود نیست.")
        await _teardown_account(acct)
        await _init_account(acct, state.browser)   # ریکاوری کامل
        return
    acct.keepalive_tick += 1
    # هر تیکِ سوم: چرخشِ فعالِ کوکی از طریق RotateCookiesPage (خودِ سرویس مالکِ نشست
    # می‌ماند و کوکی‌های صادرشدهٔ قبلی با چرخشِ مرورگرِ دیگری باطل نمی‌شوند).
    if ROTATE_COOKIES_ON and acct.keepalive_tick % 3 == 0:
        if await _rotate_google_cookies(acct):
            if acct.disabled_reason in ("auth", "page", "init"):
                acct.enable()
            return
        # چرخش نشد → همان مسیر ریلود کلاسیک
    log.info("[%s] [KEEPALIVE] ریلود نشست برای تمدید کوکی‌ها...", acct.id)
    async def _reload() -> None:
        async with _light_resources(acct):
            await _open_session(acct)

    await _with_page_recovery(acct, "[KEEPALIVE]", _reload)   # goto + چک نشست + bootstrap + ذخیره‌ی کوکی
    if acct.disabled_reason in ("auth", "page", "init"):
        acct.enable()                                # نشست سالم است؛ سهمیه فقط با گذر زمان آزاد می‌شود


async def _keepalive_loop(acct: Account, first_delay: float) -> None:
    """
    هر KEEPALIVE_INTERVAL_S ثانیه (با jitter گستردهٔ ۰.۷۵ تا ۱.۳۵ — تایمینگِ کاملاً
    منظم خودش سیگنال bot است) صفحه‌ی اکانت را ناوبری/چرخش می‌کند تا گوگل کوکی‌ها را
    rotate کند، سپس کوکی‌ها را در فایل live همین اکانت ذخیره می‌کند. اکانت‌های غیرفعال
    (نشست پریده/صفحه‌ی بسته) هم اینجا ریکاوری می‌شوند.
    """
    await asyncio.sleep(first_delay)
    while True:
        if acct.needs_cookies:
            await _alert_cookies_expired(acct)        # حداکثر هر COOKIE_ALERT_REPEAT_S یک بار
        # try-lock با ۵ ثانیه مهلت: اگر اکانت مشغولِ تولید/درخواست است، این دورِ
        # keepalive رد می‌شود (رِند اکنون) تا تولیدِ کاربر تا ۶۰ ثانیه پشتِ ریلود قفل نخورد.
        got = False
        try:
            await asyncio.wait_for(acct.lock.acquire(), timeout=5.0)
            got = True
        except asyncio.TimeoutError:
            log.info("[%s] [KEEPALIVE] اکانت مشغول است؛ این دور رد شد.", acct.id)
        if got:
            try:
                await _keepalive_once(acct)
            except asyncio.CancelledError:
                raise
            except _AccountUnavailable as exc:
                acct.disable(exc.reason, exc.cooldown_s, f"[KEEPALIVE] {exc}")
            except Exception as exc:
                log.warning("[%s] [KEEPALIVE] خطا: %s", acct.id, exc)
            finally:
                acct.lock.release()
        if acct.disabled_reason in ("init", "page"):
            await asyncio.sleep(random.uniform(90.0, 150.0))   # هنوز بالا نیامده: تلاش مجدد سریع‌تر
        else:
            await asyncio.sleep(KEEPALIVE_INTERVAL_S * random.uniform(0.75, 1.35))


async def _cookie_harvest_loop(acct: Account, first_delay: float) -> None:
    """
    هر COOKIE_SYNC_INTERVAL_S ثانیه (پیش‌فرض ۳۰، با jitter ±۱۵٪) کوکی‌های زندهٔ
    همین صفحه را از context می‌خواند و اگر تغییر کرده باشد فوراً در فایل live
    ذخیره می‌کند. هیچ ناوبری/درخواستی به گوگل زده نمی‌شود (خواندنِ محلی jar) —
    چرخشِ واقعیِ کوکی کارِ keepalive و RotateCookies است؛ این حلقه فقط تضمین
    می‌کند هیچ نسخهٔ تازه‌ای حتی ۳۰ ثانیه هم روی دیسک نباشد و از دست نرود.
    """
    await asyncio.sleep(first_delay)
    while True:
        try:
            page = acct.page
            if page is not None and not page.is_closed() and _session_ok(page.url):
                await _save_live_cookies(acct)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        await asyncio.sleep(COOKIE_SYNC_INTERVAL_S * random.uniform(0.85, 1.15))


# ---------------------------------------------------------------------------
# JS: execute batchexecute RPC inside the browser with window.fetch()
# ---------------------------------------------------------------------------

def _build_rpc_payload_js(
    pid: str,
    prompt: str,
    seed: int,
    aspect_val: int,
    recaptcha_token: str,
    boot: dict[str, str],
) -> str:
    """
    یک قطعه JavaScript برمی‌گرداند که:
      1. پی‌لود ogiZ0b را می‌سازد
      2. با window.fetch() (کاملاً داخل مرورگر) ارسال می‌کند
      3. متن پاسخ خام را برمی‌گرداند
    """
    u1 = str(uuid.uuid4()).upper()
    u2 = str(uuid.uuid4()).upper()
    u3 = str(uuid.uuid4()).upper()

    recaptcha_part = [recaptcha_token, 1]

    inner = [
        None,
        [
            [
                None, None, None, seed, aspect_val, MODEL_KEY, None,
                [None, 22, None, None, None, pid, None, None, None, None, recaptcha_part],
                [[[prompt]]],
                None, None, None, u1, u2, 4,
            ]
        ],
        1,
        [None, 22, None, None, None, pid, None, None, None, None, recaptcha_part],
        [u3],
    ]

    inner_json = json.dumps(inner, separators=(",", ":"), ensure_ascii=False)

    envelope = [[[RPC_ID, inner_json, None, "generic"]]]
    freq = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False)

    req_id = str(random.randint(1000000, 9999999))
    params = {
        "rpcids": RPC_ID,
        "source-path": f"/project/{pid}",
        "bl": boot["bl"],
        "hl": "en",
        "_reqid": req_id,
        "rt": "c",
    }
    if boot.get("sid"):
        params["f.sid"] = boot["sid"]

    query = urllib.parse.urlencode(params)
    batch_url = f"{FLOW_ORIGIN}{BATCH_PATH}?{query}"

    body_str = urllib.parse.urlencode({"f.req": freq, "at": boot["at"]}) + "&"

    js = f"""
async () => {{
    const url = {json.dumps(batch_url)};
    const body = {json.dumps(body_str)};

    const resp = await fetch(url, {{
        method: "POST",
        headers: {{
            "Content-Type": "application/x-www-form-urlencoded;charset=utf-8",
            "X-Same-Domain": "1",
            "X-Goog-AuthUser": "0",
        }},
        credentials: "include",
        body: body,
    }});

    if (!resp.ok) {{
        throw new Error("HTTP_" + resp.status);
    }}

    return await resp.text();
}}
"""
    return js


# ---------------------------------------------------------------------------
# Extract image URL from batchexecute response text
# ---------------------------------------------------------------------------

_ESC_U_RE = re.compile(r"\\+u([0-9a-fA-F]{4})")
_ESC_SLASH_RE = re.compile(r"\\+/")


def _unescape_flow_json(text: str) -> str:
    t = _ESC_U_RE.sub(lambda m: chr(int(m.group(1), 16)), text)
    t = _ESC_SLASH_RE.sub("/", t)
    return t.replace("\\=", "=").replace("\\&", "&")


def _extract_image_urls(text: str, exclude_ids: tuple[str, ...] = ()) -> list[str]:
    """همه‌ی URLهای تصویر یکتا به ترتیب ظاهر شدن؛ URLهای مربوط به exclude_ids (عکس‌های مرجع) حذف می‌شوند."""
    cleaned = _unescape_flow_json(text)
    patterns = [
        re.compile(r'https://flow-content\.google/image/[^\s"\'\\\)\]<>]+'),
        re.compile(r'https://flow\.google\.com/asb/[A-Za-z0-9_-]+'),
        re.compile(r'https://[a-zA-Z0-9_\-\.]+\.googleusercontent\.com/[^\s"\'\\\)\]<>]+'),
    ]
    out: list[str] = []
    for p in patterns:
        for m in p.finditer(cleaned):
            u = m.group(0).rstrip(",;)]}\\")
            if "/a/" in u or "/ogw/" in u:
                continue
            if any(rid in u for rid in exclude_ids):
                continue
            if u not in out:
                out.append(u)
    return out


def _extract_image_url(text: str, exclude_ids: tuple[str, ...] = ()) -> Optional[str]:
    urls = _extract_image_urls(text, exclude_ids)
    return urls[0] if urls else None


# ---------------------------------------------------------------------------
# Request model
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# تعداد عکس در هر درخواست (شمارندهٔ x1..x4 فلو)
# ---------------------------------------------------------------------------

IMAGE_COUNT = max(1, min(4, int(os.environ.get("FLOW_IMAGE_COUNT", "1") or "1")))


class GenerateRequest(BaseModel):
    prompt: str
    aspect_ratio: int = Field(default=1, ge=1, le=5)
    aspect: Optional[str] = None      # "auto" | "16:9" | ... (اولویت بر aspect_ratio)
    seed: Optional[int] = None


class EditRequest(BaseModel):
    """بدنه‌ی /edit — دقیقاً همان payloadی که google_flow.py می‌فرستد."""
    prompt: str
    image_b64: str
    mime: str = "image/jpeg"
    filename: str = "IMG_0001.jpeg"
    extra_images_b64: list[str] = Field(default_factory=list)
    aspect_ratio: int = Field(default=1, ge=1, le=5)
    aspect: Optional[str] = None      # "auto" = هم‌اندازهٔ عکس ورودی (نزدیک‌ترین نسبت شناخته‌شده)
    seed: Optional[int] = None
    count: int = Field(default=1, ge=1, le=4)
    thinking_level: str = "high"


# ---------------------------------------------------------------------------
# گزارش مرحله‌های واقعیِ کار (برای نوار پیشرفتِ ربات)
#   هر pipeline با _jstep(key, label) اعلام می‌کند «الان کجاست»؛ ربات از GET /generate_async/{job_id}
#   فهرست کاملِ مرحله‌ها (با مدت‌زمان هر مرحله) را می‌گیرد و نشان می‌دهد. خارج از job (مثلاً /generate قدیمی) بی‌اثر است.
#   کلیدها: queue, failover, session, rotate, page, settings, upload, captcha, submit, model, result, fetch
# ---------------------------------------------------------------------------
_JOB_CTX: "ContextVar[Optional[dict[str, Any]]]" = ContextVar("flow_job_ctx", default=None)
_JSTEPS_MAX = 40


def _jstep(key: str, label: str, detail: str = "") -> None:
    job = _JOB_CTX.get()
    if job is None:
        return
    now = time.monotonic()
    steps = job.setdefault("steps", [])
    if steps and steps[-1]["t1"] is None:
        steps[-1]["t1"] = now
    if len(steps) >= _JSTEPS_MAX:
        return
    steps.append({"key": key, "label": label, "detail": detail, "t0": now, "t1": None})


def _jdetail(detail: str) -> None:
    job = _JOB_CTX.get()
    if job is None:
        return
    steps = job.get("steps") or []
    if steps and steps[-1]["t1"] is None:
        steps[-1]["detail"] = detail


def _jsteps_view(job: dict[str, Any]) -> list[dict[str, Any]]:
    now = time.monotonic()
    return [
        {"key": s["key"], "label": s["label"], "detail": s.get("detail") or "",
         "secs": round((s["t1"] or now) - s["t0"], 1), "done": s["t1"] is not None}
        for s in (job.get("steps") or [])
    ]


# ---------------------------------------------------------------------------
# Pipeline (single attempt on one account)
# ---------------------------------------------------------------------------

async def _run_pipeline_rpc(acct: Account, req: GenerateRequest) -> dict[str, Any]:
    """Legacy: window.fetch + reCAPTCHA. FLOW_GEN_MODE=rpc. داخل acct.lock صدا زده شود."""
    page = acct.page
    if page is None or page.is_closed() or acct.project_id is None:
        raise _AccountDown("صفحه یا پروژه‌ی اکانت آماده نیست.")

    # ── 2. فعالیت انسانی ─────────────────────────────────────────────
    await _simulate_human_activity(page)

    # ── 3. reCAPTCHA token ────────────────────────────────────────────
    recaptcha_js = f"""
    async () => {{
        if (!window.grecaptcha || !window.grecaptcha.enterprise) {{
            throw new Error("grecaptcha not loaded");
        }}
        return await window.grecaptcha.enterprise.execute(
            '{SITE_KEY}',
            {{ action: '{RECAPTCHA_ACTION}' }}
        );
    }}
    """
    try:
        token = await asyncio.wait_for(
            page.evaluate(recaptcha_js),
            timeout=JS_TIMEOUT_MS / 1000,
        )
    except asyncio.TimeoutError:
        raise HTTPException(
            status_code=504,
            detail=f"زمان اجرای reCAPTCHA به پایان رسید ({JS_TIMEOUT_MS}ms).",
        )
    except Exception as exc:
        err = str(exc)
        if "grecaptcha not loaded" in err or "Cannot read properties" in err:
            raise _AccountDown(f"reCAPTCHA لود نشده. URL: {page.url}") from exc
        raise HTTPException(status_code=500, detail=f"خطا در reCAPTCHA: {err}")

    if not token or not isinstance(token, str):
        raise HTTPException(status_code=500, detail="توکن reCAPTCHA نامعتبر است.")

    log.info("[%s] [GEN] توکن reCAPTCHA دریافت شد (len=%d)", acct.id, len(token))

    # ── 4. Bootstrap tokens (با کش) ──────────────────────────────────
    boot = acct.boot_cache
    if not boot.get("at"):
        try:
            boot = await _refresh_boot_tokens(acct)
        except RuntimeError as exc:
            raise _AuthError(str(exc)) from exc

    # ── 5. seed و aspect ─────────────────────────────────────────────
    seed = req.seed if req.seed is not None else random.randint(100_000_000, 999_999_999)
    _ratio = await _resolve_aspect(req, acct.id)
    aspect_val = ASPECT_MAP.get(_ratio or "", req.aspect_ratio)
    pid = acct.project_id
    prompt = req.prompt.strip()

    log.info(
        "[%s] [GEN] درخواست تولید تصویر — seed=%d aspect=%d prompt=%.60s",
        acct.id, seed, aspect_val, prompt,
    )

    # ── 6. batchexecute RPC داخل مرورگر ──────────────────────────────
    fetch_js = _build_rpc_payload_js(pid, prompt, seed, aspect_val, token, boot)
    _SUBMITTED.add(acct.id)

    try:
        raw_text = await asyncio.wait_for(
            page.evaluate(fetch_js),
            timeout=GENERATE_TIMEOUT_MS / 1000,
        )
    except asyncio.TimeoutError:
        raise HTTPException(
            status_code=504,
            detail=f"زمان تولید تصویر به پایان رسید ({GENERATE_TIMEOUT_MS}ms).",
        )
    except Exception as exc:
        err_str = str(exc)
        if "HTTP_429" in err_str:
            raise _QuotaError("HTTP 429 از Flow") from exc
        if "HTTP_400" in err_str or "HTTP_401" in err_str or "HTTP_403" in err_str:
            log.warning("[%s] [GEN] session باطل شد، bootstrap reset...", acct.id)
            acct.boot_cache = {}
            raise _AuthError(f"نشست Google Flow باطل شد ({err_str})") from exc
        raise HTTPException(status_code=500, detail=f"خطا در fetch RPC: {err_str}")

    log.info("[%s] [GEN] پاسخ batchexecute دریافت شد (len=%d)", acct.id, len(raw_text or ""))
    log.debug("[%s] [GEN-RAW] %.300s", acct.id, raw_text or "")

    # ── 7. استخراج URL تصویر ─────────────────────────────────────────
    img_url = _extract_image_url(raw_text or "")
    if not img_url:
        log.warning("[%s] [GEN] URL تصویر استخراج نشد، bootstrap refresh...", acct.id)
        with suppress(Exception):
            await _refresh_boot_tokens(acct)
        if QUOTA_RE.search(raw_text or ""):
            raise _QuotaError(f"پاسخ سهمیه: {' '.join((raw_text or '').split())[:150]}")
        if len(raw_text or "") < BUGGED_RESPONSE_MAX_LEN:
            raise _BuggedProject(f"len={len(raw_text or '')}")
        short = " ".join((raw_text or "").split())[:200]
        raise HTTPException(
            status_code=502,
            detail=f"تصویری تولید نشد. پاسخ خام: {short}",
        )

    log.info("[%s] [GEN] ✅ تصویر با موفقیت تولید شد: %s", acct.id, img_url[:80])
    await _save_live_cookies(acct)

    return {
        "status": "ok",
        "image_url": img_url,
        "seed": seed,
        "aspect_ratio": aspect_val,
        "prompt": prompt,
    }


# ---------------------------------------------------------------------------
# UI-driven generation: type prompt -> click generate -> sniff ogiZ0b response
# ---------------------------------------------------------------------------

def _strip_xssi(raw: str) -> str:
    """Drop Google's XSSI guard `)]}'` (+ newline) from the head of a batchexecute body."""
    body = raw.lstrip()
    if body.startswith(XSSI_PREFIX):
        body = body[len(XSSI_PREFIX):]
    return body.lstrip("\r\n ")


def _walk_strings(node: Any) -> Iterator[str]:
    if isinstance(node, str):
        yield node
    elif isinstance(node, list):
        for x in node:
            yield from _walk_strings(x)
    elif isinstance(node, dict):
        for x in node.values():
            yield from _walk_strings(x)


def _extract_rpc_image_url(body: str) -> Optional[str]:
    """
    body = XSSI-stripped response. Preferred: decode the wrb.fr frame and regex the real strings
    (no escaping noise). Fallback: regex over the unescaped raw text.
    """
    inner = _parse_batch_rpc(body, RPC_ID)
    if inner is not None:
        for text in _walk_strings(inner):
            m = _FLOW_IMG_RE.search(text)
            if m:
                return m.group(0).rstrip(",;")
    m = _FLOW_IMG_RE.search(_unescape_flow_json(body))
    return m.group(0).rstrip(",;") if m else None


def _rpc_error_reason(body: str) -> str:
    """Short reason from an RPC error frame (wrb.fr with null payload / `er`), else head of body."""
    for line in body.splitlines():
        line = line.strip()
        if not line.startswith("["):
            continue
        try:
            chunk = json.loads(line)
        except ValueError:
            continue
        if not isinstance(chunk, list):
            continue
        for item in chunk:
            if not (isinstance(item, list) and item):
                continue
            if item[0] == "er":
                return _short(json.dumps(item, ensure_ascii=False), 200)
            if item[0] == "wrb.fr" and len(item) > 2 and item[1] == RPC_ID and item[2] is None:
                return _short(json.dumps(item, ensure_ascii=False), 200)
    return _short(body, 200)


def _payload_has_prompt(post_data: Optional[str], prompt_norm: str) -> bool:
    """True if the request's f.req carries our prompt. Unparseable layout -> True (URL match only)."""
    if not post_data:
        return True
    try:
        freq = urllib.parse.parse_qs(post_data).get("f.req", [""])[0]
        inner = json.loads(json.loads(freq)[0][0][1])
    except (ValueError, IndexError, KeyError, TypeError):
        return True
    return any(prompt_norm in " ".join(t.split()) for t in _walk_strings(inner))


def _is_gen_response(resp: PlaywrightResponse, prompt_norm: str) -> bool:
    """POST /batchexecute whose rpcids (or payload) names ogiZ0b and carries this request's prompt."""
    try:
        req = resp.request
        if req.method != "POST" or BATCH_PATH not in resp.url:
            return False
        qs = urllib.parse.parse_qs(urllib.parse.urlsplit(resp.url).query)
        ids = ",".join(qs.get("rpcids", [])).split(",")
        post = req.post_data
        if RPC_ID not in ids and RPC_ID not in (post or ""):
            return False
        return (not MATCH_PROMPT_IN_RPC) or _payload_has_prompt(post, prompt_norm)
    except Exception:
        return False


async def _ensure_project_page(acct: Account, page: Page) -> None:
    """Reuse the live authenticated page if it's on this project; otherwise navigate."""
    pid = acct.project_id
    if pid and pid in page.url and _session_ok(page.url) and not acct.needs_full_reload:
        return
    try:
        await _goto_settled(page, _project_url(acct))
    except PlaywrightError as exc:
        raise _AccountDown(f"navigation failed: {exc}") from exc
    acct.needs_full_reload = False
    if pid:
        await page.wait_for_timeout(PROJECT_SETTLE_MS)
    if not _session_ok(page.url):
        raise _AuthError(f"session expired: {page.url}")
    if pid and pid not in page.url:
        log.warning("[%s] project %s redirected to %s -> creating a new project", acct.id, pid, page.url)
        try:
            await _rotate_project(acct, "project redirected to home")
        except RuntimeError as exc:
            raise _AccountDown(f"project {pid} redirected to {page.url}; rotate failed: {exc}") from exc


_PROMPT_SPECIFIC_SELECTORS = (
    _PLACEHOLDER_CSS,
    '[data-placeholder*="What do you want to create" i]',
    '[aria-placeholder*="What do you want to create" i]',
    ", ".join(
        f'{tag}[{attr}*="{hint}" i]'
        for hint in ("What do you want to create", "Describe", "Prompt")
        for tag in ("textarea", '[contenteditable="true"]', '[role="textbox"]')
        for attr in ("placeholder", "aria-label", "aria-placeholder", "data-placeholder")
    ),
)
_PROMPT_HINT_RE = re.compile(r"what do you want to create|describe|prompt", re.IGNORECASE)
_NEARBY_TEXT_JS = """e => { let n = e; for (let i = 0; i < 2 && n.parentElement && n.parentElement !== document.body; i++)
  n = n.parentElement; return (n.innerText || '').slice(0, 300); }"""
_PROMPT_GENERIC_SELECTOR = (
    'textarea, [contenteditable]:not([contenteditable="false"]), [role="textbox"], input[type="text"]'
)
_PROMPT_MIN_Y = 110   # بالای این خط = هدر صفحه (عنوان پروژه، جستجو...) → کادر پرامپت نیست


async def _find_prompt_field(page: Page):
    """کادر چتِ پرامپت. قبلاً union selector با `.first` اولین عنصر DOM را می‌گرفت که «عنوان پروژه»
    در هدر بود (پرامپت در عنوان تایپ می‌شد و فقط rename می‌رفت، نه تولید). حالا:
      ۱) selector محیطی (FLOW_PROMPT_SELECTOR) اگر ست شده؛
      ۲) selectorهای دقیقِ placeholder؛
      ۳) بین عناصر قابل‌ویرایش، هدر/عنوان را حذف و «پایین‌ترین» عنصر صفحه را برمی‌دارد.
    اگر چیزی پیدا نشد None."""
    if os.environ.get("FLOW_PROMPT_SELECTOR", "").strip():
        loc = page.locator(f"{PROMPT_SELECTOR} >> visible=true")
        return loc.first if await loc.count() else None
    for sel in _PROMPT_SPECIFIC_SELECTORS:
        loc = page.locator(f"{sel} >> visible=true")
        if await loc.count():
            return loc.last
    loc = page.locator(f"{_PROMPT_GENERIC_SELECTOR} >> visible=true")
    best, best_key = None, (False, -1.0)
    for i in range(min(await loc.count(), 30)):
        el = loc.nth(i)
        try:
            bb = await el.bounding_box()
            label = ((await el.get_attribute("aria-label")) or "").lower()
        except PlaywrightError:
            continue
        if not bb or bb["y"] < _PROMPT_MIN_Y or "title" in label or "rename" in label:
            continue
        hinted = False
        with suppress(PlaywrightError):
            hinted = bool(_PROMPT_HINT_RE.search(str(await el.evaluate(_NEARBY_TEXT_JS))))
        if (hinted, bb["y"]) > best_key:
            best, best_key = el, (hinted, bb["y"])
    return best


async def _wait_prompt_field(page: Page):
    """کادر پرامپت را منتظر می‌ماند و بین هر ۳ثانیه بنر کوکی/رضایت را می‌بندد. اگر در مهلت عادی
    نیامد، یک‌بار صفحه ریلود و با مهلت بلندتر (۴۵ثانیه) دوباره صبر می‌کنیم. locator را برمی‌گرداند."""
    for attempt in (1, 2):
        budget = UI_ELEMENT_TIMEOUT_MS if attempt == 1 else max(UI_ELEMENT_TIMEOUT_MS, 45_000)
        end = time.monotonic() + budget / 1000.0
        while time.monotonic() < end:
            await _dismiss_overlays(page)
            with suppress(PlaywrightError):
                field = await _find_prompt_field(page)
                if field is not None:
                    return field
            await asyncio.sleep(1.0)
        if attempt == 1:
            log.warning("[GEN-UI] کادر پرامپت دیده نشد؛ ریلود صفحه و انتظار طولانی‌تر...")
            try:
                await _goto_settled(page, page.url)
            except PlaywrightError as exc:
                log.warning("[GEN-UI] ریلود صفحه ناموفق: %s", exc)
    raise PlaywrightTimeout("prompt field not visible after reload")


_COUNT_IN_TEXT_RE = re.compile(r"\b(?:x\s?([1-4])|([1-4])\s?x)\b", re.IGNORECASE)   # «x2» یا «2x»


_BTN_DUMP_SENT: set[str] = set()
_COUNT_PILL_RE = re.compile(r"^\s*x([1-4])\s*$|Nano\s*Banana[\s\S]*x([1-4])(?!\d)", re.IGNORECASE)


async def _read_count_pill(page: Page) -> tuple[Optional[Any], Optional[int]]:
    """دکمهٔ پایین کادر پرامپت (مدل + نسبت + xN) و عدد فعلی‌اش."""
    loc = page.locator("button, [role=button]").filter(has_text=_COUNT_IN_TEXT_RE)
    n = await loc.count()
    for i in range(n - 1, -1, -1):
        el = loc.nth(i)
        with suppress(PlaywrightError):
            if not await el.is_visible():
                continue
            m = _COUNT_IN_TEXT_RE.search(await el.inner_text(timeout=1_500))
            if m:
                return el, int(m.group(1) or m.group(2))
    # UI جدید: کنترل ترکیبی (مدل + نسبت + xN) داخل کانتینر پرامپت، گاهی span
    with suppress(PlaywrightError):
        box = await _find_prompt_field(page)
        for _ in range(5 if box is not None else 0):
            box = box.locator("xpath=..")
            items = box.locator("button, [role=button], span").filter(has_text=_COUNT_PILL_RE)
            for i in range(await items.count() - 1, -1, -1):
                el = items.nth(i)
                if not await el.is_visible():
                    continue
                m = _COUNT_PILL_RE.search(await el.inner_text(timeout=1_500))
                if m:
                    return el, int(m.group(1) or m.group(2))
    return None, None


# ---------------------------------------------------------------------------
# انتخاب خودکار نسبت تصویر (AI): قبل از ساخت، از روی پرامپت تصمیم می‌گیرد.
#   FLOW_AUTO_ASPECT=1 (پیش‌فرض): اگر ربات aspect نفرستد (یا aspect_ratio پیش‌فرض ۱ باشد) خودکار انتخاب می‌شود.
#   درخواست می‌تواند "aspect": "auto" یا "aspect": "9:16" بفرستد؛ "1:1" صریح همیشه رعایت می‌شود.
#   موتور تصمیم: Claude (ANTHROPIC_API_KEY، مدل FLOW_ASPECT_MODEL) → اگر نبود/خطا: heuristic کلیدواژه‌ای → در نهایت بدون تغییر.
# ---------------------------------------------------------------------------
UI_ASPECTS = ("8:1", "4:1", "21:9", "16:9", "3:2", "4:3", "5:4", "1:1", "4:5", "3:4", "2:3", "9:16", "1:4", "1:8")
AUTO_ASPECT_ON = os.environ.get("FLOW_AUTO_ASPECT", "1").strip() != "0"
ASPECT_LLM_MODEL = os.environ.get("FLOW_ASPECT_MODEL", "claude-haiku-5-5").strip()
ASPECT_LLM_KEY = (os.environ.get("FLOW_ASPECT_API_KEY") or os.environ.get("ANTHROPIC_API_KEY") or "").strip()
ASPECT_LLM_TIMEOUT_S = float(os.environ.get("FLOW_ASPECT_TIMEOUT_S", "8"))
_ASPECT_SYSTEM = (
    "You pick the best aspect ratio for ONE image-generation prompt. Allowed ratios: "
    "8:1 wide banner, 4:1 panoramic, 21:9 cinematic, 16:9 widescreen, 3:2 photo, 4:3 TV, 5:4 print, "
    "1:1 square/profile, 4:5 social portrait, 3:4 portrait, 2:3 poster, 9:16 stories/phone wallpaper, "
    "1:4 tall banner, 1:8 skyscraper. Guidance: one standing/full-body person or portrait -> 3:4 or 2:3; "
    "phone wallpaper, reels, stories -> 9:16; landscapes, cityscapes, vehicles, wide scenes, groups -> 16:9 or 3:2; "
    "cinematic/movie scenes -> 21:9; panorama -> 4:1; website header/banner -> 8:1; "
    "avatar, logo, icon, product on plain background, single object centered -> 1:1; Instagram post -> 4:5; "
    "poster/book cover -> 2:3. If the prompt states a size or ratio, use it. "
    "The prompt may be in any language (e.g. Persian). Reply with ONLY the ratio, e.g. 16:9."
)
_ASPECT_RE = re.compile(r"(?<![\d:])(" + "|".join(re.escape(a) for a in UI_ASPECTS) + r")(?![\d:])")

_HEUR: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"wallpaper|story|stories|reel|tiktok|phone screen|والپیپر|استوری|ریلز|پس.?زمینه.?موبایل", re.I), "9:16"),
    (re.compile(r"banner|header|cover photo|بنر|هدر", re.I), "8:1"),
    (re.compile(r"panoram|پانوراما", re.I), "4:1"),
    (re.compile(r"cinematic|movie|film still|سینمایی|فیلم", re.I), "21:9"),
    (re.compile(r"poster|book cover|پوستر|جلد", re.I), "2:3"),
    (re.compile(r"instagram|اینستا", re.I), "4:5"),
    (re.compile(r"logo|icon|avatar|profile pic|sticker|لوگو|آیکون|آواتار|پروفایل|استیکر", re.I), "1:1"),
    (re.compile(r"portrait|selfie|full.?body|standing|woman|girl|man |boy |person|model\b|پرتره|سلفی|ایستاده|دختر|پسر|زن |مرد |آدم", re.I), "3:4"),
    (re.compile(r"landscape|scenery|city|street|car|truck|mountain|beach|forest|room|interior|sunset|منظره|شهر|خیابان|ماشین|کوه|دریا|جنگل|اتاق|غروب", re.I), "16:9"),
]


def _heuristic_aspect(prompt: str) -> Optional[str]:
    for rx, ratio in _HEUR:
        if rx.search(prompt):
            return ratio
    return None


def _llm_aspect_sync(prompt: str) -> Optional[str]:
    import urllib.request
    body = json.dumps({
        "model": ASPECT_LLM_MODEL, "max_tokens": 12, "system": _ASPECT_SYSTEM,
        "messages": [{"role": "user", "content": prompt[:1500]}],
    }).encode()
    req = urllib.request.Request(
        "https://api.anthropic.com/v1/messages", data=body, method="POST",
        headers={"x-api-key": ASPECT_LLM_KEY, "anthropic-version": "2023-06-01", "content-type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=ASPECT_LLM_TIMEOUT_S) as resp:
        data = json.loads(resp.read().decode())
    text = "".join(b.get("text", "") for b in data.get("content", []) if isinstance(b, dict))
    m = _ASPECT_RE.search(text)
    return m.group(1) if m else None


def _fields_set(req: Any) -> set[str]:
    return set(getattr(req, "model_fields_set", None) or getattr(req, "__fields_set__", set()) or set())


async def _resolve_aspect(req: Any, acct_id: str = "") -> Optional[str]:
    """نسبت نهایی به‌صورت رشته (مثلاً '16:9') یا None = دست نزن. نتیجه روی req.aspect کش می‌شود (failover دوباره تصمیم نگیرد)."""
    a = (req.aspect or "").strip().lower()
    if a == "keep":
        return None
    if a and a != "auto":
        return a if a in UI_ASPECTS else None
    explicit_int = "aspect_ratio" in _fields_set(req) and req.aspect_ratio != 1
    if a != "auto" and (not AUTO_ASPECT_ON or explicit_int):
        inv = {v: k for k, v in ASPECT_MAP.items()}
        return inv.get(req.aspect_ratio) if explicit_int else None
    decided: Optional[str] = None
    src = "heuristic"
    if ASPECT_LLM_KEY:
        try:
            decided = await asyncio.to_thread(_llm_aspect_sync, req.prompt)
            src = f"llm:{ASPECT_LLM_MODEL}"
        except Exception as exc:  # noqa: BLE001
            log.warning("[%s] [ASPECT] LLM ناموفق (%s)؛ heuristic", acct_id, str(exc)[:100])
    if not decided:
        decided = _heuristic_aspect(req.prompt)
        src = "heuristic"
    log.info("[%s] [GEN-UI] [ASPECT] انتخاب خودکار: %s (%s)", acct_id, decided or "بدون تغییر", src)
    req.aspect = decided or "keep"
    return decided


def _nearest_known_aspect_val(b64: str) -> Optional[int]:
    """برای ادیت: نزدیک‌ترین نسبت شناخته‌شدهٔ RPC (ASPECT_MAP) به ابعاد عکس ورودی."""
    try:
        import math
        from io import BytesIO
        from PIL import Image as _PILImage
        w, h = _PILImage.open(BytesIO(base64.b64decode(b64))).size
        if not w or not h:
            return None
        def _d(item: tuple[str, int]) -> float:
            a, b = item[0].split(":")
            return abs(math.log(w / h) - math.log(int(a) / int(b)))
        return min(ASPECT_MAP.items(), key=_d)[1]
    except Exception:  # noqa: BLE001
        return None


_ASPECT_DD_JS = """() => {
  const vis = (e) => { const r = e.getBoundingClientRect(); const cs = getComputedStyle(e);
    return r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none'; };
  document.querySelectorAll('[data-cc-aspect]').forEach(e => e.removeAttribute('data-cc-aspect'));
  const roots = [...document.querySelectorAll('.cdk-overlay-container, [class*=overlay-container]')];
  for (const r of (roots.length ? roots : [document.body])) {
    const c = [...r.querySelectorAll('button,[role=combobox],[role=button],mat-select,[aria-haspopup]')].filter(e => {
      const t = (e.innerText || '').replace(/\\s+/g, ' ').trim();
      return vis(e) && t.length < 40 && /(^|\\s)\\d{1,2}:\\d{1,2}(\\s|$)/.test(t) && !/nano|banana|veo|imagen/i.test(t);
    });
    if (c.length) { c[0].setAttribute('data-cc-aspect', '1'); return (c[0].innerText || '').replace(/\\s+/g, ' ').trim(); }
  }
  return null;
}"""


async def _pick_aspect_in_popover(page: Page, acct_id: str, ratio: str) -> bool:
    """داخل پاپ‌آپِ بازِ تنظیمات: لیست نسبت را باز می‌کند و ratio را می‌زند. هرگز خطا نمی‌دهد."""
    try:
        cur = await asyncio.wait_for(page.evaluate(_ASPECT_DD_JS), timeout=6)
        if not cur:
            log.warning("[%s] [GEN-UI] [ASPECT] منوی نسبت داخل پاپ‌آپ پیدا نشد", acct_id)
            return False
        if re.search(rf"(?<![\d:]){re.escape(ratio)}(?![\d:])", cur):
            log.info("[%s] [GEN-UI] [ASPECT] از قبل %s است", acct_id, ratio)
            return True
        await page.locator('[data-cc-aspect="1"]').first.click(timeout=3_000)
        await page.wait_for_timeout(600)
        opt = page.get_by_text(re.compile(rf"^\s*{re.escape(ratio)}\b")).last
        try:
            await opt.click(timeout=3_000)
        except Exception:  # noqa: BLE001
            await opt.click(timeout=2_500, force=True)
        await page.wait_for_timeout(500)
        log.info("[%s] [GEN-UI] [ASPECT] %s → %s", acct_id, cur, ratio)
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] [GEN-UI] [ASPECT] تنظیم %s ناموفق: %s", acct_id, ratio, str(exc)[:140])
        return False


_COUNT_PROBE: dict[str, list[str]] = {}      # acct_id → خط‌های آخرین کاوش (در /debug/info بالای JSON می‌آید)
_COUNT_SET_OK: set[str] = set()

_PANEL_BTN_JS = """() => {
  const vis = (e) => { const r = e.getBoundingClientRect(); const cs = getComputedStyle(e);
    return r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none'; };
  const box = document.querySelector('[role=textbox][contenteditable=true], .ProseMirror');
  if (!box) return [];
  document.querySelectorAll('[data-cc-probe]').forEach(e => e.removeAttribute('data-cc-probe'));
  const re = /setting|tune|preferences|options|config|default/i;
  let root = box, cand = [];
  for (let i = 0; i < 14 && root; i++) {
    root = root.parentElement; if (!root) break;
    cand = [...root.querySelectorAll('button,[role=button]')].filter(e => vis(e) &&
      re.test((e.innerText || '') + ' ' + (e.getAttribute('aria-label') || '') + ' ' + (e.getAttribute('title') || '')));
    if (cand.length) break;
  }
  cand.forEach((e, i) => e.setAttribute('data-cc-probe', String(i)));
  return cand.map((e, i) => [i, (e.innerText || '').trim().slice(0, 30), e.getAttribute('aria-label'), e.outerHTML.slice(0, 160)]);
}"""

_POPUP_JS = """() => {
  const vis = (e) => { const r = e.getBoundingClientRect(); const cs = getComputedStyle(e);
    return r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none'; };
  const norm = (t) => (t || '').trim().replace(/\\s+/g, ' ');
  const pops = [...document.querySelectorAll('[role=menu],[role=dialog],[role=listbox],[role=tooltip],[class*=popover],[class*=overlay-pane],[class*=cdk-overlay]')]
    .filter(vis).map(e => norm(e.innerText).slice(0, 260)).filter(Boolean);
  const opts = [...document.querySelectorAll('button,[role=button],[role=option],[role=menuitem],[role=radio],[role=tab],mat-button-toggle,li,div,span')]
    .filter(e => vis(e) && e.children.length <= 2 && /^(x\\s?[1-4]|[1-4]\\s?x)$/i.test(norm(e.innerText)))
    .map(e => [norm(e.innerText), e.tagName.toLowerCase(), e.getAttribute('role'), e.outerHTML.slice(0, 140)]);
  return {pops: pops.slice(0, 3), opts: opts.slice(0, 10)};
}"""


def _probe_log(acct_id: str, line: str) -> None:
    _COUNT_PROBE.setdefault(acct_id, []).append(line[:380])
    log.info("[%s] [GEN-UI] [COUNT-PROBE] %s", acct_id, line[:330])


async def _set_count_via_panel(page: Page, acct_id: str, want: int) -> bool:
    """UI جدیدِ چت‌ایجنت: تعداد عکس داخل «تنظیمات» پنل چت است (نه کنار کادر پرامپت). چرخ‌دنده را باز می‌کند،
    گزینهٔ x{want}/{want}x را می‌زند و هرچه دید را در لاگ [COUNT-PROBE] می‌نویسد. هرگز خطا نمی‌دهد."""
    if acct_id in _COUNT_SET_OK:
        return True
    _COUNT_PROBE[acct_id] = []
    try:
        btns = await asyncio.wait_for(page.evaluate(_PANEL_BTN_JS), timeout=8) or []
        _probe_log(acct_id, f"settings-like buttons in panel: {len(btns)}")
        for b in btns[:3]:
            _probe_log(acct_id, f"btn#{b[0]} text={b[1]!r} aria={b[2]!r} html={b[3]}")
        for b in btns[:3]:
            with suppress(Exception):
                await page.locator(f'[data-cc-probe="{b[0]}"]').first.click(timeout=3_000)
            await page.wait_for_timeout(800)
            info = await asyncio.wait_for(page.evaluate(_POPUP_JS), timeout=8) or {}
            for t in info.get("pops", []):
                _probe_log(acct_id, f"popup: {t}")
            for o in info.get("opts", []):
                _probe_log(acct_id, f"opt: {o}")
            opt = page.get_by_text(re.compile(rf"^\s*(?:x\s?{want}|{want}\s?x)\s*$", re.IGNORECASE)).first
            try:
                await opt.click(timeout=2_500)
                _probe_log(acct_id, f"کلیک روی گزینهٔ {want}x انجام شد")
                await page.wait_for_timeout(500)
                with suppress(Exception):
                    await page.keyboard.press("Escape")
                _COUNT_SET_OK.add(acct_id)
                return True
            except Exception:  # noqa: BLE001
                with suppress(Exception):
                    await page.keyboard.press("Escape")
                await page.wait_for_timeout(300)
        _probe_log(acct_id, "گزینهٔ تعداد پیدا نشد (HTML بالا را بفرست)")
    except Exception as exc:  # noqa: BLE001
        _probe_log(acct_id, f"خطا: {type(exc).__name__}: {str(exc)[:120]}")
        with suppress(Exception):
            await page.keyboard.press("Escape")
    return False


async def _ensure_image_count(page: Page, acct_id: str = "", aspect: Optional[str] = None) -> bool:
    """شمارندهٔ x1..x4 فلو را روی IMAGE_COUNT می‌گذارد و (اختیاری) نسبت تصویر را هم در همان پاپ‌آپ.
    اگر هر دو از قبل درست بودند هیچ کلیکی نمی‌زند. هرگز خطا نمی‌دهد؛ True = عدد درست است."""
    want = IMAGE_COUNT
    try:
        pill, cur = await _read_count_pill(page)
        if pill is None:
            log.info("[%s] [GEN-UI] دکمهٔ تعداد عکس (xN) پیدا نشد؛ رد شد.", acct_id)
            if aspect:
                log.warning("[%s] [GEN-UI] [ASPECT] UI چت‌ایجنت: نسبت %s قابل‌اعمال نیست (FLOW_USER_AGENT موبایل بگذار).", acct_id, aspect)
            if acct_id not in _BTN_DUMP_SENT:          # فقط یک‌بار به‌ازای هر اکانت تا اسپم نشود
                _BTN_DUMP_SENT.add(acct_id)
                await _send_buttons_dump(page, acct_id, "xN پیدا نشد")
            return await _set_count_via_panel(page, acct_id, want)
        if cur == want and not aspect:
            return True
        if cur != want:
            log.info("[%s] [GEN-UI] تعداد عکس x%s → x%d", acct_id, cur, want)
        try:
            await pill.click(timeout=4_000)
        except Exception:
            await pill.click(timeout=3_000, force=True)
        await page.wait_for_timeout(700)
        if aspect:
            await _pick_aspect_in_popover(page, acct_id, aspect)
        if cur != want:
            opt = page.get_by_text(re.compile(rf"^\s*(?:x\s?{want}|{want}\s?x)\s*$", re.IGNORECASE)).first
            try:
                await opt.click(timeout=4_000)
            except Exception:
                try:
                    await opt.click(timeout=3_000, force=True)
                except Exception:
                    await opt.evaluate("el => el.click()")
            await page.wait_for_timeout(500)
        with suppress(Exception):
            await page.keyboard.press("Escape")      # بستن پاپ‌آپ تنظیمات
        await page.wait_for_timeout(500)
        _pill2, cur2 = await _read_count_pill(page)
        ok = cur2 == want
        if cur != want or not ok:
            (log.info if ok else log.warning)("[%s] [GEN-UI] تعداد عکس بعد از تنظیم: x%s", acct_id, cur2)
        return ok
    except Exception as exc:
        log.warning("[%s] [GEN-UI] تنظیم تعداد/نسبت ناموفق: %s", acct_id, str(exc)[:160])
        with suppress(Exception):
            await page.keyboard.press("Escape")
        return False


async def _submit_prompt(page: Page, prompt: str, acct_id: str = "") -> None:
    """Fill the prompt box and fire generate. Selector misses -> HTTP 502 with the env knob to set."""
    # فقط المنت «visible»: textarea مخفی reCAPTCHA (g-recaptcha-response) در DOM زودتر از کادر
    # واقعی می‌آید و `.first` ساده روی آن گیر می‌کرد (timeout 15s -> 502). Playwright 1.49: `>> visible=true`.
    field = None
    try:
        field = await _wait_prompt_field(page)
        with suppress(PlaywrightError):
            _html = (await field.evaluate("e => e.outerHTML"))[:200]
            _PROMPT_FIELD_SEEN[acct_id] = _html
            log.info("[%s] [GEN-UI] prompt field: %s", acct_id, _html)
        await asyncio.sleep(random.uniform(0.3, 1.2))   # مکث انسانی قبل از کلیک
        await field.click(timeout=UI_ELEMENT_TIMEOUT_MS)
        # تایپِ انسانی: حرف‌به‌حرف با تأخیر تصادفی (مجموع ≈ ۳-۹ ثانیه)؛ fill فوریِ
        # Playwright یک سیگنال رفتاریِ کلاسیک bot است.
        delay_ms = max(12, min(70, 7000 // max(1, len(prompt))))
        try:
            await field.type(prompt, delay=delay_ms, timeout=UI_ELEMENT_TIMEOUT_MS)
        except PlaywrightTimeout:
            await field.fill(prompt, timeout=UI_ELEMENT_TIMEOUT_MS)
    except PlaywrightTimeout as exc:
        try:
            total = await page.locator(PROMPT_SELECTOR).count()
            shown = await page.locator(f"{PROMPT_SELECTOR} >> visible=true").count()
        except PlaywrightError:
            total = shown = -1
        try:
            snap = await page.evaluate(
                """() => ({
                    title: document.title,
                    text: (document.body ? document.body.innerText : '').replace(/\\s+/g, ' ').slice(0, 300),
                    frames: window.frames.length,
                    bodyLen: document.body ? document.body.innerHTML.length : -1,
                    buttons: [...document.querySelectorAll('button,[role=button],a')].slice(0, 12)
                        .map(e => (e.innerText || e.getAttribute('aria-label') || '').trim().slice(0, 30)),
                    els: [...document.querySelectorAll('textarea,input,[contenteditable],[role=textbox]')]
                        .slice(0, 6).map(e => e.outerHTML.slice(0, 160)),
                })"""
            )
        except PlaywrightError as dbg_exc:
            snap = {"error": str(dbg_exc)[:120]}
        log.warning("[GEN-UI] prompt field miss: url=%s matches=%s visible=%s dom=%s", page.url, total, shown, snap)
        events = _PAGE_EVENTS.get(acct_id, [])[-4:]
        if isinstance(snap, dict) and "error" not in snap:
            brief = (
                f"text={str(snap.get('text', ''))[:80]!r} body={snap.get('bodyLen')} "
                f"frames={snap.get('frames')} els={len(snap.get('els') or [])} "
                f"btn={(snap.get('buttons') or [])[:6]}"
            )
        else:
            brief = str(snap)[:150]
        log.warning("[%s] [GEN-UI] page events: %s", acct_id, events)
        # _AccountDown: اکانت cooldown می‌گیرد، درخواست روی اکانت بعدی می‌رود و keepalive صفحه را
        # از نو باز می‌کند. (۵۰۲ خام از origin توسط Cloudflare با HTML جایگزین می‌شد.)
        raise _AccountDown(
            f"prompt field missing url={page.url} matches={total} visible={shown} {brief} "
            f"events={[e[:110] for e in events]}"
        ) from exc

    btn = (
        page.locator(SUBMIT_SELECTOR) if SUBMIT_SELECTOR
        else page.get_by_role("button", name=_SUBMIT_NAME_RE)
    ).last
    _SUBMITTED.add(acct_id)
    try:
        await btn.click(timeout=UI_SUBMIT_TIMEOUT_MS)
    except PlaywrightTimeout:
        log.info("generate button not found (%s) -> Enter in prompt field", SUBMIT_SELECTOR or "role=button")
        try:
            await field.press("Enter", timeout=UI_ELEMENT_TIMEOUT_MS)
        except PlaywrightTimeout as exc:
            raise _AccountDown("generate trigger failed; set FLOW_SUBMIT_SELECTOR.") from exc


# ---------------------------------------------------------------------------
# نتیجه‌های دیرهنگام: اگر UI از مهلتِ 504 بیشتر طول کشید ولی تولید در پس‌زمینه
# تمام شد، نتیجه اینجا کش می‌شود (۱۰ دقیقه) و تلاشِ مجدد با همان پرامپت همان عکس را
# برمی‌دارد — سهمیه مصرف‌شده به هدر نمی‌رود. پرامپتِ در حال تولید هم dedupe می‌شود:
# تکرارِ هم‌زمانِ همان پرامپت به‌جای تولیدِ دوباره، روی نتیجه‌ی در جریان منتظر می‌ماند.
# ---------------------------------------------------------------------------
LATE_RESULT_TTL_S = float(os.environ.get("FLOW_LATE_RESULT_TTL_S", "600"))
LATE_RESULT_WAIT_S = float(os.environ.get("FLOW_LATE_RESULT_WAIT_S", "240"))
_LATE_RESULTS: "OrderedDict[str, tuple[float, dict]]" = OrderedDict()
_PENDING_GENS: dict[str, float] = {}
# اگر پاسخ از حدِ زمانیِ پروکسی (Cloudflare ~۷۰ث) رد شود، ربات ۵۰۴ می‌گیرد؛ نتیجه‌ی کند را کش می‌کنیم
# و تلاش مجدد با همان پرامپت منتظر نتیجه‌ی در جریان می‌ماند (تولید دوباره نمی‌شود).
FLOW_SLOW_CACHE_S = float(os.environ.get("FLOW_SLOW_CACHE_S", "45"))
FLOW_INFLIGHT_WAIT_S = float(os.environ.get("FLOW_INFLIGHT_WAIT_S", "45"))
_INFLIGHT_GENS: dict[str, float] = {}



# ---------------------------------------------------------------------------
# UI جدید Flow (چت‌ایجنت) — از کپچر واقعیِ ترافیک:
#   ارسال  : batchexecute rpcids=Z9cAtf → پاسخ فوری با آیدی workflow هر عکس (وضعیت [6])
#   پیگیری : rpcids=iFxMud هر ~۵ثانیه توسط خودِ صفحه → وضعیت [2] در حال ساخت، [3] تمام
#            و آدرس عکس: https://lh3.googleusercontent.com/asb/<token>  (نه flow-content.google)
# ساختار هر آیتم: [workflow_id, project_id, media_id, null, null, META, ...]
#   META = [[ts], null×5, promptInfo, null, [STATUS], 1, IMAGE_URL, ...]
# ---------------------------------------------------------------------------
SUBMIT_RPC_ID = "Z9cAtf"
POLL_RPC_ID = "iFxMud"
GEN_FAIL_GRACE_S = float(os.environ.get("FLOW_GEN_FAIL_GRACE_S", "12"))  # بعد از خروج از وضعیت «در حال ساخت» بدون عکس → شکست
_RUNNING_STATUSES = {2, 6}   # 2=در حال ساخت، 6=صف/شروع (از لاگ‌ها)؛ هر وضعیت دیگرِ بدون عکس = پایان بدون نتیجه
GEN_SETTLE_S = float(os.environ.get("FLOW_GEN_SETTLE_S", "1.5"))   # بعد از اولین عکس، برای بقیه صبر کن
# Flow تازه عکس‌ها را از خودِ دامنهٔ flow.google.com/asb/<token> هم سرو می‌کند (علاوه بر lh3).
_LH3_IMG_RE = re.compile(
    r"https://(?:lh3\.googleusercontent\.com|flow\.google\.com)/asb/[A-Za-z0-9_-]+"
)

# UI جدیدتر Flow یک «ایجنت چت» است: پرامپت به‌جای batchexecute/Z9cAtf از طریق استریم
# webchannel (…/v1/flowCreationAgent/…) می‌رود، پس Z9cAtf هیچ‌وقت دیده نمی‌شود
# (submitted=False ids=0) در حالی که عکس‌ها واقعاً ساخته می‌شوند. دو مسیر جایگزین:
#   ۱) شنود پاسخ flowCreationAgent و iFxMud بدون نیاز به Z9cAtf (فیلتر با پرامپت + زمان)
#   ۲) fallback روی DOM: عکس‌های جدیدِ صفحه نسبت به baseline قبل از submit
AGENT_URL_FRAG = "flowCreationAgent"
# خطای خودِ UI چت‌ایجنت: «Something went wrong. Please try again.» + دکمهٔ «Try again».
# قبلاً این حالت دیده نمی‌شد و سرویس ۶۰ثانیه الکی منتظر می‌ماند (submitted=False ids=0 agent=True) و
# چتِ خراب‌شده هم برای درخواست بعدی روی صفحه می‌ماند. حالا: تشخیص سریع (هر DOM_POLL_S) →
# تا FLOW_UI_ERROR_RETRIES بار کلیک روی «Try again» → اگر نشد _BuggedProject → پروژه/چتِ جدید + یک تلاش مجدد.
UI_ERROR_PATTERN = os.environ.get("FLOW_UI_ERROR_PATTERN", r"something went wrong").strip()
UI_ERROR_RETRIES = int(os.environ.get("FLOW_UI_ERROR_RETRIES", "1"))
# FLOW_UI_ERROR_ROTATE=1 → بعد از ناموفق‌شدنِ «Try again» پروژهٔ جدید بساز و یک بار دوباره بفرست.
# پیش‌فرض خاموش: لاگ‌ها نشان داد خطا مخصوصِ پرامپت است («a tree» در همان پروژه/چت درست ساخته می‌شود ولی
# «Russian girl ...» دوبار پشت‌هم خطا می‌دهد)، پس ساختن پروژهٔ جدید فقط ~۳۰ثانیه وقت می‌سوزاند.
UI_ERROR_ROTATE = os.environ.get("FLOW_UI_ERROR_ROTATE", "0").strip() == "1"
_TRY_AGAIN_RE = re.compile(r"^\s*try again\s*$", re.IGNORECASE)
_UI_ERR_JS = """(src) => {
  const t = document.body ? document.body.innerText : '';
  let n = 0, last = -1;
  try { for (const m of t.matchAll(new RegExp(src, 'gi'))) { n++; last = m.index; } } catch (e) {}
  const snip = last >= 0 ? t.slice(Math.max(0, last - 40), last + 110).replace(/\\s+/g, ' ').trim() : '';
  return [n, snip];
}"""


async def _ui_error_probe(page: Page) -> tuple[int, str]:
    """(تعداد دفعات نمایش خطای UI در متن صفحه، تکه‌ای از آخرین مورد). هرگز خطا نمی‌دهد."""
    if not UI_ERROR_PATTERN:
        return 0, ""
    try:
        n, snip = await asyncio.wait_for(page.evaluate(_UI_ERR_JS, UI_ERROR_PATTERN), timeout=3)
        return int(n), str(snip)
    except Exception:  # noqa: BLE001
        return 0, ""


async def _click_try_again(page: Page) -> bool:
    try:
        btn = page.get_by_role("button", name=_TRY_AGAIN_RE).last
        if await btn.count() == 0:
            return False
        await asyncio.sleep(random.uniform(0.6, 1.4))
        await btn.click(timeout=3_000)
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("[GEN-UI] کلیک روی «Try again» ناموفق: %s", str(exc)[:140])
        return False
DOM_POLL_S = float(os.environ.get("FLOW_DOM_POLL_S", "0.5"))
DOM_SETTLE_S = float(os.environ.get("FLOW_DOM_SETTLE_S", "2"))     # بعد از آخرین عکسِ جدید
DOM_FASTPATH = os.environ.get("FLOW_DOM_FASTPATH", "1") != "0"   # عکس در DOM آمد → بدون انتظار poll بعدیِ RPC بده
DOM_MAX_IMAGES = int(os.environ.get("FLOW_DOM_MAX_IMAGES", "4"))
_DOM_IMG_JS = """() => {
  const out = [];
  const ok = (u) => u && /googleusercontent\\.com\\/asb\\/|flow\\.google\\.com\\/asb\\/|flow-content\\.google\\/image\\//.test(u);
  document.querySelectorAll('img').forEach(i => { const u = i.currentSrc || i.src; if (ok(u)) out.push(u); });
  document.querySelectorAll('[style*="url("]').forEach(e => {
    const m = /url\\(["']?([^"')]+)/.exec(e.getAttribute('style') || '');
    if (m && ok(m[1])) out.push(m[1]);
  });
  return out;
}"""


# ---------------------------------------------------------------------------
# «عکسِ تازه، نه عکسِ قبلی»
# مسیرِ DOM/ایجنت آیدیِ تولید ندارد و فقط «آدرسِ تازه روی صفحه» را می‌بیند؛ عکسِ قدیمی که دیرتر لود شود، یا آدرسش (توکنِ asb)
# عوض شود، یا در تاریخچهٔ چتِ ایجنت بیاید، قبلاً به‌جای نتیجه تحویل می‌شد. حالا هر نامزدِ این مسیر دانلود و با اثرِ انگشتِ
# عکس‌های تحویل‌شده (فایلِ seen_images.json در LIVE_DIR) مقایسه می‌شود؛ تکراری ⇒ نادیده، و انتظار برای عکسِ واقعی ادامه دارد.
# ---------------------------------------------------------------------------
FRESH_CHECK_ON = os.environ.get("FLOW_FRESH_CHECK", "1").strip() != "0"
MIN_GEN_S = float(os.environ.get("FLOW_MIN_GEN_S", "2.5"))            # عکسی که زودتر از این بعد از submit دیده شود، از قبل بوده
RPC_PREFER_S = float(os.environ.get("FLOW_RPC_PREFER_S", "8"))        # آیدیِ تولید داریم ⇒ این‌قدر برای نتیجهٔ قطعیِ RPC صبر کن
PENDING_WAIT_S = float(os.environ.get("FLOW_PENDING_WAIT_S", "30"))   # صبر برای ساختِ عقب‌افتادهٔ همین اکانت
SEEN_IMAGES_FILE = os.path.join(LIVE_DIR, "seen_images.json")
SEEN_IMAGES_MAX = 300
_SEEN_IMAGES: list[str] = []
_SEEN_LOADED = False
_FETCHED: "OrderedDict[str, tuple[bytes, str]]" = OrderedDict()       # عکسِ دانلودشده برای مقایسه؛ پروکسی دوباره دانلود نمی‌کند


def _img_fp(data: bytes) -> str:
    """«sha16:dhash256» — بایت‌ها + ظاهر (همان عکس با اندازه/فشرده‌سازیِ دیگر هم شناخته می‌شود)."""
    sha = hashlib.sha256(data).hexdigest()[:16]
    try:
        from io import BytesIO
        from PIL import Image as _PILImage
        with _PILImage.open(BytesIO(data)) as im:
            px = im.convert("L").resize((17, 16), _PILImage.BILINEAR).tobytes()
        bits = 0
        for y in range(16):
            for x in range(16):
                bits = (bits << 1) | (1 if px[y * 17 + x] > px[y * 17 + x + 1] else 0)
        return f"{sha}:{bits:064x}"
    except Exception:  # noqa: BLE001 — بدون Pillow فقط مقایسهٔ بایت‌ها
        return sha + ":"


def _seen_load() -> None:
    global _SEEN_LOADED
    if _SEEN_LOADED:
        return
    _SEEN_LOADED = True
    with suppress(Exception):
        with open(SEEN_IMAGES_FILE, encoding="utf-8") as fh:
            old = json.load(fh)
        if isinstance(old, list):
            _SEEN_IMAGES[:0] = [x for x in old if isinstance(x, str)][-SEEN_IMAGES_MAX:]


def _seen_has(fp: str) -> bool:
    _seen_load()
    sha, _, dh = fp.partition(":")
    val = int(dh, 16) if dh else 0
    for x in _SEEN_IMAGES:
        s2, _, d2 = x.partition(":")
        if s2 == sha or (val and d2 and bin(val ^ int(d2, 16)).count("1") <= 4):
            return True
    return False


def _seen_add(fp: str) -> None:
    _seen_load()
    if fp in _SEEN_IMAGES:
        return
    _SEEN_IMAGES.append(fp)
    del _SEEN_IMAGES[:-SEEN_IMAGES_MAX]
    try:
        tmp = SEEN_IMAGES_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(_SEEN_IMAGES, fh)
        os.replace(tmp, SEEN_IMAGES_FILE)
        _kv_push_file(SEEN_IMAGES_FILE)
    except OSError as exc:
        log.warning("[FRESH] ذخیرهٔ seen_images ناموفق: %s", exc)


async def _stable_dom_baseline(page: Page) -> set[str]:
    """همهٔ عکس‌های فعلیِ صفحه؛ تا وقتی لودِ عکس‌های قدیمی تمام شود (۳ خوانشِ یکسان، حداکثر ۵ ثانیه) صبر می‌کند."""
    base: set[str] = set()
    same, end = 0, time.monotonic() + 5.0
    while True:
        cur = set(await _dom_image_urls(page))
        same = same + 1 if cur <= base else 0
        base |= cur
        if same >= 2 or time.monotonic() >= end:
            return base
        await asyncio.sleep(0.4)


_LAST_GEN_DIAG: dict[str, dict[str, Any]] = {}   # آخرین تایم‌اوت هر اکانت → در /debug/info (و پیوی ادمین ربات)

_IMG_PROBE_JS = """() => [...document.querySelectorAll('img')]
  .filter(i => i.naturalWidth >= 150)
  .slice(-8).map(i => (i.currentSrc || i.src || '').slice(0, 110))"""


async def _dom_img_probe(page: Page) -> list[str]:
    """نمونهٔ آدرس عکس‌های بزرگِ صفحه (برای عیب‌یابی regexها)."""
    out: list[str] = []
    for fr in list(page.frames):
        try:
            out.extend(await asyncio.wait_for(fr.evaluate(_IMG_PROBE_JS), timeout=3) or [])
        except Exception:  # noqa: BLE001
            continue
    return out[-8:]


async def _dom_image_urls(page: Page) -> list[str]:
    """همهٔ آدرس عکس‌های Flow که الان در DOM (همهٔ فریم‌ها) هستند، بدون تکرار و به ترتیب DOM."""
    raws: list[str] = []
    for fr in list(page.frames):
        try:
            raws.extend(await fr.evaluate(_DOM_IMG_JS) or [])
        except PlaywrightError:
            continue
    seen: set[str] = set()
    out: list[str] = []
    for u in raws:
        m = _LH3_IMG_RE.search(u) or _FLOW_IMG_RE.search(u)
        if m and m.group(0) not in seen:
            seen.add(m.group(0))
            out.append(m.group(0))
    return out


def _item_ts(item: list) -> Optional[float]:
    """زمان ساخت آیتم (META[0][0]) به ثانیه؛ اگر قابل‌خواندن نبود None."""
    try:
        v = float(item[5][0][0])
    except (IndexError, TypeError, ValueError):
        return None
    return v / 1000.0 if v > 1e12 else v


def _gen_items(inner: Any) -> list[list]:
    """inner[0] = لیست آیتم‌ها؛ فقط آیتم‌هایی که با UUID شروع می‌شوند."""
    items = inner[0] if isinstance(inner, list) and inner and isinstance(inner[0], list) else []
    return [
        it for it in items
        if isinstance(it, list) and it and isinstance(it[0], str) and _UUID_RE.match(it[0])
    ]


def _item_status(item: list) -> Optional[int]:
    try:
        return int(item[5][8][0])
    except (IndexError, TypeError, ValueError):
        return None


def _item_image_url(item: list) -> Optional[str]:
    for t in _walk_strings(item):
        m = _LH3_IMG_RE.search(t)
        if m:
            return m.group(0)
    return None


class _GenTracker:
    """پاسخ‌های Z9cAtf/iFxMud همین پرامپت را دنبال می‌کند و نتیجه را در self.fut می‌گذارد:
    ("ok", [urls]) یا ("err", exception). Listener همگام است؛ خواندنِ بدنه در task انجام می‌شود."""

    def __init__(self, acct_id: str, prompt_norm: str, loop: asyncio.AbstractEventLoop) -> None:
        self.acct_id = acct_id
        self.prompt_norm = prompt_norm
        self.loop = loop
        self.ids: list[str] = []
        self.urls: dict[str, str] = {}
        self.statuses: dict[str, int] = {}
        self.fut: "asyncio.Future[tuple[str, Any]]" = loop.create_future()
        self._settle: Optional[asyncio.TimerHandle] = None
        self._fail_timer: Optional[asyncio.TimerHandle] = None
        self.wall_t0 = time.time()
        self.submit_t0 = self.wall_t0           # قبل از submit دوباره ست می‌شود
        self.loose = False                     # ids از iFxMud (نه Z9cAtf) آمده‌اند → همیشه با settle ببند
        self.agent_seen = False
        self.expected = max(1, IMAGE_COUNT)       # تعداد عکسِ درخواستی؛ با رسیدنش فوراً تمام کن
        self.err_baseline = 0                  # تعداد خطای UIِ قدیمیِ روی صفحه قبل از submit
        self.ui_errors = 0                     # چند بار خطای تازهٔ UI دیدیم
        self.agent_bodies: list[str] = []      # ابتدای بدنهٔ پاسخ‌های flowCreationAgent (عیب‌یابی)
        self.req_seen: list[str] = []          # مسیر درخواست‌های xhr/fetch بعد از submit (عیب‌یابی)
        self.dom_baseline: set[str] = set()
        self.dom_urls: list[str] = []
        self._dom_task: Optional["asyncio.Task[None]"] = None
        self._dom_settle: Optional[asyncio.TimerHandle] = None
        self.acct: Optional[Account] = None        # برای دانلود و مقایسهٔ نامزدها
        self.submitted_at: Optional[float] = None  # monotonic؛ None = هنوز submit نشده
        self.stale_urls = 0                        # چند عکسِ قدیمی نادیده گرفته شد
        self._verify_task: Optional["asyncio.Task[None]"] = None

    def mark_submitted(self) -> None:
        self.submitted_at = time.monotonic()

    def _too_early(self) -> bool:
        """قبل از submit یا بلافاصله بعدش: هر عکسی که الان دیده شود از قبل وجود داشته است."""
        return self.submitted_at is None or time.monotonic() - self.submitted_at < MIN_GEN_S

    def _ignore(self, urls: Any) -> None:
        self.dom_baseline.update(urls)
        if self.acct is not None:
            self.acct.known_urls.update(urls)

    def summary(self) -> str:
        return (
            f"submitted={bool(self.ids)} ids={len(self.ids)} done={len(self.urls)} "
            f"statuses={self.statuses} agent={self.agent_seen} dom_new={len(self.dom_urls)} "
            f"ui_err={self.ui_errors} stale={self.stale_urls}"
        )

    # --- fallback مبتنی بر DOM / ایجنت ------------------------------------------
    def start_dom_watch(self, page: Page, baseline: set[str]) -> None:
        self.dom_baseline = set(baseline)
        self._dom_task = self.loop.create_task(self._dom_watch(page))

    def _dom_add(self, urls: list[str], src: str) -> None:
        fresh = [u for u in urls if u not in self.dom_baseline and u not in self.dom_urls]
        if not fresh or self.fut.done():
            return
        if FRESH_CHECK_ON and self._too_early():
            self.stale_urls += len(fresh)
            log.info("[%s] [GEN-UI] %d عکس که از قبل بوده (%s) نادیده گرفته شد", self.acct_id, len(fresh), src)
            return self._ignore(fresh)
        self.dom_urls.extend(fresh)
        log.info("[%s] [GEN-UI] %d عکس جدید از %s (جمع=%d)", self.acct_id, len(fresh), src, len(self.dom_urls))
        if len(self.dom_urls) >= self.expected and not self.ids:
            return self._dom_ok()                       # همه آماده‌اند → همین الان (بعد از بررسیِ تازگی)
        if self._dom_settle is not None:
            self._dom_settle.cancel()
        # آیدیِ تولید داریم ⇒ نتیجهٔ RPC قطعی است (مالِ همین درخواست)؛ DOM فقط اگر RPC دیر کرد
        self._dom_settle = self.loop.call_later(RPC_PREFER_S if self.ids else DOM_SETTLE_S, self._dom_ok)

    def _dom_ok(self) -> None:
        if self.ids and not DOM_FASTPATH:   # مسیر RPC کار می‌کند؛ دخالت نکن
            return
        if not self.dom_urls or self.fut.done():
            return
        if not FRESH_CHECK_ON or self.acct is None:
            return self._finish("ok", self.dom_urls[:DOM_MAX_IMAGES])
        if self._verify_task is None or self._verify_task.done():
            self._verify_task = self.loop.create_task(self._verify_dom())

    async def _verify_dom(self) -> None:
        """نامزدهای DOM/ایجنت را دانلود و با عکس‌های قبلی مقایسه می‌کند؛ فقط عکسِ واقعاً تازه تحویل می‌شود."""
        good: list[str] = []
        checked: set[str] = set()
        while not self.fut.done():
            todo = [u for u in self.dom_urls if u not in checked]
            if not todo:
                break
            for u in todo:
                checked.add(u)
                try:
                    data, ctype = await _fetch_image_bytes(self.acct, u)  # type: ignore[arg-type]
                    old = _seen_has(await asyncio.to_thread(_img_fp, data))
                except Exception as exc:  # noqa: BLE001 — دانلود نشد: مثل قبل نامزد می‌ماند (پروکسی دوباره امتحان می‌کند)
                    log.info("[%s] [FRESH] بررسیِ عکس نشد: %s", self.acct_id, str(exc)[:100])
                    good.append(u)
                    continue
                if old:
                    self.stale_urls += 1
                    log.warning("[%s] [FRESH] عکسِ قبلی به‌جای نتیجه دیده شد → نادیده، ادامهٔ انتظار (%s)", self.acct_id, u[-24:])
                    self._ignore([u])
                    self.dom_urls = [x for x in self.dom_urls if x != u]
                    continue
                _FETCHED[u] = (data, ctype)
                while len(_FETCHED) > 6:
                    _FETCHED.popitem(last=False)
                good.append(u)
            if len(good) >= self.expected:
                break
        if good and not self.fut.done():
            self._finish("ok", good[:DOM_MAX_IMAGES])

    async def _dom_watch(self, page: Page) -> None:
        try:
            while not self.fut.done():
                await asyncio.sleep(DOM_POLL_S)
                if page.is_closed():
                    return
                if not self.ids and not self.dom_urls:
                    await self._check_ui_error(page)
                    if self.fut.done():
                        return
                if self.ids and not DOM_FASTPATH:
                    continue
                if "/project/" not in page.url:   # خانه = فقط thumbnail پروژه‌ها، نه عکس تولیدشده
                    continue
                self._dom_add(await _dom_image_urls(page), "DOM")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — fallback نباید سرویس را بیندازد
            log.warning("[%s] [GEN-UI] dom watch error: %s", self.acct_id, exc)

    async def _check_ui_error(self, page: Page) -> None:
        n, snip = await _ui_error_probe(page)
        if n < self.err_baseline:          # خطای قدیمی از صفحه رفت (مثلاً بعد از «Try again»)
            self.err_baseline = n
            return
        if n == self.err_baseline:
            return
        self.ui_errors += 1
        self.err_baseline = n
        log.warning("[%s] [GEN-UI] خطای UI Flow (#%d): %r | agent_bodies=%s",
                    self.acct_id, self.ui_errors, snip, self.agent_bodies[-4:])
        if self.ui_errors <= UI_ERROR_RETRIES and await _click_try_again(page):
            log.info("[%s] [GEN-UI] روی «Try again» کلیک شد.", self.acct_id)
            # تا ۴ثانیه صبر کن بنرِ قدیمی برود؛ baseline همان لحظه پایین می‌آید تا خطای تازه‌ی بعدی
            # (که ممکن است همین‌قدر زود برسد) «جدید» حساب شود و در baseline جذب نشود.
            for _ in range(8):
                await asyncio.sleep(0.5)
                c = (await _ui_error_probe(page))[0]
                if c < n:
                    n = c
                    break
            self.err_baseline = n
            return
        _msg = f"ui-error x{self.ui_errors}: {snip[:120]}"
        if UI_ERROR_ROTATE:
            self._finish("err", _BuggedProject(_msg))
        else:
            self._finish("err", HTTPException(status_code=422, detail=(
                "Flow agent returned 'Something went wrong' even after Try again — the prompt was most likely "
                "rejected by Flow (safety/policy, e.g. wording like 'girl'); try rewording. " + _msg)))

    async def _on_agent(self, resp: PlaywrightResponse) -> None:
        try:
            text = await asyncio.wait_for(resp.text(), timeout=UI_GEN_TIMEOUT_MS / 1000)
        except (asyncio.TimeoutError, PlaywrightError):
            return
        _snip = " ".join(text[:140].split())
        self.agent_bodies.append(f"{resp.request.method} {resp.status} len={len(text)} {_snip}"[:200])
        del self.agent_bodies[:-8]
        log.info("[%s] [GEN-UI] flowCreationAgent status=%d len=%d body=%r", self.acct_id, resp.status, len(text), _snip[:100])
        if resp.status == 429:
            return self._finish("err", _QuotaError("HTTP 429 from Flow agent"))
        if resp.status in (401, 403):
            return self._finish("err", _AuthError(f"Flow session rejected (HTTP {resp.status})"))
        _txt = _unescape_flow_json(text)
        found = list(dict.fromkeys(_LH3_IMG_RE.findall(_txt) + _FLOW_IMG_RE.findall(_txt)))
        if found and not self.ids:
            self._dom_add(found, "flowCreationAgent")

    def _is_mine(self, item: list) -> bool:
        ts = _item_ts(item)
        if self.prompt_norm in " ".join(" ".join(t.split()) for t in _walk_strings(item)):
            if ts is not None:
                return ts >= self.submit_t0 - 5     # همین متن اگر یک دقیقه پیش هم ساخته شده، آن عکسِ قبلی است
            return _item_status(item) == 2      # زمان نامعلوم: فقط «در حال ساخت» قطعاً تازه است
        # ایجنت چت پرامپت را بازنویسی می‌کند → متن ما در آیتم نیست. فقط با زمانِ ساخت (بعد از submit) تطبیق بده.
        return ts is not None and ts >= self.submit_t0 - 5

    def close(self) -> None:
        if self._dom_task is not None:
            self._dom_task.cancel()
        if self._verify_task is not None and not self._verify_task.done():
            self._verify_task.cancel()
        if self._dom_settle is not None:
            self._dom_settle.cancel()
        if self._settle is not None:
            self._settle.cancel()
        if self._fail_timer is not None:
            self._fail_timer.cancel()
        if not self.fut.done():
            self.fut.cancel()

    def _finish(self, kind: str, payload: Any) -> None:
        if self._settle is not None:
            self._settle.cancel()
        if self._dom_settle is not None:
            self._dom_settle.cancel()
        if self._fail_timer is not None:
            self._fail_timer.cancel()
        if not self.fut.done():
            self.fut.set_result((kind, payload))

    def _ok(self) -> None:
        self._finish("ok", [self.urls[i] for i in self.ids if i in self.urls])

    def _absorb(self, items: list[list]) -> None:
        for it in items:
            wf = it[0]
            st = _item_status(it)
            if st is not None and self.statuses.get(wf) != st:
                self.statuses[wf] = st
                log.info("[%s] [GEN-UI] workflow %s status=%s", self.acct_id, wf[:8], st)
            url = _item_image_url(it)
            if url:
                self.urls.setdefault(wf, url)
        if self.ids and not self.loose and all(i in self.urls for i in self.ids):
            self._ok()
        elif len(self.urls) >= self.expected:
            self._ok()
        elif self.urls and self._settle is None:
            self._settle = self.loop.call_later(GEN_SETTLE_S, self._ok)
        elif not self.urls and self._fail_timer is None and any(
            self.statuses.get(i) not in (None, *_RUNNING_STATUSES) for i in self.ids
        ):
            self._fail_timer = self.loop.call_later(GEN_FAIL_GRACE_S, self._check_failed)

    def _check_failed(self) -> None:
        """workflow از حالت «در حال ساخت» خارج شده ولی عکسی نیامده → منتظر timeout نمان."""
        self._fail_timer = None
        if self.fut.done() or self.urls or self.dom_urls:
            return
        bad = {i[:8]: self.statuses.get(i) for i in self.ids
               if self.statuses.get(i) not in (None, *_RUNNING_STATUSES)}
        if not bad:
            return
        log.warning("[%s] [GEN-UI] تولید بدون عکس تمام شد: %s", self.acct_id, bad)
        self._finish("err", HTTPException(
            status_code=422,
            detail=f"Flow finished without an image (workflow status {bad}); most likely rejected by "
                   f"Flow's content/safety filter or failed server-side. Not retried."))

    def on_response(self, resp: PlaywrightResponse) -> None:
        try:
            req = resp.request
            if req.resource_type in ("xhr", "fetch") and len(self.req_seen) < 40:
                _sp = urllib.parse.urlsplit(resp.url)
                _tag = f"{req.method} {_sp.netloc}{_sp.path}"[:90]
                _rp = urllib.parse.parse_qs(_sp.query).get("rpcids")
                if _rp:
                    _tag += f" [{','.join(_rp)}]"
                if _tag not in self.req_seen:
                    self.req_seen.append(_tag)
            if AGENT_URL_FRAG in resp.url:          # webchannel: بدون BATCH_PATH و نتیجه معمولاً با GET می‌آید
                self.agent_seen = True
                self.loop.create_task(self._on_agent(resp))
                return
            if req.method != "POST" or BATCH_PATH not in resp.url:
                return
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(resp.url).query)
            rpc = ",".join(qs.get("rpcids", [])).split(",")
            if SUBMIT_RPC_ID in rpc and not self.ids:
                if MATCH_PROMPT_IN_RPC and not _payload_has_prompt(req.post_data, self.prompt_norm):
                    return
                self.loop.create_task(self._on_submit(resp))
            elif POLL_RPC_ID in rpc:
                self.loop.create_task(self._on_poll(resp))
        except Exception:
            pass

    async def _on_submit(self, resp: PlaywrightResponse) -> None:
        try:
            body = _strip_xssi(await resp.text())
        except PlaywrightError:
            return
        if self.ids or self.fut.done():
            return
        status = resp.status
        log.info("[%s] [GEN-UI] Z9cAtf response status=%d len=%d", self.acct_id, status, len(body))
        if status == 429:
            return self._finish("err", _QuotaError("HTTP 429 from Flow"))
        if status in (401, 403):
            return self._finish("err", _AuthError(f"Flow session rejected (HTTP {status})"))
        items = _gen_items(_parse_batch_rpc(body, SUBMIT_RPC_ID))
        if items:
            self.ids = [it[0] for it in items]
            self._absorb(items)
            return
        # تولید شروع نشد
        if QUOTA_RE.search(body):
            return self._finish("err", _QuotaError(f"quota: {_short(body, 150)}"))
        if len(body) < BUGGED_RESPONSE_MAX_LEN:
            return self._finish("err", _BuggedProject(f"len={len(body)}"))
        if SAFETY_RE.search(body):
            return self._finish("err", HTTPException(
                status_code=422, detail=f"generation blocked (safety/policy): {_rpc_error_reason(body)}"))
        self._finish("err", HTTPException(
            status_code=422, detail=f"Flow did not start a generation: {_rpc_error_reason(body)}"))

    async def _on_poll(self, resp: PlaywrightResponse) -> None:
        try:
            body = _strip_xssi(await resp.text())
        except PlaywrightError:
            return
        items = _gen_items(_parse_batch_rpc(body, POLL_RPC_ID))
        if self.ids and not self.loose:
            mine = [it for it in items if it[0] in self.ids]
        else:
            # UI ایجنت: Z9cAtf نداریم؛ آیتم‌های تازه با همین پرامپت را از خودِ iFxMud برمی‌داریم
            mine = [it for it in items if it[0] in self.ids or self._is_mine(it)]
            new_ids = [it[0] for it in mine if it[0] not in self.ids]
            if new_ids:
                if not self.ids:
                    log.info("[%s] [GEN-UI] iFxMud بدون Z9cAtf: %d workflow تازه پیدا شد", self.acct_id, len(new_ids))
                self.loose = True
                self.ids.extend(new_ids)
        if mine:
            self._absorb(mine)


def _late_key(req: Any) -> str:
    """پرامپت + نسبت: نتیجهٔ دیرهنگامِ یک اندازه به درخواستِ اندازهٔ دیگر داده نشود."""
    return f"{' '.join((req.prompt or '').split())}\x00{(req.aspect or '').strip().lower()}\x00{req.aspect_ratio}"


def _late_take(key: str) -> dict | None:
    """نتیجهٔ دیرهنگام فقط «یک بار» تحویل داده می‌شود؛ درخواستِ بعدی با همان متن یعنی عکسِ تازه."""
    hit = _late_get(key)
    if hit is None:
        return None
    _LATE_RESULTS.pop(key, None)
    return dict(hit)


def _late_get(prompt_norm: str) -> dict | None:
    hit = _LATE_RESULTS.get(prompt_norm)
    if not hit:
        return None
    ts, result = hit
    if time.monotonic() - ts > LATE_RESULT_TTL_S:
        _LATE_RESULTS.pop(prompt_norm, None)
        return None
    return result


def _watch_late_generation(acct: Account, page: Page, fut: "asyncio.Future[PlaywrightResponse]",
                           prompt_norm: str, listener, tracker: "_GenTracker | None" = None) -> None:
    # prompt_norm اینجا کلیدِ _late_key است (پرامپت + نسبت)
    """پس از 504: listenerها را نگه می‌دارد و تا LATE_RESULT_WAIT_S منتظر نتیجه می‌ماند."""
    _PENDING_GENS[prompt_norm] = time.monotonic()

    def _cleanup() -> None:
        _PENDING_GENS.pop(prompt_norm, None)
        with suppress(Exception):
            page.remove_listener("response", listener)
        if tracker is not None:
            with suppress(Exception):
                page.remove_listener("response", tracker.on_response)
            tracker.close()
        if not fut.done():
            fut.cancel()
        while len(_LATE_RESULTS) > 50:
            _LATE_RESULTS.popitem(last=False)

    async def _w() -> None:
        try:
            waiters = {fut} if tracker is None else {fut, tracker.fut}
            done, _pending = await asyncio.wait(
                waiters, timeout=LATE_RESULT_WAIT_S, return_when=asyncio.FIRST_COMPLETED
            )
            result: dict[str, Any] | None = None
            if fut in done and not fut.cancelled():
                raw = await fut.result().text()
                url = _extract_rpc_image_url(_strip_xssi(raw))
                if url:
                    result = {"status": "success", "image_url": url, "late": True,
                              "account_id": acct.id, "project_id": acct.project_id}
            elif tracker is not None and tracker.fut in done and not tracker.fut.cancelled():
                kind, payload = tracker.fut.result()
                if kind == "ok" and payload:
                    result = {"status": "success", "image_url": payload[0], "image_urls": payload,
                              "source": "agent", "late": True,
                              "account_id": acct.id, "project_id": acct.project_id}
            if result:
                _LATE_RESULTS[prompt_norm] = (time.monotonic(), result)
                log.info("[%s] [GEN-UI] نتیجهٔ دیرهنگام ثبت شد: %s", acct.id, result["image_url"][:80])
            else:
                log.info("[%s] [GEN-UI] نتیجهٔ دیرهنگام بدون عکس بود%s.", acct.id,
                         f" ({tracker.summary()})" if tracker else "")
        except Exception:
            pass
        finally:
            _cleanup()

    acct.late_task = asyncio.get_running_loop().create_task(_w())


async def _settle_previous(acct: Account) -> None:
    """ساختِ قبلیِ همین اکانت که تایم‌اوت خورده: عکسش وسطِ این درخواست روی صفحه می‌آید و به نفرِ اشتباه می‌رسید.
    کمی صبر می‌کنیم تا تمام شود؛ نشد ⇒ رهایش می‌کنیم و با پروژهٔ تازه (صفحهٔ خالی) ادامه می‌دهیم."""
    task = acct.late_task
    if task is None or task.done():
        acct.late_task = None
        return
    _jstep("queue", "منتظر تمام‌شدنِ ساختِ قبلی")
    await asyncio.wait({task}, timeout=PENDING_WAIT_S)
    acct.late_task = None
    if task.done():
        return
    log.warning("[%s] [GEN-UI] ساختِ قبلی هنوز تمام نشده → کنار گذاشته شد، پروژهٔ تازه", acct.id)
    task.cancel()
    with suppress(asyncio.CancelledError, Exception):
        await task
    try:
        await _rotate_project(acct, "previous generation still running")
    except _AccountUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001 — چرخش نشد: بررسیِ تازگی هنوز جلوی عکسِ تکراری را می‌گیرد
        log.warning("[%s] [GEN-UI] چرخشِ پروژه نشد: %s", acct.id, exc)


async def _run_pipeline(acct: Account, req: GenerateRequest) -> dict[str, Any]:
    """
    UI-driven generation on the account's live page. داخل acct.lock صدا زده شود.
    Listener is registered BEFORE the submit (no race), filtered to this request's ogiZ0b POST
    (+ prompt match). On timeout the listener stays alive (late-result watcher) instead of
    resetting the page — تولیدِ نیمه‌کاره سهمیه‌اش مصرف شده، پس نتیجه‌اش نگه داشته می‌شود.
    """
    page = acct.page
    if page is None or page.is_closed() or acct.project_id is None:
        raise _AccountDown("page or project not ready.")

    prompt = req.prompt.strip()
    prompt_norm = " ".join(prompt.split())
    late_key = _late_key(req)
    warnings: list[str] = []
    if req.seed is not None:
        warnings.append("seed is ignored in ui mode (FLOW_GEN_MODE=rpc honors it)")
    ratio = await _resolve_aspect(req, acct.id)
    if warnings:
        log.warning("[%s] [GEN-UI] %s", acct.id, "; ".join(warnings))
    log.info("[%s] [GEN-UI] prompt=%.60s", acct.id, prompt)

    # نتیجهٔ دیرهنگامِ همین پرامپت؟ مستقیم برگردان (سهمیه قبلاً سوخته و عکس آماده است)
    cached = _late_take(late_key)
    if cached:
        log.info("[%s] [GEN-UI] نتیجهٔ دیرهنگام از کش برگردانده شد.", acct.id)
        cached["warnings"] = warnings
        return cached

    # همان پرامپت همین الان در حال تولید است؟ (تکرار هم‌زمان بعد از 504) → منتظرش بمان
    pend_ts = _PENDING_GENS.get(late_key)
    if pend_ts and time.monotonic() - pend_ts < LATE_RESULT_WAIT_S:
        deadline = time.monotonic() + max(1.0, min(FLOW_INFLIGHT_WAIT_S, LATE_RESULT_WAIT_S - (time.monotonic() - pend_ts)))
        while time.monotonic() < deadline:
            await asyncio.sleep(1.0)
            cached = _late_take(late_key)
            if cached:
                cached["warnings"] = warnings
                return cached
        raise HTTPException(
            status_code=504,
            detail="generation still running; retry the same prompt to pick up the result.",
        )

    await _settle_previous(acct)
    _jstep("page", "آماده‌سازی صفحهٔ Google Flow")
    await _ensure_project_page(acct, page)
    # خطای قدیمیِ UI (از تلاش قبلی) روی صفحه مانده؟ چتِ خراب‌شده را با ریلود تازه کن تا پرامپتِ جدید
    # روی نشستِ مرده نرود. اگر تولیدِ دیگری در پس‌زمینه است (late-result) ریلود نمی‌کنیم.
    _stale, _stale_txt = await _ui_error_probe(page)
    if _stale and not _PENDING_GENS:
        log.warning("[%s] [GEN-UI] خطای قدیمی UI روی صفحه است (%r) → ریلود برای شروع تمیز", acct.id, _stale_txt[:80])
        with suppress(PlaywrightError):
            await _goto_settled(page, _project_url(acct))
            await page.wait_for_timeout(PROJECT_SETTLE_MS)
    await _simulate_human_activity(page)

    # Flow (Angular) ممکن است بعد از settle هم client-side به صفحهٔ خانه برگردد؛ در خانه کادر پرامپت
    # وجود ندارد و ریلودِ page.url هم فایده‌ای ندارد. اینجا قبل از submit مطمئن می‌شویم داخل پروژه‌ایم.
    await page.wait_for_timeout(1500)
    if not acct.project_id or acct.project_id not in page.url:
        log.warning("[%s] [GEN-UI] صفحه داخل پروژه نیست (url=%s) → ساخت/ورود پروژهٔ جدید", acct.id, page.url)
        try:
            await _rotate_project(acct, "page is on home, not inside a project")
        except RuntimeError as exc:
            raise _AccountDown(f"not inside a project (url={page.url}); rotate failed: {exc}") from exc

    _jstep("settings", "تنظیم نسبت و تعداد عکس")
    await _ensure_image_count(page, acct.id, ratio)   # فقط ۱ عکس (سهمیه‌ی Flow دو برابر مصرف نشود) + نسبت انتخاب‌شده

    loop = asyncio.get_running_loop()
    fut: "asyncio.Future[PlaywrightResponse]" = loop.create_future()

    def _on_response(resp: PlaywrightResponse) -> None:
        if not fut.done() and _is_gen_response(resp, prompt_norm):
            fut.set_result(resp)

    tracker = _GenTracker(acct.id, prompt_norm, loop)
    page.on("response", _on_response)          # مسیر قدیمی: ogiZ0b
    page.on("response", tracker.on_response)   # UI جدید: Z9cAtf + iFxMud
    timed_out = False
    resp: Optional[PlaywrightResponse] = None
    trk: Optional[tuple[str, Any]] = None
    try:
        tracker.err_baseline = (await _ui_error_probe(page))[0]
        tracker.acct = acct
        if len(acct.known_urls) > 3000:
            acct.known_urls.clear()
        acct.known_urls |= await _stable_dom_baseline(page)
        tracker.start_dom_watch(page, acct.known_urls)
        tracker.submit_t0 = time.time()
        _jstep("submit", "وارد کردن پرامپت و ارسال به Flow")
        await _submit_prompt(page, prompt, acct.id)
        tracker.mark_submitted()
        _jstep("model", "منتظر ساخت عکس توسط مدل")
        done, _pending = await asyncio.wait(
            {fut, tracker.fut}, timeout=UI_GEN_TIMEOUT_MS / 1000, return_when=asyncio.FIRST_COMPLETED
        )
        if not done:
            raise asyncio.TimeoutError
        if fut in done:
            resp = fut.result()
        else:
            trk = tracker.fut.result()
    except asyncio.TimeoutError:
        # صفحه ریست نمی‌شود: تولید ممکن است در پس‌زمینه تمام شود؛ watcher نتیجه را
        # کش می‌کند و تلاشِ مجددِ همان پرامپت همان عکس را برمی‌دارد.
        timed_out = True
        log.warning("[%s] [GEN-UI] timeout: %s", acct.id, tracker.summary())
        with suppress(Exception):
            _probe = await _dom_img_probe(page)
            log.warning("[%s] [GEN-UI] img-probe: %s", acct.id, _probe)
            _LAST_GEN_DIAG[acct.id] = {
                "at": time.strftime("%H:%M:%S"),
                "summary": tracker.summary(),
                "imgs_on_page": _probe,
                "reqs_after_submit": tracker.req_seen[-14:],
                "agent_bodies": tracker.agent_bodies[-6:],
                "ui_errors": tracker.ui_errors,
                "prompt_field": _PROMPT_FIELD_SEEN.get(acct.id),
                "recent_logs": _recent_logs(15),
            }
        _watch_late_generation(acct, page, fut, late_key, _on_response, tracker)
        raise HTTPException(
            status_code=504,
            detail=(
                f"no result within {UI_GEN_TIMEOUT_MS}ms ({tracker.summary()}) "
                f"field={(_PROMPT_FIELD_SEEN.get(acct.id) or '?')[:110]!r}; generation may still "
                f"finish in the background — retry the same prompt within "
                f"{int(LATE_RESULT_TTL_S)}s to pick up the image."
            ),
        )
    except PlaywrightError as exc:
        if "closed" in str(exc).lower():
            raise _AccountDown(f"page closed during generation: {exc}") from exc
        raise HTTPException(status_code=500, detail=f"UI automation error: {exc}") from exc
    finally:
        if not timed_out:
            page.remove_listener("response", _on_response)
            page.remove_listener("response", tracker.on_response)
            if not fut.done():
                fut.cancel()
            tracker.close()

    _jstep("result", "دریافت و بررسی نتیجه")
    if resp is None:
        kind, payload = trk  # type: ignore[misc]
        if kind == "err":
            _LAST_GEN_DIAG[acct.id] = {
                "at": time.strftime("%H:%M:%S"),
                "summary": tracker.summary(),
                "error": f"{type(payload).__name__}: {payload}"[:240],
                "agent_bodies": tracker.agent_bodies[-6:],
                "reqs_after_submit": tracker.req_seen[-14:],
                "prompt_field": _PROMPT_FIELD_SEEN.get(acct.id),
            }
            raise payload
        urls: list[str] = payload
        acct.known_urls.update(urls)
        log.info("[%s] [GEN-UI] %d عکس از iFxMud: %s", acct.id, len(urls), urls[0][:80])
        await _save_live_cookies(acct)
        out = {"status": "success", "image_url": urls[0], "image_urls": urls, "source": "agent"}
        if ratio:
            out["aspect"] = ratio
        if warnings:
            out["warnings"] = warnings
        return out

    status = resp.status
    try:
        raw = await resp.text()
    except PlaywrightError as exc:
        raise HTTPException(status_code=502, detail=f"could not read RPC body: {exc}") from exc

    body = _strip_xssi(raw)
    log.info("[%s] [GEN-UI] ogiZ0b response status=%d len=%d", acct.id, status, len(body))
    log.debug("[%s] [GEN-RAW] %.300s", acct.id, body)

    if status == 429:
        raise _QuotaError("HTTP 429 from Flow")
    if status in (401, 403):
        acct.boot_cache = {}
        raise _AuthError(f"Flow session rejected (HTTP {status})")
    if status >= 400:
        raise HTTPException(status_code=502, detail=f"Flow RPC HTTP {status}: {_short(body)}")

    img_url = _extract_rpc_image_url(body)
    if not img_url:
        # ترتیب مهم است: سهمیه (عبارت‌های سخت‌گیرِ مشخص) → پاسخِ کوتاهِ باگ‌خورده →
        # ایمنی. قبلاً regexهای عمومی «policy/blocked» پاسخِ خراب را 422/سهمیه می‌کردند.
        if QUOTA_RE.search(body):
            raise _QuotaError(f"quota: {_short(body, 150)}")
        if len(body) < BUGGED_RESPONSE_MAX_LEN:
            raise _BuggedProject(f"len={len(body)}")
        if SAFETY_RE.search(body):
            raise HTTPException(
                status_code=422, detail=f"generation blocked (safety/policy): {_rpc_error_reason(body)}"
            )
        raise HTTPException(
            status_code=502, detail=f"no image in RPC response: {_rpc_error_reason(body)}"
        )

    log.info("[%s] [GEN-UI] image: %s", acct.id, img_url[:80])
    await _save_live_cookies(acct)
    out = {"status": "success", "image_url": img_url}
    if ratio:
        out["aspect"] = ratio
    if warnings:
        out["warnings"] = warnings
    return out


# ---------------------------------------------------------------------------
# Edit pipeline: آپلود (maseQ) → تولید با referenceImageMediaIds (ogiZ0b)
# ---------------------------------------------------------------------------

_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

_RECAPTCHA_JS = """
async ([siteKey, action]) => {
    if (!window.grecaptcha || !window.grecaptcha.enterprise) {
        throw new Error("grecaptcha not loaded");
    }
    return await window.grecaptcha.enterprise.execute(siteKey, { action: action });
}
"""

# بدنه‌ی عکس‌ها بزرگ است؛ به‌جای جاسازی در سورس JS به‌صورت آرگومان می‌رود.
_BATCH_FETCH_JS = """
async ({url, body, headers}) => {
    const resp = await fetch(url, {
        method: "POST",
        headers: Object.assign({
            "Content-Type": "application/x-www-form-urlencoded;charset=utf-8",
            "X-Same-Domain": "1",
            "X-Goog-AuthUser": "0",
        }, headers || {}),
        credentials: "include",
        body: body,
    });
    if (!resp.ok) {
        throw new Error("HTTP_" + resp.status);
    }
    return await resp.text();
}
"""


async def _get_recaptcha_token(page: Page, action: str) -> str:
    try:
        token = await asyncio.wait_for(
            page.evaluate(_RECAPTCHA_JS, [SITE_KEY, action]),
            timeout=JS_TIMEOUT_MS / 1000,
        )
    except asyncio.TimeoutError:
        raise HTTPException(
            status_code=504, detail=f"زمان اجرای reCAPTCHA به پایان رسید ({JS_TIMEOUT_MS}ms)."
        )
    except Exception as exc:
        err = str(exc)
        if "grecaptcha not loaded" in err or "Cannot read properties" in err:
            raise _AccountDown(f"reCAPTCHA لود نشده. URL: {page.url}") from exc
        raise HTTPException(status_code=500, detail=f"خطا در reCAPTCHA: {err}")
    if not token or not isinstance(token, str):
        raise HTTPException(status_code=500, detail="توکن reCAPTCHA نامعتبر است.")
    return token


def _batch_request(
    rpc_id: str, inner: Any, pid: str, boot: dict[str, str],
    source_path: Optional[str] = None, headers: Optional[dict[str, str]] = None,
) -> dict[str, Any]:
    """url + body یک batchexecute (همان قالب _build_rpc_payload_js) برای page.evaluate."""
    inner_json = json.dumps(inner, separators=(",", ":"), ensure_ascii=False)
    freq = json.dumps([[[rpc_id, inner_json, None, "generic"]]], separators=(",", ":"), ensure_ascii=False)
    params = {
        "rpcids": rpc_id,
        "source-path": source_path or f"/project/{pid}",
        "bl": boot["bl"],
        "hl": "en",
        "_reqid": str(random.randint(1000000, 9999999)),
        "rt": "c",
    }
    if boot.get("sid"):
        params["f.sid"] = boot["sid"]
    return {
        "url": f"{FLOW_ORIGIN}{BATCH_PATH}?{urllib.parse.urlencode(params)}",
        "body": urllib.parse.urlencode({"f.req": freq, "at": boot["at"]}) + "&",
        "headers": headers or {},
    }


async def _batch_fetch(
    acct: Account, page: Page, rpc_id: str, inner: Any, pid: str, timeout_ms: int, what: str,
    source_path: Optional[str] = None, headers: Optional[dict[str, str]] = None,
) -> str:
    """
    batchexecute داخل مرورگر. 401/403 → _AuthError، 429 → _QuotaError.
    HTTP 400 یک‌بار با bootstrap تازه تکرار می‌شود (at کهنه)؛ اگر باز 400 بود یعنی payload رد شده
    → HTTP 502 (اکانت غیرفعال نمی‌شود تا یک layout اشتباه کل استخر را نخواباند).
    """
    for attempt in (1, 2):
        boot = acct.boot_cache
        if not boot.get("at"):
            try:
                boot = await _refresh_boot_tokens(acct)
            except RuntimeError as exc:
                raise _AuthError(str(exc)) from exc
        arg = _batch_request(rpc_id, inner, pid, boot, source_path, headers)
        try:
            raw = await asyncio.wait_for(
                page.evaluate(_BATCH_FETCH_JS, arg), timeout=timeout_ms / 1000
            )
            return raw or ""
        except asyncio.TimeoutError:
            raise HTTPException(status_code=504, detail=f"{what}: زمان درخواست به پایان رسید ({timeout_ms}ms).")
        except Exception as exc:
            err = str(exc)
            if "HTTP_429" in err:
                raise _QuotaError(f"{what}: HTTP 429 از Flow") from exc
            if "HTTP_401" in err or "HTTP_403" in err:
                acct.boot_cache = {}
                raise _AuthError(f"{what}: نشست Google Flow باطل شد ({err})") from exc
            if "HTTP_400" in err:
                if attempt == 1:
                    log.warning("[%s] [EDIT] %s → HTTP 400، bootstrap refresh و تلاش مجدد", acct.id, what)
                    acct.boot_cache = {}
                    continue
                raise HTTPException(
                    status_code=502,
                    detail=f"{what}: HTTP 400 — payload رد شد (چیدمان RPC یا action reCAPTCHA؟).",
                ) from exc
            raise HTTPException(status_code=500, detail=f"{what}: خطا در fetch RPC: {err}") from exc
    raise HTTPException(status_code=502, detail=f"{what}: ناموفق.")  # pragma: no cover


def _parse_batch_rpc(raw: str, rpc_id: str) -> Any:
    """payload داخلی ["wrb.fr", rpc_id, "<json>"] را از پاسخ chunked (rt=c) درمی‌آورد."""
    for line in raw.splitlines():
        line = line.strip()
        if not line.startswith("["):
            continue
        try:
            chunk = json.loads(line)
        except ValueError:
            continue
        if not isinstance(chunk, list):
            continue
        for item in chunk:
            if (
                isinstance(item, list)
                and len(item) > 2
                and item[0] == "wrb.fr"
                and item[1] == rpc_id
                and isinstance(item[2], str)
            ):
                try:
                    return json.loads(item[2])
                except ValueError:
                    return None
    return None


def _short(text: str, n: int = 200) -> str:
    return " ".join((text or "").split())[:n]


async def _upload_reference(
    acct: Account, page: Page, pid: str, b64: str, mime: str, filename: str
) -> str:
    return (await _upload_reference_ex(acct, page, pid, b64, mime, filename))[0]


async def _upload_reference_ex(
    acct: Account, page: Page, pid: str, b64: str, mime: str, filename: str
) -> tuple[str, str]:
    """
    آپلود یک عکس به پروژه (rpc maseQ) → media id.
    inner (از curl کپچر):
      [ctx(token,1), <b64>, mime, 1, null,null,null,null, filename, null, UUID, UUID]
    پاسخ: [[<mediaId>, <projectId>, <uuid>, ...], ...]
    """
    token = await _get_recaptcha_token(page, UPLOAD_RECAPTCHA_ACTION)
    ctx = [None, 22, None, None, None, pid, None, None, None, None, [token, 1]]
    inner = [
        ctx, b64, mime, 1, None, None, None, None, filename, None,
        str(uuid.uuid4()).upper(), str(uuid.uuid4()).upper(),
    ]
    raw = await _batch_fetch(acct, page, UPLOAD_RPC_ID, inner, pid, UPLOAD_TIMEOUT_MS, "upload")
    log.debug("[%s] [UPLOAD-RAW] %.300s", acct.id, raw)

    parsed = _parse_batch_rpc(raw, UPLOAD_RPC_ID)
    media_id: Any = None
    try:
        media_id = parsed[0][0]  # type: ignore[index]
    except (TypeError, IndexError, KeyError):
        pass
    if not (isinstance(media_id, str) and _UUID_RE.match(media_id)):
        if QUOTA_RE.search(raw):
            raise _QuotaError(f"upload: پاسخ سهمیه: {_short(raw, 150)}")
        raise HTTPException(status_code=502, detail=f"آپلود عکس ناموفق. پاسخ خام: {_short(raw)}")
    wf_id: Any = None
    try:
        wf_id = parsed[0][2]  # type: ignore[index]   # [mediaId, projectId, workflowId, ...]
    except (TypeError, IndexError, KeyError):
        pass
    if not (isinstance(wf_id, str) and _UUID_RE.match(wf_id)):
        wf_id = str(uuid.uuid4())
    log.info("[%s] [EDIT] عکس آپلود شد → media_id=%s workflow=%s (%d bytes b64)", acct.id, media_id, wf_id, len(b64))
    return media_id, wf_id


def _fill_template(node: Any, vals: dict[str, Any]) -> Any:
    """placeholderهای __X__ را در درخت JSON جایگزین می‌کند (مطابقت کامل → مقدار تایپ‌دار؛ داخل رشته → متنی)."""
    if isinstance(node, str):
        if node in vals:
            return json.loads(json.dumps(vals[node]))
        for key, val in vals.items():
            if key in node and isinstance(val, (str, int)):
                node = node.replace(key, json.dumps(str(val), ensure_ascii=False)[1:-1])
        return node
    if isinstance(node, list):
        return [_fill_template(x, vals) for x in node]
    if isinstance(node, dict):
        return {k: _fill_template(v, vals) for k, v in node.items()}
    return node


def _load_edit_template() -> Any:
    try:
        raw = _read_text(EDIT_TEMPLATE_FILE)
    except OSError:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise HTTPException(
            status_code=500, detail=f"{EDIT_TEMPLATE_FILE} JSON معتبر نیست: {exc}"
        ) from exc


def _build_edit_inner(
    pid: str, prompt: str, seed: int, aspect_val: int, count: int, thinking: str,
    token: str, ref_ids: list[str],
) -> Any:
    ctx = [None, 22, None, None, None, pid, None, None, None, None, [token, 1]]
    u1, u2, u3 = (str(uuid.uuid4()).upper() for _ in range(3))

    template = _load_edit_template()
    if template is not None:
        return _fill_template(
            template,
            {
                "__PID__": pid, "__PROMPT__": prompt, "__TOKEN__": token,
                "__SEED__": seed, "__ASPECT__": aspect_val, "__COUNT__": count,
                "__THINK__": thinking, "__REFS__": ref_ids,
                "__REFS_WRAPPED__": [[r] for r in ref_ids],
                "__U1__": u1, "__U2__": u2, "__U3__": u3,
            },
        )

    # UNVERIFIED: چیدمان حدسی = ogiZ0b تولید + refs در idx 9 و thinkingLevel در idx 10.
    # با FLOW_EDIT_TEMPLATE_FILE (نمونه‌ی واقعی) جایگزین می‌شود.
    log.warning("[EDIT] %s پیدا نشد — چیدمان حدسی ogiZ0b استفاده شد.", EDIT_TEMPLATE_FILE)
    return [
        None,
        [[
            None, None, None, seed, aspect_val, MODEL_KEY, None, ctx,
            [[[prompt]]], [[r] for r in ref_ids], thinking, None, u1, u2, 4,
        ]],
        1,
        ctx,
        [u3],
    ]


# ── ادیت به‌روش خودِ ادیتور Flow (کپچر FLOW-REC: صفحهٔ /project/<pid>/edit/<workflow>) ─────────────
#   ۱) maseQ: آپلود عکس → media_id + workflow_id
#   ۲) Z9cAtf: ثبت ادیت. عکس پایه = baseImageMediaId (آیتم [media,null,null,null,2])، پاسخ فقط id تولید را می‌دهد
#   ۳) iFxMud: پول هر ~۳ثانیه با [[genId],null,null,[1]] تا آدرس عکس (lh3.../asb/...) بیاید (وضعیت [2]→[3])
# FLOW_EDIT_MODE=legacy → مسیر قدیمیِ ogiZ0b (نیاز به edit_template.json).
EDIT_MODE = os.environ.get("FLOW_EDIT_MODE", "editor").strip().lower()
EDIT_RPC_ID = "Z9cAtf"
POLL_RPC_ID = "iFxMud"
EDIT_MODEL = os.environ.get("FLOW_EDIT_MODEL", "BELUGA_THINKING_MED")
EDIT_POLL_TIMEOUT_S = float(os.environ.get("FLOW_EDIT_POLL_TIMEOUT_S", "240"))   # مدل thinking گاهی >150s طول می‌کشد
EDIT_FAIL_GRACE_S = float(os.environ.get("FLOW_EDIT_FAIL_GRACE_S", "12"))      # خروج از وضعیت «در حال ساخت» بدون عکس → شکست سریع
EDIT_POLL_INTERVAL_S = float(os.environ.get("FLOW_EDIT_POLL_INTERVAL_S", "3"))
_EDIT_HEADERS = {"x-goog-ext-353267353-jspb": "[null,null,null,376094]"}   # در کپچرِ Z9cAtf/as29s هست


def _build_editor_inner(
    pid: str, wf_id: str, prompt: str, seed: int, aspect_val: int, token: str, base_id: str, extra_ids: list[str],
) -> Any:
    ctx = [None, 22, None, None, wf_id, pid, None, None, None, None, [token, 1]]
    bases = [[base_id, None, None, None, 2]] + [[x, None, None, None, 1] for x in extra_ids]   # extras: UNVERIFIED (flag 1)
    item = [
        None, None, bases, seed, aspect_val, EDIT_MODEL, None, ctx,
        [[[prompt]]], None, None, None, None,
        str(uuid.uuid4()).upper(), 3, None, None, 1,
    ]
    return [[item], None, ctx, [str(uuid.uuid4()).upper()]]


async def _run_edit_editor(acct: Account, req: EditRequest) -> dict[str, Any]:
    page = acct.page
    if page is None or page.is_closed() or acct.project_id is None:
        raise _AccountDown("صفحه یا پروژه‌ی اکانت آماده نیست.")
    pid = acct.project_id
    await _simulate_human_activity(page)

    _a = (req.aspect or "").strip().lower()
    aspect_val = req.aspect_ratio
    if _a in ASPECT_MAP:
        aspect_val = ASPECT_MAP[_a]
    elif _a == "auto" or (not _a and AUTO_ASPECT_ON and "aspect_ratio" not in _fields_set(req)):
        aspect_val = _nearest_known_aspect_val(req.image_b64) or req.aspect_ratio
        log.info("[%s] [EDIT] aspect خودکار از ابعاد عکس ورودی → %d", acct.id, aspect_val)
    uploads: list[tuple[str, str, str]] = [(req.image_b64, req.mime, req.filename)]
    for extra in req.extra_images_b64[:EDIT_MAX_REFS]:
        uploads.append((extra, "image/jpeg", f"IMG_{random.randint(1000, 9999)}.jpeg"))
    ref_ids: list[str] = []
    wf_id = ""
    for i, (b64, mime, fname) in enumerate(uploads):
        _jstep("upload", f"آپلود عکس {i + 1} از {len(uploads)}" if len(uploads) > 1 else "آپلود عکس به Flow")
        mid, wf = await _upload_reference_ex(acct, page, pid, b64, mime, fname)
        ref_ids.append(mid)
        if i == 0:
            wf_id = wf
    src_path = f"/project/{pid}/edit/{wf_id}"

    _jstep("captcha", "گرفتن توکن امنیتی (reCAPTCHA)")
    token = await _get_recaptcha_token(page, RECAPTCHA_ACTION)
    seed = req.seed if req.seed is not None else random.randint(100_000_000, 999_999_999)
    prompt = req.prompt.strip()
    log.info("[%s] [EDIT] ادیتور — seed=%d aspect=%d refs=%d model=%s prompt=%.60s",
             acct.id, seed, aspect_val, len(ref_ids), EDIT_MODEL, prompt)

    inner = _build_editor_inner(pid, wf_id, prompt, seed, aspect_val, token, ref_ids[0], ref_ids[1:])
    _jstep("submit", "ثبت درخواست ادیت در Flow")
    _SUBMITTED.add(acct.id)
    raw = await _batch_fetch(acct, page, EDIT_RPC_ID, inner, pid, GENERATE_TIMEOUT_MS, "edit",
                             source_path=src_path, headers=_EDIT_HEADERS)
    log.info("[%s] [EDIT] %s پاسخ دریافت شد (len=%d)", acct.id, EDIT_RPC_ID, len(raw))

    gen_id: Any = None
    parsed = _parse_batch_rpc(raw, EDIT_RPC_ID)
    with suppress(TypeError, IndexError, KeyError):
        gen_id = parsed[0][0][0]  # type: ignore[index]
    if not (isinstance(gen_id, str) and _UUID_RE.match(gen_id)):
        log.warning("[%s] [EDIT] پاسخ خام Z9cAtf (len=%d): %s", acct.id, len(raw), _short(raw, 300))
        if QUOTA_RE.search(raw):
            raise _QuotaError(f"edit: پاسخ سهمیه: {_short(raw, 150)}")
        if SAFETY_RE.search(raw):
            raise HTTPException(status_code=422, detail=f"ادیت مسدود شد (safety): {_short(raw, 160)}")
        raise HTTPException(status_code=502, detail=f"ثبت ادیت ناموفق. پاسخ خام: {_short(raw, 200)}")
    log.info("[%s] [EDIT] ادیت ثبت شد → gen_id=%s؛ شروع پول %s", acct.id, gen_id, POLL_RPC_ID)

    _jstep("model", "منتظر ادیت عکس توسط مدل")
    deadline = time.monotonic() + EDIT_POLL_TIMEOUT_S
    urls: list[str] = []
    polls = 0
    praw = ""
    last_status: Optional[int] = None
    left_running_at: Optional[float] = None   # لحظه‌ای که وضعیت از «در حال ساخت» خارج شد
    while time.monotonic() < deadline:
        await asyncio.sleep(EDIT_POLL_INTERVAL_S)
        polls += 1
        praw = await _batch_fetch(acct, page, POLL_RPC_ID, [[gen_id], None, None, [1]], pid, 30_000,
                                  "edit-poll", source_path=src_path)
        _jdetail(f"بررسی شمارهٔ {polls}")
        # فقط عکسِ خودِ همین ادیت (gen_id)؛ تا وقتی «در حال ساخت» است، آدرس‌های پاسخ مالِ عکسِ ورودی‌اند نه نتیجه
        _own = None
        with suppress(Exception):
            _own = next((it for it in _gen_items(_parse_batch_rpc(praw, POLL_RPC_ID)) if it[0] == gen_id), None)
        if _own is None:
            urls = _extract_image_urls(praw, tuple(ref_ids))
        elif _item_status(_own) not in _RUNNING_STATUSES:
            _u = _item_image_url(_own)
            urls = [_u] if _u else _extract_image_urls(json.dumps(_own), tuple(ref_ids))
        else:
            urls = []
        if urls:
            break
        if QUOTA_RE.search(praw):
            raise _QuotaError(f"edit-poll: پاسخ سهمیه: {_short(praw, 150)}")
        if SAFETY_RE.search(praw):
            raise HTTPException(status_code=422, detail=f"ادیت مسدود شد (safety): {_short(praw, 160)}")

        # وضعیت آیتم خودمان (item[5][8][0]): 2/6 = در حال ساخت، 3 = تمام؛ غیر از این‌ها بدون عکس = شکست
        status: Optional[int] = None
        with suppress(Exception):
            for it in _gen_items(_parse_batch_rpc(praw, POLL_RPC_ID)):
                if it[0] == gen_id:
                    status = _item_status(it)
                    break
        if status != last_status:
            log.info("[%s] [EDIT] وضعیت ادیت %s: %s → %s (poll %d) raw=%s",
                     acct.id, gen_id[:8], last_status, status, polls, _short(praw, 900))
            last_status = status
        if status is not None and status not in _RUNNING_STATUSES:
            if left_running_at is None:
                left_running_at = time.monotonic()
            elif time.monotonic() - left_running_at >= EDIT_FAIL_GRACE_S:
                log.warning("[%s] [EDIT] ادیت بدون عکس تمام شد (status=%s). پاسخ خام: %s",
                             acct.id, status, _short(praw, 1500))
                raise HTTPException(
                    status_code=422,
                    detail=(f"Flow ادیت را بدون عکس تمام کرد (status={status}). "
                            f"معمولاً یعنی فیلتر محتوا/کپی‌رایت (مثلاً کاراکتر برند‌دار مثل Minion) یا خطای سمت Flow. "
                            f"(gen_id={gen_id})"),
                )
        else:
            left_running_at = None
        if polls % 5 == 0:
            log.info("[%s] [EDIT] هنوز در حال ساخت… (poll %d، %.0fs، status=%s)", acct.id, polls,
                     EDIT_POLL_TIMEOUT_S - (deadline - time.monotonic()), status)
    if not urls:
        log.warning("[%s] [EDIT] پول بعد از %d بار نتیجه نداد (status=%s). آخرین پاسخ: %s",
                    acct.id, polls, last_status, _short(praw, 1500))
        raise HTTPException(
            status_code=504,
            detail=f"ادیت در {EDIT_POLL_TIMEOUT_S:.0f}s آماده نشد (status={last_status}, gen_id={gen_id}).",
        )

    _jstep("result", "دریافت و بررسی نتیجه")
    log.info("[%s] [EDIT] ✅ %d تصویر پس از %d پول: %s", acct.id, len(urls), polls, urls[0][:80])
    await _save_live_cookies(acct)
    return {
        "status": "ok", "mode": "edit", "image_url": urls[0], "image_urls": urls, "seed": seed,
        "aspect_ratio": aspect_val, "prompt": prompt, "reference_ids": ref_ids, "generation_id": gen_id,
    }


async def _run_edit_pipeline(acct: Account, req: EditRequest) -> dict[str, Any]:
    """یک دور کامل ویرایش روی پروژه‌ی فعال اکانت. داخل acct.lock صدا زده شود."""
    if EDIT_MODE != "legacy":
        return await _run_edit_editor(acct, req)
    page = acct.page
    if page is None or page.is_closed() or acct.project_id is None:
        raise _AccountDown("صفحه یا پروژه‌ی اکانت آماده نیست.")
    pid = acct.project_id

    await _simulate_human_activity(page)

    # ── 1. آپلود عکس اصلی + مرجع‌ها (ترتیب: اصلی اول) ────────────────
    uploads: list[tuple[str, str, str]] = [(req.image_b64, req.mime, req.filename)]
    for extra in req.extra_images_b64[:EDIT_MAX_REFS]:
        uploads.append((extra, "image/jpeg", f"IMG_{random.randint(1000, 9999)}.jpeg"))

    ref_ids: list[str] = []
    for _i, (b64, mime, fname) in enumerate(uploads):
        _jstep("upload", f"آپلود عکس {_i + 1} از {len(uploads)}" if len(uploads) > 1 else "آپلود عکس به Flow")
        ref_ids.append(await _upload_reference(acct, page, pid, b64, mime, fname))

    # ── 2. reCAPTCHA تازه برای تولید ────────────────────────────────
    _jstep("captcha", "گرفتن توکن امنیتی (reCAPTCHA)")
    token = await _get_recaptcha_token(page, RECAPTCHA_ACTION)
    log.info("[%s] [EDIT] توکن reCAPTCHA دریافت شد (len=%d)", acct.id, len(token))

    seed = req.seed if req.seed is not None else random.randint(100_000_000, 999_999_999)
    prompt = req.prompt.strip()
    log.info(
        "[%s] [EDIT] تولید — seed=%d aspect=%d refs=%d think=%s prompt=%.60s",
        acct.id, seed, req.aspect_ratio, len(ref_ids), req.thinking_level, prompt,
    )

    inner = _build_edit_inner(
        pid, prompt, seed, req.aspect_ratio, req.count, req.thinking_level, token, ref_ids
    )
    _jstep("model", "ثبت درخواست و منتظر ادیت توسط مدل")
    _SUBMITTED.add(acct.id)
    raw_text = await _batch_fetch(acct, page, RPC_ID, inner, pid, GENERATE_TIMEOUT_MS, "edit")
    log.info("[%s] [EDIT] پاسخ batchexecute دریافت شد (len=%d)", acct.id, len(raw_text))
    log.debug("[%s] [EDIT-RAW] %.300s", acct.id, raw_text)

    # ── 3. استخراج URL (عکس‌های مرجع حذف می‌شوند) ───────────────────
    urls = _extract_image_urls(raw_text, tuple(ref_ids))
    if not urls:
        log.warning("[%s] [EDIT] URL تصویر استخراج نشد، bootstrap refresh...", acct.id)
        with suppress(Exception):
            await _refresh_boot_tokens(acct)
        if QUOTA_RE.search(raw_text):
            raise _QuotaError(f"پاسخ سهمیه: {_short(raw_text, 150)}")
        log.warning("[%s] [EDIT] پاسخ خام (len=%d): %s", acct.id, len(raw_text), _short(raw_text, 300))
        if _load_edit_template() is None:
            # چیدمان حدسی رد شده؛ مشکل پروژه نیست → چرخش پروژه بی‌فایده است و ~۶۰ثانیه وقت می‌سوزاند
            raise HTTPException(
                status_code=501,
                detail=(f"{EDIT_TEMPLATE_FILE} وجود ندارد و چیدمان حدسی ادیت توسط Flow رد شد. "
                        f"باید نمونهٔ واقعیِ درخواست ogiZ0b همراه عکس مرجع (cURL) به‌صورت template گذاشته شود. "
                        f"پاسخ خام: {_short(raw_text, 160)}"),
            )
        if len(raw_text) < BUGGED_RESPONSE_MAX_LEN:
            raise _BuggedProject(f"len={len(raw_text)}")
        raise HTTPException(
            status_code=502, detail=f"ویرایش تصویری تولید نکرد. پاسخ خام: {_short(raw_text)}"
        )

    log.info("[%s] [EDIT] ✅ %d تصویر: %s", acct.id, len(urls), urls[0][:80])
    await _save_live_cookies(acct)

    return {
        "status": "ok",
        "mode": "edit",
        "image_url": urls[0],
        "image_urls": urls,
        "seed": seed,
        "aspect_ratio": req.aspect_ratio,
        "prompt": prompt,
        "reference_ids": ref_ids,
    }


async def _generate_on(acct: Account, req: Any, pipeline: Any = _run_pipeline) -> dict[str, Any]:
    """
    اجرای pipeline (پیش‌فرض: تولید) روی یک اکانت (با lock اختصاصی خودش).
    _AccountUnavailable به caller (failover) پرت می‌شود؛ HTTPException مستقیم به کلاینت.
    """
    if acct.lock.locked():
        _jdetail("اکانت مشغول کارِ قبلیه؛ منتظر نوبت")
    async with acct.lock:
        if acct.context is not None and (acct.crashed or acct.page is None or acct.page.is_closed()):
            await _recover_account_page(acct)
            if acct.page is not None and not acct.crashed:
                with suppress(PlaywrightError):
                    await _goto_settled(acct.page, _project_url(acct))
        page = acct.page
        if page is None or page.is_closed():
            raise _AccountDown("صفحه‌ی مرورگر آماده نیست.")
        if not _session_ok(page.url):
            raise _AuthError(f"کوکی‌ها منقضی شده‌اند. URL فعلی: {page.url}")

        # ── چرخش پیش‌دستانه‌ی پروژه ───────────────────────────────────
        if acct.image_count >= MAX_IMAGES_PER_PROJECT:
            try:
                _jstep("rotate", "ساخت پروژهٔ تازه در Flow (پروژهٔ قبلی پر شده)")
                await _rotate_project(acct, f"سقف {MAX_IMAGES_PER_PROJECT} تصویر پر شد")
            except _AccountUnavailable:
                raise
            except Exception as exc:
                # ادامه روی پروژه‌ی قبلی؛ شمارنده صفر می‌شود تا هر درخواست rotate نخورد
                log.warning("[%s] [GEN] rotate پیش‌دستانه ناموفق: %s", acct.id, exc)
                acct.image_count = 0

        bugged_retried = False
        auth_retried = False
        crash_retried = False
        while True:
            _jstep("session", "آماده‌سازی اکانت و شروع کار")
            try:
                _SUBMITTED.discard(acct.id)
                try:
                    result = await pipeline(acct, req)
                except Exception as exc:
                    if not _is_crash(exc, acct):
                        raise
                    log.warning("[%s] [GEN] Page crashed: %s", acct.id, str(exc)[:160])
                    recovered = await _recover_account_page(acct)
                    if acct.id in _SUBMITTED:   # ارسال شده: نه تکرار، نه failover (سهمیه دوبار نسوزد)
                        raise HTTPException(status_code=502, detail="page crashed after submit; not resubmitted.") from exc
                    if not recovered or crash_retried:
                        raise _AccountDown(f"page crashed during generation: {str(exc)[:200]}") from exc
                    crash_retried = True
                    with suppress(PlaywrightError):
                        await _goto_settled(acct.page, _project_url(acct))
                    continue
            except _BuggedProject as bug:
                log.warning("[%s] [GEN] پاسخ کوتاه (%s) — پروژه باگ‌خورده", acct.id, bug)
                if bugged_retried:
                    raise HTTPException(
                        status_code=502,
                        detail=f"پاسخ باگ‌خورده حتی روی پروژه‌ی جدید ({bug}).",
                    )
                bugged_retried = True
                try:
                    _jstep("rotate", "پاسخ خراب بود؛ ساخت پروژهٔ تازه و تلاش دوباره")
                    await _rotate_project(acct, "پاسخ باگ‌خورده")
                except _AccountUnavailable:
                    raise
                except Exception as exc:
                    raise HTTPException(status_code=502, detail=str(exc))
                continue
            except _AuthError as err:
                # یک بار bootstrap تازه و تلاش مجدد روی همین اکانت؛ بعدش failover
                if auth_retried:
                    raise
                auth_retried = True
                acct.boot_cache = {}
                try:
                    await _refresh_boot_tokens(acct)
                except Exception:
                    raise err
                continue
            except (HTTPException, _AccountUnavailable):
                raise
            except Exception as exc:  # noqa: BLE001
                # خطای پیش‌بینی‌نشده (مثلاً KeyError/PlaywrightError) → به‌جای «Internal Server Error» خام،
                # نوع و متن خطا در detail می‌آید (ربات در پیوی ادمین نشانش می‌دهد) و traceback لاگ می‌شود.
                log.exception("[%s] [GEN] خطای پیش‌بینی‌نشده در %s", acct.id, getattr(pipeline, "__name__", "pipeline"))
                if isinstance(exc, PlaywrightError) and "closed" in str(exc).lower():
                    raise _AccountDown(f"page closed: {exc}") from exc
                raise HTTPException(
                    status_code=500,
                    detail=f"{getattr(pipeline, '__name__', 'pipeline')}: {type(exc).__name__}: {str(exc)[:300]}",
                ) from exc

            # شمارش واقعی: /edit با count=4 چهار عکس می‌سازد؛ قبلاً همیشه ۱ اضافه
            # می‌شد و چرخشِ پیش‌دستانهٔ پروژه دیر اتفاق می‌افتاد.
            n_images = max(1, len(result.get("image_urls") or []))
            acct.image_count += n_images
            acct.total_images += n_images
            log.info(
                "[%s] [GEN] تصویر %d/%d در پروژه‌ی %s",
                acct.id, acct.image_count, MAX_IMAGES_PER_PROJECT, acct.project_id,
            )
            result["account_id"] = acct.id
            result["project_id"] = acct.project_id
            return result


# ---------------------------------------------------------------------------
# Chromium auto-install (روی هاست‌هایی که بیلد، مرورگر را نصب نکرده)
# ---------------------------------------------------------------------------

async def _run_playwright_cli(*args: str) -> int:
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "playwright", *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    out, _ = await proc.communicate()
    for line in out.decode(errors="replace").splitlines():
        if line.strip():
            log.info("[playwright-cli] %s", line)
    return proc.returncode or 0


async def _launch_chromium(pw: Any, **kwargs: Any) -> Any:
    """launch با خودترمیمی: نبودن باینری مرورگر یا کتابخانه‌های سیستمی را نصب و دوباره تلاش می‌کند."""
    browser_installed = False
    deps_installed = False
    last_exc: Optional[Exception] = None
    for _ in range(3):
        try:
            return await pw.chromium.launch(**kwargs)
        except PlaywrightError as exc:
            last_exc = exc
            msg = str(exc)
            missing_libs = "missing dependencies" in msg or "error while loading shared libraries" in msg
            missing_binary = "Executable doesn't exist" in msg
            if missing_binary and not browser_installed:
                log.warning("⚠️ Chromium نصب نیست؛ در حال اجرای «playwright install chromium» (۱ تا ۲ دقیقه)...")
                browser_installed = True
                if await _run_playwright_cli("install", "chromium") != 0:
                    break
            elif missing_libs and not deps_installed:
                log.warning("⚠️ کتابخانه‌های سیستمی ناقص است؛ در حال اجرای «playwright install-deps chromium»...")
                deps_installed = True
                if await _run_playwright_cli("install-deps", "chromium") != 0:
                    log.error(
                        "نصب کتابخانه‌های سیستمی خودکار ممکن نشد. باید در Build/Dockerfile هاست "
                        "دستور «playwright install --with-deps chromium» اجرا شود."
                    )
                    break
            else:
                break
    assert last_exc is not None
    raise last_exc


# ---------------------------------------------------------------------------
# Storage self-check — آیا LIVE_DIR بین دیپلوی/ری‌استارت واقعاً می‌ماند؟
# ---------------------------------------------------------------------------
_STORAGE_INFO: dict[str, Any] = {}


def _storage_boot_check() -> None:
    """یک فایل marker در LIVE_DIR نگه می‌دارد و شمارندهٔ بوت را بالا می‌برد.
    اگر بعد از هر دیپلوی boot_count دوباره ۱ شد، یعنی دیسک موقتی است و کوکیِ چرخیده
    (و fp/project) هر بار گم می‌شود → LIVE_COOKIES_DIR را روی volume دائمی بگذار.
    نتیجه در لاگ (WARNING → پیوی ربات) و در /debug/info و /health(با توکن) می‌آید."""
    marker = os.path.join(LIVE_DIR, ".boot_marker.json")
    prev: Any = None
    try:
        with open(marker, encoding="utf-8") as f:
            prev = json.load(f)
    except (OSError, ValueError):
        prev = None
    prev_ok = isinstance(prev, dict)
    count = int(prev.get("count", 0)) + 1 if prev_ok else 1
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    _STORAGE_INFO.update({
        "live_dir": LIVE_DIR,
        "live_dir_from_env": bool(os.environ.get("LIVE_COOKIES_DIR")),
        "boot_count": count,
        "previous_boot": prev.get("at") if prev_ok else None,
        "persistent": bool(prev_ok),
    })
    try:
        tmp = marker + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"count": count, "at": now}, f)
        os.replace(tmp, marker)
        _kv_push_file(marker)
    except OSError as exc:
        _STORAGE_INFO["persistent"] = False
        log.warning("[STORAGE] نوشتن در LIVE_DIR (%s) ممکن نیست: %s", LIVE_DIR, exc)
        return
    if prev_ok:
        log.info("[STORAGE] ✅ LIVE_DIR=%s ماندگار است (بوت #%d، بوت قبلی %s).", LIVE_DIR, count, prev.get("at"))
    else:
        log.warning(
            "[STORAGE] marker قبلی در %s نبود: یا اولین اجراست یا این مسیر با دیپلوی/ری‌استارت پاک می‌شود "
            "(در این صورت کوکی‌های چرخیده‌شده، fp و project هر بار گم می‌شوند و نشست منقضی می‌شود). "
            "اگر بعد از ری‌استارتِ بعدی هم همین پیام آمد → LIVE_COOKIES_DIR را روی volume دائمی بگذار "
            "(مثلاً /data/flow_live).", LIVE_DIR,
        )
    if not os.environ.get("LIVE_COOKIES_DIR"):
        if LIVE_DIR.startswith(tempfile.gettempdir()):
            log.warning("[STORAGE] ولوم دائمی پیدا نشد؛ LIVE_DIR=%s موقتی است. LIVE_COOKIES_DIR را روی مسیر mount ولوم بگذار.", LIVE_DIR)
        else:
            log.info("[STORAGE] LIVE_DIR خودکار انتخاب شد: %s", LIVE_DIR)


# ---------------------------------------------------------------------------
# آرشیو و بازنشر ایموجی پرمیوم تلگرام (pyTelegramBotAPI sync + SQLite)
# فعال‌سازی: env به نام‌های ARCHIVE_BOT_TOKEN و ARCHIVE_CHAT_ID (بدون آن‌ها غیرفعال است)
# ---------------------------------------------------------------------------

try:
    import telebot
    from telebot.apihelper import ApiTelegramException
    from telebot.types import ReactionTypeEmoji
except ImportError:  # بدون pyTelegramBotAPI فقط قابلیت آرشیو خاموش می‌ماند
    telebot = None  # type: ignore[assignment]
    ReactionTypeEmoji = None  # type: ignore[assignment,misc]

    class ApiTelegramException(Exception):  # type: ignore[no-redef]
        error_code = None
        result_json: dict = {}

try:
    from telebot.types import ReplyParameters
except ImportError:
    ReplyParameters = None  # type: ignore[assignment,misc]
try:
    from PIL import Image, ImageDraw, ImageFont
except ImportError:  # بدون Pillow فقط /banner غیرفعال می‌شود
    Image = ImageDraw = ImageFont = None  # type: ignore[assignment]
try:
    import arabic_reshaper
    from bidi.algorithm import get_display as _bidi_display
except ImportError:  # بدون این دو، متن فارسی/عربی درست متصل نمی‌شود
    arabic_reshaper = None  # type: ignore[assignment]
    _bidi_display = None  # type: ignore[assignment]

DB_PATH = os.environ.get("EMOJI_BANK_DB", "emoji_bank.db")
REACTION_EMOJI = "👍"
_SAVE_RE = re.compile(r"^#save\s+(\S+)", re.IGNORECASE)
_CONTENT_TYPES = [
    "text", "photo", "video", "animation", "document", "audio", "voice",
    "video_note", "sticker", "poll", "contact", "location", "venue",
]
_MAX_EMOJI_IDS_PER_REQUEST = 200

_db_lock = threading.Lock()


# ---------------------------------------------------------------------------
# SQLite
# ---------------------------------------------------------------------------

def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    """جدول آرشیو را (در صورت نبودن) می‌سازد."""
    with _db_lock, closing(_connect()) as conn, conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS emoji_archive (
                id                INTEGER PRIMARY KEY AUTOINCREMENT,
                key_name          TEXT    NOT NULL UNIQUE,
                archive_chat_id   INTEGER NOT NULL,
                message_id        INTEGER NOT NULL,
                custom_emoji_ids  TEXT    NOT NULL DEFAULT '[]',
                created_at        TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )


def _save_record(key_name: str, archive_chat_id: int, message_id: int, emoji_ids: list[str]) -> None:
    init_db()
    with _db_lock, closing(_connect()) as conn, conn:
        conn.execute(
            """
            INSERT INTO emoji_archive (key_name, archive_chat_id, message_id, custom_emoji_ids)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(key_name) DO UPDATE SET
                archive_chat_id  = excluded.archive_chat_id,
                message_id       = excluded.message_id,
                custom_emoji_ids = excluded.custom_emoji_ids,
                created_at       = CURRENT_TIMESTAMP
            """,
            (key_name, int(archive_chat_id), int(message_id), json.dumps(emoji_ids, ensure_ascii=False)),
        )


def get_record(key_name: str) -> Optional[dict[str, Any]]:
    """رکورد متناظر با key_name را برمی‌گرداند (یا None)."""
    init_db()
    with _db_lock, closing(_connect()) as conn:
        row = conn.execute(
            "SELECT key_name, archive_chat_id, message_id, custom_emoji_ids, created_at "
            "FROM emoji_archive WHERE key_name = ?",
            (key_name,),
        ).fetchone()
    if row is None:
        return None
    rec = dict(row)
    try:
        rec["custom_emoji_ids"] = json.loads(rec["custom_emoji_ids"] or "[]")
    except (TypeError, ValueError):
        rec["custom_emoji_ids"] = []
    return rec


def list_keys() -> list[str]:
    init_db()
    with _db_lock, closing(_connect()) as conn:
        rows = conn.execute("SELECT key_name FROM emoji_archive ORDER BY key_name").fetchall()
    return [r["key_name"] for r in rows]


def delete_record(key_name: str) -> bool:
    init_db()
    with _db_lock, closing(_connect()) as conn, conn:
        cur = conn.execute("DELETE FROM emoji_archive WHERE key_name = ?", (key_name,))
        return cur.rowcount > 0


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _call_with_retry(func, *args, **kwargs):
    """یک بار روی 429 (Too Many Requests) بعد از retry_after دوباره تلاش می‌کند."""
    try:
        return func(*args, **kwargs)
    except ApiTelegramException as exc:
        if getattr(exc, "error_code", None) != 429:
            raise
        retry_after = 1
        try:
            retry_after = int(exc.result_json.get("parameters", {}).get("retry_after", 1))
        except Exception:
            pass
        time.sleep(min(max(retry_after, 1), 30))
        return func(*args, **kwargs)


def _extract_custom_emoji_ids(message: Any) -> list[str]:
    """custom_emoji_idهای یکتا (با حفظ ترتیب) از entities متن یا caption."""
    entities = list(message.entities or []) + list(message.caption_entities or [])
    seen: dict[str, None] = {}
    for ent in entities:
        if getattr(ent, "type", None) == "custom_emoji":
            cid = getattr(ent, "custom_emoji_id", None)
            if cid:
                seen.setdefault(str(cid), None)
    return list(seen)


def _first_line(message: Any) -> str:
    text = message.text or message.caption or ""
    return text.split("\n", 1)[0].strip()


def _react(bot: telebot.TeleBot, chat_id: int, message_id: int) -> None:
    try:
        _call_with_retry(bot.set_message_reaction, chat_id, message_id, [ReactionTypeEmoji(REACTION_EMOJI)])
    except ApiTelegramException as exc:
        log.warning("ثبت ری‌اکشن ناموفق (chat=%s msg=%s): %s", chat_id, message_id, exc)
    except Exception as exc:  # نسخه‌ی قدیمی کتابخانه بدون set_message_reaction
        log.warning("ری‌اکشن پشتیبانی نشد: %s: %s", type(exc).__name__, exc)


# ---------------------------------------------------------------------------
# 2) ثبت خودکار از چت آرشیو
# ---------------------------------------------------------------------------

def register_archive_handlers(bot: telebot.TeleBot, archive_chat_id: int) -> None:
    """
    هر پیامِ ارسالی (یا ویرایش‌شده) در archive_chat_id که entity از نوع custom_emoji داشته باشد و
    خط اولش با «#save <key_name>» شروع شود، در دیتابیس ذخیره می‌شود و یک ری‌اکشن تایید می‌گیرد.
    """
    init_db()
    archive_chat_id = int(archive_chat_id)

    def _in_archive(message: Any) -> bool:
        return message.chat is not None and message.chat.id == archive_chat_id

    def _handle(message: Any) -> None:
        try:
            match = _SAVE_RE.match(_first_line(message))
            if not match:
                return
            emoji_ids = _extract_custom_emoji_ids(message)
            if not emoji_ids:
                return
            key_name = match.group(1)
            _save_record(key_name, message.chat.id, message.message_id, emoji_ids)
            log.info("آرشیو شد: key=%s msg=%s emojis=%d", key_name, message.message_id, len(emoji_ids))
            _react(bot, message.chat.id, message.message_id)
        except sqlite3.Error as exc:
            log.error("خطای SQLite هنگام ثبت: %s", exc)
        except ApiTelegramException as exc:
            log.error("خطای تلگرام هنگام ثبت: %s", exc)
        except Exception:
            log.exception("خطای پیش‌بینی‌نشده در هندلر آرشیو")

    kwargs = dict(func=_in_archive, content_types=_CONTENT_TYPES)
    bot.message_handler(**kwargs)(_handle)
    bot.edited_message_handler(**kwargs)(_handle)
    bot.channel_post_handler(**kwargs)(_handle)
    bot.edited_channel_post_handler(**kwargs)(_handle)


# ---------------------------------------------------------------------------
# 3) بازنشر بدون افت کیفیت
# ---------------------------------------------------------------------------

def send_archived_premium(
    bot: telebot.TeleBot,
    target_chat_id: int,
    key_name: str,
    reply_to_message_id: int = None,
) -> bool:
    """
    پیام آرشیوشده را با forward_message به target_chat_id می‌فرستد تا ایموجی‌های پرمیوم
    کاملاً سالم و متحرک نمایش داده شوند. در صورت موفقیت True برمی‌گرداند.

    توجه: متد forwardMessage در Bot API پارامتر reply ندارد؛ reply_to_message_id فقط برای
    سازگاری امضا پذیرفته می‌شود و روی فوروارد اعمال نمی‌شود.
    """
    try:
        record = get_record(key_name)
    except sqlite3.Error as exc:
        log.error("خطای SQLite هنگام خواندن key=%s: %s", key_name, exc)
        return False
    if record is None:
        log.warning("کلید «%s» در آرشیو نیست.", key_name)
        return False

    if reply_to_message_id is not None:
        log.debug("forward_message از reply پشتیبانی نمی‌کند؛ reply_to_message_id=%s نادیده گرفته شد.",
                  reply_to_message_id)

    try:
        _call_with_retry(
            bot.forward_message,
            chat_id=target_chat_id,
            from_chat_id=record["archive_chat_id"],
            message_id=record["message_id"],
        )
        return True
    except ApiTelegramException as exc:
        log.error("فوروارد key=%s به %s ناموفق: %s", key_name, target_chat_id, exc)
        return False
    except Exception:
        log.exception("خطای پیش‌بینی‌نشده در send_archived_premium")
        return False


# ---------------------------------------------------------------------------
# 4) دانلود فایل خام ایموجی‌ها
# ---------------------------------------------------------------------------

_EXTS = (".tgs", ".webm", ".webp")


def _cached_path(cache_dir: str, emoji_id: str) -> Optional[str]:
    for ext in _EXTS:
        path = os.path.join(cache_dir, f"{emoji_id}{ext}")
        if os.path.isfile(path) and os.path.getsize(path) > 0:
            return path
    return None


def _sticker_ext(sticker: Any) -> str:
    if getattr(sticker, "is_animated", False):
        return ".tgs"
    if getattr(sticker, "is_video", False):
        return ".webm"
    return ".webp"


def fetch_emoji_files(bot: telebot.TeleBot, custom_emoji_ids: list[str], cache_dir: str = "emoji_cache") -> list[str]:
    """
    فایل خام (.tgs / .webm / .webp) هر custom emoji را دانلود و در cache_dir ذخیره می‌کند.
    مسیرها به ترتیب ورودی برگردانده می‌شوند؛ ایموجی‌های ناموفق حذف می‌شوند.
    فایل‌های موجود در کش دوباره دانلود نمی‌شوند (و حتی درخواست API هم برایشان زده نمی‌شود).
    """
    os.makedirs(cache_dir, exist_ok=True)

    ordered: list[str] = []
    for cid in custom_emoji_ids or []:
        cid = str(cid).strip()
        if cid.isdigit() and cid not in ordered:
            ordered.append(cid)

    paths: dict[str, str] = {}
    missing: list[str] = []
    for cid in ordered:
        cached = _cached_path(cache_dir, cid)
        if cached:
            paths[cid] = cached
        else:
            missing.append(cid)

    for i in range(0, len(missing), _MAX_EMOJI_IDS_PER_REQUEST):
        chunk = missing[i:i + _MAX_EMOJI_IDS_PER_REQUEST]
        try:
            stickers = _call_with_retry(bot.get_custom_emoji_stickers, chunk) or []
        except ApiTelegramException as exc:
            log.error("get_custom_emoji_stickers ناموفق: %s", exc)
            continue
        except Exception:
            log.exception("خطای پیش‌بینی‌نشده در get_custom_emoji_stickers")
            continue

        for sticker in stickers:
            cid = str(getattr(sticker, "custom_emoji_id", "") or "")
            if cid not in chunk:
                continue
            dest = os.path.join(cache_dir, f"{cid}{_sticker_ext(sticker)}")
            tmp = f"{dest}.part"
            try:
                file_info = _call_with_retry(bot.get_file, sticker.file_id)
                data = _call_with_retry(bot.download_file, file_info.file_path)
                if not data:
                    raise ValueError("فایل دانلودشده خالی است")
                with open(tmp, "wb") as fh:
                    fh.write(data)
                os.replace(tmp, dest)
                paths[cid] = dest
            except ApiTelegramException as exc:
                log.error("دانلود ایموجی %s ناموفق: %s", cid, exc)
            except (OSError, ValueError) as exc:
                log.error("ذخیره ایموجی %s ناموفق: %s", cid, exc)
            finally:
                if os.path.exists(tmp):
                    try:
                        os.remove(tmp)
                    except OSError:
                        pass

    return [paths[cid] for cid in ordered if cid in paths]


# ---------------------------------------------------------------------------
# 5) استیکر ترکیبی (Pillow) و دستورهای ربات
# ---------------------------------------------------------------------------

import functools

_BANNER_SIZE = 512
_BANNER_MAX_ICONS = 12
_BANNER_MAX_BYTES = 512 * 1024  # سقف حجم استیکر ثابت تلگرام
_RTL_RE = re.compile(r"[\u0590-\u08FF\uFB50-\uFEFF]")
_EMOJI_ID_RE = re.compile(r"\d{10,}")
_FONT_CANDIDATES = (
    os.environ.get("EMOJI_BANNER_FONT", ""),
    "Vazirmatn-Regular.ttf", "Vazir.ttf", "NotoSansArabic-Regular.ttf",
    "/usr/share/fonts/truetype/vazirmatn/Vazirmatn-Regular.ttf",
    "/usr/share/fonts/truetype/noto/NotoSansArabic-Regular.ttf",
    "/usr/share/fonts/truetype/noto/NotoNaskhArabic-Regular.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "DejaVuSans-Bold.ttf", "DejaVuSans.ttf",
    "/System/Library/Fonts/Supplemental/Arial Unicode.ttf",
    "C:/Windows/Fonts/tahoma.ttf", "C:/Windows/Fonts/arial.ttf",
)


@functools.lru_cache(maxsize=1)
def _find_font_path() -> Optional[str]:
    for cand in _FONT_CANDIDATES:
        if not cand:
            continue
        try:
            ImageFont.truetype(cand, 20)
            return cand
        except OSError:
            continue
    return None


def _banner_font(size: int) -> Any:
    path = _find_font_path()
    if path:
        return ImageFont.truetype(path, size)
    try:
        return ImageFont.load_default(size)  # Pillow >= 10.1
    except TypeError:
        return ImageFont.load_default()


@functools.lru_cache(maxsize=1)
def _has_raqm() -> bool:
    try:
        from PIL import features
        return bool(features.check("raqm"))
    except Exception:
        return False


def _shape_text(text: str) -> str:
    if _has_raqm():  # raqm خودش bidi/shaping را انجام می‌دهد؛ دوباره‌کاری متن را وارونه می‌کند
        return text
    if arabic_reshaper and _bidi_display and _RTL_RE.search(text):
        return _bidi_display(arabic_reshaper.reshape(text))
    return text


def _wrap_lines(draw: Any, text: str, font: Any, max_w: int) -> list[str]:
    lines: list[str] = []
    for para in text.split("\n"):
        cur = ""
        for word in para.split():
            trial = f"{cur} {word}".strip()
            if not cur or draw.textlength(_shape_text(trial), font=font) <= max_w:
                cur = trial
            else:
                lines.append(cur)
                cur = word
        lines.append(cur)
    return [ln for ln in lines if ln] or [""]


def build_emoji_banner(image_paths: list[str], text: str = "", out_path: Optional[str] = None) -> str:
    """
    تصویرهای ایموجی (webp/png/بندانگشتی استیکر) را کنار متن روی بوم شفاف 512x512 می‌چیند و
    به‌صورت WEBP ذخیره می‌کند. آیکون‌ها بالا (شبکه‌ی وسط‌چین) و متن پایین (خودکار هم‌اندازه) است.
    مسیر فایل خروجی را برمی‌گرداند؛ اگر out_path ندهی یک فایل موقت ساخته می‌شود (حذفش با تماس‌گیرنده).
    """
    if Image is None:
        raise RuntimeError("Pillow نصب نیست (pip install Pillow).")

    icons = []
    for path in image_paths[:_BANNER_MAX_ICONS]:
        try:
            with Image.open(path) as im:
                icons.append(im.convert("RGBA"))
        except Exception as exc:  # .tgs/.webm یا فایل خراب
            log.warning("banner: تصویر %s خوانده نشد: %s", path, exc)
    if not icons:
        raise ValueError("هیچ تصویر قابل‌خواندنی برای ساخت بنر نیست.")

    size, margin = _BANNER_SIZE, 16
    text = (text or "").strip()
    canvas = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    draw = ImageDraw.Draw(canvas)

    inner = size - 2 * margin
    icon_h = inner if not text else int(inner * 0.55)
    text_h = 0 if not text else inner - icon_h - 8

    n = len(icons)
    cols = min(n, 4) if n > 1 else 1
    rows = -(-n // cols)
    cell = max(16, min(inner // cols, icon_h // rows))
    grid_h = rows * cell
    y0 = margin + (icon_h - grid_h) // 2
    for r in range(rows):
        row_icons = icons[r * cols:(r + 1) * cols]
        x0 = margin + (inner - len(row_icons) * cell) // 2
        for c, im in enumerate(row_icons):
            im = im.copy()
            im.thumbnail((cell, cell), Image.Resampling.LANCZOS)
            x = x0 + c * cell + (cell - im.width) // 2
            y = y0 + r * cell + (cell - im.height) // 2
            canvas.alpha_composite(im, dest=(x, y))

    if text:
        font, lines, line_h, stroke = None, [], 0, 2
        for fs in range(120, 17, -4):
            font = _banner_font(fs)
            stroke = max(2, fs // 14)
            lines = _wrap_lines(draw, text, font, inner - 2 * stroke)
            line_h = int(fs * 1.25)
            widest = max(draw.textlength(_shape_text(ln), font=font) for ln in lines)
            if len(lines) * line_h <= text_h and widest <= inner - 2 * stroke:
                break
        y = margin + icon_h + 8 + max(0, (text_h - len(lines) * line_h) // 2)
        for ln in lines:
            shaped = _shape_text(ln)
            w = draw.textlength(shaped, font=font)
            draw.text(((size - w) / 2, y), shaped, font=font, fill=(255, 255, 255, 255),
                      stroke_width=stroke, stroke_fill=(0, 0, 0, 255))
            y += line_h

    if out_path is None:
        fd, out_path = tempfile.mkstemp(prefix="banner_", suffix=".webp")
        os.close(fd)
    for quality in (95, 85, 75, 60, 45):
        canvas.save(out_path, "WEBP", quality=quality, method=4)
        if os.path.getsize(out_path) <= _BANNER_MAX_BYTES:
            break
    return out_path


def _emoji_image_paths(bot: telebot.TeleBot, emoji_ids: list[str], cache_dir: str = "emoji_cache") -> list[str]:
    """برای هر ایموجی مسیر تصویرِ قابل‌خواندن با Pillow: خودِ .webp یا بندانگشتیِ استیکر برای .tgs/.webm."""
    ids = list(dict.fromkeys(emoji_ids))
    raw = {os.path.splitext(os.path.basename(p))[0]: p for p in fetch_emoji_files(bot, ids, cache_dir)}
    result: dict[str, str] = {}
    need: list[str] = []
    for cid in ids:
        path = raw.get(cid)
        if path and path.endswith(".webp"):
            result[cid] = path
        elif path:
            thumb = os.path.join(cache_dir, f"{cid}_thumb.img")
            if os.path.isfile(thumb) and os.path.getsize(thumb) > 0:
                result[cid] = thumb
            else:
                need.append(cid)
    if need:
        try:
            stickers = _call_with_retry(bot.get_custom_emoji_stickers, need) or []
        except Exception as exc:
            log.error("دریافت بندانگشتی ایموجی‌ها ناموفق: %s", exc)
            stickers = []
        for st in stickers:
            cid = str(getattr(st, "custom_emoji_id", "") or "")
            th = getattr(st, "thumbnail", None) or getattr(st, "thumb", None)
            if cid not in need or th is None:
                continue
            try:
                info = _call_with_retry(bot.get_file, th.file_id)
                data = _call_with_retry(bot.download_file, info.file_path)
                dest = os.path.join(cache_dir, f"{cid}_thumb.img")
                with open(dest, "wb") as fh:
                    fh.write(data)
                result[cid] = dest
            except Exception as exc:
                log.error("دانلود بندانگشتی %s ناموفق: %s", cid, exc)
    return [result[cid] for cid in ids if cid in result]


def _reply_kw(message: Any) -> dict[str, Any]:
    if ReplyParameters is not None:
        return {"reply_parameters": ReplyParameters(message_id=message.message_id)}
    return {"reply_to_message_id": message.message_id}


def _cmd_args(message: Any) -> str:
    parts = (message.text or "").split(maxsplit=1)
    return parts[1].strip() if len(parts) > 1 else ""


def register_command_handlers(bot: telebot.TeleBot) -> None:
    """دستورهای /sticker و /banner و /promo و /getid را روی ربات ثبت می‌کند."""

    def guarded(fn):
        @functools.wraps(fn)
        def wrapper(message: Any) -> None:
            try:
                fn(message)
            except Exception:
                log.exception("خطا در اجرای دستور: %s", (message.text or "")[:60])
                with suppress(Exception):
                    bot.reply_to(message, "❌ خطای داخلی؛ دوباره تلاش کن.")
        return wrapper

    @bot.message_handler(commands=["sticker"])
    @guarded
    def _cmd_sticker(message: Any) -> None:
        args = _cmd_args(message).split()
        if not args or not args[0].isdigit():
            bot.reply_to(message, "استفاده: /sticker <custom_emoji_id>")
            return
        paths = fetch_emoji_files(bot, [args[0]])
        if not paths:
            bot.reply_to(message, "❌ ایموجی پیدا یا دانلود نشد.")
            return
        path = paths[0]
        try:
            with open(path, "rb") as fh:
                if path.endswith(".webm"):
                    bot.send_animation(message.chat.id, fh, **_reply_kw(message))
                else:
                    bot.send_sticker(message.chat.id, fh, **_reply_kw(message))
        except ApiTelegramException as exc:
            log.warning("ارسال %s ناموفق: %s", os.path.basename(path), exc)
            if path.endswith((".tgs", ".webm")):  # fallback: ارسال به‌صورت سند
                try:
                    with open(path, "rb") as fh:
                        bot.send_document(message.chat.id, fh, **_reply_kw(message))
                    return
                except ApiTelegramException as exc2:
                    log.error("send_document هم ناموفق: %s", exc2)
            bot.reply_to(message, "❌ ارسال استیکر ناموفق بود.")

    @bot.message_handler(commands=["banner"])
    @guarded
    def _cmd_banner(message: Any) -> None:
        m = re.match(r"^(\d{10,}(?:[,\s]+\d{10,})*)(?:\s+(.*))?$", _cmd_args(message), re.S)
        if not m:
            bot.reply_to(message, "استفاده: /banner <emoji_id> <text>")
            return
        ids = _EMOJI_ID_RE.findall(m.group(1))[:_BANNER_MAX_ICONS]
        text = (m.group(2) or "").strip()
        if Image is None:
            bot.reply_to(message, "❌ Pillow نصب نیست.")
            return
        paths = _emoji_image_paths(bot, ids)
        if not paths:
            bot.reply_to(message, "❌ ایموجی پیدا یا دانلود نشد.")
            return
        out = None
        try:
            out = build_emoji_banner(paths, text)
            with open(out, "rb") as fh:
                bot.send_sticker(message.chat.id, fh, **_reply_kw(message))
        except ValueError as exc:
            bot.reply_to(message, f"❌ {exc}")
        except ApiTelegramException as exc:
            log.error("ارسال بنر ناموفق: %s", exc)
            bot.reply_to(message, "❌ ارسال استیکر ناموفق بود.")
        finally:
            if out and os.path.exists(out):
                with suppress(OSError):
                    os.remove(out)

    @bot.message_handler(commands=["promo"])
    @guarded
    def _cmd_promo(message: Any) -> None:
        args = _cmd_args(message).split()
        if not args:
            bot.reply_to(message, "استفاده: /promo <key_name>")
            return
        key = args[0]
        if get_record(key) is None:
            bot.reply_to(message, f"❌ کلید «{key}» پیدا نشد.")
        elif not send_archived_premium(bot, message.chat.id, key, reply_to_message_id=message.message_id):
            bot.reply_to(message, "❌ ارسال از آرشیو ناموفق بود.")

    @bot.message_handler(commands=["getid"])
    @guarded
    def _cmd_getid(message: Any) -> None:
        reply = message.reply_to_message
        if reply is None:
            bot.reply_to(message, "روی پیامِ دارای ایموجی پرمیوم ریپلای کن و /getid بفرست.")
            return
        ids = _extract_custom_emoji_ids(reply)  # entities + caption_entities
        if not ids:
            bot.reply_to(message, "❌ ایموجی پرمیومی در آن پیام نیست.")
            return
        for i in range(0, len(ids), 80):
            body = "\n".join(f"<code>{cid}</code>" for cid in ids[i:i + 80])
            bot.reply_to(message, body, parse_mode="HTML")


def _start_archive_bot() -> Any:
    """ربات آرشیو را (فقط با ARCHIVE_BOT_TOKEN + ARCHIVE_CHAT_ID) در thread جدا اجرا می‌کند."""
    token = (os.environ.get("BOT_TOKEN") or os.environ.get("ARCHIVE_BOT_TOKEN") or "").strip()
    chat_raw = os.environ.get("ARCHIVE_CHAT_ID", "").strip()
    if not token or not chat_raw:
        return None
    if telebot is None:
        log.warning("ربات آرشیو: پکیج pyTelegramBotAPI نصب نیست (pip install pyTelegramBotAPI).")
        return None
    try:
        bot = telebot.TeleBot(token, threaded=True)
        register_command_handlers(bot)  # قبل از هندلر آرشیو تا دستورها در چت آرشیو هم کار کنند
        register_archive_handlers(bot, int(chat_raw))
        threading.Thread(
            target=lambda: bot.infinity_polling(
                allowed_updates=["message", "edited_message", "channel_post", "edited_channel_post"],
                skip_pending=True,
            ),
            name="archive-bot",
            daemon=True,
        ).start()
        log.info("📦 ربات آرشیو ایموجی پرمیوم فعال شد (chat=%s).", chat_raw)
        return bot
    except Exception as exc:  # خطای ربات نباید سرویس اصلی را از کار بیندازد
        log.warning("ربات آرشیو راه‌اندازی نشد: %s: %s", type(exc).__name__, str(exc)[:160])
        return None


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------

_BOOT_READY = asyncio.Event()
_BOOT_STATE = "starting"
_BOOT_TASK: "asyncio.Task[None] | None" = None
_PW: Any | None = None
_ARCHIVE_BOT: Any | None = None


async def _launch_browser() -> Any:
    return await _launch_chromium(
        _PW,
        headless=True,
        **({"channel": "chromium"} if NEW_HEADLESS else {}),
        args=[
            "--no-sandbox",
            "--disable-setuid-sandbox",
            "--disable-dev-shm-usage",
            "--disable-blink-features=AutomationControlled",
            "--disable-infobars",
            "--disable-extensions",
            "--disable-plugins-discovery",
            "--disable-default-apps",
            "--disable-background-networking",
            "--renderer-process-limit=2",
            "--js-flags=--max-old-space-size=256",
            "--no-first-run",
            "--no-default-browser-check",
            "--password-store=basic",
            "--use-mock-keychain",
            # جلوگیری از جهش رم ناشی از رندرینگ گرافیکی (OOM kill)
            "--disable-gpu",
            *(["--enable-unsafe-swiftshader"] if SW_RASTER_ON else ["--disable-software-rasterizer"]),
            "--mute-audio",
        ],
    )


async def _boot_task() -> None:
    """راه‌اندازی سنگین سرویس؛ lifespan منتظر این مراحل نمی‌ماند."""
    global _BOOT_STATE, _PW, _ARCHIVE_BOT
    try:
        log.info("⚙️  راه‌اندازی سرویس در پس‌زمینه آغاز شد.")
        _ARCHIVE_BOT = _start_archive_bot()
        await _kv_init()
        await _kv_hydrate_live_dir()

        specs = discover_accounts()
        if not specs:
            raise RuntimeError(
                f"هیچ فایل کوکی (cookies*.json) در {COOKIES_DIR} و هیچ COOKIES_JSON پیدا نشد."
            )
        _storage_boot_check()
        state.accounts = [
            Account(id=f"account_{i}", spec=spec, index=i - 1)
            for i, spec in enumerate(specs, start=1)
        ]
        for acct in state.accounts:
            log.info("اکانت %s ← stem=%s", acct.id, acct.spec.stem)

        log.info("⚙️  sw_raster=%s stealth=%s new_headless=%s gen_mode=%s", SW_RASTER_ON, STEALTH_ON, NEW_HEADLESS, GEN_MODE)
        _PW = await async_playwright().start()
        state.browser = await _launch_browser()
        await asyncio.gather(
            *(_startup_account(a, state.browser) for a in state.accounts)
        )

        n = len(state.accounts)
        for acct in state.accounts:
            # استگر: keepalive اکانت‌ها هم‌زمان نخورد
            delay = KEEPALIVE_INTERVAL_S * (acct.index + 1) / n
            if not acct.is_enabled():
                delay = min(delay, 45.0)   # init ناموفق → ~۴۵ثانیه بعد دوباره امتحان کن
            acct.keepalive_task = asyncio.create_task(_keepalive_loop(acct, delay))
            # برداشتِ ۳۰ثانیه‌ای کوکی‌ها (استگر جدا تا با keepalive تصادفی قفل نخورد)
            acct.cookie_harvest_task = asyncio.create_task(
                _cookie_harvest_loop(acct, COOKIE_SYNC_INTERVAL_S * (acct.index + 1) / n)
            )

        _BOOT_STATE = "ready"
        usable = sum(1 for a in state.accounts if a.is_enabled())
        log.info("🚀 سرویس آماده است — %d/%d اکانت فعال.", usable, n)
        if FLOW_API_TOKEN:
            log.info("🔒 توکن X-Flow-Token فعال است.")
    except asyncio.CancelledError:
        log.info("راه‌اندازی پس‌زمینه هنگام خاموش‌شدن لغو شد.")
        raise
    except Exception as exc:
        _BOOT_STATE = "error"
        log.exception("راه‌اندازی پس‌زمینه ناموفق شد: %s", exc)
    finally:
        _BOOT_READY.set()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global _BOOT_STATE, _BOOT_TASK, _PW, _ARCHIVE_BOT
    _BOOT_STATE = "starting"
    _BOOT_READY.clear()
    state.accounts = []
    state.browser = None
    _BOOT_TASK = asyncio.create_task(_boot_task(), name="flow-service-boot")
    try:
        yield
    finally:
        log.info("در حال خاموش کردن...")
        if _ARCHIVE_BOT is not None:
            with suppress(Exception):
                _ARCHIVE_BOT.stop_polling()
            _ARCHIVE_BOT = None
        if _BOOT_TASK is not None and not _BOOT_TASK.done():
            _BOOT_TASK.cancel()
        if _BOOT_TASK is not None:
            with suppress(asyncio.CancelledError, Exception):
                await _BOOT_TASK
            _BOOT_TASK = None
        tasks = [a.keepalive_task for a in state.accounts if a.keepalive_task]
        tasks += [a.cookie_harvest_task for a in state.accounts if a.cookie_harvest_task]
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError, Exception):
                await task
        for acct in state.accounts:
            with suppress(Exception):
                await _teardown_account(acct)
        if state.browser is not None:
            with suppress(Exception):
                await state.browser.close()
            state.browser = None
        if _PW is not None:
            with suppress(Exception):
                await _PW.stop()
            _PW = None
        await _kv_close()
        log.info("مرورگر، Playwright و KV بسته شدند.")


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

app = FastAPI(
    title="Google Flow Image Generation Service",
    description="تولید تصویر از Google Flow — استخر چند اکانت، کاملاً داخل Playwright Chromium",
    version="3.2.0",
    lifespan=lifespan,
)


def _token_ok(request: Request) -> bool:
    """توکن را constant-time مقایسه می‌کند؛ توکنِ خالی ⇒ فقط loopback."""
    if FLOW_API_TOKEN:
        return secrets.compare_digest(
            request.headers.get("x-flow-token", "") or "", FLOW_API_TOKEN
        )
    client = request.client.host if request.client else ""
    return client in ("127.0.0.1", "::1")


def _require_token(request: Request) -> None:
    """
    اندپوینت‌های حساس: هدر X-Flow-Token لازم است (FLOW_API_TOKEN در env سرویس).
    اگر توکن ست نشده باشد فقط از loopback پذیرفته می‌شود — سرویسِ بدونِ توکن روی
    IP عمومی دیگر باز نیست (کوکی گوگل = دسترسی کامل اکانت).
    """
    if not _token_ok(request):
        raise HTTPException(
            status_code=401, detail="X-Flow-Token missing or invalid"
        )


# سقف بدنهٔ درخواست: قبل از هر پارس/decode رد می‌شود (base64 چند عکس به‌راحتی چند ده
# مگابایت می‌شود؛ بدون سقف، رمِ کانتینر با یک درخواست بزرگ پر می‌شود).
MAX_BODY_BYTES = int(
    os.environ.get("FLOW_MAX_BODY_BYTES", str(EDIT_MAX_IMAGE_BYTES * 8 + 1024 * 1024))
)


@app.exception_handler(Exception)
async def _unhandled_exc(request: Request, exc: Exception) -> JSONResponse:
    log.exception("[HTTP] خطای مدیریت‌نشده روی %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content={"detail": f"{type(exc).__name__}: {str(exc)[:300]}"})


@app.middleware("http")
async def _body_size_cap(request: Request, call_next):
    _remember_public_base(request)
    length = request.headers.get("content-length")
    if length:
        try:
            if int(length) > MAX_BODY_BYTES:
                return JSONResponse(
                    status_code=413,
                    content={"detail": f"request body exceeds {MAX_BODY_BYTES} bytes"},
                )
        except ValueError:
            return JSONResponse(status_code=400, content={"detail": "invalid content-length"})
    return await call_next(request)


# ---------------------------------------------------------------------------
# پروکسی عکس — آدرس‌های https://flow.google.com/asb/<token> بدون کوکیِ نشست دانلود نمی‌شوند
# (ربات «جواب داد ولی دانلود عکس ناموفق بود»). سرویس عکس را با کوکی‌های همان اکانت
# (context.request) برمی‌دارد، در حافظه نگه می‌دارد و به‌جایش آدرس عمومیِ خودش را برمی‌گرداند:
#   image_url → {PUBLIC}/img/<id>   (id تصادفی ۱۲۸بیتی؛ بدون هدر توکن قابل‌دانلود)
#   source_url(s) → آدرس اصلی Flow.   FLOW_IMG_PROXY=0 خاموشش می‌کند.
#   FLOW_PUBLIC_URL (مثلاً https://my-app.onrender.com) اگر پشت پروکسی آدرس درست تشخیص داده نشد.
# ---------------------------------------------------------------------------
IMG_PROXY_ON = os.environ.get("FLOW_IMG_PROXY", "1").strip() != "0"
PUBLIC_URL_ENV = os.environ.get("FLOW_PUBLIC_URL", "").strip().rstrip("/")
IMG_CACHE_TTL_S = float(os.environ.get("FLOW_IMG_TTL_S", "3600"))
IMG_CACHE_MAX_ITEMS = int(os.environ.get("FLOW_IMG_CACHE_MAX", "60"))
IMG_CACHE_MAX_BYTES = int(os.environ.get("FLOW_IMG_CACHE_MAX_BYTES", str(120 * 1024 * 1024)))
_IMG_CACHE: "OrderedDict[str, tuple[float, bytes, str]]" = OrderedDict()
_PUBLIC_BASE = PUBLIC_URL_ENV
_IMG_FETCH_HOSTS = ("flow.google.com", "googleusercontent.com", "flow-content.google")


def _remember_public_base(request: Request) -> None:
    global _PUBLIC_BASE
    if PUBLIC_URL_ENV:
        return
    try:
        h = request.headers
        host = (h.get("x-forwarded-host") or h.get("host") or "").split(",")[0].strip()
        proto = (h.get("x-forwarded-proto") or request.url.scheme or "https").split(",")[0].strip()
        if host and not host.startswith(("127.", "localhost", "0.0.0.0")):
            _PUBLIC_BASE = f"{proto}://{host}"
        elif host and not _PUBLIC_BASE:
            _PUBLIC_BASE = f"{proto}://{host}"
    except Exception:  # noqa: BLE001
        pass


def _img_cache_gc() -> None:
    now = time.monotonic()
    for k in [k for k, v in _IMG_CACHE.items() if now - v[0] > IMG_CACHE_TTL_S]:
        _IMG_CACHE.pop(k, None)
    total = sum(len(v[1]) for v in _IMG_CACHE.values())
    while _IMG_CACHE and (len(_IMG_CACHE) > IMG_CACHE_MAX_ITEMS or total > IMG_CACHE_MAX_BYTES):
        _, (_, data, _) = _IMG_CACHE.popitem(last=False)
        total -= len(data)


# آدرس خامِ lh3/asb/<token> (بدون پسوند اندازه) فقط نسخهٔ کوچک/بندانگشتی (~۶۴KB) برمی‌گرداند؛
# با پسوند اندازه (=s0 یعنی اصل) همان کیفیتی که داخل خود Flow دیده می‌شود. اولین پسوندی که جواب بدهد
# می‌ماند؛ اگر هیچ‌کدام نشد آدرس خام. با FLOW_IMG_SIZE_SUFFIXES (جدا با ویرگول؛ خالی = خاموش) عوض می‌شود.
IMG_SIZE_SUFFIXES = tuple(
    x.strip() for x in os.environ.get("FLOW_IMG_SIZE_SUFFIXES", "=s0,=s4096,=w4096,=d").split(",") if x.strip()
)


async def _fetch_image_once(ctx: Any, url: str) -> tuple[bytes, str]:
    resp = await ctx.request.get(url, headers={"Referer": FLOW_ORIGIN + "/"}, timeout=30_000)
    try:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
        ctype = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
        data = await resp.body()
    finally:
        with suppress(Exception):
            await resp.dispose()
    if not data or (ctype and not ctype.startswith("image/")):
        raise RuntimeError(f"پاسخ عکس نیست (type={ctype or '?'} len={len(data or b'')})")
    return data, ctype or "image/jpeg"


async def _fetch_image_bytes(acct: Account, url: str) -> tuple[bytes, str]:
    ctx = acct.context
    if ctx is None:
        raise RuntimeError("context موجود نیست")
    host = urllib.parse.urlsplit(url).netloc.lower()
    if not any(host == h or host.endswith("." + h) for h in _IMG_FETCH_HOSTS):
        raise RuntimeError(f"هاست غیرمجاز: {host}")
    last = url.rsplit("/", 1)[-1]
    is_asb = "/asb/" in url and "=" not in last
    sized = (host.endswith("googleusercontent.com") or host == "flow.google.com") and "=" not in last
    if sized:
        # آدرس خامِ flow.google.com/asb/<token> هم فقط بندانگشتی است (لاگ: «2 عکس از iFxMud: https://flow.google.com/asb/...»)
        # و قبلاً چون هاستش googleusercontent نبود پسوند اندازه هرگز امتحان نمی‌شد → عکس کم‌کیفیت.
        bases = [url]
        if is_asb and host == "flow.google.com":
            token = url.split("/asb/", 1)[1]
            bases.append(f"https://lh3.googleusercontent.com/asb/{token}")
        best: tuple[bytes, str] | None = None
        for base in bases:
            for suf in IMG_SIZE_SUFFIXES:
                try:
                    data, ctype = await _fetch_image_once(ctx, base + suf)
                except Exception as exc:  # noqa: BLE001
                    log.info("[%s] [IMG-PROXY] %s%s جواب نداد: %s", acct.id, base[:48], suf, str(exc)[:80])
                    continue
                dims = ""
                with suppress(Exception):
                    from io import BytesIO
                    from PIL import Image as _PILImage
                    dims = "x".join(map(str, _PILImage.open(BytesIO(data)).size))
                log.info("[%s] [IMG-PROXY] کیفیت کامل با %s: %d بایت %s", acct.id, suf, len(data), dims)
                if best is None or len(data) > len(best[0]):
                    best = (data, ctype)
                if len(data) > 150_000:      # بندانگشتی ~۶۴KB است؛ بزرگ‌تر = نسخهٔ اصلی
                    return data, ctype
        if best is not None:
            return best
        log.warning("[%s] [IMG-PROXY] هیچ پسوند اندازه‌ای کار نکرد؛ آدرس خام (احتمالاً کم‌کیفیت)", acct.id)
    return await _fetch_image_once(ctx, url)


async def _proxy_images(res: dict[str, Any]) -> dict[str, Any]:
    """image_url/image_urls را به آدرس /img/<id> سرویس تبدیل می‌کند (idempotent). خطا → آدرس اصلی می‌ماند."""
    if not IMG_PROXY_ON or not isinstance(res, dict) or not res.get("image_url") or res.get("proxied"):
        return res
    if not _PUBLIC_BASE:
        res["proxy_error"] = "public base url unknown; set FLOW_PUBLIC_URL"
        return res
    acct = state.get(str(res.get("account_id") or "")) or next(
        (a for a in state.accounts if a.context is not None), None
    )
    if acct is None:
        return res
    urls = list(res.get("image_urls") or [res["image_url"]])
    out: list[str] = []
    errors: list[str] = []
    for u in urls:
        try:
            data, ctype = _FETCHED.pop(u, None) or await _fetch_image_bytes(acct, u)
            if FRESH_CHECK_ON:
                _seen_add(await asyncio.to_thread(_img_fp, data))
            _img_cache_gc()
            iid = secrets.token_hex(16)
            _IMG_CACHE[iid] = (time.monotonic(), data, ctype)
            out.append(f"{_PUBLIC_BASE}/img/{iid}")
            log.info("[%s] [IMG-PROXY] %d بایت (%s) ← %s", acct.id, len(data), ctype, u[:70])
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{type(exc).__name__}: {str(exc)[:100]}")
            log.warning("[%s] [IMG-PROXY] دانلود با کوکی ناموفق (%s): %s", acct.id, u[:70], exc)
            out.append(u)
    if errors:
        res["proxy_error"] = "; ".join(errors)[:300]
    if len(out) != len(urls) or all(o == u for o, u in zip(out, urls)):
        return res
    res["source_url"] = res["image_url"]
    res["source_urls"] = urls
    res["image_url"] = out[0]
    if res.get("image_urls"):
        res["image_urls"] = out
    res["proxied"] = True
    return res


@app.get("/img/{image_id}", summary="عکس تولیدشده (پروکسی‌شده با کوکی اکانت)")
async def serve_image(image_id: str) -> Response:
    hit = _IMG_CACHE.get(image_id)
    if hit is None or time.monotonic() - hit[0] > IMG_CACHE_TTL_S:
        _IMG_CACHE.pop(image_id, None)
        raise HTTPException(status_code=404, detail="image expired or unknown")
    return Response(content=hit[1], media_type=hit[2],
                    headers={"Cache-Control": "private, max-age=3600"})


def _all_unavailable(failures: list[tuple[str, str, str]]) -> HTTPException:
    if not failures:
        return HTTPException(status_code=503, detail="هیچ اکانت فعالی در استخر نیست.")
    all_quota = all(reason == "quota" for _, reason, _ in failures)
    summary = "; ".join(f"{aid}:{reason}" for aid, reason, _ in failures)
    last = (failures[-1][2] or "").replace("\n", " ")[:700]
    return HTTPException(
        status_code=429 if all_quota else 503,
        detail=f"همه‌ی اکانت‌ها ناموفق/غیرفعال‌اند ({summary}). آخرین خطا: {last}",
    )


# ---------------------------------------------------------------------------
# POST /generate  — Round-Robin + failover
# ---------------------------------------------------------------------------

async def _acquire_account(tried: set[str]) -> Account | None:
    """
    بیکارترین اکانت را انتخاب و همان لحظه رزرو می‌کند (pending += 1؛ بدون await بین انتخاب و
    رزرو، پس درخواست‌های هم‌زمان روی یک اکانت جمع نمی‌شوند و بین اکانت‌ها پخش می‌شوند).
    اگر همهٔ فعال‌ها مشغول بودند تا BUSY_WAIT_S برای بیکار شدنِ یکی صبر می‌کند (backpressure)
    و بعد کم‌بارترین را می‌دهد (صفِ کوتاه). آزادسازی: _dispatch → finally.
    """
    deadline = time.monotonic() + BUSY_WAIT_S
    if not _BOOT_READY.is_set():
        _jstep("boot", "در حال بیدار کردن سرویس و مرورگر Flow...")
        try:
            await asyncio.wait_for(_BOOT_READY.wait(), timeout=BUSY_WAIT_S)
        except asyncio.TimeoutError:
            log.warning("انتظار برای آماده شدن سرویس بعد از %.1f ثانیه تمام شد.", BUSY_WAIT_S)
    if not tried:
        _jstep("queue", "گرفتن اکانت آزاد از استخر")
    while True:
        acct = state.pick(tried)
        if acct is None:
            return None
        remaining = deadline - time.monotonic()
        if acct.load == 0 or remaining <= 0:
            if acct.load:
                log.warning("همهٔ اکانت‌ها مشغول‌اند؛ درخواست روی صفِ کوتاه می‌رود (%s).", acct.id)
            acct.pending += 1
            return acct
        _jdetail("همهٔ اکانت‌ها مشغول‌اند؛ منتظر آزاد شدن یکی")
        await asyncio.sleep(min(0.5, remaining))


async def _dispatch(req: Any, pipeline: Any) -> dict[str, Any]:
    """Round-Robin + failover + backpressure مشترک بین /generate و /edit."""
    tried: set[str] = set()
    failures: list[tuple[str, str, str]] = []
    while True:
        acct = await _acquire_account(tried)
        if acct is None:
            raise _all_unavailable(failures)
        tried.add(acct.id)
        try:
            return await _generate_on(acct, req, pipeline)
        except _AccountUnavailable as exc:
            acct.disable(exc.reason, exc.cooldown_s, str(exc))
            failures.append((acct.id, exc.reason, str(exc)))
            log.warning("[%s] failover → اکانت بعدی (%s)", acct.id, exc.reason)
            _jstep("failover", "اکانت قبلی در دسترس نبود؛ رفتن به اکانتِ بعدی")
        finally:
            acct.pending = max(0, acct.pending - 1)      # آزادسازیِ رزرو (حتی با خطا/کنسل)


@app.post(
    "/generate",
    summary="تولید تصویر از Google Flow (استخر اکانت)",
    response_description="URL نهایی تصویر تولیدشده",
    dependencies=[Depends(_require_token)],
)
async def generate_image(req: GenerateRequest) -> dict[str, Any]:
    """
    اکانت بعدیِ فعال به‌صورت Round-Robin انتخاب می‌شود. اگر سهمیه‌اش تمام شده باشد یا
    نشستش باطل باشد، موقتاً غیرفعال می‌شود و همان درخواست فوراً روی اکانت بعدی اجرا می‌شود.
    """
    pn = _late_key(req)
    hit = _late_take(pn)
    if hit:
        return await _proxy_images(hit)
    if pn in _INFLIGHT_GENS:
        # همین پرامپت همین الان در حال تولید است (تکرارِ ربات بعد از ۵۰۴) → منتظر نتیجه بمان
        deadline = time.monotonic() + FLOW_INFLIGHT_WAIT_S
        while pn in _INFLIGHT_GENS and time.monotonic() < deadline:
            await asyncio.sleep(1.0)
            hit = _late_take(pn)
            if hit:
                return await _proxy_images(hit)
        hit = _late_take(pn)
        if hit:
            return await _proxy_images(hit)
        if pn in _INFLIGHT_GENS:
            raise HTTPException(
                status_code=504,
                detail="generation still running; retry the same prompt shortly to pick up the result.",
            )
    _t0 = time.monotonic()
    _INFLIGHT_GENS[pn] = _t0
    try:
        res = await _dispatch(req, _run_pipeline_rpc if GEN_MODE == "rpc" else _run_pipeline)
        if isinstance(res, dict) and res.get("image_url") and time.monotonic() - _t0 > FLOW_SLOW_CACHE_S:
            _LATE_RESULTS[pn] = (time.monotonic(), {**res, "late": True})   # آدرس اصلی کش می‌شود؛ پروکسی هر بار تازه
        return await _proxy_images(res)
    finally:
        if _INFLIGHT_GENS.get(pn) == _t0:
            _INFLIGHT_GENS.pop(pn, None)


# ---------------------------------------------------------------------------
# POST /generate_async + GET /generate_async/{job_id}
# بدون وابستگی به حد زمانی پروکسی (Cloudflare ۵۰۴): شروع فوری، پیگیری با polling.
# ---------------------------------------------------------------------------

JOB_TTL_S = float(os.environ.get("FLOW_JOB_TTL_S", "900"))
JOBS_MAX = 200
_JOBS: "OrderedDict[str, dict[str, Any]]" = OrderedDict()


def _jobs_gc() -> None:
    now = time.monotonic()
    for jid in [k for k, v in _JOBS.items() if v.get("done_at") and now - v["done_at"] > JOB_TTL_S]:
        _JOBS.pop(jid, None)
    while len(_JOBS) > JOBS_MAX:
        _JOBS.popitem(last=False)


async def _run_job(job_id: str, req: Any, pipeline: Any = None) -> None:
    """job پس‌زمینه برای ساخت (پیش‌فرض) یا ادیت (pipeline=_run_edit_pipeline). مرحله‌ها با _jstep در job ثبت می‌شوند."""
    job = _JOBS.get(job_id)
    if job is None:
        return
    _JOB_CTX.set(job)       # create_task کانتکست را کپی کرده؛ این مقدار فقط برای همین job است
    try:
        pipe = pipeline or (_run_pipeline_rpc if GEN_MODE == "rpc" else _run_pipeline)
        res = await _dispatch(req, pipe)
        if isinstance(res, dict) and res.get("image_url"):
            _jstep("fetch", "دریافت عکس نهایی از Flow")
            res = await _proxy_images(res)
            job.update(status="success", result=res)
        else:
            job.update(status="error", http_status=502, detail=f"no image in result: {str(res)[:200]}")
    except HTTPException as exc:
        job.update(status="error", http_status=exc.status_code, detail=str(exc.detail)[:400])
    except Exception as exc:  # noqa: BLE001
        log.exception("[JOB %s] خطا", job_id[:8])
        job.update(status="error", http_status=500, detail=f"{type(exc).__name__}: {exc}"[:400])
    finally:
        now = time.monotonic()
        _st = job.get("steps") or []
        if _st and _st[-1]["t1"] is None:
            _st[-1]["t1"] = now
        job["done_at"] = now


@app.post(
    "/generate_async",
    summary="شروع تولید تصویر (فوری؛ نتیجه با GET /generate_async/{job_id})",
    dependencies=[Depends(_require_token)],
)
async def generate_async(req: GenerateRequest) -> dict[str, Any]:
    _jobs_gc()
    job_id = uuid.uuid4().hex
    _JOBS[job_id] = {"status": "pending", "created": time.monotonic(), "done_at": None}
    asyncio.get_running_loop().create_task(_run_job(job_id, req))
    return {"job_id": job_id, "status": "pending"}


@app.get(
    "/generate_async/{job_id}",
    summary="وضعیت/نتیجهٔ یک job تولید تصویر",
    dependencies=[Depends(_require_token)],
)
async def generate_async_result(job_id: str) -> dict[str, Any]:
    job = _JOBS.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="unknown job (expired or service restarted)")
    st = job["status"]
    if st == "pending":
        return {"status": "pending", "elapsed_s": round(time.monotonic() - job["created"], 1),
                "steps": _jsteps_view(job)}
    if st == "success":
        # نتیجهٔ ادیت خودش status="ok" دارد؛ کلاینت فقط "success" را می‌شناسد ← وضعیتِ job همیشه روی نتیجه می‌نشیند
        return {**job["result"], "status": "success"}
    return {"status": "error", "http_status": job.get("http_status", 500), "detail": job.get("detail", "")}


# ---------------------------------------------------------------------------
# POST /edit  — آپلود عکس + تولید با مرجع، Round-Robin + failover
# ---------------------------------------------------------------------------

async def _clean_b64(value: str, field_name: str) -> str:
    """
    پیشوند data: را برمی‌دارد، اعتبار base64 و سقف حجم را چک می‌کند.
    سقف حجم قبل از decode چک می‌شود (طول رشته ⇒ اندازهٔ تقریبی) و decodeِ سنگین
    در تردِ executor انجام می‌شود تا event loop بلاک نشود.
    """
    s = (value or "").strip()
    if s.startswith("data:") and "," in s:
        s = s.split(",", 1)[1]
    s = "".join(s.split())
    approx = int(len(s) * 3 / 4) + 1
    if approx > EDIT_MAX_IMAGE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"{field_name}: ~{approx} bytes > سقف {EDIT_MAX_IMAGE_BYTES}.",
        )
    try:
        # ⚠️ آرگومان دوم b64decode «altchars» است نه validate؛ قبلاً True به‌جای validate می‌رفت
        # و TypeError می‌داد («argument should be a bytes-like object or ASCII string, not 'bool'»).
        size = len(await asyncio.to_thread(lambda: base64.b64decode(s, validate=True)))
    except (binascii.Error, ValueError, TypeError) as exc:
        raise HTTPException(status_code=400, detail=f"{field_name}: base64 معتبر نیست.") from exc
    if size == 0:
        raise HTTPException(status_code=400, detail=f"{field_name}: خالی است.")
    if size > EDIT_MAX_IMAGE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"{field_name}: {size} بایت > سقف {EDIT_MAX_IMAGE_BYTES}.",
        )
    return s


@app.post(
    "/edit",
    summary="ویرایش تصویر در Google Flow (آپلود + referenceImageMediaIds)",
    response_description="URL نهایی تصویر ویرایش‌شده",
    dependencies=[Depends(_require_token)],
)
async def edit_image(req: EditRequest) -> dict[str, Any]:
    req = await _prepare_edit_req(req)
    return await _proxy_images(await _dispatch(req, _run_edit_pipeline))


async def _prepare_edit_req(req: EditRequest) -> EditRequest:
    """اعتبارسنجی/پاک‌سازی بدنهٔ ادیت (مشترک بین /edit و /edit_async)."""
    if not req.prompt.strip():
        raise HTTPException(status_code=400, detail="پرامپت خالی است.")
    req.count = min(req.count, IMAGE_COUNT)   # سهمیه‌ی Flow: فقط به‌اندازه‌ی FLOW_IMAGE_COUNT
    req.image_b64 = await _clean_b64(req.image_b64, "image_b64")
    req.extra_images_b64 = [
        await _clean_b64(x, f"extra_images_b64[{i}]")
        for i, x in enumerate(req.extra_images_b64[:EDIT_MAX_REFS])
    ]
    return req


@app.post(
    "/edit_async",
    summary="شروع ادیت تصویر (فوری؛ نتیجه و مرحله‌ها با GET /generate_async/{job_id})",
    dependencies=[Depends(_require_token)],
)
async def edit_async(req: EditRequest) -> dict[str, Any]:
    req = await _prepare_edit_req(req)
    _jobs_gc()
    job_id = uuid.uuid4().hex
    _JOBS[job_id] = {"status": "pending", "created": time.monotonic(), "done_at": None, "kind": "edit"}
    asyncio.get_running_loop().create_task(_run_job(job_id, req, _run_edit_pipeline))
    return {"job_id": job_id, "status": "pending"}


# ---------------------------------------------------------------------------
# GET /token  — فقط توکن reCAPTCHA (backward compat)
# ---------------------------------------------------------------------------

@app.get("/token", summary="دریافت توکن reCAPTCHA Enterprise", dependencies=[Depends(_require_token)])
async def get_token() -> dict[str, Any]:
    acct = state.pick(set())
    if acct is None:
        raise HTTPException(status_code=503, detail="هیچ اکانت فعالی در استخر نیست.")

    async with acct.lock:
        page = acct.page
        if page is None or page.is_closed():
            raise HTTPException(status_code=503, detail="صفحه مرورگر آماده نیست.")

        if not _session_ok(page.url):
            raise HTTPException(
                status_code=401,
                detail=f"کوکی‌ها منقضی شده. URL: {page.url}",
            )

        await _simulate_human_activity(page)

        js_code = f"""
        async () => {{
            if (!window.grecaptcha || !window.grecaptcha.enterprise) {{
                throw new Error("grecaptcha not loaded");
            }}
            return await window.grecaptcha.enterprise.execute(
                '{SITE_KEY}',
                {{ action: '{RECAPTCHA_ACTION}' }}
            );
        }}
        """
        try:
            token = await asyncio.wait_for(
                page.evaluate(js_code),
                timeout=JS_TIMEOUT_MS / 1000,
            )
        except asyncio.TimeoutError:
            raise HTTPException(status_code=504, detail="Timeout reCAPTCHA.")
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

        if not token or not isinstance(token, str):
            raise HTTPException(status_code=500, detail="توکن نامعتبر.")

        log.info("[%s] ✅ توکن reCAPTCHA تولید شد (len=%d)", acct.id, len(token))
        return {
            "token": token,
            "site_key": SITE_KEY,
            "action": RECAPTCHA_ACTION,
            "page_url": page.url,
            "token_length": len(token),
            "account_id": acct.id,
        }


# ---------------------------------------------------------------------------
# GET /  و  GET /health
# ---------------------------------------------------------------------------

@app.get("/", summary="Root Health Check")
async def root() -> dict[str, str]:
    return {"status": "ok", "service": "google-flow-worker"}


@app.get("/health", summary="بررسی وضعیت سرویس (جزئیات اکانت‌ها فقط با توکن)")
async def health(request: Request) -> dict[str, Any]:
    browser_ok = state.browser is not None and state.browser.is_connected()

    accounts: list[dict[str, Any]] = []
    for acct in state.accounts:
        page = acct.page
        page_ok = page is not None and not page.is_closed()
        accounts.append(
            {
                "id": acct.id,
                "stem": acct.spec.stem,
                "enabled": acct.is_enabled(),
                "disabled_reason": acct.disabled_reason or None,
                "disabled_for_s": acct.disabled_for(),
                "pending": acct.pending,
                "page_ready": page_ok,
                "page_url": page.url if (page_ok and page is not None) else None,
                "project_id": acct.project_id,
                "images_in_project": acct.image_count,
                "max_images_per_project": MAX_IMAGES_PER_PROJECT,
                "total_images": acct.total_images,
                "boot_tokens_cached": bool(acct.boot_cache.get("at")),
                "last_error": acct.last_error or None,
                "cookie_source": _COOKIE_SOURCE.get(acct.id),
                "needs_cookies": acct.needs_cookies,
            }
        )

    usable = sum(1 for a in accounts if a["enabled"] and a["page_ready"])
    if not browser_ok or usable == 0:
        overall = "down"
    elif usable < len(accounts):
        overall = "degraded"
    else:
        overall = "ok"

    base = {
        "status": overall,
        "boot_state": _BOOT_STATE,
        "browser_connected": browser_ok,
        "accounts_total": len(accounts),
        "accounts_usable": usable,
        "accounts_expired": [a.spec.stem for a in state.accounts if a.needs_cookies],
    }
    # بدون توکن فقط خلاصه: project_id و URL صفحه فاش نمی‌شود
    if not _token_ok(request):
        return base
    return {**base, "storage": _STORAGE_INFO, "accounts": accounts}


# ---------------------------------------------------------------------------
# POST /rotate  و  POST /reload  (account_id اختیاری؛ بدون آن → همه‌ی اکانت‌ها)
# ---------------------------------------------------------------------------

def _select_accounts(account_id: Optional[str]) -> list[Account]:
    if account_id is None:
        return list(state.accounts)
    acct = state.get(account_id)
    if acct is None:
        raise HTTPException(status_code=404, detail=f"اکانت «{account_id}» وجود ندارد.")
    return [acct]


async def _rotate_one(acct: Account) -> dict[str, Any]:
    async with acct.lock:
        try:
            new_id = await _rotate_project(acct, "درخواست دستی")
            return {"account_id": acct.id, "status": "rotated", "project_id": new_id}
        except Exception as exc:
            return {"account_id": acct.id, "status": "error", "detail": str(exc)}


async def _reload_one(acct: Account) -> dict[str, Any]:
    async with acct.lock:
        try:
            await _open_session(acct)
            return {
                "account_id": acct.id,
                "status": "reloaded",
                "url": acct.page.url if acct.page else None,
                "boot_refreshed": bool(acct.boot_cache.get("at")),
            }
        except _AccountUnavailable as exc:
            acct.disable(exc.reason, exc.cooldown_s, str(exc))
            return {"account_id": acct.id, "status": "error", "detail": str(exc)}
        except Exception as exc:
            return {"account_id": acct.id, "status": "error", "detail": f"خطا در reload: {exc}"}


@app.post("/enable", summary="لغو دستی cooldown و برگرداندن اکانت به استخر (یک اکانت یا همه)", dependencies=[Depends(_require_token)])
async def enable_accounts(account_id: Optional[str] = None) -> dict[str, Any]:
    targets = _select_accounts(account_id)
    for a in targets:
        a.enable(force=True)
    return {"enabled": [a.id for a in targets]}


@app.post("/rotate", summary="چرخش دستی پروژه (یک اکانت یا همه)", dependencies=[Depends(_require_token)])
async def rotate_project(account_id: Optional[str] = None) -> dict[str, Any]:
    targets = _select_accounts(account_id)
    results = await asyncio.gather(*(_rotate_one(a) for a in targets))
    if account_id is not None and results[0]["status"] == "error":
        raise HTTPException(status_code=502, detail=results[0]["detail"])
    return {"results": list(results)}


@app.post("/reload", summary="بارگذاری مجدد صفحه Google Flow (یک اکانت یا همه)", dependencies=[Depends(_require_token)])
async def reload_page(account_id: Optional[str] = None) -> dict[str, Any]:
    targets = _select_accounts(account_id)
    results = await asyncio.gather(*(_reload_one(a) for a in targets))
    if account_id is not None and results[0]["status"] == "error":
        raise HTTPException(status_code=500, detail=results[0]["detail"])
    return {"results": list(results)}


@app.get("/debug/info", summary="وضعیت DOM/خطاهای JS صفحهٔ اکانت (X-Flow-Token)", dependencies=[Depends(_require_token)])
async def debug_info(account_id: Optional[str] = None) -> Any:
    targets = _select_accounts(account_id)
    if not targets:
        raise HTTPException(status_code=503, detail="اکانتی نیست.")
    acct = targets[0]
    page = acct.page
    if page is None or page.is_closed():
        raise HTTPException(status_code=503, detail="صفحه بسته است.")

    async def _safe(coro: Any) -> Any:
        try:
            return await asyncio.wait_for(coro, timeout=10)
        except Exception as exc:
            return {"error": f"{type(exc).__name__}: {str(exc)[:160]}"}

    dom = await _safe(page.evaluate(
        """() => {
            const bg = (el) => (el ? getComputedStyle(el).backgroundColor : null);
            let webgl = false;
            try { const c = document.createElement('canvas'); webgl = !!(c.getContext('webgl') || c.getContext('experimental-webgl')); } catch (e) { webgl = 'err'; }
            return {
                readyState: document.readyState,
                bodyLen: document.body ? document.body.innerHTML.length : -1,
                bodyBg: bg(document.body), htmlBg: bg(document.documentElement),
                text: (document.body ? document.body.innerText : '').replace(/\\s+/g, ' ').slice(0, 400),
                buttons: [...document.querySelectorAll('button,[role=button],a')].slice(0, 12)
                    .map(e => (e.innerText || e.getAttribute('aria-label') || '').trim().slice(0, 30)),
                iframes: document.querySelectorAll('iframe').length,
                imgs: [...document.querySelectorAll('img')].filter(i => i.naturalWidth >= 150).slice(-6)
                    .map(i => (i.currentSrc || i.src || '').slice(0, 110)),
                scripts: document.scripts.length,
                inner: [innerWidth, innerHeight], dpr: window.devicePixelRatio,
                webgl: webgl,
            };
        }"""
    ))
    return {
        "account_id": acct.id,
        "count_probe": _COUNT_PROBE.get(acct.id),           # ← کاوش دکمهٔ تعداد عکس (بالای JSON تا بریده نشود)
        "prompt_field": _PROMPT_FIELD_SEEN.get(acct.id),   # ← کادری که پرامپت در آن تایپ شد
        "recent_logs": _recent_logs(25),                    # ← لاگ‌های تازه [GEN-UI]/WARNING
        "url": page.url,
        "title": await _safe(page.title()),
        "enabled": acct.is_enabled(),
        "disabled_reason": acct.disabled_reason or None,
        "sw_raster": SW_RASTER_ON,
        "last_gen": _LAST_GEN_DIAG.get(acct.id),
        "stealth": STEALTH_ON,
        "cookie_source": _COOKIE_SOURCE.get(acct.id),
        "storage": _STORAGE_INFO,
        "dom": dom,
        "events": [e for e in _PAGE_EVENTS.get(acct.id, [])
                   if "gstatic.com/_/mss" not in e and "google-analytics" not in e][-6:],
    }


@app.get("/debug/logs", summary="لاگ‌های اخیر ساخت/ادیت (X-Flow-Token). since=<seq> فقط خط‌های جدیدتر", dependencies=[Depends(_require_token)])
async def debug_logs(since: int = 0, n: int = 60) -> dict[str, Any]:
    items = [(i, ln) for i, ln in list(_LOG_RING.buf) if i > since][-max(1, min(n, 300)):]
    return {"last_seq": _LOG_RING.seq, "lines": [ln for _, ln in items], "seqs": [i for i, _ in items]}


_BUTTONS_DUMP_JS = """() => {
  const vis = (e) => { const r = e.getBoundingClientRect(); const cs = getComputedStyle(e);
    return r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none'; };
  const info = (e) => ({
    tag: e.tagName.toLowerCase(), role: e.getAttribute('role'),
    text: (e.innerText || '').trim().replace(/\\s+/g, ' ').slice(0, 60),
    aria: e.getAttribute('aria-label'), title: e.getAttribute('title'),
    haspopup: e.getAttribute('aria-haspopup'), expanded: e.getAttribute('aria-expanded'),
    rect: (r => [Math.round(r.x), Math.round(r.y), Math.round(r.width), Math.round(r.height)])(e.getBoundingClientRect()),
    html: e.outerHTML.slice(0, 300),
  });
  const box = document.querySelector('[role=textbox][contenteditable=true], .ProseMirror');
  let root = box, near = [];
  for (let i = 0; root && i < 6; i++) {          // بالا برو تا کانتینری که دکمه‌ها را دارد
    near = [...root.querySelectorAll('button,[role=button],[role=combobox],[role=tab]')].filter(vis);
    if (near.length >= 3) break;
    root = root.parentElement;
  }
  const count = [...document.querySelectorAll('button,[role=button],[role=menuitem],[role=option],[role=tab],div,span')]
    .filter(e => vis(e) && e.children.length <= 2 && /(^|\\s)x\\s?[1-4](\\s|$)/i.test((e.innerText || '').trim()) && (e.innerText || '').length < 40);
  return {
    near_prompt: near.map(info),
    count_candidates: count.slice(0, 12).map(info),
    open_menus: [...document.querySelectorAll('[role=menu],[role=listbox],[role=dialog]')].filter(vis)
      .slice(0, 4).map(e => ({ role: e.getAttribute('role'), text: (e.innerText || '').trim().replace(/\\s+/g, ' ').slice(0, 300) })),
  };
}"""


async def _send_buttons_dump(page: Page, acct_id: str, why: str) -> bool:
    """دامپ دکمه‌ها را در چند پیام تلگرام به پیوی ادمین می‌فرستد (نیاز: توکن ربات + ADMIN_ID)."""
    try:
        data = await asyncio.wait_for(page.evaluate(_BUTTONS_DUMP_JS), timeout=10)
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] [GEN-UI] دامپ دکمه‌ها ناموفق: %s", acct_id, str(exc)[:120])
        return False
    text = json.dumps(data, ensure_ascii=False, indent=1)
    loop = asyncio.get_running_loop()
    chunks = [text[i:i + 3500] for i in range(0, len(text), 3500)] or ["{}"]
    ok = True
    for n, ch in enumerate(chunks, 1):
        head = f"🔘 دکمه‌های Flow [{acct_id}] ({why}) {n}/{len(chunks)}\n"
        ok = await loop.run_in_executor(None, _notify_telegram_sync, head + ch) and ok
    return ok


@app.get("/debug/buttons", summary="دکمه‌های کنار کادر پرامپت + کاندیدهای xN (X-Flow-Token)", dependencies=[Depends(_require_token)])
async def debug_buttons(account_id: Optional[str] = None, notify: bool = False) -> Any:
    targets = _select_accounts(account_id)
    if not targets:
        raise HTTPException(status_code=503, detail="اکانتی نیست.")
    acct = targets[0]
    page = acct.page
    if page is None or page.is_closed():
        raise HTTPException(status_code=503, detail="صفحه بسته است.")
    if notify:
        sent = await _send_buttons_dump(page, acct.id, "دستی")
        return {"account_id": acct.id, "sent_to_telegram": sent}
    try:
        data = await asyncio.wait_for(page.evaluate(_BUTTONS_DUMP_JS), timeout=10)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"{type(exc).__name__}: {str(exc)[:200]}")
    return {"account_id": acct.id, "url": page.url, **data}


@app.get("/debug/screenshot", summary="اسکرین‌شات JPEG صفحهٔ اکانت (X-Flow-Token)", dependencies=[Depends(_require_token)])
async def debug_screenshot(account_id: Optional[str] = None) -> Any:
    targets = _select_accounts(account_id)
    if not targets:
        raise HTTPException(status_code=503, detail="اکانتی نیست.")
    page = targets[0].page
    if page is None or page.is_closed():
        raise HTTPException(status_code=503, detail="صفحه بسته است.")
    try:
        img = await asyncio.wait_for(page.screenshot(type="jpeg", quality=60, full_page=False), timeout=20)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"screenshot failed: {type(exc).__name__}: {str(exc)[:160]}")
    return Response(content=img, media_type="image/jpeg")


@app.get("/debug/page", summary="وضعیت DOM صفحه‌ی اکانت (loopback یا FLOW_DEBUG_KEY)")
async def debug_page(
    request: Request, key: str = "", account_id: Optional[str] = None, shot: bool = False
) -> Any:
    # پیش‌فرض روشن: بدون FLOW_DEBUG_KEY فقط از داخل کانتینر (loopback) قابل دسترسی است؛
    # با FLOW_DEBUG_KEY از بیرون هم با ?key=... کار می‌کند.
    client = request.client.host if request.client else ""
    local_ok = not DEBUG_KEY and client in ("127.0.0.1", "::1")
    if not local_ok and not (DEBUG_KEY and secrets.compare_digest(key, DEBUG_KEY)):
        raise HTTPException(status_code=404, detail="Not Found")
    targets = _select_accounts(account_id)
    if not targets:
        raise HTTPException(status_code=503, detail="اکانتی نیست.")
    acct = targets[0]
    page = acct.page
    if page is None or page.is_closed():
        raise HTTPException(status_code=503, detail="صفحه بسته است.")
    if shot:
        png = await page.screenshot(type="png", full_page=False)
        return Response(content=png, media_type="image/png")

    async def _safe(coro: Any) -> Any:
        try:
            return await asyncio.wait_for(coro, timeout=10)
        except Exception as exc:  # دیباگ: هیچ‌وقت 500 نده، خطا را در JSON بنویس
            return {"error": f"{type(exc).__name__}: {str(exc)[:200]}"}

    dom = await _safe(page.evaluate(
        """() => ({
            readyState: document.readyState,
            htmlLen: document.documentElement.outerHTML.length,
            bodyChildren: document.body ? document.body.children.length : -1,
            bodyHtml: (document.body ? document.body.innerHTML : '').slice(0, 600),
            ua: navigator.userAgent,
            webdriver: String(navigator.webdriver),
        })"""
    ))
    return {
        "account_id": acct.id,
        "url": page.url,
        "title": await _safe(page.title()),
        "dom": dom,
        "events": _PAGE_EVENTS.get(acct.id, []),
    }


@app.get("/cookies", summary="کوکی‌های زندهٔ تازهٔ اکانت‌ها (X-Flow-Token یا loopback)", dependencies=[Depends(_require_token)])
async def export_cookies(request: Request, account_id: Optional[str] = "") -> Any:
    """
    کوکی‌های تازه (چرخانده‌شده) را JSON برمی‌گرداند تا از بیرون هم قابل برداشت باشد
    (مثلاً پنل ربات). احراز فقط با هدر X-Flow-Token (constant-time) یا loopback —
    توکن از query string پذیرفته نمی‌شود تا در URL/لاگ/پروکسی ننشیند.
    """
    out: dict[str, Any] = {}
    for acct in state.accounts:
        if account_id and acct.id != account_id:
            continue
        page = acct.page
        try:
            if page is None or page.is_closed() or not _session_ok(page.url):
                out[acct.id] = {"ok": False, "reason": "session not valid"}
                continue
            cookies = await page.context.cookies()
            out[acct.id] = {
                "ok": True,
                "stem": acct.spec.stem,
                "count": len(cookies),
                "url": page.url,
                "cookies": cookies,
            }
        except Exception as exc:
            out[acct.id] = {"ok": False, "reason": str(exc)[:200]}
    return {"accounts": out}


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        log_level="info",
        reload=False,
    )
