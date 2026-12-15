# -*- coding: utf-8 -*-
"""
login_profile.py — لاگین یک‌باره‌ی یک اکانت گوگل داخل «پروفایل دائمی Chromium» برای main.py

استفاده:
    python login_profile.py cookies1                 # مرورگر headed باز می‌شود؛ خودت لاگین کن
    python login_profile.py cookies1 --native        # بدون هیچ اتوماسیونی (اگر گوگل لاگین را بلاک کرد)
    python login_profile.py cookies1 --check         # فقط بررسی کن پروفایل هنوز لاگین است

اختیاری (فقط برای پر کردن خودکار ایمیل/پسورد؛ تأیید دومرحله‌ای/کپچا را خودت در پنجره می‌زنی):
    export FLOW_LOGIN_EMAIL="you@gmail.com"
    export FLOW_LOGIN_PASSWORD="..."        # اگر نگذاری، موقع اجرا مخفیانه می‌پرسد

نکات:
  - اول سرویس (main.py) را برای همین اکانت متوقف کن؛ یک پروفایل را دو پروسه هم‌زمان نمی‌تواند باز کند.
  - پوشه‌ی پروفایل همان FLOW_PROFILES_DIR/<نام> است و فینگرپرینت همان {نام}.fp.json سرویس؛ پس UA بین
    این اسکریپت و سرویس یکسان می‌ماند.
  - روی سرور بدون صفحه‌نمایش: با xvfb-run + VNC اجرا کن، یا روی کامپیوتر خودت (لینوکس) لاگین کن و پوشه‌ی
    پروفایل را کپی کن (پروفایلِ ویندوز/مک روی لینوکس خوانده نمی‌شود؛ رمزنگاریِ کوکی فرق دارد).
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import random
import shutil
import sys
import time
import urllib.parse

from playwright.async_api import async_playwright

import main as svc  # همان تنظیمات/فینگرپرینت/پوشه‌های سرویس


LOGIN_URL = (
    "https://accounts.google.com/ServiceLogin?continue="
    + urllib.parse.quote(svc.FLOW_ORIGIN, safe="")
)


def _mark_logged_in(profile_dir: str) -> None:
    with open(os.path.join(profile_dir, svc.PROFILE_LOGIN_MARK), "w", encoding="utf-8") as f:
        f.write(str(int(time.time())))


def _need_display() -> None:
    if sys.platform.startswith("linux") and not (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
        print(
            "❌ صفحه‌نمایش (DISPLAY) پیدا نشد؛ لاگین باید در مرورگرِ دیدنی انجام شود.\n"
            "   گزینه‌ها: ۱) روی همین سرور:  xvfb-run -a python login_profile.py <نام>  + اتصال VNC\n"
            "            ۲) روی کامپیوتر لینوکسی خودت اجرا کن و پوشه‌ی پروفایل را به سرور کپی کن."
        )
        sys.exit(2)


async def _autofill(page, email: str, password: str) -> None:
    """ایمیل/پسورد را با تایپ حرف‌به‌حرف پر می‌کند؛ هر جا گیر کرد بی‌صدا رها می‌کند (ادامه دستی)."""
    try:
        box = page.locator('input[type="email"]').first
        await box.wait_for(state="visible", timeout=25_000)
        await box.press_sequentially(email, delay=random.randint(60, 140))
        await asyncio.sleep(random.uniform(0.4, 0.9))
        await page.keyboard.press("Enter")
        pwd = page.locator('input[type="password"]').first
        await pwd.wait_for(state="visible", timeout=40_000)
        await pwd.press_sequentially(password, delay=random.randint(60, 140))
        await asyncio.sleep(random.uniform(0.4, 0.9))
        await page.keyboard.press("Enter")
        print("✍️  ایمیل و پسورد پر شد؛ اگر تأیید دومرحله‌ای/کپچا آمد، داخل پنجره انجام بده.")
    except Exception as exc:  # noqa: BLE001
        print(f"ℹ️  پر کردن خودکار ادامه پیدا نکرد ({type(exc).__name__}) — لطفاً دستی ادامه بده.")


async def _verify(pw, acct: svc.Account) -> bool:
    """پروفایل را headless (دقیقاً مثل سرویس) باز می‌کند و چک می‌کند Flow لاگین است."""
    ctx = await svc._open_persistent_context(acct, headless=True, pw=pw)
    try:
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        await svc._apply_stealth(page, acct.fingerprint, acct.id)
        await svc._goto_settled(page, svc.FLOW_ORIGIN, timeout=60_000)
        await page.wait_for_timeout(2_500)
        return svc._session_ok(page.url)
    finally:
        await ctx.close()


async def _login_playwright(pw, acct: svc.Account, timeout_s: int, email: str, password: str) -> bool:
    ctx = await svc._open_persistent_context(acct, headless=False, pw=pw)
    fill_task = None
    try:
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        await svc._apply_stealth(page, acct.fingerprint, acct.id)
        await page.goto(LOGIN_URL, wait_until="domcontentloaded", timeout=60_000)
        fill_task = asyncio.create_task(_autofill(page, email, password)) if (email and password) else None
        print(f"⏳ منتظر لاگین هستم (حداکثر {timeout_s} ثانیه)... پنجره را نبند.")
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if page.is_closed():
                print("❌ پنجره قبل از پایان لاگین بسته شد.")
                return False
            url = page.url
            if "flow.google.com" in url and svc._session_ok(url):
                await asyncio.sleep(3)           # کوکی‌ها جا بیفتند
                await page.goto(svc.FLOW_ORIGIN, wait_until="domcontentloaded", timeout=60_000)
                await asyncio.sleep(2)
                if svc._session_ok(page.url):
                    return True
            await asyncio.sleep(2)
        print("❌ مهلت تمام شد.")
        return False
    finally:
        if fill_task is not None and not fill_task.done():
            fill_task.cancel()
        await ctx.close()   # بستن context باعث flush شدن کوکی‌ها روی دیسک می‌شود


def _native_exe(pw) -> str:
    if svc.BROWSER_CHANNEL == "chrome":
        for name in ("google-chrome", "google-chrome-stable", "chrome"):
            found = shutil.which(name)
            if found:
                return found
    return pw.chromium.executable_path


async def _login_native(pw, acct: svc.Account) -> bool:
    """مرورگر را بدون هیچ پرچم اتوماسیون/CDP باز می‌کند؛ تا بستن پنجره منتظر می‌ماند."""
    fp = acct.fingerprint
    os.makedirs(acct.profile_dir, mode=0o700, exist_ok=True)
    cmd = [
        _native_exe(pw),
        f"--user-data-dir={acct.profile_dir}",
        "--password-store=basic",
        "--use-mock-keychain",
        "--no-first-run",
        "--no-default-browser-check",
        f"--user-agent={fp.get('ua') or svc._DEFAULT_UA}",
        f"--lang={fp.get('locale') or 'en-US'}",
    ]
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        cmd.append("--no-sandbox")
    cmd.append(LOGIN_URL)
    print("🌐 مرورگر باز شد. لاگین کن، مطمئن شو Flow باز می‌شود، بعد پنجره را ببند.")
    proc = await asyncio.create_subprocess_exec(*cmd)
    await proc.wait()
    print("🔎 در حال بررسی پروفایل...")
    return await _verify(pw, acct)


async def run(args: argparse.Namespace) -> int:
    name = args.name
    if not svc._PROFILE_NAME_RE.match(name) or name.startswith("."):
        print("❌ نام پروفایل فقط می‌تواند حرف/عدد/نقطه/خط‌تیره/زیرخط باشد.")
        return 2
    spec = svc.AccountSpec(
        stem=name, base_path=None, live_path=os.path.join(svc.LIVE_DIR, f"{name}.live.json")
    )
    acct = svc.Account(id=name, spec=spec, index=0)
    acct.fingerprint = svc._load_fingerprint(acct)
    print(f"📁 پروفایل: {acct.profile_dir}")

    async with async_playwright() as pw:
        if args.check:
            ok = await _verify(pw, acct)
            print("✅ پروفایل لاگین است." if ok else "❌ لاگین نیست — بدون --check اجرا کن.")
            return 0 if ok else 1

        _need_display()
        email = os.environ.get("FLOW_LOGIN_EMAIL", "").strip()
        password = os.environ.get("FLOW_LOGIN_PASSWORD", "")
        if email and not password and not args.native:
            password = getpass.getpass(f"پسورد {email} (نمایش داده نمی‌شود): ")

        try:
            if args.native:
                ok = await _login_native(pw, acct)
            else:
                ok = await _login_playwright(pw, acct, args.timeout, email, password)
                if ok:
                    ok = await _verify(pw, acct)
        except svc.PlaywrightError as exc:
            print(f"❌ خطای مرورگر: {str(exc)[:300]}")
            print("   اگر سرویس main.py با همین پروفایل در حال اجراست، اول آن را متوقف کن.")
            return 1
        except svc._AccountUnavailable as exc:
            print(f"❌ {exc}")
            return 1

    if ok:
        _mark_logged_in(acct.profile_dir)
        print(f"✅ لاگین ذخیره شد. حالا سرویس را با FLOW_PROFILE_MODE=persistent بالا بیاور (اکانت: {name}).")
        return 0
    print(
        "❌ لاگین تأیید نشد."
        + ("" if args.native else "\n   اگر گوگل پیام «This browser or app may not be secure» داد، با --native امتحان کن.")
    )
    return 1


def main() -> None:
    ap = argparse.ArgumentParser(description="لاگین یک‌باره‌ی اکانت در پروفایل دائمی Chromium")
    ap.add_argument("name", help="نام پروفایل/اکانت (مثلاً cookies1) → FLOW_PROFILES_DIR/<name>")
    ap.add_argument("--native", action="store_true", help="مرورگر بدون اتوماسیون (اگر گوگل لاگینِ Playwright را بلاک کرد)")
    ap.add_argument("--check", action="store_true", help="فقط وضعیت لاگین پروفایل را بررسی کن")
    ap.add_argument("--timeout", type=int, default=600, help="مهلت لاگین به ثانیه (پیش‌فرض ۶۰۰)")
    sys.exit(asyncio.run(run(ap.parse_args())))


if __name__ == "__main__":
    main()
