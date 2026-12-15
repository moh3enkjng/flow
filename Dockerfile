# Official Microsoft Playwright image: Chromium and all system libraries are preinstalled.
# The image tag and the playwright version in requirements.txt MUST match exactly.
ARG PLAYWRIGHT_VERSION=1.49.0
FROM mcr.microsoft.com/playwright/python:v${PLAYWRIGHT_VERSION}-noble

# ARG must be re-declared after FROM to be usable inside this stage
ARG PLAYWRIGHT_VERSION

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

WORKDIR /app

# Python dependencies (cached layer)
COPY requirements.txt .
RUN pip install --upgrade pip && \
    pip install -r requirements.txt

# Fail the build (not the startup) if playwright and the image versions differ
RUN python -c "import importlib.metadata as m, sys; v=m.version('playwright'); \
sys.exit(0 if v=='${PLAYWRIGHT_VERSION}' else f'playwright {v} != image ${PLAYWRIGHT_VERSION}')"

# Fail fast: playwright-stealth needs pkg_resources (setuptools) on Python 3.12
RUN python -c "import pkg_resources, playwright_stealth"

# Optional: virtual display + VNC so login_profile.py can run INSIDE the container
# (only needed for the one-time login; build with --build-arg WITH_LOGIN_DESKTOP=1)
ARG WITH_LOGIN_DESKTOP=0
RUN if [ "$WITH_LOGIN_DESKTOP" = "1" ]; then \
      apt-get update && \
      apt-get install -y --no-install-recommends xvfb x11vnc fluxbox && \
      rm -rf /var/lib/apt/lists/*; \
    fi

# Persistent Chromium profiles (one folder per account) + live cookies + project ids.
# MOUNT A PERSISTENT VOLUME AT /data, otherwise the login is lost on every redeploy.
# (No VOLUME instruction on purpose: Railway/Render reject it; mount the volume in the platform.)
ENV FLOW_PROFILE_MODE=persistent \
    FLOW_PROFILES_DIR=/data/profiles \
    LIVE_COOKIES_DIR=/data/live
RUN mkdir -p /data/profiles /data/live

# Project code
COPY . .
RUN chmod +x /app/login_in_container.sh

EXPOSE 8000

# PORT comes from the host; falls back to 8000
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8000}"]
