# Home Assistant app "Google Find My Device sign-in".
#
# Chromium, Python and one small program (app/login.py); no screen, no remote
# desktop. The Supervisor builds this image locally (config.yaml has no image:).
# The base image is set in the FROM line: current Supervisor releases pass
# BUILD_FROM only together with the deprecated build.json/build.yaml, which this
# app does not use. .github/workflows/addon-build.yml checks the same build.
FROM debian:trixie-slim AS build

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates chromium fonts-noto-core python3 python3-aiohttp \
      python3-pip python3-pycryptodome python3-requests \
 && pip3 install --no-cache-dir --no-deps --target /app 'gpsoauth>=3.0.1' \
 && apt-get purge -y --auto-remove python3-pip \
 && rm -rf /var/lib/apt /var/cache/* /var/log/* /usr/share/doc /usr/share/man \
# Drivers for graphics cards, a third of the image. The browser draws with the
# processor here and starts without them.
 && rm -f /usr/lib/*/libLLVM* /usr/lib/*/libgallium* /usr/lib/*/libz3* \
      /usr/lib/chromium/libVkLayer_khronos_validation.so

# One layer, so the files removed above do not take space.
FROM scratch
COPY --from=build / /
COPY app/ /app/
ENV PYTHONUNBUFFERED=1
# No USER on purpose. Home Assistant's /share belongs to root, and login.py writes
# the result there. That one small program is all that keeps root's rights, and
# only the Supervisor's proxy can reach it; it starts the browser, the part that
# reads pages from the internet, as "nobody" (Browser.start).
# nosemgrep: dockerfile.security.missing-user.missing-user
CMD ["python3", "/app/login.py"]
