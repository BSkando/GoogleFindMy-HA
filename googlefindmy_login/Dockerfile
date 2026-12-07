# Home Assistant add-on "Google Find My Device login".
#
# The Supervisor builds this image locally (config.yaml has no image:). It repeats
# the build steps of custom_components/googlefindmy/docker-login/Dockerfile; the
# test tests/test_addon_login_static.py keeps both in step. The base image is set
# in the FROM line: current Supervisor releases pass BUILD_FROM only together with
# the deprecated build.json/build.yaml, which this add-on does not use.
#
# The integration code is NOT copied into the image. run.sh copies it at start from
# the installed integration (/homeassistant/custom_components/googlefindmy) and
# runs its docker-login/entrypoint.sh, so the login always matches the installed
# integration version.
FROM selenium/standalone-chrome:latest

USER root
WORKDIR /app

# Byte-identical mirror of custom_components/googlefindmy/requirements.txt.
COPY requirements.txt /app/requirements.txt
# setuptools re-provides distutils for undetected-chromedriver on Python 3.12+
# (see docker-login/Dockerfile).
RUN pip3 install --no-cache-dir setuptools -r /app/requirements.txt

RUN mkdir -p /data \
 && chown -R seluser:seluser /app /data \
 && chown -R seluser:seluser /home/seluser

# openssl mints the self-signed noVNC certificate when novnc_host is set.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openssl \
 && rm -rf /var/lib/apt/lists/*

# Keep the base image's noVNC launcher; run.sh installs the integration's
# start-novnc.sh over /opt/bin/start-novnc.sh at start.
RUN cp -a /opt/bin/start-novnc.sh /opt/bin/start-novnc.base.sh

COPY --chmod=0755 run.sh /opt/bin/gfmy-addon-run.sh

USER seluser
ENTRYPOINT ["/opt/bin/gfmy-addon-run.sh"]
