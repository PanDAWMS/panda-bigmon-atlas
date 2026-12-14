FROM gitlab-registry.cern.ch/linuxsupport/alma9-base:latest

LABEL org.opencontainers.image.authors="mborodin"

RUN yum update -y && yum install -y epel-release

# Runtime packages. Python is no longer built from source: uv provisions the
# interpreter from python-build-standalone, so the *-devel build dependencies
# of the old recipe are gone. httpd-devel is still needed for the mod_wsgi
# module layout expected by atlas/config-templates.
RUN yum install -y httpd httpd-devel mod_ssl mod_auth_openidc gcc gridsite git psmisc less wget logrotate procps which \
    krb5-devel

# NOTE: tnsnames.ora is NOT baked into the image (the CERN-internal
# dbclients9el-stable yum repo is unreachable from GitHub Actions runners).
# It is provided at runtime via PRODSYS_ORACLE_CONFIG_DIR pointing at a
# mounted tnsnames.ora - see deploy/config/openshift-local.env.example and
# the prodsys secrets chart (files/prodsys_oracle/).

RUN wget https://download.oracle.com/otn_software/linux/instantclient/oracle-instantclient-basic-linuxx64.rpm -P /tmp/ && \
    yum install /tmp/oracle-instantclient-basic-linuxx64.rpm -y && \
    wget https://download.oracle.com/otn_software/linux/instantclient/oracle-instantclient-sqlplus-linuxx64.rpm -P /tmp/ && \
    yum install /tmp/oracle-instantclient-sqlplus-linuxx64.rpm -y

# tnsnames.ora is provided at runtime via PRODSYS_ORACLE_CONFIG_DIR (see
# the NOTE above), not baked into the image.

RUN yum clean all && rm -rf /var/cache/yum

# uv, pinned for reproducible builds. NOTE: the version is hardcoded because
# the classic builder does not support ARG interpolation in COPY --from.
# Keep in sync with the version used to produce/test uv.lock (>= 0.13) —
# older uv provisioned a python-build-standalone 3.15 build with a different
# ABI, breaking source builds of gssapi via Cython wheels.
COPY --from=ghcr.io/astral-sh/uv:0.13.14 /uv /uvx /usr/local/bin/

# Python version to provision (project requires >= 3.14)
ARG PYTHON_VERSION=3.15
ENV UV_PYTHON=${PYTHON_VERSION}
ENV UV_PYTHON_INSTALL_DIR=/opt/uv/python
ENV UV_LINK_MODE=copy
ENV UV_COMPILE_BYTECODE=1

ENV VIRTUALENV_PATH=/opt/uv/venv
ENV WSGI_PATH=/data/
ENV DJANGO_SETTINGS_MODULE=atlas.settings
# Deployment configuration mode (deploy/README.md): expects common.env,
# local.env and secrets.env in ${ATLAS_CONFIG_DIR}. Unset (or empty) at
# runtime to fall back to legacy atlas/settings/local.py.
ENV ATLAS_CONFIG_DIR=${WSGI_PATH}config

RUN uv python install ${PYTHON_VERSION}

RUN mkdir -p ${WSGI_PATH}/config ${WSGI_PATH}/logs ${WSGI_PATH}/logs/json

# Install dependencies first, using only the lockfile, so this layer is
# cached unless pyproject.toml/uv.lock change.
COPY pyproject.toml uv.lock ${WSGI_PATH}/deft/
RUN cd ${WSGI_PATH}/deft && UV_PROJECT_ENVIRONMENT=${VIRTUALENV_PATH} uv sync --frozen --no-dev --no-install-project

COPY . ${WSGI_PATH}/deft/
RUN cd ${WSGI_PATH}/deft && UV_PROJECT_ENVIRONMENT=${VIRTUALENV_PATH} uv sync --frozen --no-dev

# mod_wsgi module for the path expected in atlas/config-templates/etc/httpd/conf.d/atlas_wsgi.conf
RUN MOD_WSGI_SO=$(find ${VIRTUALENV_PATH}/lib -path '*/mod_wsgi/server/mod_wsgi*.so' | head -n 1) && \
    test -f "$MOD_WSGI_SO" && \
    mkdir -p /opt/uv/mod_wsgi/current && \
    ln -fs ${MOD_WSGI_SO} /opt/uv/mod_wsgi/current/mod_wsgi.so

# OpenShift assigns an arbitrary UID. Keep /etc and the application read-only.
# The chart mounts emptyDir volumes over runtime and generated content.
RUN rm -f /etc/httpd/conf.d/ssl.conf && \
    sed -i -e '/^Listen 80$/d' -e '/^[[:space:]]*CustomLog /d' /etc/httpd/conf/httpd.conf && \
    echo 'Include /data/deft/config/00-httpd.conf' > /etc/httpd/conf.d/prodtask-atlas.conf && \
    mkdir -p /run/httpd /data/deft/config /data/deft/atlas/static_media /data/deft/atlas/static_media2 && \
    chgrp 0 /run/httpd /data/deft/config /data/deft/atlas/static_media* /data/logs /data/logs/json && \
    chmod g=u /run/httpd /data/deft/config /data/deft/atlas/static_media* /data/logs /data/logs/json && \
    chmod 0755 /data/deft/atlas/analysis_tasks/scripts/*.sh

# Legacy fallback: used only when ATLAS_CONFIG_DIR is empty at runtime.
RUN ln -fs ${WSGI_PATH}/config/local.py ${WSGI_PATH}/deft/atlas/settings/local.py

ENV PATH="${VIRTUALENV_PATH}/bin:${PATH}"

ENTRYPOINT ["top", "-b"]

STOPSIGNAL SIGINT
