ARG PYTHON_VERSION=3.11.6

FROM gitlab-registry.cern.ch/linuxsupport/alma9-base:latest
ARG PYTHON_VERSION

MAINTAINER mborodin

RUN yum update -y
RUN yum install -y epel-release

RUN yum install -y httpd httpd-devel gcc gridsite git psmisc less wget logrotate procps which \
    openssl-devel readline-devel bzip2-devel libffi-devel zlib-devel systemd-udev zlib postgresql postgresql-devel sqlite-devel krb5-devel

RUN echo -e '[epel]\n\
name=Extra Packages for Enterprise Linux 9 [HEAD]\n\
baseurl=http://linuxsoft.cern.ch/epel/9/Everything/x86_64\n\
enabled=1\n\
gpgcheck=0\n\
gpgkey=http://linuxsoft.cern.ch/epel/RPM-GPG-KEY-EPEL-9\n\
exclude=collectd*,libcollectd*,mcollective,perl-Authen-Krb5,perl-Collectd,puppet,python*collectd_systemd*,koji*,python*koji*\n\
priority=20\' >> /etc/yum.repos.d/epel.repo

RUN echo -e '[dbclients9el-stable]\n\
name=IT-DB database client tools\n\
baseurl=http://linuxsoft.cern.ch/internal/repos/dbclients9el-stable/x86_64/os\n\
enabled=1\n\
gpgcheck=0\n\
priority=10\' >> /etc/yum.repos.d/epel.repo


RUN wget https://download.oracle.com/otn_software/linux/instantclient/oracle-instantclient-basic-linuxx64.rpm -P /tmp/ && \
    yum install /tmp/oracle-instantclient-basic-linuxx64.rpm -y && \
    wget https://download.oracle.com/otn_software/linux/instantclient/oracle-instantclient-sqlplus-linuxx64.rpm -P /tmp/ && \
    yum install /tmp/oracle-instantclient-sqlplus-linuxx64.rpm -y

RUN yum install -y  oracle-instantclient-tnsnames.ora

RUN mkdir /tmp/python && cd /tmp/python && \
    wget https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}.tgz && \
    tar -xzf Python-*.tgz && rm -f Python-*.tgz && \
    cd Python-* && \
    ./configure --enable-shared --enable-optimizations --with-lto && \
    make altinstall && \
    echo /usr/local/lib > /etc/ld.so.conf.d/local.conf && ldconfig && \
    cd / && rm -rf /tmp/python



RUN yum clean all && rm -rf /var/cache/yum

ENV VIRTUALENV_PATH /opt/prod
ENV WSGI_PATH /data/
ENV DJANGO_SETTINGS_MODULE atlas.settings

RUN mkdir -p ${WSGI_PATH}/config
RUN mkdir ${WSGI_PATH}/logs
RUN mkdir ${WSGI_PATH}/logs/json
COPY . ${WSGI_PATH}/deft/

RUN python$(echo ${PYTHON_VERSION} | sed -E 's/\.[0-9]+$//') -m venv ${VIRTUALENV_PATH}
RUN  ${VIRTUALENV_PATH}/bin/pip install --upgrade pip
RUN  ${VIRTUALENV_PATH}/bin/pip install -r ${WSGI_PATH}/deft/atlas/config-templates/etc/requirements.txt

RUN ln -fs ${WSGI_PATH}/config/local.py ${WSGI_PATH}/deft/atlas/settings/local.py

ENTRYPOINT ["top", "-b"]

STOPSIGNAL SIGINT