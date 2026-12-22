# A cloud machine's image: common languages, a browser, Postgres and Redis.
# CoderHelm's own files only. AWS builds it in the install's account and keeps
# a picture of it running, which every machine starts from, so no team's code,
# name or secret may ever be in it: a machine gets its one job after it starts.
FROM public.ecr.aws/docker/library/ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive LANG=C.UTF-8 PLAYWRIGHT_BROWSERS_PATH=/opt/browsers
ENV PATH=/opt/node/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
# Postgres is installed without a database of its own: a machine starts the one its environment kept.
RUN mkdir -p /etc/postgresql-common && echo "create_main_cluster = false" > /etc/postgresql-common/createcluster.conf \
 && apt-get update -q && apt-get install -y -q --no-install-recommends \
    build-essential ca-certificates curl default-jdk-headless fonts-dejavu-core git golang-go iproute2 jq less openssh-client \
    pkg-config postgresql procps python3 python3-pip python3-venv redis-server ripgrep unzip vim-tiny xz-utils zip \
 && rm -rf /var/lib/apt/lists/*
RUN set -e; V=v22.21.1; cd /tmp; curl -fsSLO --retry 3 https://nodejs.org/dist/$V/node-$V-linux-x64.tar.xz; \
    curl -fsSL --retry 3 https://nodejs.org/dist/$V/SHASUMS256.txt | grep " node-$V-linux-x64.tar.xz$" | sha256sum -c -; \
    mkdir -p /opt/node; tar xJf node-$V-linux-x64.tar.xz -C /opt/node --strip-components=1; rm node-$V-linux-x64.tar.xz; corepack enable
RUN npx --yes playwright@1.49.1 install --with-deps chromium && rm -rf /root/.npm /var/lib/apt/lists/*
COPY boot.py egress_proxy.py /opt/coderhelm/
COPY coderhelm-live /usr/local/bin/coderhelm-live
RUN chmod 755 /usr/local/bin/coderhelm-live
CMD ["python3", "/opt/coderhelm/boot.py"]
