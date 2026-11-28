#!/bin/sh
# Server preparation at startup, then supervisord
set -e

# SSH host keys (created once per container)
ssh-keygen -A >/dev/null
mkdir -p /run/sshd

# Local account used by the "success after failures" scenario
SRV_USER="${SRV_USER:-webadmin}"
SRV_PASSWORD="${SRV_PASSWORD:-webadmin}"
if ! id "${SRV_USER}" >/dev/null 2>&1; then
  useradd -m -s /bin/bash "${SRV_USER}"
fi
echo "${SRV_USER}:${SRV_PASSWORD}" | chpasswd

# Files read by Filebeat (created empty if they do not exist yet)
touch /var/log/auth.log
chown syslog:adm /var/log/auth.log
mkdir -p /var/lib/filebeat /var/log/filebeat

exec /usr/bin/supervisord -n -c /etc/supervisor/supervisord.conf
