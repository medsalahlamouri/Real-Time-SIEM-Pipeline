# =====================================================================
#  Containerised Linux server — monitored host (log source)
#
#  Services started by supervisord:
#    rsyslog  → writes /var/log/auth.log (SSH logs)
#    sshd     → target of brute-force attacks (port 22)
#    nginx    → target of HTTP error spikes (port 80)
#    filebeat → ships auth.log and the Nginx logs to Logstash (port 5044)
# =====================================================================
ARG ELASTIC_VERSION=8.15.3

# Filebeat is copied from the official image: same version as
# Logstash, Elasticsearch and Kibana
FROM docker.elastic.co/beats/filebeat:${ELASTIC_VERSION} AS filebeat

FROM ubuntu:24.04

ARG DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      openssh-server nginx rsyslog supervisor tzdata ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 # The rsyslog kernel log module does not work inside a container
 && sed -i 's/^module(load="imklog"/#&/' /etc/rsyslog.conf \
 # SSH host keys are generated when the container starts
 && rm -f /etc/ssh/ssh_host_*

COPY --from=filebeat --chown=root:root /usr/share/filebeat /usr/share/filebeat

COPY sshd-lab.conf    /etc/ssh/sshd_config.d/10-lab.conf
COPY nginx-site.conf  /etc/nginx/sites-available/default
COPY index.html       /var/www/html/index.html
RUN rm -f /var/www/html/index.nginx-debian.html
COPY supervisord.conf /etc/supervisor/conf.d/ubuntu-srv.conf
COPY filebeat.yml     /etc/filebeat/filebeat.yml
COPY entrypoint.sh    /entrypoint.sh
RUN chmod 644 /etc/filebeat/filebeat.yml && chmod 755 /entrypoint.sh

EXPOSE 22 80

ENTRYPOINT ["/entrypoint.sh"]
