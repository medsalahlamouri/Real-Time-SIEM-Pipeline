# =====================================================================
#  Project Logstash image
#  Official image + project configuration and pipeline baked in.
#  After editing the pipeline: docker compose up -d --build logstash
# =====================================================================
ARG ELASTIC_VERSION
FROM docker.elastic.co/logstash/logstash:${ELASTIC_VERSION}

# Remove the sample pipeline shipped with the official image
USER root
RUN rm -f /usr/share/logstash/pipeline/logstash.conf
USER logstash

# General service configuration
COPY --chown=logstash:root config/logstash.yml /usr/share/logstash/config/logstash.yml

# Project pipeline: beats input → filter (normalisation) → kafka output
COPY --chown=logstash:root pipeline/ /usr/share/logstash/pipeline/

# 5044: Filebeat input — 9600: monitoring API
EXPOSE 5044 9600
