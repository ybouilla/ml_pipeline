# Prometheus with the repo's alert rules. Build context = repo root.
FROM prom/prometheus:v3.12.0

COPY docker/prometheus/prometheus.yml /etc/prometheus/prometheus.yml
COPY monitoring/rules.yml /etc/prometheus/rules.yml

# check both files at build time
RUN promtool check config /etc/prometheus/prometheus.yml
