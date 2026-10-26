# Grafana with the repo's provisioning (Prometheus datasource, Discord alerting)
# and dashboard. Build context = repo root.
FROM grafana/grafana:13.0.2

COPY monitoring/grafana/provisioning /etc/grafana/provisioning
COPY docker/grafana/dashboards.yml /etc/grafana/provisioning/dashboards/dashboards.yml
# not under /var/lib/grafana: that is the data volume, which would keep the first version
COPY grafana_dashboards /etc/grafana/dashboards
COPY docker/grafana/entrypoint.sh /entrypoint.sh

USER root
# - datasources: Prometheus and Loki are compose services, not localhost
# - dashboard: exported from the local Grafana, it references the datasource
#   by its local uid; point it to the provisioned one (uid prometheus-airflow)
RUN sed -i 's#url: http://localhost:9090#url: http://prometheus:9090#' \
      /etc/grafana/provisioning/datasources/prometheus.yml \
 && grep -q 'url: http://prometheus:9090' /etc/grafana/provisioning/datasources/prometheus.yml \
 && sed -i 's#url: http://localhost:3100#url: http://loki:3100#' \
      /etc/grafana/provisioning/datasources/loki.yml \
 && grep -q 'url: http://loki:3100' /etc/grafana/provisioning/datasources/loki.yml \
 && sed -i 's#"afor7crce4u80e"#"prometheus-airflow"#g' /etc/grafana/dashboards/*.json \
 && chmod +x /entrypoint.sh
USER grafana

ENTRYPOINT ["/entrypoint.sh"]
