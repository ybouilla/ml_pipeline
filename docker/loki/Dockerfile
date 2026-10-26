# Loki: stores the Airflow logs, evaluates the LogQL alert rules.
# Build context = repo root.
FROM grafana/loki:3.7.8

COPY monitoring/loki/loki.yml /etc/loki/loki.yml
COPY monitoring/loki/rules /etc/loki/rules
EXPOSE 3100

# defaults of loki.yml: data in /loki (volume), rules in /etc/loki/rules,
# alerts to http://alertmanager:9093
CMD ["-config.file=/etc/loki/loki.yml", "-config.expand-env=true"]
