# Grafana Alloy: tails the Airflow log files (airflow-logs volume, read-only)
# and pushes them to Loki. Build context = repo root.
FROM grafana/alloy:v1.20.1

COPY monitoring/alloy/config.alloy /etc/alloy/config.alloy
ENV AIRFLOW_LOGS=/opt/airflow/logs \
    LOKI_URL=http://loki:3100/loki/api/v1/push
EXPOSE 12345

CMD ["run", "--server.http.listen-addr=0.0.0.0:12345", "--storage.path=/var/lib/alloy/data", \
     "/etc/alloy/config.alloy"]
