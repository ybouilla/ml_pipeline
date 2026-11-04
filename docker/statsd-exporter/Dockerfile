# statsd_exporter: Airflow's statsd metrics (UDP :8125) -> Prometheus metrics (:9102).
# Build context = repo root.
FROM prom/statsd-exporter:v0.29.0

COPY monitoring/statsd_mapping.yml /etc/statsd_exporter/statsd_mapping.yml
EXPOSE 8125/udp 9102

ENTRYPOINT ["/bin/statsd_exporter"]
CMD ["--statsd.mapping-config=/etc/statsd_exporter/statsd_mapping.yml", \
     "--statsd.listen-udp=:8125", "--web.listen-address=:9102"]
