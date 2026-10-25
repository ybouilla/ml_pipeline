# Alertmanager -> Discord, with the repo's config. Build context = repo root.
FROM prom/alertmanager:v0.34.1

COPY monitoring/alertmanager.yml /etc/alertmanager/alertmanager.yml
# The webhook URL is a compose secret, mounted at /run/secrets/discord_webhook
# (the local config points to monitoring/secrets/ on the host).
USER root
RUN sed -i 's#webhook_url_file: .*#webhook_url_file: /run/secrets/discord_webhook#' \
      /etc/alertmanager/alertmanager.yml \
 && grep -q 'webhook_url_file: /run/secrets/discord_webhook' /etc/alertmanager/alertmanager.yml
USER nobody
