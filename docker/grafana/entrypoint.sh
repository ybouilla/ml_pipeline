#!/bin/sh
# The Discord contact point reads $DISCORD_WEBHOOK_URL (provisioning/alerting/contact_points.yml):
# take it from the compose secret, shared with Alertmanager. With an empty
# secret, use a placeholder so provisioning still succeeds (sending then fails).
DISCORD_WEBHOOK_URL="$(cat /run/secrets/discord_webhook 2>/dev/null)"
export DISCORD_WEBHOOK_URL="${DISCORD_WEBHOOK_URL:-https://discord.com/api/webhooks/0/not-configured}"
exec /run.sh "$@"
