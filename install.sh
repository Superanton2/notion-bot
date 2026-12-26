#!/usr/bin/env bash
# Встановлює бот як службу systemd. Запускати від root зі /opt/notion-bot: bash install.sh
set -euo pipefail

APP=/opt/notion-bot
if [ "$(cd "$(dirname "$0")" && pwd)" != "$APP" ]; then
  echo "Склонуйте репозиторій саме у $APP і запускайте звідти." >&2
  exit 1
fi

apt-get update
apt-get install -y python3 curl ca-certificates tzdata

if ! command -v claude >/dev/null 2>&1 && [ ! -x /root/.local/bin/claude ]; then
  curl -fsSL https://claude.ai/install.sh | bash
fi

install -m 644 "$APP/notion-bot.service" /etc/systemd/system/notion-bot.service
systemctl daemon-reload
systemctl enable notion-bot

echo
echo "Готово. Далі:"
echo "  cp $APP/.env.example $APP/.env && chmod 600 $APP/.env"
echo "  nano $APP/.env            # впишіть токени й номери"
echo "  systemctl start notion-bot"
echo "  journalctl -u notion-bot -f"
