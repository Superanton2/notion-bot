# Notion Unity Ball bot

Telegram-бот: приймає запити з однієї гілки групи й вносить зміни в бази Notion.
Модель Claude (Haiku) лише розбирає запит; усі зміни в Notion виконує код.

## Встановлення на сервері (LXC/VM, Debian/Ubuntu)

```bash
# від root
apt-get update && apt-get install -y git
git clone <URL приватного репозиторію> /opt/notion-bot
cd /opt/notion-bot
bash install.sh
cp .env.example .env && chmod 600 .env
nano .env                 # токени й номери гілки
systemctl start notion-bot
journalctl -u notion-bot -f
```

## Керування

- Логи: `journalctl -u notion-bot -f`
- Перезапуск: `systemctl restart notion-bot`
- Зупинка: `systemctl stop notion-bot`
- Оновлення коду: `cd /opt/notion-bot && git pull && systemctl restart notion-bot`

Служба сама підніметься після перезавантаження сервера.
Важливо: одночасно має працювати лише один екземпляр бота (один токен Telegram).
