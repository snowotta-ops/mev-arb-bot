# Деплой ликвидатора на VPS (рядом с арб-ботом)

Ликвидатор — отдельный read-only процесс. Арб-бот НЕ трогаем: он продолжает работать
из своего бинарника, мы лишь добавляем новый сервис `liq-daemon`.

## 0. Что нужно на VPS
- Уже установлен Rust/cargo (арб-бот собран → есть).
- Репозиторий уже склонирован (там же, где арб-бот). Узнай путь: `systemctl status <арб-сервис>`
  или просто папка, из которой запускался арб-бот.
- В `.env` уже есть `RPC_HTTP_URL` (и Telegram) — ликвидатор использует те же.

## 1. Забрать новый код
```bash
cd /root/mev-arb-bot          # ← свой путь
git pull origin main
```

## 2. Собрать ТОЛЬКО бинарник ликвидатора (арб не пересобираем/не рестартим)
```bash
cargo build --release --bin liq_daemon
```
> Если мало RAM и сборка падает (OOM): `cargo build --release --bin liq_daemon -j 1`
> или собери без `--release` (debug, чуть медленнее в рантайме, но это некритично).

## 3. Поставить и запустить сервис
```bash
# поправь путь внутри файла, если он не /root/mev-arb-bot:
sudo cp deploy/liq-daemon.service /etc/systemd/system/liq-daemon.service
sudo nano /etc/systemd/system/liq-daemon.service   # проверь WorkingDirectory/ExecStart

sudo systemctl daemon-reload
sudo systemctl enable --now liq-daemon
```

## 4. Проверить
```bash
systemctl status liq-daemon --no-pager
journalctl -u liq-daemon -f          # живой лог (полные сканы HF, 🎯ЦЕЛИ)
```
В Telegram придёт «🩺 Ликвидатор-daemon запущен». Heartbeat — раз в 30 мин.

## Управление
```bash
sudo systemctl stop liq-daemon       # остановить
sudo systemctl restart liq-daemon    # перезапустить
sudo systemctl disable liq-daemon    # убрать из автозапуска
```

## Примечания
- **Арб-бот не затронут**: `cargo build --bin liq_daemon` собирает только новый бинарник;
  процесс арба продолжает работать на своём. Рестартить арб не нужно.
- **Общий .env / Telegram**: оба бота шлют в один чат. Если хочешь разделить — заведи второй
  чат и пропиши в сервисе `Environment=TELEGRAM_CHAT_ID=<другой_chat_id>` (перебьёт .env).
- **Состояние** `liquidator_state.json` создастся заново на VPS (бэкфилл истории ~6ч).
  Можно скопировать локальный, чтобы не переиндексировать: `scp liquidator_state.json root@VPS:/root/mev-arb-bot/`
- **RPC**: бесплатного Ankr хватает (~2-3 req/s). Платный не нужен на этом этапе.
