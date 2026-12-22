# Deployment — mltb-rust

## Local Development

```powershell
copy .env.example .env
# Populate TELEGRAM_API, TELEGRAM_HASH, and BOT_TOKEN in .env
cargo run --bin mltb-bot
```

On Windows, run from **Developer PowerShell for VS 2022** (or initialize `vcvars64.bat`) if `link.exe` is not already on `PATH`.

## Docker

```bash
docker build -t mltb-rust .
docker run --rm --env-file .env -v "$(pwd)/data:/app/data" mltb-rust
```

Set `SESSION_FILE=/app/data/bot.session` so the MTProto SQLite session persists across container restarts.
