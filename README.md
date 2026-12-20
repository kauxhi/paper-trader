# paper-trader (FAKE MONEY ONLY)

No real broker is ever called. The only order path is the local engine's HTTP API.

## What runs where
- `engine/` Rust axum engine, `engine/target/release/paper-engine`, port 8765, state in `ledger.json`, UI `web/index.html`. launchd job `com.kaushik.papertrader.engine` (always on, KeepAlive).
- `agent/run.py` AI trader (Claude Agent SDK, venv `agent/.venv`, model claude-opus-5-5). launchd job `com.kaushik.papertrader.agent` runs it every 30 min; it exits at once outside Mon-Fri 09:30-16:00 America/New_York (US holidays not checked). Tools: get_portfolio, get_quote, place_order, cancel_order, WebSearch. Key is read from `.env` at runtime.
- `/Applications/Paper Trader.app` opens http://localhost:8765.
- `broker.py`, `index.html` are the old Python version (reference only).

## Stop / start
    launchctl bootout gui/$(id -u)/com.kaushik.papertrader.agent
    launchctl bootout gui/$(id -u)/com.kaushik.papertrader.engine
    launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kaushik.papertrader.engine.plist
    launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kaushik.papertrader.agent.plist

Rebuild after engine edits: `cd engine && cargo test && cargo build --release`, then `launchctl kickstart -k gui/$(id -u)/com.kaushik.papertrader.engine`.
Manual agent run outside market hours: `agent/.venv/bin/python agent/run.py --force`.

## Logs
- `logs/engine.log` engine stdout/stderr (fills, rejects, kill switch)
- `logs/agent.log` one timestamped summary + orders per agent run
- `logs/agent.out.log` agent process stdout/stderr (errors)

## Risk rules (enforced in the engine, HTTP 400 {"error": ...})
- BUY whose post-fill position value > 40% of equity: "position cap 40%" (also re-checked at fill time for resting orders).
- No shorting: oversell rejected. SELLs and cancels are always allowed.
- Kill switch: equity <= 75% of start_cash sets `halted: true` (latched, shown in /api/portfolio); all BUYs rejected with "halted: drawdown 25%". Clear by editing `halted` in ledger.json with the engine stopped.
- Optional `note` (max 280 chars) on POST /api/orders, stored on the order and appended to log lines.
- `GET /api/quote/{symbol}` returns {"symbol","price"}.
