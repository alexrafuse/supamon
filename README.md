```text
_________________________________________________________________________________________________________        
 _________________________________________________________________________________________________________       
  ______________________________/\\\\\\\\\_________________________________________________________________      
   __/\\\\\\\\\\__/\\\____/\\\__/\\\/////\\\__/\\\\\\\\\_______/\\\\\__/\\\\\_______/\\\\\_____/\\/\\\\\\___     
    _\/\\\//////__\/\\\___\/\\\_\/\\\\\\\\\\__\////////\\\____/\\\///\\\\\///\\\___/\\\///\\\__\/\\\////\\\__    
     _\/\\\\\\\\\\_\/\\\___\/\\\_\/\\\//////_____/\\\\\\\\\\__\/\\\_\//\\\__\/\\\__/\\\__\//\\\_\/\\\__\//\\\_   
      _\////////\\\_\/\\\___\/\\\_\/\\\__________/\\\/////\\\__\/\\\__\/\\\__\/\\\_\//\\\__/\\\__\/\\\___\/\\\_  
       __/\\\\\\\\\\_\//\\\\\\\\\__\/\\\_________\//\\\\\\\\/\\_\/\\\__\/\\\__\/\\\__\///\\\\\/___\/\\\___\/\\\_ 
        _\//////////___\/////////___\///___________\////////\//__\///___\///___\///_____\/////_____\///____\///__
```

Keyboard-first terminal dashboard for monitoring local Supabase traffic in real time.

## Features
- Tail view for live events with filters (`text`, `service`, `endpoint`, `min ms`).
- Aggregate view (window + group-by controls) with calls, avg, p95, total, and error rate.
- Graph view with QPS, p95 latency, and error-rate charts (`textual-plotext`).
- Services view to toggle noisy sources/services without restarting the app.

## Data Sources
Supamon merges parsed events from:
- Postgres logs (`docker logs` tail)
- Kong/gateway access logs
- `pg_stat_activity` polling (enabled by default)
- `pg_stat_statements` polling (`--pgstat`, off by default)
- Optional app logs (`--app-log-command`)

Container names are auto-detected when possible (`supabase_db*`, `supabase_kong*`), or set explicitly with flags/env vars.

## Install
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .
```

## Quick Start
```bash
supamon
```

Example:
```bash
supamon \
  --container supabase_db_stacked \
  --gateway-container supabase_kong_stacked \
  --app-log-command "tail -f /tmp/stacked-app.log" \
  --poll-interval 0.5
```

Enable `pg_stat_statements` polling:
```bash
supamon --pgstat
```
Then open `Services` (`4`) and toggle `pg_stat` ON (`x`) to include it in Tail/Aggregate/Graph.

## Keyboard Shortcuts
- `1` `2` `3` `4`: Tail / Aggregate / Graph / Services
- `t` `a` `g`: quick-jump tabs
- `/`: focus current tab filter
- `Tab` / `Shift+Tab`: move focus
- `Esc`: unfocus (or return to Tail)
- `x`: toggle selected source/service (Services tab)
- `w` `y` `m`: cycle aggregate window, group-by, graph timescale
- `r`: manual refresh
- `q` or `Ctrl+C`: quit

## CLI and Environment
Key flags: `--dsn`, `--poll-interval`, `--pgstat-limit`, `--activity-limit`, `--no-activity`, `--no-tail`, `--no-gateway`, `--pgstat/--no-pgstat`, plus log/container overrides.

Environment variables: `SUPAMON_DSN`, `SUPAMON_ENABLE_PGSTAT`, `SUPAMON_PG_CONTAINER`, `SUPAMON_GATEWAY_CONTAINER`, `SUPAMON_LOG_COMMAND`, `SUPAMON_GATEWAY_LOG_COMMAND`, `SUPAMON_APP_LOG_COMMAND`.

## Development
```bash
./.venv/bin/python -m unittest discover -s tests -v
```

Core modules:
- `src/supabase_monitor/ui.py`: Textual app and refresh loop
- `src/supabase_monitor/data_sources.py`: tailers and DB pollers
- `src/supabase_monitor/parsers.py`: log/event parsing
- `src/supabase_monitor/store.py`: aggregation + graph series
- `src/supabase_monitor/services_state.py`: source/service visibility + status
