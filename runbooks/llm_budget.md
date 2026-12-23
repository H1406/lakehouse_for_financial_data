# Runbook: LLM budget

**Signals:** Grafana `LLM budget` (80 % of the daily cap) or `Agent reports failing` (3 in a row).

## Budget
The web app stops calling the model at $1, 20 reports or 100 questions a day (UTC day). Charts and financials keep working. Nothing breaks, so there is no rush.
1. Who spent it: `select date_trunc('hour', created_at), count(*), sum(cost_usd) from app.analyses where created_at > now() - interval '1 day' group by 1 order by 1`; the same for `app.ask_log`.
2. Not you? Reset the password: that ends every session (docs/OPERATIONS.md), then revoke the DeepSeek key and store a new one.
3. You, on purpose? Raise the limits at the top of `web/analyses.py`. The prepaid DeepSeek balance is the last limit.

## Reports failing
1. Read the reason: `select ticker, status, warnings, finished_at from app.analyses order by id desc limit 5`.
2. `sudo docker logs --tail 50 lakehouse-agents-1`.
   - 401 / 402 → the DeepSeek key or balance. `scripts/put_secrets.sh` stores a new key; deploy again.
   - 400 "model" → `DEEPSEEK_MODEL` is wrong. It must be a name their API lists.
   - Timeouts → wait: the model provider is slow or down.
   - Connection refused → the agents container is stopped. Is a stream session running? It stops them on purpose.
