# Decisions

Each entry: the decision, the alternatives, and why. "Laptop simplification" marks where production would differ.

## Storage and catalog

- **Batch Bronze is partitioned by `_logical_date`, not `days(_ingested_at)`.** The plan listed `days(_ingested_at)`, but a rerun on a later day would land in a different partition and could not overwrite the first run. Partitioning on the run's logical date makes "rerun = replace my partition" literal. Alternative: delete by a non-partition column (rewrites files, slower). Streaming Bronze keeps `days(trade_time), bucket(4, symbol)`.
- **Bronze writes are a delete + append in one Iceberg transaction** (PyIceberg), filtered on `(_source, _logical_date[, cik])`. This is one atomic commit, so readers never see a half-replaced slice. Alternative: Spark `INSERT OVERWRITE` with dynamic partition overwrite. That needs a JVM per extract task, for small files.
- **Backfill lands under `_source = yfinance_backfill`.** If it shared `_source = yfinance`, a daily rerun on the backfill's logical date would overwrite 5 years of history with 7 days. Silver merges both sources by `(ticker, trade_date)`, latest `_ingested_at` wins.
- **The EDGAR overwrite is scoped to the CIKs fetched in that run.** EDGAR skips CIKs with no new filing (watermark). A rerun therefore fetches nothing, and a whole-partition overwrite would delete the first run's data. Scoping the delete to the fetched CIKs makes that rerun a no-op.
- **Silver prices and facts are unpartitioned.** They hold about 15k and about 200k rows. Partitioning would create many tiny files for no pruning benefit. Revisit for the scaled perf dataset.
- **The REST catalog's JdbcCatalog stores its state in Postgres (`iceberg_catalog` DB), not SQLite.** With SQLite, concurrent commits (two streaming queries plus compaction or batch jobs) failed with `SQLITE_BUSY`. After adding `busy_timeout` + WAL they failed with `SQLITE_BUSY_SNAPSHOT`, which a timeout can't fix. The stream crashed with `CommitStateUnknownException`. Fix: the same `iceberg-rest-fixture` image plus the Postgres JDBC driver on its classpath (`docker/iceberg-rest.Dockerfile`). Alternative: Lakekeeper (the plan's fallback), which means one more service with its own warehouse/storage-profile setup. The fix also removes the SQLite volume, and persistence comes from the Postgres volume. Note: the fixture logs its JDBC properties, including the laptop password, at startup.
- **Stream checkpoints moved to `s3a://lake/checkpoints/v2`** when the catalog moved. The old offsets belonged to tables that no longer existed in the new catalog. On the new path the job replayed everything still retained in Redpanda (165k trades) into the new tables. The old `warehouse/` files and `checkpoints/` prefix in the bucket are now unreferenced. `remove_orphan_files` cleans the table directories after 3 days, and the old checkpoint prefix can be deleted by hand.
- **`make stream-stop` stops only the Spark job.** The WebSocket can't be replayed, so stopping the producer loses trades for good (measured: two gaps during stack restarts). With the producer running, Redpanda buffers and Spark resumes from its checkpoint.

## Ingestion

- **Prices come from yfinance, not Tiingo (2026-11-25).** No account or key; the same idempotent DAGs, contracts and reconciliation apply. Trade-offs: it is an unofficial, scraped API (it can break or throttle, and has personal-use terms), and it has no adjusted open/high/low/volume. Those four columns were removed with Iceberg **schema evolution** (`sync_schema`: metadata only, column ids never reused) and a one-time Postgres migration. yfinance's `Close` is already split-adjusted, so returns use `adj_close` (split + dividend). The daily staging format is JSON records with yfinance's own column names, so Bronze `_raw_line` is the record exactly as received.
- **The Airflow image drops exactly one pin from Airflow's constraints file: `certifi`.** yfinance → curl-cffi 0.17 needs certifi ≥ 2026.10.19, and the constraints pin 2026.7.22. certifi is only a CA bundle, so a newer one is safe. Alternative: a separate venv like dbt's, which doesn't work for code imported by Airflow tasks.
- **XOM has two CIKs (`prior_ciks` in the universe seed).** Exxon re-registered as ExxonMobil Holdings in 2026: the history is under 0000034088, new filings under 0002115436 (found by checking SEC's ticker map, not memory). Both are fetched, and dbt groups fundamentals by ticker, so XOM's history and new quarters form one series.

- **The daily prices window comes from the logical date (`[ds-7d, ds]`), not from the watermark.** Rerunning a date then fetches exactly the same range (idempotent). The 7-day overlap picks up vendor corrections. The watermark is still recorded, for freshness and monitoring.
- **The backfill is one request per ticker for the whole range, not monthly chunks.** Monthly chunks would be 60 × 12 = 720 calls against an unofficial API that throttles (`YFRateLimitError`). 12 calls finish in about 30 s. Bronze keeps the raw records, so nothing is lost.
- **Extract → land handoff goes through files on the `data/` volume.** Mapped extract tasks write one file per ticker. A single land task validates and writes once, which avoids 12 concurrent Iceberg commits racing on the same partition. Laptop simplification: production would stage on an object-store prefix.
- **A header mismatch quarantines every row.** Schema drift (a renamed column) must not be half-parsed. The quarantine-rate check (> 5 %) then fails the run. The rejected rows are written *before* the check, so they can be inspected.

## Bronze → Silver (Spark)

- **`MERGE … WHEN MATCHED AND s._ingested_at >= t._ingested_at AND s._payload_hash <> t._payload_hash`.** An unchanged re-land does not bump `_updated_at`, so the downstream incremental copy stays a no-op. An older backfill rerun can't overwrite newer data.
- **Facts merge key uses null-safe equality (`<=>`).** `period_start` is null for instant (balance-sheet) facts, and `=` would never match them, so every rerun would insert duplicates.
- **Facts keep the `us-gaap` taxonomy only.** The plan's key has no taxonomy column. `dei`/`ifrs` facts would need it in the key. Shortcut, noted in code.
- **Bronze → Silver reconciliation runs inside the Spark job**, not as a separate Airflow task. It reuses the cached DataFrame and saves a second 20–30 s JVM start.
- **The crypto Silver dedup reprocesses a trailing 6 h every 15 minutes.** Trades that land late after a stream outage still reach Silver. MERGE `WHEN NOT MATCHED` keeps the overlap duplicate-free.

## Streaming

- **Delayed equity feed (simulating a free-tier, TradingView-style delay).** `equity_producer.py` polls yfinance 1-minute bars every 60 s and publishes a bar only when `minute + 1 min + QUOTE_DELAY_MINUTES (10) <= now`. Everything downstream is real streaming: continuous Kafka events, event-time metrics, Spark micro-batches every 30 s. Only the source is embargoed. Alternative: a tick WebSocket with an artificial delay buffer. Polling was chosen because Yahoo keeps days of 1-minute history: on restart the producer re-reads 5 days and refills its own gap. The Binance WebSocket can't do that (we measured gaps when the producer stopped).
- **Equity bars go Bronze (append) → Silver (`MERGE` on `(ticker, minute)`) inside `foreachBatch`**, not as a windowed aggregation like crypto bars, because the source already sends bars. The Silver row hash covers bar values only, so a re-published bar (new `published_at`, same values) is not an update and doesn't bump `_updated_at`.
- **Equity late events** use the same rule (bar older than newest seen − 2 min). After a producer restart, the 5-day re-publish shows up as late events. That's expected and harmless (MERGE absorbs it), but it will trip a naive "late rate > 1 %" alert, so the alert must exclude `query_name = 'equity_bars'` or allow for restarts.
- **No freshness or stall alert on equity bars.** The feed is silent outside US market hours, and its event lag is ≥ 600 s by design.
- **One Spark app, three queries** (`stream_market.py`), not a second container: it saves about 1 GB of RAM on an 8 GB Docker VM. Each query has its own checkpoint, so they recover independently.

- **`spark.sql.caseSensitive=true` in the stream job.** Binance events contain fields that differ only by case (`t`/`T`, `e`/`E`, `m`/`M`). Spark resolves names case-insensitively by default and raises `AMBIGUOUS_REFERENCE_TO_FIELDS`.
- **Checkpoints on `s3a://lake/checkpoints/<query>`.** Iceberg's S3FileIO only covers table files, so checkpoints need Hadoop's s3a. hadoop-aws 3.4.1 uses the SDK classes from iceberg-aws-bundle, plus two small SDK jars (transfer manager, apache client), instead of the ~600 MB full SDK bundle.
- **Late-event watermark is tracked on the driver** in `foreachBatch`. It resets on restart, so the first batch after a restart reports 0 late events. Shortcut: a durable version would read the max `trade_time` from Bronze on start.
- **The producer forwards the raw `data` object unchanged.** All parsing and validation happen in Spark against an explicit schema, so the contract lives in one place.

## Warehouse and dbt

- **Incremental lookbacks use `coalesce(max(trade_date), '1900-01-01')`.** Found on real data: the model was first built when prices were empty. On every later incremental run `max()` was null, `>= null` matched nothing, and the mart stayed empty forever with all tests green. Lesson: tests on an empty table pass trivially.
- **Intraday volatility annualizes per market:** crypto × √525,600 (24/7), equities × √98,280 (390 min × 252 days). Equity return and volatility windows reset each New York session, so an overnight gap is never treated as a 1-minute return.

- **Silver → Postgres copy uses PyIceberg + `COPY` + `INSERT … ON CONFLICT`, not Spark JDBC.** The volumes are small, and this avoids a JVM start and a JDBC driver jar. It reads `_updated_at > watermark − 5 min`. The overlap guards against commit-order races, and the upsert makes it harmless.
- **Prices freshness: `error_after` is 74 h, not the plan's 50 h.** A normal weekend (Fri 23:00 → Mon 23:00 = 72 h) would otherwise raise an error, and an incident, every hour of every weekend. `warn_after` stays at 26 h.
- **No freshness check on `financial_facts`.** Rows change only when a company files (quarterly), so the age of `_updated_at` is not a health signal. EDGAR health is covered by the DAG run and by reconciliation.
- **`fct_rolling_volatility` has two lookbacks.** It rewrites the last 90 days (output) but reads 500 calendar days (input). The z-score needs 252 prior `vol_20d` values, each built from 20 returns, so the input window must reach that far back.
- **Fundamentals keep only each filing's own period** (latest `period_end` per accession). A 10-Q also carries prior-year comparatives under the filing's `fy`/`fp`. Durations are checked (80–100 days for a quarter, 350–380 for FY) to drop year-to-date values.
- **dbt runs in its own venv inside the Airflow image.** dbt-core's dependency pins conflict with Airflow's constraints file.
- **`generate_schema_name` is overridden** so models land in `staging` / `intermediate` / `marts`, which already exist with grants, rather than in `<target>_<schema>`.

## Orchestration

- **Laptop simplification:** `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True` (no login). Production uses a real auth manager.
- **`dbt_build` is scheduled by `AssetOrTimeSchedule`**: it runs when `silver_prices` or `silver_facts` is updated, or hourly (for crypto bars). No sensors are used.

## Agents (2026-11-26)

- **Two agents, one loop.** The incident-triage agent (on-call) and the financial QA agent (analyst) share `agents/core/loop.py`, the DeepSeek client and the guardrails, and differ only in prompt and tools. The NL-SQL tool belongs to the QA agent rather than being a third agent: it adds a capability, not a new decision loop.
- **Own agent loop instead of LangGraph.** You asked for the loop to be built, and about 170 lines of explicit reason → tool → observe is easier to explain and test (`tests/unit/test_agent_loop.py` uses a scripted fake LLM) than a graph framework. The plan named LangGraph; this replaces it.
- **DeepSeek over plain `requests`** (`agents/core/llm.py`): one endpoint, OpenAI-compatible tool calls, thinking mode on. A documented API rule shapes the loop: with `tools` present, every assistant `reasoning_content` must be sent back in later requests (the API answers 400 otherwise), so `_assistant_message` keeps it.
- **Guardrails** (`Guardrails`):
  - caps on steps, tool calls, wall-clock seconds and tokens
  - an identical (tool, arguments) call runs at most once; repeats are *blocked*, and the model is told to reuse the result
  - after N blocked calls the run stops
  - tool output is truncated
  - when any limit trips, one last call with `tool_choice="none"` forces a final answer
  - every result reports `stopped_by`
  - tools are read-only, and every run is logged to `agent.run_log`
  Infinite loops are therefore bounded twice: by the repeat detector and by the step cap.
- **Grounding check for QA:** cited fact-sheet ids are compared with the ids the tools actually returned in that run. Ungrounded citations are reported, never trusted.
- **NL-SQL is guarded in depth.** sqlglot parses the query: exactly one statement, it must be a query, no DML/DDL nodes anywhere (including inside a CTE), only allowlisted `marts` tables, no `pg_*`/`dblink`/`set_config`. The query is wrapped in an outer LIMIT and executed as `agent_ro` in a read-only transaction with a 5 s timeout. Each layer works on its own; the role alone would already block writes.
- **Separate `agents` container.** torch and sentence-transformers would conflict with Airflow's constraints and add about 1 GB to every task. Airflow only *calls* the agents service (`fact_sheets` DAG → `POST /fact-sheets/refresh`). The embedding model is baked into the image (`HF_HUB_OFFLINE=1`).
- **Local embeddings (`all-MiniLM-L6-v2`, 384 dims)** because DeepSeek has no embeddings endpoint. They are normalized, so cosine distance = 1 − dot product, with an HNSW index.
- **One chunk per fact-sheet section, prefixed with the document identity** ("NVDA-2027-Q2 · NVIDIA Corp. · FY2027 Q2 · Growth"), so a retrieved chunk makes sense on its own and carries its citation id.
- **Hybrid retrieval with RRF (k = 60).** Vector and full-text scores aren't comparable, while ranks are. Full-text uses OR semantics (`websearch_to_tsquery` with "or"), because AND rarely matches a natural question. Measured on 18 labelled questions: recall@5 0.819 (hybrid) vs 0.764 (vector) vs 0.681 (text); MRR 0.701 vs 0.459 vs 0.525.
- **Incremental embedding by `content_hash`** of the rendered Markdown (no timestamps in the text). An unchanged sheet is never re-embedded. Measured: a re-run embeds 0; the restatement fix re-embedded exactly the 94 sheets whose text changed.
- **Least privilege for triage:** the agent writes only `agent_diagnosis` and `triage_note_path`, through a column-level `GRANT UPDATE (…)` to `agent_rw`. An integration test proves other columns and DELETE are refused.
- **Airflow API token:** laptop simplification, because `SIMPLE_AUTH_MANAGER_ALL_ADMINS` issues an admin token without credentials. Production would use a read-only service account. Mapped task logs need `map_index`, and Airflow 3 puts the exception in a structured `error_detail` field, so the log tool reads both.

## Observability (2026-11-26)

- **Grafana alerts as code** (`scripts/build_dashboard.py` → `rules.json`), multi-dimensional where it matters: the volatility rule returns one alert instance per ticker. Alerts go to the agents service webhook, which opens `ops.incident`, so Grafana alerts and Airflow failures feed the same triage path.
- **The missed-daily-load rule is weekend-aware.** A normal Fri 23:00 → Mon 23:00 gap is 72 h, so the rule returns 0 on Saturday, Sunday and Monday before 23:30.
- **One open incident per failed DAG run**, enforced by a partial unique index plus `on conflict do nothing`. The first version (`where not exists`) let 3 of 12 mapped tasks failing in the same second each insert a row; a check-then-insert isn't atomic, a constraint is.
- **Failed runs keep their counts.** An exception can carry `stats` (e.g. `QuarantineRateExceeded`), and `@instrumented` records them on the failed row. Without this, the quarantine-spike alert couldn't see the runs it exists for.
- **Airflow task logs persist on `data/airflow-logs`, and the container hostname is fixed (`airflow`).** Logs used to vanish on container recreation, and served-log URLs embed the hostname.

## Fixes found by running things for real (2026-11-26)

- **Quarantine-rate check before the Bronze overwrite.** Previously a 100 %-quarantined run (schema drift) replaced its Bronze slice with nothing before failing.
- **Provisional latest bar.** Yahoo serves the latest daily candle without a close for hours after the US close. A latest-date record with no close is skipped (not quarantined); the next run's 7-day window re-fetches it.
- **Airflow 3: manual runs have no logical date.** `airflow dags trigger` (and so `make backfill`) failed with `fromisoformat(None)`. Every DAG now uses `common.run_date(dag_run)` / `common.RUN_DATE` = `logical_date or run_after`.
- **Restatement flag compared different concepts.** `has_restatement` was true for every WMT/KO/XOM period, because the window compared alias concepts of one metric (`Revenues` vs `RevenueFromContract…`). It now partitions by concept and unit; only NVDA FY2020 Q1–Q2 remain flagged.
- **Maintenance vs the stream.** `CommitFailedException: branch main has changed` when maintenance raced a stream commit, and the run then died with an unrelated `ConnectionRefusedError`. Now: compaction uses `partial-progress.enabled`, each table/procedure is isolated, and the run fails once at the end with a precise list.

## PII (2026-11-26)

- **`subscriber_key = HMAC-SHA256(secret, subscriber_id)`**, not a plain hash: subscriber ids are a small space, and a plain hash could be reversed by enumerating them. Only the notifier, as `pii_admin`, maps keys back to contacts, and it logs only masked emails. `pii` is `revoke all … from public`, and integration tests prove four roles get "permission denied".

## Performance (2026-11-26) — details in PERFORMANCE.md

- **The benchmark harness imports the production job** and starts every variant from the same snapshot (`rollback_to_snapshot`). Medians of 3 passes. CPU-seconds, task counts, shuffle bytes and rewritten records are the primary signals; laptop wall time is noisy.
- **Merge-on-read is the recommended next change for `silver.financial_facts`.** A copy-on-write MERGE rewrote all 1.54M rows to change 20. It needs the maintenance DAG to rewrite position deletes; that follow-up isn't done yet.
- **`spread_partitions` stays off by default in production:** real slices are ≤ 13 payloads.

## Triage evidence (2026-11-26, after the first live-LLM eval)

The first eval scored 3/4 and exposed two gaps. Both were missing *evidence*, not bad reasoning.
- **Failed runs name their top quarantine reasons.** `QuarantineRateExceeded` now says e.g. `54/72 exceeds 5%. Top reasons: 54x column mismatch: expected ...; got ...`. The agent saw only the rate and blamed the API outage of the run before. The column lists are unquoted on purpose: the scrubber masks quoted text before it reaches `ops` or the LLM.
- **Incidents keep the alert's own context** (`ops.incident.details` jsonb): Grafana labels, summary, values and runbook link, or the Airflow exception, map index and try number. The stall rule now carries `query_name=bronze_trades`. Before this, `grafana:Stream stalled` didn't say *which* stream, and the agent blamed the closed equity market for a stopped crypto producer: the right category with the wrong story.
- The triage prompt tells the agent to start from `details`, and that "column mismatch" reasons mean schema drift. The runbook already said so; the prompt now states it explicitly.

## Data browser and run-log fidelity (2026-11-26)

- **`agent.run_log` scrubs each string value, not the serialised JSON** (`scrub_tree` in `agents/core/trace.py`). The scrubber masks every quoted string, so scrubbing `json.dumps(payload)` turned every logged tool result into flat text with no `doc_id` left: all 70 logged searches were unreadable. Now the structure survives, and values under secret-looking keys (`token`, `password`, `api_key`, `authorization`) are masked whole, which is what the key=value rule did before. Tool events log the tool's structured output instead of the text sent to the model. Alternative: skip scrubbing for tool results; rejected because `run_sql` rows and task logs can carry anything.
- **Retrieved chunks are matched by `(doc_id, section)`**, which is unique in `agent.chunks` (2,604 of 2,604). This needed no change to the search tools' output. Runs logged before the fix stay unmatchable and are labelled as such, not guessed.
- **The flow map's lineage has two sources.** dbt hops come from `dbt/target/manifest.json` (`parent_map`), so they follow the models. Hops dbt can't see (APIs → Bronze → Silver → Postgres, streams, agents) are declared once in `src/lakehouse/lineage.py`, each naming its job. Batch hops carry their `ops.reconciliation` keys, so the map is coloured by measured checks, not by assumption. Alternative: OpenLineage/Marquez; that's the production answer (lineage emitted by the jobs themselves) but a new service the plan doesn't name. A unit test keeps the QA allowlist on the map equal to `sql_guard.ALLOWED_TABLES`.
- **Vanilla JS + inline SVG, no framework or build step.** The server stays standard-library `http.server`; the UI is three static files. Streamlit would be faster to write but adds a dependency and handles an interactive graph poorly. Data is rendered with `textContent` only, and the page is served with a `default-src 'self'` CSP.
- **Storage numbers come from metadata, not listings, where possible.** Iceberg live bytes come from the current snapshot summary (`total-files-size`), Postgres bytes from `pg_total_relation_size`. Recursive S3 listings run only on demand (`/api/dirsize`), and comparing them with live bytes shows what snapshot expiry and orphan cleanup would reclaim. Laptop simplification: no auth, bound to 127.0.0.1.

## AWS deployment (2026-12-22)

- **One EC2 server with Docker Compose, not ECS or Kubernetes.** The whole system is one team's batch job plus one web app; EKS costs $73 a month before the first container. The price: one machine is a single point of failure and a deploy has a few seconds of downtime. The production pattern would be ECS or EKS with managed Airflow.
- **RDS for Postgres, a container for nothing that holds data.** The server can be deleted and rebuilt; databases are in RDS, tables in S3, secrets in Parameter Store. RDS keeps 1 day of backups because the free plan refuses more, so a nightly `pg_dump` to S3 (14 days) is the second copy.
- **No AWS keys on the server.** Containers get S3 rights from the instance role (metadata service, hop limit 2). The public-facing Docker network is blocked from the metadata address, so a hole in the web app does not hand out the role.
- **Secrets never enter the Terraform state.** Passwords come from `ephemeral "random_password"` and go to Parameter Store and RDS through write-only arguments. The alternative (`random_password` resource) stores them in plain text in the state.
- **The Iceberg catalog database moves to RDS** (it was already Postgres on the laptop). Losing it would make the files in S3 unreadable as tables, so it is in the nightly dump too.
- **HTTPS on a bare IP.** Let's Encrypt issues certificates for IP addresses under its `shortlived` profile (about 6 days, renewed by Caddy). It saves a domain; the price is that port 80 must stay open and a server that is off for a week starts with an expired certificate for a minute.
- **Airflow, Grafana and the data browser are public behind the web app's login** (Caddy `forward_auth`). The spec (X1) kept them private through SSM port forwarding; the owner asked for them on the public IP. The trade-off: one password now guards Airflow, which can change data. Without a session each path redirects to `/login`, and the smoke test of every deploy checks that for `/airflow`.
- **Deploys go through an SSM document, not SSH.** GitHub gets a short-lived role through OIDC that may push images and run that one document. No stored key, no open port 22, and it cannot run other commands.
- **Images are tagged with the commit SHA and are immutable.** `latest` cannot say what runs or what to go back to. The build uses `git archive`, so an uncommitted file (or `.env`) can never end up in an image.
- **Deploy = start, smoke-test, then switch `current`.** A failed test starts the previous release again. Database setup only adds things, so the previous release still works after it.
- **One Spark job at a time** (Airflow pool `spark`, 1 slot) with a 30-minute timeout. 8 GB holds one Spark JVM. On the laptop, `ops.pipeline_run` holds 18 dedup runs still marked `running` and 45 failed with `ConnectionRefusedError`; the cause is not proven, but overlapping JVMs and tasks without a time limit are the two things this removes.
- **The stream runs in planned sessions**, because it does not fit in 8 GB with the agents. The session's end time is in `ops.watermark`, so the "stream stalled" alert only fires while a session should be running.

## Web app and analysis agent (2026-12-22)

- **FastAPI, server-rendered pages, plain JavaScript modules.** No build step and no framework; the chart is TradingView Lightweight Charts, copied into the repo (Apache 2.0) so the page loads scripts only from this site.
- **Sessions in Postgres, argon2id passwords.** The cookie holds a random token and the table only its hash. A JWT would need no table but could not be ended early, and "reset ends all sessions" is the answer to a leaked password.
- **Code decides the numbers, the model writes the sentences.** The data pack is read before the first model call, and tables, data gaps and sources are rendered from it. The text is checked afterwards: cited ids must exist, amounts must round to a value in the evidence, advice is removed. Failed checks are shown on the report, not hidden.
- **SMA and other averages are calculated over the full history before the range is cut.** Otherwise SMA 200 would be empty or wrong at the left edge.
- **Shortcut: reports run in one worker thread in the web process**, with a queue of 3. A restart marks unfinished ones as failed. Move to a real queue when there is more than one user.
- **EPS is shown as filed.** XBRL facts are not restated for later splits, so NVDA before June 2024 is on the old share base. The page says so. Adjusting it ourselves would show a number no filing contains.

## Found on the first AWS run (2026-12-22)

- **`fct_rolling_volatility` starts at the earliest missing row, not always 90 days back.** On an empty warehouse the daily load ran before the backfill, so the table existed with 6 days and the lookback never reached the 5 years that arrived later: 768 rows instead of about 15,000, and every dbt test still passed. A manual `--full-refresh` would also repair it, but someone has to notice first. `assert_rolling_volatility_complete` now fails in that case.
- **Secrets are trimmed before they go to Parameter Store.** `.env` had a space after `=`. Docker Compose strips it on the laptop; SEC and DeepSeek refused the header on AWS.
- **Our own row-count test instead of `dbt_utils.equal_rowcount`.** The library test crashes when both tables are empty (the CI database) and passes when only the mart is empty, because the missing count becomes 0 differences. `assert_prices_daily_row_count` compares two plain counts; shown failing on 0 of 5 and 4 of 5 rows.
- **The image scanner in CI is pinned by commit, not by tag.** The tag we named had disappeared, and a tag can also be moved to other code.
