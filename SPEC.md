# Spec: run the lakehouse on AWS, with a trading-style web app and real monitoring

Owner: Hieu Le Minh Phan · Written: 22 Dec 2026 · Status: draft v2, not started
Repo: `H1406/lakehouse_for_financial_data` (reviewed at the 27 Nov 2026 commit)

## 1. Summary

Move the lakehouse from a laptop to AWS, add a private trading-style web app where you view prices, browse company financials and ask an agent to analyse a company, and operate it like a production system for at least two weeks. The pipeline features already exist. This project is about **deployment, monitoring, recovery and being able to explain all of it**.

### Goals

| # | Goal | Measured by |
|---|---|---|
| G1 | The batch pipeline runs on EC2, S3 and RDS without a laptop | 10 trading days in a row with a fresh daily load (they may start before the live phase) |
| G2 | All infrastructure is code | `terraform destroy` then `apply` rebuilds the system in under 2 hours |
| G3 | A push to `main` deploys, and a bad deploy rolls back | One recorded rollback |
| G4 | The admin logs in, opens a price chart, picks a company with financial data, and gets a sourced agent report | The full flow works over HTTPS, and the 12-company quality test passes |
| G5 | Failures are noticed before a user reports them | Every game-day fault raises an alert within 5 minutes |
| G6 | Cost stays inside the credits | Total spend under the credit balance, with alerts |
| G7 | You can explain every choice without AI | You pass the "Explain it" check in each milestone |

### Not in scope

Kubernetes, ECS, managed Airflow, managed Kafka, Glue or Athena, multi-AZ, a 24/7 stream, new data sources, new agents other than the company analysis agent, sign-up or multiple users, trading, a React frontend.

## 2. Assumptions and open questions

| # | Item | Default until answered |
|---|---|---|
| Q1 | **How much AWS credit is left, and when does it expire?** | $200, valid past 14 Mar 2027. If it is $100, use the reduced plan in section 8 |
| Q2 | Free plan or paid plan? | Free plan. AWS closes a free-plan account when credits run out or 6 months pass, and access to the data is lost unless you upgrade within 90 days |
| Q3 | Time available | 12–15 hours a week |
| Q4 | Domain name | Buy a cheap one (about $10 a year), or use a free subdomain |
| Q5 | Region | `ap-southeast-1` (Singapore) |

**Data note.** Yahoo data here is for personal use. The app has one private admin login and offers no raw price download. Check Yahoo's terms before you ever give someone else access.

## 3. What blocks deployment today

Found by reading the repo. B1 was also tested: I ran your SQL on PostgreSQL 16 as a non-superuser admin, which is what RDS gives you.

| # | Problem | Where | Required change |
|---|---|---|---|
| B1 | **Database setup fails on RDS.** It stops with `must be able to SET ROLE "airflow"`, then the same for `etl_writer` | `infra/postgres/init/sql/databases.sql`, `warehouse.sql` | Add the grants in section 6.3. With them, both files ran, and a second run was clean. The test created the `vector` extension separately, so confirm that line on RDS itself |
| B2 | S3 endpoint, path-style access and static keys are fixed to SeaweedFS | `config.py:12-17`, `catalog.py:16-20`, `spark_jobs/common.py:15-27`, `stream_market.py:260-265`, `data_browser.py` (`filesystem()`) | Make endpoint and keys optional. When unset, use real S3 and the instance's IAM role |
| B3 | The bucket name `lake` is hard-coded, and S3 bucket names are globally unique | `config.py:17`, `common.py:24`, `stream_market.py:31`, `data_browser.py`, compose, `Makefile:25` | One `LAKE_BUCKET` setting used everywhere |
| B4 | Postgres, Airflow, Kafka, the Iceberg catalog and SeaweedFS publish ports on all interfaces | `infra/docker-compose.yml` | The production compose file publishes only 80 and 443 |
| B5 | Every Airflow visitor is an admin, and the triage agent depends on that to get its token | compose (`SIMPLE_AUTH_MANAGER_ALL_ADMINS`), `agents/triage/agent.py` (`_airflow_token`) | Keep Airflow private (section 6.4). If you change its auth, change the agent in the same PR |
| B6 | The Airflow database password is fixed as `airflow` | `databases.sql`, compose | Read it from a secret |
| B7 | Grafana connects with `sslmode: disable`, but RDS PostgreSQL 15+ requires TLS by default | `grafana/provisioning/datasources/warehouse.yaml` | `sslmode: require`, and take the host from an env var |
| B8 | Spark tasks have no time limit. Seven `spark_dedup_trades` runs got stuck and blocked the queue; the cause is still unknown | `dags/common.py`, `docs/PROGRESS.md` open items | Find the cause (milestone M2), add `execution_timeout`, and allow one Spark job at a time |
| B9 | Batch Spark memory is fixed at 2 GB, ignoring `SPARK_DRIVER_MEMORY` | `dags/common.py:26` | Read it from the env var |
| B10 | Source code is mounted from the laptop, not built into images | compose `volumes` | Bake code into images so an image tag is a complete, revertible release |
| B11 | The agent service has no login, no limits, and returns raw error text | `agents/service.py` | Keep it internal. Only the web app, Airflow and Grafana may call it |
| B12 | Only the stream services restart by themselves. After a nightly stop, Airflow, Grafana, the catalog and the agents would stay down | `infra/docker-compose.yml` | `restart: unless-stopped` on every always-on service, and none on the stream services |
| B13 | Grafana alerts go only to the agents service, so no person is told | `grafana/provisioning/alerting/contact-points.yaml` | Also send high-severity alerts to your email or chat |

**Existing lake data is not copied.** Iceberg metadata stores full `s3://lake/...` paths, so files moved to a new bucket would point to the old one. Rebuild with `make backfill` instead: it took 33 s for prices and 49 s for EDGAR on the laptop. Its date flags are macOS-only, so pass `START` and `END` on Linux.

## 4. Target architecture

```
 GitHub Actions ── OIDC, no stored keys ──> ECR (images) ──> SSM command ──┐
                                                                           v
 Browser ──HTTPS──> EC2 m7i-flex.large (2 vCPU, 8 GB), Docker Compose
                    ┌─────────────────────────────────────────────────────┐
                    │ caddy ──> web (FastAPI: login, charts, reports)     │
                    │             └──> agents (QA + triage) ──> DeepSeek  │
                    │ airflow (batch DAGs, Spark local mode, dbt)         │
                    │ iceberg-rest        grafana        data-browser     │
                    │ [session only] redpanda, producers, spark-stream    │
                    └───────┬──────────────────────────────┬──────────────┘
                            v                              v
                 S3: Iceberg tables,            RDS PostgreSQL 16 + pgvector
                 checkpoints, backups           airflow · iceberg_catalog · warehouse
 Watching from outside: CloudWatch alarms ──> email · uptime check · AWS Budgets
 Admin access: SSM Session Manager and port forwarding only
```

## 5. Decisions

Copy each into `docs/DECISIONS.md` **in your own words** when you implement it.

| # | Decision | Why | Rejected |
|---|---|---|---|
| D1 | One EC2 instance with Docker Compose | Cheap, close to your internship setup, teaches Linux and networking | ECS or EKS: more cost and less time on operations |
| D2 | `m7i-flex.large` | The largest general-purpose type marked eligible on the free plan | `t3.xlarge` (16 GB): not on the eligible list, about twice the price |
| D3 | RDS `db.t4g.micro` | Managed backups and restore, and frees memory on EC2 | Postgres in a container: about $21/month cheaper, and the fallback if credits are short |
| D4 | S3 with an instance role | No static keys to leak | Keep SeaweedFS: avoids the learning this project is for |
| D5 | Batch daily, streaming in 1–2 hour sessions | 8 GB cannot safely hold both | 24/7 stream |
| D6 | Scheduled hours while building, 24/7 for the last 2 weeks | Saves about half the monthly cost | 24/7 from day one |
| D7 | Web app in FastAPI with plain JS and Lightweight Charts | One language, no build step, and it fills your serving gap | React: time goes into the frontend. TradingView's Advanced Charts: proprietary licence |
| D8 | The existing data browser stays private | It can read every table and bucket file, and has no login | Putting it on the internet |
| D9 | Host alarms live in CloudWatch, pipeline alerts in Grafana | Grafana cannot report the death of its own server | Grafana alone |
| D10 | Terraform runs from your laptop. CI may only push images and deploy | A leaked CI role cannot change infrastructure | Terraform in CI |
| D11 | One admin account, no demo user | Matches Grafana and Airflow, keeps Yahoo data private, and stops strangers spending your LLM budget | A shared demo login. Recruiters get a video and screenshots instead |
| D12 | Analysis is a background job with a data pack built by code | Works for slow runs, and the key numbers never depend on what the model chose to look up | One long request; or letting the model find everything itself |

## 6. Requirements

**P0** = needed to go live. **P1** = needed before the live run.

### 6.1 Infrastructure (Terraform)

- **I1 (P0)** Terraform in `infra/aws/`, state in a separate versioned S3 bucket with locking.
- **I2 (P0)** One VPC: a public subnet for EC2 and two private subnets in different zones for RDS. No NAT gateway, because it would use up the budget.
- **I3 (P0)** EC2: Ubuntu 24.04, 50 GB encrypted gp3 disk, 4 GB swap, Elastic IP. Instance metadata v2 required with **hop limit 2**, otherwise containers cannot use the IAM role.
- **I4 (P0)** Security groups: EC2 accepts 80 and 443 only. RDS accepts 5432 from the EC2 group only. No port 22.
- **I5 (P0)** AWS Budgets alerts at 25, 50, 75 and 90 % of the credits.
- **I6 (P1)** EventBridge Scheduler starts and stops EC2 (section 8).
- **I7 (P0)** Tag every resource `project=lakehouse`.

### 6.2 Storage (S3)

- **ST1 (P0)** Private bucket: public access blocked, encryption on, HTTPS required.
- **ST2 (P0)** The instance role may list this bucket and read, write and delete its objects. It has no other S3 access.
- **ST3 (P0)** The same code runs on the laptop with SeaweedFS and on AWS with S3, by settings only. On AWS, `AWS_ACCESS_KEY_ID` must be **absent**, not empty.
- **ST4 (P1)** Versioning on, with old versions deleted after 7 days. Iceberg maintenance rewrites files often, so old versions would pile up.

### 6.3 Database (RDS)

- **DB1 (P0)** PostgreSQL 16, 20 GB, private, TLS required, admin user named `postgres` (the setup SQL expects that name).
- **DB2 (P0)** Add these grants. They were tested on PostgreSQL 16:

  ```sql
  -- databases.sql: after the roles are created, before the databases
  grant airflow, iceberg to current_user with set true, inherit true;

  -- warehouse.sql: after the roles are created, before the schemas
  grant etl_writer, dbt, agent_rw, pii_admin to current_user with set true, inherit true;
  ```

- **DB3 (P0)** Automated backups for 7 days. If the free plan refuses 7, use the longest it allows.
- **DB4 (P1)** Nightly `pg_dump` of `warehouse` and `iceberg_catalog` to S3, kept 14 days. **Without the Iceberg catalog, the files in S3 cannot be read as tables.**
- **DB5 (P1)** Watch the connection count. A 1 GB instance allows few, and Airflow uses many.

### 6.4 Security

- **X1 (P0)** Airflow, Grafana, the data browser and the Iceberg catalog are reachable only through SSM port forwarding.
- **X2 (P0)** Secrets live in SSM Parameter Store as SecureString. The deploy script writes them to a root-only `.env`. No default password from `.env.example` survives.
- **X3 (P0)** Two Docker networks. `edge` holds caddy, web and agents. `data` holds agents, Airflow, Grafana and the catalog. The web container cannot reach Airflow directly.
- **X4 (P0)** The GitHub OIDC role trusts only this repo's `prod` environment, which needs your manual approval. The repo is public, so this matters.
- **X5 (P1)** Dependency and image scanning in CI. Fix critical findings or write down why not.

### 6.5 CI/CD

- **C1 (P0)** Pull request: the existing lint, unit tests and `dbt build`, plus the web app tests (from M4) and an image build.
- **C2 (P0)** Push to `main`: build amd64 images, tag with the commit SHA, push to ECR, deploy through SSM.
- **C3 (P0)** `deploy.sh <sha>`: fetch secrets, pull images, start, run smoke checks. If a check fails, restart the previous SHA and mark the workflow failed.
- **C4 (P0)** If the instance is stopped, the workflow starts it first.
- **C5 (P1)** Retrieval evaluation in CI: fail if recall@5 drops below 0.78 (now 0.819). It needs no LLM, but does need a small fixed set of documents.
- **C6 (P1)** ECR keeps only the last 3 images per service.

### 6.6 Web app

A private trading-terminal style app, similar in layout to TradingView: big chart in the middle, watchlist on the right, details below. It gets its own name, colours and icons. **Do not copy TradingView's logo or branding.** Everything shown comes from your own database. The browser never calls Yahoo, SEC or DeepSeek.

#### 6.6.1 What the data allows today

Checked in the repo. These facts shape the screens:

| Fact | Effect on the app |
|---|---|
| **No mart holds candles.** Open, high, low and volume exist only in `lake_silver.prices_eod`; marts carry `adj_close` only | Build new marts first (6.6.7) |
| 12 US stocks have 5 years of daily bars | Full daily, weekly and monthly charts |
| Prices are end of day | Label them "End of day" with the date, never "live" |
| 1-minute stock bars arrive only while the stream runs. Each start refills the last 5 days | Intraday buttons are active only when bars exist. Show the last bar's time |
| BTC, ETH and SOL have **only** 1-minute bars from stream sessions, so there are gaps | Crypto opens on 15m. Gaps stay visible and are never filled with invented bars |
| Financials are **7 figures** per period: revenue, operating income, net income, diluted EPS, total assets, total liabilities, equity | Call the tab "Key financials". There is no cash flow statement |
| Periods are Q1, Q2, Q3 and FY. Q4 is not reported separately | Show FY in its own view. Never calculate a Q4 silently |
| Stock prices are already split-adjusted. `adj_close` also adjusts for dividends | Default to split-adjusted, with an "Adjust for dividends" switch |

#### 6.6.2 Screens

| Path | Screen |
|---|---|
| `/login` | Login form. The only page reachable without a session |
| `/chart/{ticker}` | **Terminal** (home page, opens the last viewed ticker) |
| `/companies` | **Companies** with financial data in the database |
| `/reports` and `/reports/{id}` | **Agent reports**: history and full view |
| `/ops` | **Operations**: incidents with triage notes, pipeline health |

**Terminal layout** (desktop, 1280 px and wider)

```
+--------------------------------------------------------------------------------+
| Name  [Search symbol]  1m 5m 15m 1h | 1D 1W 1M   Candles   Indicators    admin |
+------------------------------------------------------+-------------------------+
| NVDA  NVIDIA Corp.   O  H  L  C  change % (crosshair)| WATCHLIST               |
|                                                      | Symbol   Last    Chg %  |
|   price candles + SMA lines                          | (stocks, then crypto)   |
|   markers: F filing, D dividend, S split, V vol spike|                         |
|                                                      +-------------------------+
|------------------------------------------------------| COMPANY                 |
|   volume                                             | sector, latest period,  |
|------------------------------------------------------| revenue, net margin,    |
|   optional pane: volatility or drawdown              | 20d volatility          |
|------------------------------------------------------| [Analyse with agent]    |
| 1M 3M 6M YTD 1Y 5Y All         End of day, <date>    |                         |
+------------------------------------------------------+-------------------------+
| Key financials | Agent report | Ask | Filings                                   |
+--------------------------------------------------------------------------------+
```

Below 1280 px the right column moves under the chart. On a phone the order is chart, company, tabs, and the watchlist becomes a drawer. Dark theme by default, with a light option.

#### 6.6.3 Login (one admin account, like Grafana or Airflow)

- **L1 (P0)** One admin account. There is no sign-up, no guest access and no demo user. Every page, API route and data response needs a session.
- **L2 (P0)** On first start with an empty `app.users`, create the admin from `WEB_ADMIN_USER` and `WEB_ADMIN_PASSWORD` (Parameter Store). Refuse to start if the password is missing, is `admin`, or has fewer than 14 characters.
- **L3 (P0)** The first login forces a password change. After that, the environment value is ignored.
- **L4 (P0)** Argon2 hashes. A random session token in an HttpOnly, Secure, SameSite=Lax cookie; only its hash is stored. Sessions end after 12 idle hours or 7 days, and all of them end when the password changes.
- **L5 (P0)** After 5 failed logins in 15 minutes, block that IP and username for 15 minutes. Use the same message for a wrong user and a wrong password. Log every attempt without the password.
- **L6 (P0)** CSRF token on every POST. Logout deletes the session on the server.
- **L7 (P0)** `python -m web.admin reset-password` works from an SSM session, for when you lock yourself out.

This login covers the web app only. Grafana keeps its own login. Airflow has no real login today (B5). Both stay private (X1).

#### 6.6.4 Chart and watchlist

- **T1 (P0)** Use **TradingView Lightweight Charts** 5.4.0 (Apache 2.0, about 200 KB). Keep the file in `web/static/vendor/`, not on a CDN, and pin it in `VERSIONS.md`. The licence needs a visible credit: turn `attributionLogo` off and put "Charts by TradingView Lightweight Charts" with a link to tradingview.com in the footer, plus its NOTICE text in the repo. I tested the built-in logo: its inline style is blocked by the strict page policy in W3.
- **T2 (P0)** Candles, line and area. Volume sits in its own pane, coloured by up or down day.
- **T3 (P0)** Intervals 1D, 1W and 1M are built from daily bars. A week or month uses the first open, highest high, lowest low, last close and summed volume. The current, unfinished week or month is marked as such.
- **T4 (P1)** Intervals 1m, 5m, 15m and 1h are built from 1-minute bars. Stock times use New York time and crypto uses UTC, and the axis says which.
- **T5 (P0)** Range buttons, zoom, pan, and a crosshair that updates the O H L C and change line.
- **T6 (P0)** SMA 20, 50 and 200, calculated on the server over full history before cutting the range, so lines are correct at the left edge. No SMA is drawn until enough bars exist.
- **T7 (P1)** One optional lower pane: 20-day and 60-day volatility, or drawdown. Values come from `fct_rolling_volatility` and `fct_drawdown`, never recalculated.
- **T8 (P1)** Markers: **F** on each `filed_date` (click opens that period), **D** dividend, **S** split, **V** when the volatility z-score is above 3.
- **T9 (P0)** Watchlist of all 15 symbols: last close, change against the previous close, date. A click changes the chart without reloading the page.
- **T10 (P1)** Search by ticker or name, opened with `/`. Arrow keys move through the watchlist.
- **T11 (P0)** Every chart shows its data date. If daily data is more than 1 trading day late, show an amber "Data is late" label.

#### 6.6.5 Companies and key financials

- **F1 (P0)** `/companies` lists every company with at least one period in `marts.mart_fact_sheet_inputs`. It is a query, so a newly loaded company appears without a code change. Crypto never appears here.

  | Column | Meaning |
  |---|---|
  | Company, ticker, sector | from `dim_company` |
  | Periods | quarters and full years available, e.g. count and first–last |
  | Latest period and filing date | `fiscal_period`, `period_end`, `filed_date` |
  | Revenue, YoY, net margin | from the latest period |
  | Coverage | full, or which figures are "not reported" |
  | Last report | when the agent last analysed it |
  | Actions | **Open chart**, **Analyse** |

- **F2 (P0)** Sort by any column, filter by sector, search by name.
- **F3 (P0)** The "Key financials" tab shows the 7 figures plus growth, margins and debt to equity. Switch between quarters (last 8) and full years (last 5). Missing values read "not reported", never 0.
- **F4 (P1)** Small bar charts for revenue, net income and net margin.
- **F5 (P0)** Each column header links to that period's fact sheet and to the SEC filing, and shows a "restated" label when `has_restatement` is true.

#### 6.6.6 Agent analysis

**Flow:** choose a company → **Analyse** → pick a focus → progress steps appear → the report opens in the "Agent report" tab and is saved in `/reports`.

- **A1 (P0)** Focus options: Overview (default), Growth, Profitability, Balance sheet, Market risk, or your own question (up to 500 characters).
- **A2 (P0)** It runs as a background job. `POST /api/analyses` returns an id at once, and the page checks progress every 2 seconds. You can leave the page and come back. One job runs at a time and up to 3 wait.
- **A3 (P0)** Progress comes from real events in `agent.run_log`, such as "Reading NVDA-2027-Q2" or "Checking volatility". No fake progress bar.
- **A4 (P0)** **Code gathers the core data, not the model.** Before the first LLM call, the server builds a data pack: last 8 quarters, last 5 full years, 1-month, 3-month and 1-year returns, current volatility, z-score and drawdown. The agent can still call its existing read-only tools for more.
- **A5 (P0)** **Tables and charts in the report come from the database. The model writes only the text.** A wrong number in a table is then a data bug, not a hallucination.
- **A6 (P0)** Fixed report sections:

  | Section | Content |
  |---|---|
  | Summary | 3 to 5 sentences |
  | Growth | revenue, income and EPS trends |
  | Profitability | margins and what moved them |
  | Balance sheet | assets, liabilities, leverage |
  | Price and risk | returns, volatility, drawdown |
  | What to watch | open questions raised by the data |
  | Data gaps | figures not reported, restatements, late data |
  | Sources | every fact sheet used, as links |

- **A7 (P0)** Every number in the text carries a source: `[NVDA-2027-Q2]` or `[sql]`. After the run, code checks that each cited id was really in the data pack or a tool result. Failures show a visible warning.
- **A8 (P1)** Number check: each amount and percentage in the text must match a value in the data pack or tool results after rounding. Unmatched numbers are highlighted.
- **A9 (P0)** The report never says buy, sell or hold, and gives no price target or forecast. The footer reads "Generated by AI from SEC filings and price data. Not investment advice."
- **A10 (P0)** Limits per report: 8 model steps, 8 tool calls, 80,000 tokens, 150 seconds. If a limit stops it, the partial report is saved and labelled "Incomplete".
- **A11 (P0)** Same company, focus and data as a saved report: open the saved one with its date, plus a **Run again** button. "Same data" means the same latest filing and the same last price date.
- **A12 (P0)** The report has **Copy**, **Download .md** and a clean print view for saving as PDF.
- **A13 (P0)** If the agent is paused, over budget or failing, the button says why, and the chart and financials keep working.
- **A14 (P1)** The "Ask" tab answers short questions with the existing QA agent. The open ticker is passed along, so "how is its margin?" works.

**Code changes:** add `agents/analysis/agent.py` with its own system prompt, because the QA prompt asks for short answers. Reuse `run_agent`, `Guardrails` and the QA tools. Add `POST /analyze` to `agents/service.py` and let the caller pass the `run_id`, so the web app can follow progress. Add the new price mart to `ALLOWED_TABLES` in `agents/qa/sql_guard.py`.

**Quality test before release:** run Overview for all 12 companies.

| Check | Must be |
|---|---|
| All sections present | 12 of 12 |
| Cited ids exist in the evidence | 100 % |
| Numbers that contradict the database | 0 |
| Companies with missing figures say so | all of them |
| Advice or price targets | 0 |
| You read 4 reports against the filings | no material error |

Save the results in `docs/eval/analysis_eval.json`.

#### 6.6.7 Data layer

**New dbt marts**, each with tests and a description:

| Model | One row per | Content |
|---|---|---|
| `fct_prices_daily` | ticker, trade date | open, high, low, close, adj_close, dividend-adjusted open/high/low, volume, div_cash, split_factor |
| `fct_bars_1m` (view) | ticker, minute | stock and crypto bars in one shape, with asset class |
| `mart_company_coverage` | ticker | period counts, first and last period, latest filing date, list of missing figures, restated count |

Rules:
- Dividend-adjusted open, high and low use the factor `adj_close / close`.
- Tests: unique key, prices above 0, high is the highest and low is the lowest of the four prices, and the row count equals `lake_silver.prices_eod`.
- Index `fct_prices_daily` on `(ticker, trade_date)`.

**App tables**, in a new schema `app` owned by a new role `app_rw`:

```
app.users          (id, username, password_hash, must_change_password, created_at, password_changed_at)
app.sessions       (token_hash, user_id, created_at, last_seen_at, expires_at)
app.login_attempts (id, username, ip, ok, attempted_at)
app.analyses       (id, ticker, focus, question, status, run_id, data_key, report_md, warnings jsonb,
                    tokens_in, tokens_out, cost_usd, seconds, created_at, finished_at)
app.ask_log        (id, ticker, question, answer, run_id, status, tokens_in, tokens_out, cost_usd, seconds,
                    feedback, created_at)
```

- `analyses.status`: `queued`, `running`, `done`, `incomplete`, `failed`. On start, the app marks jobs left in `running` as `failed`.
- `app_rw` may read `marts`, `ops`, `agent.documents` and `agent.run_log`. It cannot read `pii` or `lake_silver`.
- dbt rebuilds its tables on every run, so `app_rw` also needs `alter default privileges for role dbt in schema marts grant select on tables to app_rw`. Without it, the app loses access after the next `dbt build`.
- Creating the schema on RDS needs the DB2 grant pattern.

#### 6.6.8 API

All routes need a session except login and the two checks.

| Method and path | Purpose |
|---|---|
| `POST /login`, `POST /logout`, `POST /account/password` | Session and password |
| `GET /api/symbols` | Watchlist: ticker, name, asset class, last, change %, date, intervals available |
| `GET /api/bars/{ticker}?interval=1D&from=&to=&adjusted=false` | Bars, SMA values and data date. At most 5,000 bars |
| `GET /api/panes/{ticker}?name=volatility` | Volatility or drawdown series |
| `GET /api/events/{ticker}` | Filing, dividend, split and volatility markers |
| `GET /api/companies` | The Companies table |
| `GET /api/companies/{ticker}/financials?view=quarterly` | Key financials, `quarterly` or `annual` |
| `GET /api/documents/{doc_id}` | One fact sheet |
| `POST /api/analyses` | `{ticker, focus, question?, force?}` → `202` with id, or `200` with a saved report |
| `GET /api/analyses/{id}` | Status, steps so far, report, warnings, cost |
| `GET /api/analyses?ticker=` | Report history |
| `GET /api/analyses/{id}/download` | Markdown file |
| `POST /api/ask` | `{question, ticker?}` → answer, citations, seconds |
| `GET /api/incidents`, `GET /api/incidents/{id}`, `POST /api/incidents/{id}/triage` | Operations |
| `GET /api/health/pipeline` | Pipeline health |
| `GET /healthz`, `GET /readyz` | Process is up / database reachable. The agents' state is reported but does not fail the check |

Example for `/api/bars/NVDA?interval=1D` (placeholders, not real prices):

```json
{"ticker": "NVDA", "interval": "1D", "timezone": "America/New_York", "as_of": "YYYY-MM-DD", "late": false,
 "bars": [{"time": "YYYY-MM-DD", "open": 0.0, "high": 0.0, "low": 0.0, "close": 0.0, "volume": 0}],
 "sma": {"20": [{"time": "YYYY-MM-DD", "value": 0.0}], "50": [], "200": []}}
```

Errors always look like `{"error": "short message", "request_id": "..."}`: `400` bad input, `401` no session, `404` unknown ticker, `409` queue full, `429` limit reached, `503` agent unavailable.

#### 6.6.9 General rules

- **W1 (P0)** FastAPI, server-rendered pages and plain JavaScript modules. No build step. Reuse `app.css` ideas from the data browser.
- **W2 (P0)** Tickers are checked against `dim_company`. All SQL uses parameters.
- **W3 (P0)** Strict page policy: scripts and styles from this site only. Agent text is shown as text or sanitised Markdown, and links may go only to this app or `sec.gov`.
- **W4 (P0)** Daily limits for the whole app: 20 reports, 100 questions, and a $1 LLM spend cap. When one is reached, say so and stop calling the model.
- **W5 (P0)** Users see a short error and a request id, never a stack trace.
- **W6 (P0)** Speed: a daily chart appears in under 1 second on a normal connection. `/api/bars` p95 is under 300 ms.
- **W7 (P1)** Every table and chart has loading, empty and error states. Up and down use a sign as well as colour. Everything works by keyboard.
- **W8 (P1)** Thumbs up or down on reports and answers. Bad ones become evaluation cases.
- **W9 (P0)** `make web` runs the app on the laptop against the local database, so most UI work needs no AWS time.

#### 6.6.10 Not in this version

Placing trades, live prices, drawing tools, custom indicators, price alerts from the UI, comparing symbols, more than one user, cash flow statements, adding tickers from the UI. Cash flow is the best next addition: the raw SEC facts may already hold it, so check `lake_silver.financial_facts` first.

### 6.7 Monitoring

| Layer | What to watch | Tool | Alert when |
|---|---|---|---|
| Outside | Site reachable over HTTPS | Free uptime checker | Down 5 min (24/7 phase only) |
| Host | Status check, memory, disk, swap | CloudWatch agent | Status failed · memory > 90 % for 10 min · disk > 80 % |
| Database | Free storage, CPU, connections | CloudWatch | Storage < 4 GB · CPU > 80 % for 15 min |
| Containers | Restarts, unhealthy, out-of-memory kills | Small script on a timer → CloudWatch | Any OOM kill · more than 2 restarts an hour |
| Pipeline | Your 6 existing rules | Grafana | As now |
| Daily load | The job finished at all | Dead-man check, pinged on success | No ping by 07:30 on Tue–Sat |
| Web | Requests, errors, p95 time | Structured logs → Grafana | Errors > 5 % for 10 min |
| LLM | Cost, tokens, latency, guardrail stops, ungrounded citations | `app.analyses`, `app.ask_log`, `agent.run_log` → Grafana | 80 % of the daily cap · 3 failed reports in a row |
| Login | Failed logins | `app.login_attempts` → Grafana | More than 20 failures an hour |

- **MO1 (P0)** Host alarms and Budgets send email.
- **MO2 (P1)** One request id appears in the web log, the agent log and `agent.run_log`.
- **MO3 (P1)** LLM traces in Langfuse Cloud (free plan: 50,000 units a month). Send scrubbed text only.
- **MO4 (P1)** Every alert links to a runbook. Add `host_down.md`, `disk_full.md`, `out_of_memory.md`, `rds_restore.md`, `rollback.md` and `llm_budget.md`.
- **MO5 (P1)** The "Stream stalled" alert and `stream_silver_15m` are off outside a stream session. Otherwise they open false incidents all day.
- **MO6 (P0)** High-severity Grafana alerts reach you directly, even when the agents service is down.

### 6.8 Memory plan

These are **estimates**. Replace them with `docker stats` readings in milestone M2, then set a memory limit on every container.

| Component | Batch mode | Stream session |
|---|---|---|
| Ubuntu + Docker | 0.6 GB | 0.6 GB |
| Airflow | 1.8 GB | 1.8 GB |
| One Spark batch job | 2.5 GB | 1.3 GB (driver set to 1 GB) |
| Agents (embedding model) | 1.0 GB | stopped |
| iceberg-rest, web, caddy, Grafana | 0.9 GB | 0.9 GB |
| Redpanda, producers, Spark stream | – | 2.8 GB |
| **Total of 8 GB** | **about 6.8 GB** | **about 7.4 GB** |

`make stream-session MINUTES=90` must stop the agents, unpause the stream DAG, start the stream, then reverse everything when time is up. The web app shows "Agents paused for a streaming session".

## 7. Service targets for the live run

| Target | Goal |
|---|---|
| Web app availability | 99 % (about 3 hours of downtime allowed in two weeks) |
| Daily prices in the marts by 07:00 Vietnam time | 95 % of trading days |
| QA answer time, p95 | under 10 s (the laptop median was 2.8 s) |
| Agent report, p95 | under 90 s (a target; not measured yet) |
| Failure to alert | under 5 minutes |
| Restore the database from backup | under 2 hours |
| Data lost in a database failure | under 24 hours |

## 8. Running hours and budget

**While building**, all times Vietnam time:

- 05:30 start, 11:00 stop. This covers prices (06:00), EDGAR (Saturday 09:00) and Iceberg maintenance (10:00).
- Evenings: start it by hand when you work, about 2.5 hours. A 23:30 stop runs every night as a safety net.

**Estimated monthly cost, Singapore**

| Item | 8 h/day | 24/7 |
|---|---|---|
| EC2 at $0.12/hour | $29 | $88 |
| RDS `db.t4g.micro` + 20 GB, always on | $21 | $21 |
| 50 GB disk | $5 | $5 |
| Elastic IP at $0.005/hour, charged even when stopped | $4 | $4 |
| S3, ECR, CloudWatch | $2 | $2 |
| **Total** | **about $61** | **about $120** |

**Plan:** 8 weeks at 8 h/day ($112) + 2 weeks at 24/7 ($55) = **about $168**. If credit is left, extend the live run. DeepSeek and the domain are extra. EC2, RDS and IP prices were looked up on 22 Dec 2026. Disk, storage and small items are my estimates, so check them in the AWS calculator.

**If you only have $100:** run Postgres in a container, keep EC2 off during the two web-app weeks (build on the laptop), and go 24/7 for one week. That is about $82.

**Hard stop:** at 90 % of the credits, export the database, save screenshots, and run `terraform destroy`.

## 9. Milestones

Do each "Explain it" out loud in 2 minutes, without notes. If you can't, the milestone isn't finished. Keep 30–45 minutes a day for SQL and DSA throughout.

### M0 · Check the risky parts (by 27 Dec)
- [ ] Answer Q1 and Q2 on the AWS Billing page
- [ ] Turn on MFA for the root user, create an admin user, set the budget alerts
- [ ] On a small test instance in Singapore: download 5 days of prices for all 12 tickers with `yfinance`, receive Binance trades for 5 minutes, and make one EDGAR request
- [ ] Decide: if Yahoo blocks the server, switch prices to Tiingo, your original source

**Done when** each source has a yes or no, and the test instance is terminated.

### M1 · Infrastructure as code (28 Dec – 3 Jan)
- [ ] I1–I5, I7, ST1, ST2, DB1, DB3, X2
- [ ] Connect with SSM. Reach RDS from EC2, and prove you cannot reach it from your laptop

**Done when** `destroy` then `apply` gives the same system and no AWS key exists on the server.
**Explain it:** what happens, hop by hop, when EC2 connects to RDS? How does a container get S3 permission without a key?
**Review:** VPC, subnets, routes, security groups, IAM, DNS, Linux processes and permissions.

### M2 · Batch pipeline on AWS (4 – 10 Jan)
- [ ] B1–B10, B12, ST3, DB2, X1, X3
- [ ] Backfill, then run the daily DAG twice for the same date
- [ ] Find why the Spark dedup runs hung: reproduce it, read `dmesg` and `docker stats`, write what you found
- [ ] Replace the memory estimates with real numbers

**Done when** marts are built from S3 data, a rerun changes no counts, reconciliation is `ok`, and the laptop setup still works.
**Explain it:** how does Iceberg commit safely on S3? What does the catalog store?
**Review:** Iceberg metadata, transactions and isolation, B-tree indexes, Spark memory.

### M3 · Automatic deploys (11 – 17 Jan)
- [ ] C1–C4, X4, I6
- [ ] Deploy a broken image on purpose and record the rollback

**Done when** a merged change is live in under 15 minutes with no manual SSH, and the rollback is recorded.
**Explain it:** how does GitHub get AWS access with no stored secret? Why tag with a SHA and not `latest`?
**Review:** Docker layers, CI/CD, Bash (`set -euo pipefail`, traps, exit codes).

### M4 · Terminal: login, charts, companies (18 – 24 Jan)

Build on the laptop with `make web`. Deploy at the end of the week.

- [ ] New marts and grants (6.6.7), then `dbt build` green
- [ ] L1–L7, W1–W3, W5, W6, W9
- [ ] T1–T3, T5, T6, T9, T11 and F1–F3, F5
- [ ] HTTPS live on AWS
- [ ] Tests: every route returns 401 without a session · lockout after 5 failures · forced password change · a weekly bar matches a hand calculation · SMA 200 is correct at the left edge · a missing figure shows "not reported" · the app still reads marts after a second `dbt build`

**Done when** you log in from your phone, open NVDA on 1D and 1W, and the last 5 closes match the database.
**Explain it:** what happens from entering the password to seeing the chart? Why calculate the SMA before cutting the range?
**Review:** HTTP, TLS, cookies and CSRF, password hashing, window functions, indexes.

### M5 · Agent analysis (25 – 31 Jan)
- [ ] B11, A1–A7, A9–A13, W4
- [ ] Reports page and Operations page
- [ ] Then the P1 items, in this order: A8, T8, T7, A14, F4, T4, T10, W7, W8
- [ ] The 12-company quality test
- [ ] Tests: queue full · app restarted during a job · LLM key missing · spend cap reached · a script inside agent text does not run · a second identical request opens the saved report

**Done when** you go from the Companies page to a finished, sourced report in under 90 seconds, download it, and the quality test passes.
**Explain it:** why does code build the data pack? How do you know a number in the report is right?
**Review:** async, threads and queues, connection pools, RAG evaluation, guardrails.

### M6 · Monitoring (1 – 14 Feb, half pace because of Tết)
- [ ] Every row of the monitoring table, MO1–MO6, B13
- [ ] DB4, DB5, ST4, C5, C6, X5
- [ ] Trigger each alert once and keep a screenshot

**Done when** every alert has fired, reached you, and links to a runbook.
**Explain it:** metrics, logs or traces: which one do you open first, and why? What is an SLO for?
**Review:** SLI/SLO, percentiles, alert fatigue.

### M7 · Break it and recover (15 – 21 Feb)

| Game day | Break | Must happen |
|---|---|---|
| 1 | Stop the EC2 instance | Outside alert in 5 min (turn the uptime check on for this test); everything returns after a start without help |
| 2 | Fill the disk to 85 % | Disk alert; the runbook clears it |
| 3 | Remove the role's S3 write permission | The task fails loudly, an incident opens, and no partial data reaches the marts |
| 4 | Restore RDS from backup to a new instance | Measured recovery time; row counts match |
| 5 | Start a heavy Spark job during an agent report | A memory limit kills the job, not the server; the report finishes or fails cleanly |

**Done when** at least 3 have a one-page postmortem: timeline, impact, cause, what worked, actions with dates. Delete the restored RDS copy the same day.
**Explain it:** recovery time versus recovery point, using your own measured numbers.
**Review:** idempotency, checkpoints, backups.

### M8 · Live run (22 Feb – 7 Mar, longer if credit allows)
- [ ] Switch to 24/7 and turn on the outside uptime check
- [ ] Spend 10 minutes a day on alerts and cost. Write a short weekly report
- [ ] Two recorded stream sessions with a restart test, checking that intraday charts fill
- [ ] README with screenshots, diagram, a 2-minute video (chart → company → report → alert → rollback), updated CV
- [ ] On 8 Mar: decide to pay and keep it, or export and destroy

Send job applications every week from now, not only at the end.

## 10. Who does what: you or AI

| You write it first, AI reviews | AI may draft it, you review every line |
|---|---|
| Terraform, IAM policies, production compose, `deploy.sh` | HTML, CSS and chart JavaScript |
| New dbt marts, login and session code, the analysis prompt and checks | API boilerplate and response models |
| Debugging of failures (30 minutes alone before asking) | Test cases and fixtures |
| Runbooks, postmortems, `DECISIONS.md` | README wording and diagrams |

## 11. Risks

| Risk | Sign | Response |
|---|---|---|
| Yahoo blocks cloud servers | HTTP 429 in M0 | Tiingo |
| 8 GB is not enough | OOM kills in M2 | Lower Spark memory, stop agents during batch, then consider a paid larger instance |
| Credits run out early | Budget alert ahead of plan | Reduced plan in section 8 |
| Account closes and data is lost | Free-plan end date | Terraform + nightly dumps; keep a copy off AWS |
| LLM bill abuse | Spend near the cap | W4 stops calls at the cap; change the password and end all sessions |
| Work or exams take over | A milestone slips more than 4 days | Cut in this order: all web P1 items except A8, Langfuse, C5, game days 2 and 5, the Operations page |
| The web app eats the schedule | M4 or M5 runs late | Ship the P0 items and move on. The project is judged on operations, not on UI polish |
| Reports sound right but are wrong | Failed citation or number checks | A5, A7, A8 and the quality test; show the warning, never hide it |

**Never cut:** Terraform, the IAM role, rollback, host alarms, the restore test, postmortems, the login, report source checks.

## 12. Repo changes

```
infra/aws/                 Terraform: network, compute, storage, database, iam, budget, schedule
infra/compose.prod.yml     production overrides: images by SHA, no source mounts, memory limits, 2 networks
infra/caddy/Caddyfile
web/                       FastAPI app: auth, market, companies, analyses, ops; templates; static/vendor; tests
agents/analysis/           analysis agent: data pack, prompt, checks
agents/eval/analysis_eval.py
dbt/models/marts/          fct_prices_daily, fct_bars_1m, mart_company_coverage
scripts/deploy.sh          deploy, smoke check, rollback
scripts/stream_session.sh
.github/workflows/deploy.yml
runbooks/                  6 new runbooks
docs/postmortems/
docs/OPERATIONS.md         start, stop, connect, rotate a secret, restore
docs/COST.md               planned and actual spend per week
```

Work on one branch per milestone, with small pull requests.

## 13. Final evidence for the CV

Fill in with **measured** values only.

- [ ] Availability over the live run (____ days): ____ %
- [ ] Trading days with fresh data by 07:00: ____ of ____
- [ ] Time from merge to live: ____ min · rollback: ____ min
- [ ] Database restore time: ____ min · rows checked: ____
- [ ] Median time from failure to alert: ____ min
- [ ] Average cost per day: $____ · LLM cost per day: $____
- [ ] Agent report p95: ____ s · cost per report: $____ · quality test: ____ of 12
- [ ] Chart API p95: ____ ms · recall@5: ____
- [ ] Postmortems written: ____

CV line to complete:

> Deployed a Spark/Iceberg/dbt lakehouse to AWS (EC2, S3, RDS) with Terraform and GitHub Actions, with a FastAPI trading-style app where an LLM agent writes source-checked company reports; ran it for ____ weeks at ____ % availability, with tested rollback (____ min) and database restore (____ min).