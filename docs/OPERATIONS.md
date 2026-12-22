# Operations (AWS)

One EC2 server in Singapore runs every container; RDS holds the databases; S3 holds the lake. All of it is in `infra/aws/`.
Problems: see `runbooks/`.

## Addresses
`terraform -chdir=infra/aws output` prints the public IP.

| URL | What | Who gets in |
|---|---|---|
| `https://<ip>/` | Web app | its login |
| `https://<ip>/grafana/` | Dashboards | anyone logged in to the web app |
| `https://<ip>/airflow/` | DAGs | the web app login, then Airflow opens as admin |
| `https://<ip>/browser/` | Lake and warehouse browser | the web app login |

Postgres, the Iceberg catalog and the agents API have no public address. Only ports 80 and 443 are open.

**One password guards all of it**, and Airflow can change data. Use a long one. The certificate is a real Let's Encrypt one for an IP address: it is renewed every few days by Caddy.

## First login
The user is `admin`. Read the start password, log in, and the app makes you choose your own:

```bash
aws ssm get-parameter --region ap-southeast-1 --name /lakehouse/prod/WEB_ADMIN_PASSWORD --with-decryption --query Parameter.Value --output text
```

Forgot it? On the server: `sudo docker exec lakehouse-web-1 python -m web.admin reset-password` prints a one-time password and ends every session.

## Start, stop, connect
```bash
make aws-up          # about 2 minutes until the site answers
make aws-down
make aws-shell       # needs AWS's session-manager-plugin; there is no SSH
```
Schedule (Vietnam time): start 05:30, stop 11:00, and a second stop at 23:30 for evenings you started it by hand.
Turn it off for the live run: `terraform apply -var schedule_enabled=false`.

## Deploy
`make release` builds the last commit, pushes it and deploys it. Uncommitted changes are never deployed. A failed smoke test brings the previous release back by itself.
From GitHub: `.github/workflows/deploy.yml` does the same after CI passes on `main`. It needs an environment `prod` with the variable `AWS_CI_ROLE` (`terraform output ci_role_arn`).

## Change a secret
```bash
aws ssm put-parameter --region ap-southeast-1 --name /lakehouse/prod/<NAME> --type SecureString --overwrite --value "$(pbpaste)"
make release          # rewrites .env on the server, sets the database password, restarts what changed
```
Secrets live in Parameter Store only. Terraform generates the first values but keeps them out of its state file.

## Backups
| What | Copy | Kept |
|---|---|---|
| RDS | automatic, point in time | 1 day (the most the AWS free plan allows) |
| `warehouse` and `iceberg_catalog` | nightly `pg_dump` to `s3://<bucket>/backups/` at 06:45 Vietnam time | 14 days |
| Lake files in S3 | versioning | see `infra/aws/storage.tf` |

Everything is in one AWS account. Before the free plan ends, copy one dump off AWS.

## Stream session
`make stream-session MINUTES=90` stops the agents (8 GB does not hold both), streams, then puts everything back. US market hours are 21:30–04:00 Vietnam time in winter; outside them only crypto moves. The 23:30 stop also ends a session.

## Remove everything
Copy the newest dump off AWS first: **`destroy` deletes the database without a final snapshot**. Then `terraform -chdir=infra/aws destroy`. It stops at the lake bucket while that still holds files, and at ECR repositories with images: empty those on purpose.
