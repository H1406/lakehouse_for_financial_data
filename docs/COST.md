# Cost

Credits at the start (2026-12-22): **$141.19**, valid until 2027-03-29. Nothing is charged to a card while the account is on the free plan; it is closed when the credits or the time run out.

| Per month, Singapore (estimate) | About 5.5–8 h a day | 24/7 |
|---|---:|---:|
| EC2 `m7i-flex.large` | $20–29 | $88 |
| RDS `db.t4g.micro` + 20 GB, always on | $21 | $21 |
| 50 GB disk | $5 | $5 |
| Elastic IP | $4 | $4 |
| S3, ECR, CloudWatch | $2 | $2 |
| **Total** | **$52–61** | **about $120** |

What $141 buys: about 10 weeks on the schedule, or about 5 weeks at 24/7. The spec's plan (8 weeks on the schedule + 2 weeks 24/7) needs about $168, so **shorten the 24/7 run to one week or start it later**.

The budget `lakehouse-credits` warns at 25, 50, 75 and 90 %. At 90 %: dump the database, take screenshots, `terraform destroy`.

DeepSeek is prepaid and separate: about $0.005 a report, at most $1 a day by the app's own cap.

## Actual spend

| Week | AWS | DeepSeek | Note |
|---|---:|---:|---|
| 2026-12-22 | see AWS Billing | about $0.10 (estimate) | first day: build, 12-company test |
