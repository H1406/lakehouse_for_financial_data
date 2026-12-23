# Runbook: host down

**Signals:** CloudWatch `lakehouse-host-status` or `lakehouse-container-loop`; Grafana `Web errors` or `Failed logins`; the site does not open.

## First: is it meant to be off?
The server follows a schedule (docs/OPERATIONS.md). Stopped on purpose is not an incident: `make aws-up` starts it.

## Diagnose
1. State: `aws ec2 describe-instance-status --region ap-southeast-1 --include-all-instances` → running, and both checks `ok`?
2. Get in: `make aws-shell`. If SSM is offline too, the machine itself is stuck (often memory, see out_of_memory.md).
3. Containers: `sudo docker ps -a --format 'table {{.Names}}\t{{.Status}}'`. One restarting → `sudo docker logs --tail 80 <name>`.
4. Only HTTPS fails → `sudo docker logs --tail 50 lakehouse-caddy-1 | grep -i -e error -e certificate`. The IP certificate lives about 6 days and needs port 80 open to renew.
5. `Web errors`: `sudo docker logs --tail 200 lakehouse-web-1 | grep '"status": 5'`. The same `request_id` is in the agents log and in `agent.run_log`.
6. `Failed logins`: `select ip, count(*) from app.login_attempts where not ok and attempted_at > now() - interval '1 hour' group by 1`. The app already locks after 5 failures; if it goes on, change the password (docs/OPERATIONS.md).

## Fix
- System check failed (AWS hardware) → stop and start, not reboot: that moves the server to other hardware. The IP stays.
- Instance check failed → reboot once, then read `aws ec2 get-console-output --latest`.
- One container loops after a release → rollback.md.
- Containers come back by themselves after a start (`restart: unless-stopped`). Check with the smoke lines in `scripts/deploy.sh`.
