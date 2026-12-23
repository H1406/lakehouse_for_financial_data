# Runbook: rollback

**Signals:** the `deploy` workflow is red, `make release` ends with `deploy Failed`, or the site misbehaves after a release.

## What happens by itself
`scripts/deploy.sh` smoke-tests a release before it becomes `current`. If a check fails it starts the previous release, tests that, prints `ROLLBACK OK`, and exits 1. Nothing to do then except fix the commit.

## Roll back by hand (the release passed its checks but is bad)
1. Which releases exist: `make aws-shell`, then `ls -t /opt/lakehouse/releases` and `readlink /opt/lakehouse/current`.
2. From the laptop: `scripts/release.sh <older commit>`. The images are already in ECR, so nothing is built. This is the same path as a normal deploy.
3. Check: the site opens, `/ops` is green, `docker ps` shows the older SHA.

## Limits
- Database changes are not rolled back. The setup SQL only adds things, so an older release still runs. Keep it that way: remove a column one release after the code stops using it.
- ECR keeps the last 3 images per repository (free-tier space). An older commit is rebuilt, which takes about 10 minutes.
