#!/usr/bin/env bash
# Every minute on the server: container OOM kills and restarts -> CloudWatch (alarms container-oom, container-loop).
set -euo pipefail
# Containers on the public-facing network never need AWS: keep the instance's credentials out of their reach.
iptables -C DOCKER-USER -s 172.30.0.0/24 -d 169.254.169.254 -j DROP 2>/dev/null ||
  iptables -I DOCKER-USER -s 172.30.0.0/24 -d 169.254.169.254 -j DROP
now=$(date +%s)
oom=$(docker events --since $((now - 60)) --until "$now" --filter event=oom --format x | wc -l)
total=$(docker ps -aq | xargs -r docker inspect --format '{{.RestartCount}}' | awk '{s += $1} END {print s + 0}')
last=$(cat /run/lakehouse-restarts 2>/dev/null || echo "$total")
echo "$total" > /run/lakehouse-restarts
token=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')
meta() { curl -s -H "X-aws-ec2-metadata-token: $token" "http://169.254.169.254/latest/meta-data/$1"; }
dim="[{Name=InstanceId,Value=$(meta instance-id)}]"
aws cloudwatch put-metric-data --region "$(meta placement/region)" --namespace Lakehouse --metric-data \
  "MetricName=ContainerOOMKills,Value=$oom,Dimensions=$dim" \
  "MetricName=ContainerRestarts,Value=$((total > last ? total - last : 0)),Dimensions=$dim"
