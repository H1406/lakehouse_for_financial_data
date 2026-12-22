#!/bin/bash
# First boot only: swap, Docker, AWS CLI, CloudWatch agent. The app itself arrives with scripts/deploy.sh.
set -euxo pipefail
fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab
echo 'vm.swappiness=10' > /etc/sysctl.d/90-lakehouse.conf && sysctl --system
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y docker.io docker-compose-v2 amazon-ecr-credential-helper unzip jq
mkdir -p /root/.docker /opt/lakehouse/releases
echo '{"credsStore":"ecr-login"}' > /root/.docker/config.json
echo '{"log-driver":"json-file","log-opts":{"max-size":"20m","max-file":"3"}}' > /etc/docker/daemon.json
systemctl restart docker
cd /tmp
curl -fsSL -o awscli.zip https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip && unzip -q awscli.zip && ./aws/install
curl -fsSL -o cwa.deb https://amazoncloudwatch-agent.s3.amazonaws.com/ubuntu/amd64/latest/amazon-cloudwatch-agent.deb
dpkg -i cwa.deb
cat > /opt/aws/amazon-cloudwatch-agent/etc/lakehouse.json <<'J'
{"agent": {"metrics_collection_interval": 60},
 "metrics": {"namespace": "Lakehouse", "append_dimensions": {"InstanceId": "${aws:InstanceId}"},
  "metrics_collected": {
   "mem": {"measurement": ["mem_used_percent"]},
   "swap": {"measurement": ["swap_used_percent"]},
   "disk": {"measurement": ["used_percent"], "resources": ["/"], "drop_device": true}}}}
J
/opt/aws/amazon-cloudwatch-agent/bin/amazon-cloudwatch-agent-ctl -a fetch-config -m ec2 -s \
  -c file:/opt/aws/amazon-cloudwatch-agent/etc/lakehouse.json
touch /opt/lakehouse/bootstrapped
