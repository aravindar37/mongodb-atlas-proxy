#!/bin/bash
# Installs Prometheus and Grafana OSS on one host (the simulator host of the test setup, Amazon Linux 2023, x86_64) and
# wires them to the proxy's admin listener. Run as root, from this directory:
#
#   sudo ./install-sim-host.sh
#
# Before it runs, /etc/prometheus/proxy-token must hold the proxy's -admin-token (one line, no newline needed). The script
# never prints the token or the Grafana admin password; the password is written to /etc/grafana/admin-password (root only).
#
# Both servers listen on 127.0.0.1 only (Prometheus 9090, Grafana 3000). Reach Grafana with an SSH tunnel:
#   ssh -L 3000:127.0.0.1:3000 ec2-user@<host>      then open http://localhost:3000
set -euo pipefail

PROM_VER=${PROM_VER:-3.16.0}
PROM_SHA256=${PROM_SHA256:-68727009472a2c02e1ff7f062fd5b3e637285bffc8fc2d340c76fb449d6e0f34}
GRAFANA_VER=${GRAFANA_VER:-13.3.3}
PROXY_ADMIN=${PROXY_ADMIN:-10.0.19.11:9100}
HERE=$(cd "$(dirname "$0")" && pwd)

[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
[ -s /etc/prometheus/proxy-token ] || { echo "/etc/prometheus/proxy-token is missing or empty" >&2; exit 1; }

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

# ---- Prometheus ------------------------------------------------------------------------------------------------------
if ! id prometheus >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /sbin/nologin prometheus
fi
curl -fsSL -o "$WORK/prom.tgz" "https://github.com/prometheus/prometheus/releases/download/v${PROM_VER}/prometheus-${PROM_VER}.linux-amd64.tar.gz"
echo "${PROM_SHA256}  $WORK/prom.tgz" | sha256sum -c -
tar -xzf "$WORK/prom.tgz" -C "$WORK"
install -d -m 0755 "/opt/prometheus-${PROM_VER}"
install -m 0755 "$WORK/prometheus-${PROM_VER}.linux-amd64/prometheus" "$WORK/prometheus-${PROM_VER}.linux-amd64/promtool" "/opt/prometheus-${PROM_VER}/"
ln -sfn "/opt/prometheus-${PROM_VER}" /opt/prometheus
install -d -m 0750 -o prometheus -g prometheus /var/lib/prometheus
install -d -m 0755 /etc/prometheus
sed "s#__PROXY_ADMIN__#${PROXY_ADMIN}#" "$HERE/prometheus.yml" > /etc/prometheus/prometheus.yml
chown root:prometheus /etc/prometheus/proxy-token
chmod 0640 /etc/prometheus/proxy-token
/opt/prometheus/promtool check config /etc/prometheus/prometheus.yml

cat > /etc/systemd/system/prometheus.service <<'UNIT'
[Unit]
Description=Prometheus (scrapes the mongodb-atlas-proxy admin listener)
After=network-online.target
Wants=network-online.target

[Service]
User=prometheus
ExecStart=/opt/prometheus/prometheus \
  --config.file=/etc/prometheus/prometheus.yml \
  --storage.tsdb.path=/var/lib/prometheus \
  --storage.tsdb.retention.time=15d \
  --web.listen-address=127.0.0.1:9090
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=5
NoNewPrivileges=true
ProtectSystem=full
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
UNIT

# ---- Grafana OSS -----------------------------------------------------------------------------------------------------
RPM="grafana-${GRAFANA_VER}-1.x86_64.rpm"
curl -fsSL -o "$WORK/$RPM" "https://dl.grafana.com/oss/release/${RPM}"
curl -fsSL -o "$WORK/$RPM.sha256" "https://dl.grafana.com/oss/release/${RPM}.sha256"
echo "$(awk '{print $1}' "$WORK/$RPM.sha256")  $WORK/$RPM" | sha256sum -c -
dnf install -y "$WORK/$RPM"

if [ ! -s /etc/grafana/admin-password ]; then
  (umask 077; head -c 24 /dev/urandom | base64 | tr -d '/+=\n' > /etc/grafana/admin-password)
fi
chown root:grafana /etc/grafana/admin-password
chmod 0640 /etc/grafana/admin-password

# Settings through the unit's environment file, so grafana.ini stays as the package made it.
touch /etc/sysconfig/grafana-server
sed -i '/^GF_/d' /etc/sysconfig/grafana-server
cat >> /etc/sysconfig/grafana-server <<'ENV'
GF_SERVER_HTTP_ADDR=127.0.0.1
GF_SERVER_HTTP_PORT=3000
GF_SECURITY_ADMIN_PASSWORD__FILE=/etc/grafana/admin-password
GF_USERS_ALLOW_SIGN_UP=false
GF_AUTH_ANONYMOUS_ENABLED=false
GF_ANALYTICS_REPORTING_ENABLED=false
GF_ANALYTICS_CHECK_FOR_UPDATES=false
GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/var/lib/grafana/dashboards/mongodb-atlas-proxy.json
ENV

install -d -m 0755 -o grafana -g grafana /var/lib/grafana/dashboards
install -m 0644 "$HERE/provisioning/datasource.yaml" /etc/grafana/provisioning/datasources/mongodb-atlas-proxy.yaml
install -m 0644 "$HERE/provisioning/dashboards.yaml" /etc/grafana/provisioning/dashboards/mongodb-atlas-proxy.yaml
if [ -f "$HERE/mongodb-atlas-proxy.json" ]; then
  install -m 0644 -o grafana -g grafana "$HERE/mongodb-atlas-proxy.json" /var/lib/grafana/dashboards/mongodb-atlas-proxy.json
fi

systemctl daemon-reload
systemctl enable --now prometheus grafana-server
systemctl restart grafana-server
# Make the admin password the one in the file whatever Grafana did at its first start (it did not always take the one from
# GF_SECURITY_ADMIN_PASSWORD__FILE): once the database exists, set it with Grafana's own tool. Keep the output out of the log.
for _ in $(seq 1 30); do curl -fsS http://127.0.0.1:3000/api/health >/dev/null 2>&1 && break; sleep 2; done
sudo -u grafana sh -c 'cd /usr/share/grafana && ./bin/grafana cli --homepath /usr/share/grafana --config /etc/grafana/grafana.ini admin reset-admin-password --password-from-stdin cfg:default.paths.data=/var/lib/grafana cfg:default.paths.logs=/var/log/grafana < /etc/grafana/admin-password' 2>&1 | grep -E "successfully|rror" || true
echo "installed: prometheus ${PROM_VER}, grafana ${GRAFANA_VER}"
