"""The user-data script each server boots with: installs Luna, signs its certificate, starts the service."""

from __future__ import annotations

import base64
import gzip
import shlex
from pathlib import Path

from .fleet import DeployError, Fleet, Machine, Role

BOT = Path(__file__).resolve().parent.parent / "bot.py"
AWS_USER_DATA_LIMIT = 16 * 1024
POSTGRES_PORT = 5432


BOOTSTRAP = r"""
exec >>/var/log/luna-setup.log 2>&1
echo "luna setup started $(date -Is)"

public_ip() {
  case "$PROVIDER" in
    aws)
      local token
      token=$(curl -fsS -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 300')
      curl -fsS -H "X-aws-ec2-metadata-token: $token" http://169.254.169.254/latest/meta-data/public-ipv4 ;;
    gcp)
      curl -fsS -H 'Metadata-Flavor: Google' \
        http://metadata.google.internal/computeMetadata/v1/instance/network-interfaces/0/access-configs/0/external-ip ;;
    digitalocean)
      curl -fsS http://169.254.169.254/metadata/v1/interfaces/public/0/ipv4/address ;;
  esac
}

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q curl ca-certificates openssl git build-essential pkg-config
id luna >/dev/null 2>&1 || useradd --system --create-home --home-dir /opt/luna --shell /usr/sbin/nologin luna

umask 077
install -d -m 0750 -o root -g luna /etc/luna
echo "$CA_PEM" | base64 -d > /etc/luna/ca.pem
echo "$CA_KEY" | base64 -d > /etc/luna/ca.key
echo "$ENV_FILE" | base64 -d > /etc/luna/env
echo "$BOT_PY" | base64 -d | gunzip > /opt/luna/bot.py

# This server's certificate, for the address its peers dial, signed by the fleet CA.
PUBLIC_IP=$(public_ip)
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout /etc/luna/host.key -out /etc/luna/host.csr -subj "/CN=$PUBLIC_IP"
cat > /etc/luna/host.ext <<EXT
subjectAltName=IP:$PUBLIC_IP
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth,clientAuth
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid
EXT
openssl x509 -req -in /etc/luna/host.csr -CA /etc/luna/ca.pem -CAkey /etc/luna/ca.key -CAcreateserial \
  -out /etc/luna/host.pem -days 825 -extfile /etc/luna/host.ext
shred -u /etc/luna/ca.key /etc/luna/host.csr /etc/luna/host.ext
chown root:luna /etc/luna/host.key /etc/luna/host.pem /etc/luna/ca.pem
chmod 0640 /etc/luna/host.key
chmod 0644 /etc/luna/host.pem /etc/luna/ca.pem /opt/luna/bot.py
chmod 0600 /etc/luna/env
[ -z "${DB_PASSWORD:-}" ] || setup_postgres

curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
sudo -u luna -H env LUNA_SPEC="$LUNA_SPEC" bash -euo pipefail -c '
  if [[ "$LUNA_SPEC" == git+* ]]; then
    curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
    export PATH="$HOME/.cargo/bin:$PATH"
  fi
  uv venv /opt/luna/venv --python 3.13
  uv pip install --python /opt/luna/venv/bin/python "$LUNA_SPEC"
'

TLS="--tls-ca /etc/luna/ca.pem --tls-cert /etc/luna/host.pem --tls-key /etc/luna/host.key"
WORKER="/opt/luna/venv/bin/python /opt/luna/bot.py"
if [ "$ROLE" = coordinator ]; then
  EXEC="/opt/luna/venv/bin/luna-supervisor --clusters $CLUSTERS --listen 0.0.0.0:$CONTROL_PORT \
--control /run/luna/control $TLS -- $WORKER"
else
  EXEC="/opt/luna/venv/bin/luna-node --connect $COORDINATOR:$CONTROL_PORT --name $NAME --capacity $CAPACITY \
--advertise $PUBLIC_IP --mesh-ports $MESH_PORTS $TLS -- $WORKER"
fi

cat > /etc/systemd/system/luna.service <<UNIT
[Unit]
Description=Luna $ROLE $NAME
After=network-online.target
Wants=network-online.target

[Service]
User=luna
EnvironmentFile=/etc/luna/env
Environment=LUNA_REGION=$REGION
RuntimeDirectory=luna
ExecStart=$EXEC
Restart=always
RestartSec=5
TimeoutStopSec=90
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
ReadWritePaths=/opt/luna

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable --now luna.service
echo "luna setup finished $(date -Is)"
"""


POSTGRES = r"""
# The fleet's shared database, on the coordinator. Clients must use TLS (this server's fleet
# certificate) and the generated password; nothing else may log in over the network.
setup_postgres() {
  apt-get install -y -q postgresql
  local ver conf
  ver=$(ls /etc/postgresql | sort -V | tail -1)
  conf=/etc/postgresql/$ver/main
  install -m 0644 -o postgres -g postgres /etc/luna/host.pem "$conf/luna.pem"
  install -m 0600 -o postgres -g postgres /etc/luna/host.key "$conf/luna.key"
  cat > "$conf/conf.d/luna.conf" <<CONF
listen_addresses = '*'
ssl = on
ssl_cert_file = '$conf/luna.pem'
ssl_key_file = '$conf/luna.key'
ssl_min_protocol_version = 'TLSv1.2'
password_encryption = 'scram-sha-256'
CONF
  chown postgres:postgres "$conf/conf.d/luna.conf"
  chmod 0644 "$conf/conf.d/luna.conf"
  if ! grep -q '^hostssl luna luna' "$conf/pg_hba.conf"; then
    printf 'hostssl luna luna 0.0.0.0/0 scram-sha-256\nhostssl luna luna ::/0 scram-sha-256\n' >> "$conf/pg_hba.conf"
  fi
  pg_ctlcluster "$ver" main stop || true
  pg_ctlcluster "$ver" main start
  (cd / && runuser -u postgres -- psql -q -v ON_ERROR_STOP=1 -v pw="$DB_PASSWORD") <<'SQL'
SELECT 'CREATE ROLE luna LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'luna') \gexec
ALTER ROLE luna PASSWORD :'pw';
SELECT 'CREATE DATABASE luna OWNER luna' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'luna') \gexec
SQL
}
"""


def database_url(fleet: Fleet, coordinator: str, password: str) -> str:
    """What every worker gets as ``DATABASE_URL``."""
    if fleet.database != "coordinator":
        return fleet.database
    # verify-full: the coordinator's certificate must be signed by the fleet CA and name its IP.
    tls = "sslmode=verify-full&sslrootcert=/etc/luna/ca.pem"
    return f"postgres://luna:{password}@{coordinator}:{POSTGRES_PORT}/luna?{tls}"


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def user_data(
    fleet: Fleet,
    machine: Machine,
    *,
    role: Role,
    name: str,
    coordinator: str,
    secret: str,
    ca: tuple[bytes, bytes],
    token: str,
    database: str,
    db_password: str | None,
) -> bytes:
    """``database`` is the node's ``DATABASE_URL``. ``db_password`` makes the server run Postgres."""
    env = f"DISCORD_TOKEN={token}\nLUNA_CLUSTER_SECRET={secret}\n"
    if database:
        env += f"DATABASE_URL={database}\n"

    variables = {
        "ROLE": role,
        "NAME": name,
        "PROVIDER": machine.provider,
        "REGION": f"{machine.provider}/{machine.region}",
        "CLUSTERS": str(fleet.clusters),
        "CAPACITY": str(machine.capacity),
        "COORDINATOR": coordinator,
        "CONTROL_PORT": str(fleet.control_port),
        "MESH_PORTS": fleet.mesh_ports,
        "LUNA_SPEC": fleet.luna,
        "CA_PEM": _b64(ca[0]),
        "CA_KEY": _b64(ca[1]),
        "ENV_FILE": _b64(env.encode()),
        "BOT_PY": _b64(gzip.compress(BOT.read_bytes(), mtime=0)),
    }
    if db_password is not None:
        variables["DB_PASSWORD"] = db_password

    header = "\n".join(f"{variable}={shlex.quote(value)}" for variable, value in variables.items())
    postgres = POSTGRES if db_password is not None else ""
    preamble = f"#!/bin/bash\n# Luna fleet {fleet.name}: {role} {name}\nset -euo pipefail\n{header}\n"
    script = preamble + postgres + BOOTSTRAP
    data = script.encode()
    if machine.provider == "aws" and len(data) > AWS_USER_DATA_LIMIT:
        msg = f"user data is {len(data)} bytes; AWS allows {AWS_USER_DATA_LIMIT}. Shrink bot.py or host it elsewhere."
        raise DeployError(msg)
    return data
