#!/usr/bin/env bash
# A KMIP server for tests/kmip.rs in dbio-mongo: PyKMIP, as the MongoDB
# drivers test with, on 127.0.0.1:5698, with a CA, a server certificate
# and a client certificate made here. Writes KMIP_ENDPOINT, KMIP_CA and
# KMIP_CERT to $GITHUB_ENV when it is set, else prints them.
set -euo pipefail
dir="${RUNNER_TEMP:-/tmp}/kmip"
mkdir -p "$dir"
cd "$dir"
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -key ca.key -subj /CN=dbio-kmip-ca -days 2 -out ca.pem
for n in server client; do
  openssl ecparam -name prime256v1 -genkey -noout -out "$n.ec"
  openssl pkcs8 -topk8 -nocrypt -in "$n.ec" -out "$n.key"
  openssl req -new -key "$n.key" -subj "/CN=$n" -out "$n.csr"
  if [ "$n" = server ]; then
    printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > ext
  else
    printf 'extendedKeyUsage=clientAuth\n' > ext
  fi
  openssl x509 -req -in "$n.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out "$n.pem"
done
cat client.pem client.key > client-bundle.pem
python3 -m venv venv
./venv/bin/pip install -q pykmip 'sqlalchemy<2'
# The server starts worker processes: guarded, so a start method that
# imports this file again (Python 3.14's default, forkserver) does not
# start a second server.
cat > server.py <<PY
import logging
import multiprocessing
from kmip.services.server import KmipServer
d = "$dir/"
if __name__ == "__main__":
    multiprocessing.set_start_method("fork")
    with KmipServer(hostname="127.0.0.1", port=5698, certificate_path=d + "server.pem", key_path=d + "server.key",
                    ca_path=d + "ca.pem", config_path=None, auth_suite="TLS1.2", log_path=d + "server.log",
                    database_path=d + "db.sqlite", logging_level=logging.INFO, enable_tls_client_auth=False) as s:
        s.serve()
PY
nohup ./venv/bin/python server.py > server.out 2>&1 &
for i in $(seq 1 30); do
  grep -q "Starting connection service" server.log 2>/dev/null && break
  sleep 1
done
if ! grep -q "Starting connection service" server.log 2>/dev/null; then
  cat server.out server.log >&2 || true
  exit 1
fi
env="KMIP_ENDPOINT=127.0.0.1:5698
KMIP_CA=$dir/ca.pem
KMIP_CERT=$dir/client-bundle.pem"
if [ -n "${GITHUB_ENV:-}" ]; then echo "$env" >> "$GITHUB_ENV"; else echo "$env"; fi
