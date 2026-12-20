#!/usr/bin/env bash
# A CA and a certificate for localhost signed by it, for servers that
# take logins only over TLS: $DIR/ca.crt, and $DIR/server.pem holding the
# key and the certificate.
set -euo pipefail
DIR="${1:-${RUNNER_TEMP:-/tmp}/krb}"
mkdir -p "$DIR"
cd "$DIR"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=dbio-test-ca -keyout ca.key -out ca.crt 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout server.key -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n' > ext.cnf
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile ext.cnf -out server.crt 2>/dev/null
cat server.key server.crt > server.pem
chmod 644 server.pem ca.crt
