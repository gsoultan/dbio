#!/usr/bin/env bash
# A Kerberos realm on the runner for the drivers' Kerberos tests: an MIT
# KDC at 127.0.0.1:88, realm DBIO.TEST, the user dbio@DBIO.TEST (password
# dbiopw, its ticket in the default cache), and a keytab per service
# principal named on the command line, written to $KRB_DIR/<service>.keytab.
#
#   .github/kerberos/kdc.sh postgres/localhost HTTP/localhost
set -euo pipefail
KRB_DIR="${KRB_DIR:-${RUNNER_TEMP:-/tmp}/krb}"
mkdir -p "$KRB_DIR"
# The runner image's package index can be older than the mirror: refresh it.
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq krb5-kdc krb5-admin-server krb5-user libkrb5-dev >/dev/null
sudo tee /etc/krb5.conf >/dev/null <<'CONF'
[libdefaults]
    default_realm = DBIO.TEST
    dns_lookup_realm = false
    dns_lookup_kdc = false
    rdns = false
    udp_preference_limit = 1
[realms]
    DBIO.TEST = {
        kdc = 127.0.0.1:88
        admin_server = 127.0.0.1
    }
[domain_realm]
    localhost = DBIO.TEST
CONF
sudo mkdir -p /etc/krb5kdc /var/lib/krb5kdc
sudo tee /etc/krb5kdc/kdc.conf >/dev/null <<'CONF'
[kdcdefaults]
    kdc_ports = 88
    kdc_tcp_ports = 88
[realms]
    DBIO.TEST = {
        database_name = /var/lib/krb5kdc/principal
        key_stash_file = /etc/krb5kdc/stash
        max_life = 24h
        supported_enctypes = aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal
    }
CONF
sudo kdb5_util create -s -P masterpw -r DBIO.TEST >/dev/null
sudo krb5kdc
sudo kadmin.local -q "addprinc -pw dbiopw dbio" >/dev/null
for p in "$@"; do
  name="${p%%/*}"
  sudo kadmin.local -q "addprinc -randkey $p" >/dev/null
  sudo kadmin.local -q "ktadd -k $KRB_DIR/$name.keytab $p" >/dev/null
  sudo chmod 644 "$KRB_DIR/$name.keytab"
done
echo dbiopw | kinit dbio >/dev/null
klist
