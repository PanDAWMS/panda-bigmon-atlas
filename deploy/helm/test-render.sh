#!/bin/sh
# Run with Helm 3 and a clean panda-k8s checkout. Only use public templates.
set -eu
cd "$(dirname "$0")"
source_chart=${1:?Supply an absolute path to a panda-k8s checkout}/secrets
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
values=prodsys/values/values-atlas_testbed.yaml
helm lint prodsys -f "$values"
render() {
    helm template panda-prodsys prodsys -f "$values" "$@"
}
render > "$tmp/web"
grep -q '^kind: Route$' "$tmp/web"
grep -q 'termination: passthrough' "$tmp/web"
grep -q 'path: /robots.txt' "$tmp/web"
if grep -Eq '^kind: (Ingress|Secret|Deployment)$|celerybackend|rabbitmq' "$tmp/web"; then
    exit 1
fi
render --set main.celery.enabled=true,main.celery.beat=true,main.configVersion=42 > "$tmp/all"
test "$(grep -c '^kind: Deployment$' "$tmp/all")" = 2
test "$(grep -c 'config-version: "42"' "$tmp/all")" = 3
grep -q 'type: Recreate' "$tmp/all"
grep -q 'queues=.*deftcore' "$tmp/all"

# The web pod, worker and scheduler share one read-only claim per repository.
test "$(grep -c '^kind: PersistentVolume$' "$tmp/all")" = 3
test "$(grep -c '^kind: PersistentVolumeClaim$' "$tmp/all")" = 3
test "$(grep -c 'driver: cvmfs.csi.cern.ch' "$tmp/all")" = 3
for name in atlas unpacked atlas-condb; do
    claim="panda-prodsys-main-cvmfs-$name"
    grep -Fq "volumeName: default-$claim" "$tmp/all"
    grep -Fq "volumeHandle: default-$claim" "$tmp/all"
    test "$(grep -c "claimName: $claim$" "$tmp/all")" = 3
    test "$(grep -Fc "mountPath: /cvmfs/$name.cern.ch" "$tmp/web")" = 1
    test "$(grep -F -A1 "mountPath: /cvmfs/$name.cern.ch" "$tmp/all" | grep -c 'readOnly: true')" = 3
done
render --set main.cvmfs.enabled=false,main.celery.enabled=true,main.celery.beat=true > "$tmp/disabled"
if grep -q 'cvmfs' "$tmp/disabled"; then
    exit 1
fi

mkdir -p "$tmp/secrets/templates"
cp "$source_chart/Chart.yaml" "$tmp/secrets/"
cp "$source_chart/templates/_helpers.tpl" prodsys-secrets/templates/prodsys.yaml "$tmp/secrets/templates/"
cp prodsys-secrets/values-prodsys-block.yaml "$tmp/secrets/values.yaml"
secrets() {
    helm template panda-secrets "$tmp/secrets" "$@"
}
test -z "$(secrets)"
if secrets --set prodsys.enabled=true > /dev/null 2>"$tmp/error"; then
    exit 1
fi
grep -q 'Missing or empty ProdSys file' "$tmp/error"
for path in env/common.env env/local.env env/secrets.env certs/hostcert.pem certs/hostkey.pem \
    clients/client.pem clients/client-key.pem clients/proxy.pem clients/analysis-proxy.pem \
    clients/ca.pem oracle/tnsnames.ora oidc/oidc_secrets.conf; do
    file="$tmp/secrets/files/prodsys_$path"
    mkdir -p "$(dirname "$file")"
    echo dummy > "$file"
done
secrets --set prodsys.enabled=true > "$tmp/supplied"
awk '/secretName:/ {print $2}' "$tmp/web" | sort -u > "$tmp/expected"
awk '/^  name:/ {print $2}' "$tmp/supplied" | sort > "$tmp/actual"
diff "$tmp/expected" "$tmp/actual"
secrets --set prodsys.enabled=true,prodsys.existingTlsSecret=external > "$tmp/external"
test "$(grep -c '^kind: Secret' "$tmp/external")" = 4
render --set global.existingTlsSecret=external > "$tmp/tls"
grep -q 'secretName: external' "$tmp/tls"

# Exercise the startup renderer with the env entries from the actual web pod.
python3 - "$tmp" <<'PY'
from pathlib import Path
import re
import subprocess
import sys

tmp = Path(sys.argv[1])
env = dict(re.findall(r'- name: (ATLAS_\w+)\s+value: "?([^"\s]+)', (tmp / "web").read_text()))
processor = "prodsys/charts/main/sandbox/process_template.py"
subprocess.run([sys.executable, processor, tmp], env=env, check=True)
assert "https://prodtask-tb.cern.ch/sso/login/redirect_uri" in (tmp / "01-oidc.conf").read_text()
del env["ATLAS_OIDC_CLIENT_ID"]
subprocess.run([sys.executable, processor, tmp], env=env, check=True)
assert not (tmp / "01-oidc.conf").read_text()
PY
