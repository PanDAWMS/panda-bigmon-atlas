# panda-bigmon-atlas (prodsys) — secrets and certificates to prepare

This describes what has to be prepared outside git for the OpenShift testbed
deployment of panda-bigmon-atlas, following the usual panda-k8s `secrets/`
chart pattern (deployed manually, not tracked by ArgoCD):

    helm upgrade panda-secrets secrets/ -f secrets/values-secret.yaml

No secret values are retyped anywhere: everything is ingested as **files**
from the live panda-k8s checkout. Copy the files listed below — the
committed version of the secrets chart only contains README placeholders.

## Chart-side additions (this directory)

Copy into the panda-k8s repository when opening the PR:

| this file | panda-k8s target |
|---|---|
| `templates/prodsys.yaml` | `secrets/templates/prodsys.yaml` |
| `files/prodsys_certs/README` | `secrets/files/prodsys_certs/README` |
| `files/prodsys_env/README` | `secrets/files/prodsys_env/README` |
| `files/prodsys_oidc/README` | `secrets/files/prodsys_oidc/README` |
| `values-prodsys-block.yaml` | merge into `secrets/values.yaml` |

## Files to put in the live checkout (private)

| file | source | target in panda-k8s checkout |
|---|---|---|
| `common.env` | `deploy/config/common.env` | `secrets/files/prodsys_env/common.env` |
| `local.env` | `deploy/config/local.env` (or the OpenShift variant) | `secrets/files/prodsys_env/local.env` |
| `secrets.env` | `deploy/config/secrets.env` | `secrets/files/prodsys_env/secrets.env` |
| `oidc_secrets.conf` | VM: `/etc/httpd/conf/oidc_secrets.conf` | `secrets/files/prodsys_oidc/oidc_secrets.conf` |
| `tnsnames.ora` | VM: `/etc/tnsnames.ora` | `secrets/files/prodsys_oracle/tnsnames.ora` |
| `hostcert.pem` | CERN CA host cert for the testbed hostname | `secrets/files/prodsys_certs/hostcert.pem` |
| `hostkey.pem` | matching key, PEM, no passphrase | `secrets/files/prodsys_certs/hostkey.pem` |

They end up in three Secrets created by the secrets chart:

- `panda-secrets-prodsys-envs` — the env files, mounted at `/data/config`
  (`ATLAS_CONFIG_DIR`). `local.env` already points the cert paths at
  `/run/prodsys/certs/{hostcert,hostkey}.pem` and `PRODSYS_LOG_ROOT=/data/logs/`.
- `panda-secrets-prodsys-certs` — host certificate, mounted at
  `/run/prodsys/certs/` (Apache HTTPS listener). Alternative: set
  `prodsys.existingTlsSecret` (and `main.global.existingTlsSecret`) to an
  externally managed `kubernetes.io/tls` secret and skip the files.
- `panda-secrets-prodsys-oidc` — `oidc_secrets.conf`, mounted at
  `/etc/httpd/conf/oidc_secrets.conf` (same path as on the VM). The OIDC
  client (`atlas-prodtask`) must have
  `https://<hostName>/sso/login/redirect_uri` registered as redirect URI in
  the CERN Application Portal.
- `panda-secrets-prodsys-oracle` — `tnsnames.ora`, mounted at
  `/run/prodsys/oracle` and activated via `PRODSYS_ORACLE_CONFIG_DIR`
  (the image no longer contains the CERN-internal tnsnames.ora package, so
  TNS aliases like INT8R must come from here).

## RabbitMQ (optional, only if in-cluster broker is enabled)

The only remaining value that cannot come from a file: the broker password.
Set `main.rabbitmq.auth.password` via an extra `-f` override (see
`private-kit/values-atlas_testbed-secret.yaml`), or reference an existing
secret with keys `username`, `password`, `erlang-cookie` via
`main.rabbitmq.auth.existingSecret`.

## Rollout note

Secret/ConfigMap-only changes do **not** restart the pods by themselves.
After changing any of the files above, bump `main.configVersion` (the
`panda-k8s.io/config-version` pod annotation) in the prodsys chart values —
same mechanism as harvester/jedi/mcp.

## Deployment order

    # 1. secrets (manual, not ArgoCD):
    helm upgrade panda-secrets secrets/ -f secrets/values-secret.yaml
    # 2. application:
    helm install prodtask-tb helm/prodsys \
      -f helm/prodsys/values/values-atlas_testbed.yaml
