# panda-bigmon-atlas (prodsys) — secrets and certificates to prepare

This describes what has to be prepared outside git for the OpenShift testbed
deployment of panda-bigmon-atlas, following the usual panda-k8s `secrets/`
chart pattern (deployed manually, not tracked by ArgoCD):

    helm upgrade panda-secrets secrets/ -f secrets/values-secret.yaml

The chart-side additions (template + placeholder values) are ready in
`deploy/helm/prodsys-secrets/` of the panda-bigmon-atlas repository: copy
`templates/prodsys.yaml` into `secrets/templates/`, `files/prodsys_certs/`
into `secrets/files/`, and merge `values-prodsys-block.yaml` into
`secrets/values.yaml` (committed version keeps the FIXME placeholders).

## 1. Host certificate (Apache / TLS)

| what | where |
|---|---|
| `hostcert.pem` + `hostkey.pem` (PEM, unencrypted key) for the testbed hostname, e.g. `prodtask-tb.cern.ch` | `secrets/files/prodsys_certs/` in the **live** checkout only |

- Regular CERN CA host certificate (the same kind the VM deployment used).
- The chart mounts it at `/run/prodsys/certs/{hostcert.pem,hostkey.pem}` and
  Apache uses it for the HTTPS listener (:8443).
- Alternative: a `kubernetes.io/tls` secret created outside the chart — set
  `prodsys.existingTlsSecret` (secrets chart) / `main.global.existingTlsSecret`
  (prodsys chart) and skip the files.
- A CERN Grid hostcert/hostkey pair works; make sure the key file has no
  passphrase.

## 2. CERN SSO OIDC client (Application Portal)

| what | where |
|---|---|
| Client secret of a **confidential** OIDC client (e.g. `atlas-prodtask`) | `prodsys.oidc.clientSecret` in `secrets/values-secret.yaml` |
| Random passphrase (32+ chars) for encrypting mod_auth_openidc session/state cookies | `prodsys.oidc.cryptoPassphrase` in `secrets/values-secret.yaml` |

- Register/verify the client in the [CERN Application Portal](https://application-portal.web.cern.ch/):
  - **Redirect URI**: `https://<hostName>/sso/login/redirect_uri`
    (defaults from the chart's `main.hostName`; must match exactly)
  - Provider: CERN (Keycloak, `https://auth.cern.ch/auth/realms/cern`)
- Ends up as Secret `<release>-prodsys-oidc`, key `oidc_secrets.conf`,
  mounted at `/etc/httpd/conf/oidc_secrets.conf` (same path as on the VM).

## 3. Application configuration (env files)

| what | where |
|---|---|
| Filled versions of `deploy/config/common.env`, `local.env`, `secrets.env` (DB credentials for the Oracle test schema INT8R, Django `PRODSYS_MY_SECRET_KEY`, mail/tokens if used) | `prodsys.config.commonEnv / localEnv / secretsEnv` in `secrets/values-secret.yaml` |

- Ends up as Secret `<release>-prodsys-envs` (keys `common.env`, `local.env`,
  `secrets.env`), mounted at `/data/config` = `ATLAS_CONFIG_DIR`.
- `local.env` must point the cert paths at the mounted files:
  `PRODSYS_CERT_PEM_PATH=/run/prodsys/certs/hostcert.pem`,
  `PRODSYS_CERT_KEY_PEM_PATH=/run/prodsys/certs/hostkey.pem`,
  `PRODSYS_LOG_ROOT=/data/logs/`.

## 4. In-cluster RabbitMQ (Celery broker, optional)

Only needed if `main.rabbitmq.enabled=true`:

| what | where |
|---|---|
| RabbitMQ password for the `prodsys` user | `main.rabbitmq.auth.password` via a `-f` override file, **or** an existing secret with keys `username`, `password`, `erlang-cookie` referenced by `main.rabbitmq.auth.existingSecret` |

- An explicit password (or existing secret) is required — a Helm-generated
  one can't be referenced consistently by the broker URL on first install.

## 5. Rollout note

Secret/ConfigMap-only changes do **not** restart the pods by themselves. After
changing any of the above, bump `main.configVersion` (the
`panda-k8s.io/config-version` pod annotation) in the prodsys chart values —
same mechanism as harvester/jedi/mcp.

## Deployment order

    # 1. secrets (manual, not ArgoCD):
    helm upgrade panda-secrets secrets/ -f secrets/values-secret.yaml
    # 2. application:
    helm install prodtask-tb helm/prodsys \
      -f helm/prodsys/values/values-atlas_testbed.yaml
