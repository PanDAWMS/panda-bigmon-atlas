# ProdSys testbed handover

The application and secrets charts have separate releases. In the panda-k8s PR,
copy the following from this staging directory.

| Source relative to deploy/ | Destination in panda-k8s |
|---|---|
| helm/prodsys/ | helm/prodsys/ |
| argocd-apps/testbed/prodsys.yaml | argocd-apps/testbed/prodsys.yaml |
| helm/prodsys-secrets/templates/prodsys.yaml | secrets/templates/prodsys.yaml |
| helm/prodsys-secrets/files/prodsys_*/README | Matching directories in secrets/files/ |
| helm/prodsys-secrets/files/.gitignore | Merge into secrets/files/.gitignore |
| helm/prodsys-secrets/values-prodsys-block.yaml | Merge into secrets/values.yaml |

Keep the public default disabled. The testbed operator enables
`prodsys.enabled: true` in the private secrets/values-secret.yaml and supplies
these files under secrets/files/ in the live checkout only. Install the ignore
rules first. Never commit the files, private values, or rendered Secrets.

| Directory | Files |
|---|---|
| prodsys_env | common.env, local.env, secrets.env |
| prodsys_certs | hostcert.pem and hostkey.pem for the Route host |
| prodsys_clients | client.pem, client-key.pem, proxy.pem, analysis-proxy.pem, ca.pem |
| prodsys_oidc | oidc_secrets.conf with the client secret and crypto passphrase |
| prodsys_oracle | tnsnames.ora with all deployment aliases |

Use the reviewed OpenShift example for local.env, console logging and the
existing broker URL in secrets.env. Keep development and fake login disabled.
Register https://prodtask-tb.cern.ch/sso/login/redirect_uri with CERN SSO.
For externally managed host TLS, set prodsys.existingTlsSecret in the private
values and global.existingTlsSecret in the application to the same TLS Secret.
Only the host PEM pair can then be omitted.

The operator installs the private release manually from panda-k8s.

    helm upgrade panda-secrets secrets/ -f secrets/values-secret.yaml

The operator also renews certificates and proxies before expiry. Repeat the
upgrade and bump main.configVersion in the application values after rotation.
The same bump is needed for startup ConfigMap edits. Keep the secrets chart
outside Argo CD.

## Application promotion

Merge the manual workflow into main-py3 before dispatching it. Run the Docker
workflow on the desired revision and replace the example main.image.tag with
the short SHA printed by the successful build. Verify GHCR pull access and
the panda-shared-logs claim. The testbed enables main.cvmfs and creates a read-only
volume and claim per repository through the CERN CVMFS CSI driver. Verify that
all three claims are Bound and that atlas.cern.ch, unpacked.cern.ch and
atlas-condb.cern.ch are readable under /cvmfs. No extra secrets are needed.

Sync panda-prodsys manually in Argo CD. Check readiness, static assets, CERN
login and Oracle access. Revert the image tag and sync again for rollback.
Keep the VM in charge of background work initially. When ready, migrate the
worker with main.celery.enabled and verify the queue list against the broker.
Stop the VM scheduler before enabling main.celery.beat. Run one scheduler
across both environments and stop it before rolling back to the VM.

## Offline checks before the transfer

From the application repository run
`sh deploy/helm/test-render.sh /absolute/path/to/panda-k8s` with Helm 3
and Python 3. The check uses dummy files and only the shared chart metadata
and helpers. It does not read the live values or contact a cluster.
