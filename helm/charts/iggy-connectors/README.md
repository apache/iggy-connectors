# Apache Iggy Connectors

The chart runs one connectors runtime on Kubernetes. The default image includes the source and sink plugins.

## Get the chart

The chart requires Kubernetes 1.19 or newer. Add the Apache Iggy Helm repository.

```bash
helm repo add apache-iggy https://downloads.apache.org/iggy/helm-chart
```

If you already use this repository, refresh the index with `helm repo update`.

Run `helm search repo apache-iggy/iggy-connectors --versions` to list releases.

In an empty directory, download the latest stable chart and its examples.

```bash
helm pull apache-iggy/iggy-connectors --untar
```

For a specific release, add `--version X.Y.Z` to the pull command. Replace `X.Y.Z` with a listed chart version.

## Run the example

Use a disposable namespace with a compatible Iggy server. The example expects a Service named `iggy` on TCP port 8090.

Create `example_stream` and its persisted topic `example_topic` first. The example uses the `iggy-root-credentials` Secret.

Install the chart from the directory where you ran `helm pull`.

```bash
helm install iggy-connectors ./iggy-connectors -f iggy-connectors/examples/random-stdout.yaml --wait
```

Run `kubectl logs deployment/iggy-connectors`. Look for `test_field` and `message` in the Stdout sink output.

## Choose a configuration

| Value | Purpose |
| --- | --- |
| `iggy.address` | Iggy TCP endpoint. Defaults to `iggy:8090`. |
| `iggy.existingSecret.name` | Required Secret in this namespace. Use a dedicated Iggy account outside the demo. |
| `iggy.existingSecret.usernameKey`, `iggy.existingSecret.passwordKey` | Keys in that Secret. Defaults are `username` and `password`. |
| `iggy.existingSecret.tokenKey` | Set this key to use a personal access token in place of the username and password. |
| `connectors.files` | Map of visible `.toml` filenames to non-sensitive configuration text. |
| `connectors.existingSecret` | Secret containing one connector per `.toml` key. Use exactly one configuration source. |
| `state.existingClaim` | Dedicated writable claim for source checkpoints. Defaults to temporary Pod storage. |
| `image.repository`, `image.tag`, `image.pullPolicy` | Stable releases use `apache/iggy-connect`, the chart's app version and `IfNotPresent`. |
| `imagePullSecrets` | Credentials for pulling from a private registry. |
| `nameOverride`, `fullnameOverride` | Override the chart or release resource names. |
| `additionalLabels`, `podLabels` | Extra labels for all resources or only the Pod template. |
| `serviceAccount` | Optional ServiceAccount (`create`, `name`, `annotations`, `automountServiceAccountToken`), disabled by default. |
| `env` | Additional environment variables, including plugin settings with Secret references. |
| `extraVolumes`, `extraVolumeMounts` | Additional volumes and mounts such as TLS CA bundles or cloud credential files. |
| `resources`, `nodeSelector`, `tolerations`, `affinity` | Container resources and Pod placement. |
| `podAnnotations` | Extra Pod annotations. |
| `terminationGracePeriodSeconds` | Time to drain and save state. Defaults to 60 seconds. |

## Keep state across upgrades

Use `examples/existing-secrets.yaml` with a dedicated claim. The file `examples/state.yaml` defines a 1 GiB claim.

Run `helm repo update` before an upgrade. For a release that uses the external Secrets example, run the command below.

```bash
helm upgrade iggy-connectors apache-iggy/iggy-connectors -f iggy-connectors/examples/existing-secrets.yaml --wait
```

To pin the chart version, add `--version X.Y.Z`. Keep the same claim and connector keys on upgrade.

The Deployment stops the old Pod before it starts a new one. Allow for downtime.

Changes to inline TOML replace the Pod. If you change an external Secret, restart the Deployment.

The HTTP API listens on loopback. A ready Pod can still have plugin errors. Read the logs for each connector.

See the [Helm guide](https://iggy.apache.org/docs/connectors/helm) for the full setup and troubleshooting.
