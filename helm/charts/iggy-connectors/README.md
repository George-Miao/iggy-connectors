# Apache Iggy Connectors

The chart runs one connectors runtime on Kubernetes. The default image includes the source and sink plugins.

## Get the chart

Use Kubernetes 1.19 or newer. Until the first stable release, install the chart from an [Apache Iggy Connectors checkout](https://github.com/apache/iggy-connectors). Run the examples from the repository root.

For a published release, unpack the chart in an empty directory and run the same examples there. Add `--version X.Y.Z` to select a specific version.

```bash
helm pull iggy-connectors --repo https://downloads.apache.org/iggy/helm-chart --untar --untardir helm/charts
```

## Run the example

Use a disposable namespace with a compatible Iggy server. The example expects a Service named `iggy` on TCP port 8090.

Create `example_stream` and its persisted topic `example_topic` first. The example uses the `iggy-root-credentials` Secret.

The example uses temporary storage. Replacing the Pod discards the Random source checkpoint.

```bash
helm install iggy-connectors ./helm/charts/iggy-connectors -f helm/charts/iggy-connectors/examples/random-stdout.yaml --wait
```

Run `kubectl logs statefulset/iggy-connectors`. Look for `test_field` and `message` in the Stdout sink output.

## Choose a configuration

| Value | Purpose |
| --- | --- |
| `iggy.address` | Iggy TCP endpoint. Defaults to `iggy:8090`. |
| `iggy.existingSecret.name` | Required Secret in this namespace. Use a dedicated Iggy account outside the demo. |
| `iggy.existingSecret.usernameKey`, `iggy.existingSecret.passwordKey` | Keys in that Secret. Defaults are `username` and `password`. |
| `iggy.existingSecret.tokenKey` | Set this key to use a personal access token in place of the username and password. |
| `connectors.files` | Map of visible `.toml` filenames to non-sensitive configuration text. |
| `connectors.existingSecret` | Secret containing one connector per `.toml` key. Use exactly one configuration source. |
| `state.existingClaim` | Dedicated writable claim for source checkpoints. |
| `state.ephemeral` | Set to `true` to allow temporary Pod storage. Defaults to `false`. |
| `image.repository`, `image.tag`, `image.pullPolicy` | Stable releases use `apache/iggy-connect`, the chart's app version and `IfNotPresent`. |
| `imagePullSecrets` | Credentials for pulling from a private registry. |
| `nameOverride`, `fullnameOverride` | Override the chart or release resource names. Keep the StatefulSet name within 52 characters to leave room for the Pod revision label. |
| `additionalLabels`, `podLabels` | Extra labels for all resources or only the Pod template. |
| `serviceAccount` | Optional ServiceAccount (`create`, `name`, `annotations`, `automountServiceAccountToken`), disabled by default. |
| `env` | Additional environment variables, including HTTP state storage, metrics and plugin settings with Secret references. |
| `extraVolumes`, `extraVolumeMounts` | Additional volumes and mounts such as TLS CA bundles or cloud credential files. |
| `resources`, `nodeSelector`, `tolerations`, `affinity` | Container resources and Pod placement. |
| `podSecurityContext`, `securityContext` | Pod and container permissions. To let the cluster assign IDs, set the Pod's `runAsUser`, `runAsGroup` and `fsGroup` to `null`. |
| `startupProbe` | Defaults to `periodSeconds: 5`, `failureThreshold: 30` and `timeoutSeconds: 3`. Increase the failure threshold for slow plugins. |
| `podAnnotations` | Extra Pod annotations. |
| `terminationGracePeriodSeconds` | Time to drain and save state. Defaults to 60 seconds. |

## Keep state across upgrades

For file storage, choose either `state.existingClaim` or `state.ephemeral: true`. For HTTP storage, set `IGGY_CONNECTORS_STATE_STORAGE` to `http` and `IGGY_CONNECTORS_STATE_HTTP_URL` to the state server's base URL in `env`. Leave both file storage settings at their defaults.

**Keep one runtime per checkpoint directory.** If an earlier development chart used a Deployment, scale it to zero and wait for its Pod to terminate before upgrading to the StatefulSet.

Keep the same claim and connector keys on upgrade. The file `examples/state.yaml` defines the 1 GiB claim used by `examples/existing-secrets.yaml`. To upgrade a release that uses these values, [get the target chart](#get-the-chart) in a separate directory and use your original values.

```bash
helm upgrade iggy-connectors ./helm/charts/iggy-connectors -f helm/charts/iggy-connectors/examples/existing-secrets.yaml --wait
```

The StatefulSet runs one replica. Changes to inline TOML replace the Pod. Allow for downtime. If you change an external Secret, restart the StatefulSet.

The HTTP API listens on loopback. A ready Pod can still have plugin errors. Read the logs for each connector.

See the [Helm guide](https://iggy.apache.org/docs/connectors/helm) for the full setup and troubleshooting.
