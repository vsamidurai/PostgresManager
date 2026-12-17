# S3 backups and recovery

The native PostgreSQL 17 profile supports continuous WAL archiving, requested full backups, and recovery into a new `PostgresCluster`. The PostgreSQL image includes pgBackRest 2.60.0. Backups run on the current primary under the regional authority protocol. They do not grant writer authority or prevent fencing and promotion.

This implementation supports S3 and S3-compatible TLS endpoints. GCS, Azure, filesystem repositories, scheduled backups, incremental backups and retention policies are not implemented. Repository configuration is represented independently from the controller and instance manager so additional providers can be added without changing regional authority.

## Configure a repository

Create the bucket outside the operator. Create the following Secrets in the same namespace as the repository and clusters, using files rather than putting credentials into manifests or shell history:

```sh
kubectl -n databases create secret generic backup-encryption \
  --from-file=passphrase=/path/to/encryption-passphrase
kubectl -n databases create secret generic backup-s3 \
  --from-file=accessKeyID=/path/to/access-key-id \
  --from-file=secretAccessKey=/path/to/secret-access-key
```

The encryption passphrase must contain at least 32 bytes. Keep a durable copy outside Kubernetes; losing it prevents recovery. Do not change it in place: this does not re-encrypt existing data. Temporary S3 credentials can include a `sessionToken` file. Mounted credentials are read for each pgBackRest command; Kubernetes Secret projection is eventually consistent. Failed operations retry within their configured limits.

Apply [the repository sample](../config/samples/postgresbackuprepository.yaml) after replacing the bucket, region and endpoint. `endpoint` is a hostname without a scheme, path or port. `port` defaults to 443; `uriStyle` defaults to `host`. An S3-compatible service can use `uriStyle: path` and `caSecretRef` containing `ca.crt`. TLS certificate verification cannot be disabled.

`ConfigurationReady=True` means the specification and local Secret references are valid. It does not prove bucket access. Remote access and archive health are checked from database instances.

Alternatively, replace `authentication` and `credentialsSecretRef` in the sample with:

```yaml
authentication: WebIdentity
roleARN: arn:aws:iam::123456789012:role/postgres-backup
```

The operator projects a short-lived service-account token with audience `sts.amazonaws.com`. pgBackRest receives that token path and the role ARN and uses regional STS. Configure the Kubernetes OIDC issuer and IAM role trust policy for the generated instance ServiceAccounts. The operator does not create IAM roles, buckets or trust policies. Restrict trust to the intended namespace and instance accounts, and restrict bucket permissions to the intended prefix. The generated ServiceAccounts can be inspected through each database Pod's `spec.serviceAccountName`. This is web identity federation, not EKS Pod Identity. See [pgBackRest S3 authentication configuration](https://pgbackrest.org/configuration.html#section-repository/option-repo-s3-key-type).

Repository specs are immutable. The storage path is `/<prefix>/<repository-UID>/<cluster-UID>`. A repository name alone never identifies an existing archive. Do not delete and recreate the repository resource to change configuration. Existing clusters continue using their frozen configuration; new backup attempts reject a missing or replaced repository. Restoring a backup into another cluster requires its original repository object and credentials when the restore configuration is first resolved.

## Enable archiving at cluster creation

Use the managed image from `Dockerfile.postgres`, enable `spec.replication`, and provide the [regional profile's password and TLS Secrets](regional-ha.md#deploy). The asynchronous profile allows one to five instances. Synchronous replication requires at least two; a single asynchronous instance has no failover candidate.

Add this field to a new cluster, replacing the UID with the repository's actual `metadata.uid`:

```yaml
backup:
  repositoryRef:
    name: s3
    uid: REPLACE_WITH_REPOSITORY_UID
```

Use `kubectl -n databases get postgresbackuprepository s3 -o jsonpath='{.metadata.uid}'` to obtain it. Backups require data checksums. Enabling backups on an existing cluster is currently rejected because configuration and image changes do not yet have a rolling-update protocol.

The controller freezes the resolved repository in an immutable ConfigMap and pins its hash in the authority record and Pods. Public configuration contains Secret names, not credentials. Database containers read credential files; they do not receive permission to GET Secrets through the Kubernetes API.

The primary creates the pgBackRest stanza and archives completed WAL segments with `archive_mode=on`. Archive attempts are synchronous; no asynchronous queue can discard WAL. `archive_timeout=60s` forces periodic segment switches, but is not an RPO guarantee during an outage. An unavailable repository can cause `pg_wal` to grow until storage fills. Monitor `ArchivingReady`, disk space and the repository independently; the operator does not expire WAL to regain space.

## Request a backup

Apply [the backup sample](../config/samples/postgresbackup.yaml), replacing both object UIDs. Requests are immutable and remain independent of the cluster's owner references.

```sh
kubectl apply --validate=strict -f config/samples/postgresbackup.yaml
kubectl -n databases wait postgresbackup/regional-full \
  --for=condition=Ready --timeout=1800s
kubectl -n databases get postgresbackup regional-full -o yaml
```

Only one backup attempt runs per cluster. The controller durably records an attempt ID, primary, authority term and deadline before assigning work. A controller restart resumes that assignment. A primary transition interrupts the attempt and can retry on the new primary. Deleting a request cancels its active assignment when observed; partially written repository data is retained.

`timeoutSeconds` bounds each attempt, including verification (default 900). `maxAttempts` defaults to three and accepts one to five. Failed attempts wait ten seconds before retrying. A terminal failed request requires a new request to try again.

Success requires pgBackRest's archive check, full backup, file/WAL verification, and validation of the backup's database identity, timeline and WAL range. Status records the backup set, repository identity/path, PostgreSQL system identifier, start/stop WAL positions, timestamps and manifest SHA-256. Completion from a stale attempt, old Pod or old authority term is rejected. `BackupReady` on the cluster means a verified backup exists; inspect individual `PostgresBackup` resources for their verification times and retention state.

## Clone or restore to a finite target

Create a new cluster using [the restore sample](../config/samples/postgrescluster-restore.yaml). Provide new bootstrap and replication password Secrets, and a TLS certificate covering the new cluster's DNS names. Bind `bootstrap.restore.backupRef` to the exact successful backup's name and UID. The source backup, its repository and referenced Secrets must be in the target namespace.

The target's `spec.backup.repositoryRef` selects where its future WAL and backups will be written. It can be the same repository object as the source: the new cluster UID gives it an independent path. The source cluster itself may already have been deleted.

Choose a target:

| Target | Fields | Result |
| --- | --- | --- |
| `BackupEnd` (default) | No value or timeline | Recover through the verified backup's inclusive stop LSN on its recorded timeline. |
| `Time` | RFC3339 `value`, explicit `timeline` | Recover through the requested transaction timestamp. It must be later than the base backup. |
| `LSN` | WAL position `value`, explicit `timeline` | Recover through that WAL record position. It must include the base backup's stop position. |

For example:

```yaml
target:
  type: Time
  value: '2026-11-11T15:30:00Z'
  timeline: 1
  inclusive: true
```

`inclusive` defaults to true. Time values support PostgreSQL's microsecond precision; finer values are rejected rather than rounded. Time and LSN targets must select a compatible source history. A future timeline also requires its history files. Missing required WAL must block recovery; there is no “recover to whatever is available” mode. PostgreSQL's target semantics are described in [recovery target settings](https://www.postgresql.org/docs/17/runtime-config-wal.html#RUNTIME-CONFIG-WAL-RECOVERY-TARGET).

Before installation, the instance verifies the source artifact and manifest again, restores to scratch space, validates the database identity and checksums, and atomically installs the data with a marker bound to the target cluster, volume, authority and target. Interrupted scratch work can be retried. Installed data is never automatically replaced.

During WAL recovery, PostgreSQL accepts local socket connections only. It cannot become an application writer before reaching the explicit target. The instance replaces the `postgres` and managed replication passwords, removes inherited streaming and `ALTER SYSTEM` settings, checkpoints and stops PostgreSQL, then initializes the target authority journal. Application roles and data are copied from the source; their passwords are not rotated. Recovery then enters the normal regional startup protocol and archives to its own path.

`bootstrap.restore.timeoutSeconds` defaults to 3600 and bounds the entire bootstrap across manager restarts. A repository outage or missing/corrupt object reports `RestoreBlocked` and retries within that deadline. Repairing the repository can allow the same assigned Pod and PVC to complete. After the deadline, data remains held for investigation; create a new target cluster with a suitable deadline to retry. Do not edit journals, authority or installed restore markers to bypass the hold.

## Retention and verification

Deleting a source cluster retains its backup CRs, object-store data, PVCs and user-owned Secrets. Deleting a backup CR does not delete its objects, but removes the metadata needed by this restore API. Deleting a namespace can remove backup metadata and Secrets. Protect/export those resources and the encryption key as part of disaster recovery. Recovery into a completely lost Kubernetes environment by importing metadata is not automated yet.

The operator never invokes expiration. External bucket lifecycle policies must preserve a backup's files and all WAL/history needed by its recovery window. Verification proves an artifact was readable at that time; storage policies or later corruption can still make it unavailable. Schedule independent restore drills.

`make test-e2e-backup` creates an isolated four-node Kind cluster and an encrypted TLS S3-compatible store. It exercises backup verification, default cloning, exact time recovery, repository outage and retry, controller restart, primary failover during backup, missing-WAL refusal and resumption across a container restart, corrupted-object rejection, independent clone archive paths and recovery after deleting the source cluster. `make test` covers admission, identities, concurrent requests, cancellation and controller behavior using race detection and a real API server.

The S3 test image is built from pinned official MinIO server/client Go modules in `hack/Dockerfile.s3-test`; it is a disposable test service, not a supported production deployment. Local tests do not certify real AWS IAM/STS, S3 service behavior, cloud storage or cross-region recovery. GCP, Azure, infrastructure fencing, rolling enablement and global disaster-recovery coordination remain future work.
