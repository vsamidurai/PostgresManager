#!/usr/bin/env bash
# Real PostgreSQL + encrypted, TLS S3 backups in an isolated Kind cluster.
set -euo pipefail
project_dir=$(cd "$(dirname "$0")/.." && pwd)
cd "$project_dir"
kind_bin="$project_dir/bin/kind"
if [ ! -x "$kind_bin" ]; then
  mkdir -p "$project_dir/bin"
  GOBIN="$project_dir/bin" go install sigs.k8s.io/kind@v0.33.0
fi
test_dir=$(mktemp -d "${TMPDIR:-/tmp}/postgres-manager-backup.XXXXXX")
test_cluster="pgm-backup-$(date +%s)-$$"
kubeconfig="$test_dir/kubeconfig"
k=(kubectl --kubeconfig "$kubeconfig" --request-timeout=30s)
cleanup() {
  result=$?
  trap - EXIT
  if [ "$result" -ne 0 ] && [ -s "$kubeconfig" ]; then
    "${k[@]}" get pods -A -o wide || true
    "${k[@]}" -n databases get postgresclusters,postgresbackups,postgresbackuprepositories -o yaml || true
    "${k[@]}" -n postgres-manager-system logs deployment/postgres-manager --tail=80 || true
    "${k[@]}" -n databases logs -l app.kubernetes.io/managed-by=postgres-manager --all-containers --tail=80 --prefix || true
    if [ "${KEEP_BACKUP_E2E_ON_FAILURE:-0}" = 1 ]; then
      echo "Retained failed test cluster $test_cluster; kubeconfig: $kubeconfig" >&2
      exit "$result"
    fi
  fi
  "$kind_bin" delete cluster --name "$test_cluster" || true
  rm -rf "$test_dir"
  exit "$result"
}
trap cleanup EXIT

if [ "${SKIP_BACKUP_E2E_BUILD:-0}" != 1 ]; then
  docker build -t postgres-manager:dev .
  docker build -f Dockerfile.postgres -t postgres-manager-postgres:dev .
  docker build -f hack/Dockerfile.s3-test -t postgres-manager-s3-test:dev .
fi
cat > "$test_dir/kind.yaml" <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
- role: worker
- role: worker
- role: worker
YAML
"$kind_bin" create cluster --name "$test_cluster" --image kindest/node:v1.37.0 --config "$test_dir/kind.yaml" --kubeconfig "$kubeconfig" --wait 180s
"$kind_bin" load docker-image postgres-manager:dev postgres-manager-postgres:dev postgres-manager-s3-test:dev --name "$test_cluster"
"${k[@]}" apply -k config/default
"${k[@]}" -n postgres-manager-system patch deployment postgres-manager --type=merge -p '{"spec":{"template":{"spec":{"nodeSelector":{"node-role.kubernetes.io/control-plane":""},"tolerations":[{"key":"node-role.kubernetes.io/control-plane","operator":"Exists","effect":"NoSchedule"}]}}}}'
"${k[@]}" -n postgres-manager-system rollout status deployment/postgres-manager --timeout=180s
"${k[@]}" create namespace databases
"${k[@]}" create namespace backup-store
openssl rand -hex 12 > "$test_dir/accessKeyID"
openssl rand -hex 32 > "$test_dir/secretAccessKey"
openssl rand -hex 32 > "$test_dir/passphrase"
cat > "$test_dir/store.cnf" <<'CONF'
[req]
distinguished_name=dn
x509_extensions=extensions
prompt=no
[dn]
CN=s3.backup-store.svc
[extensions]
basicConstraints=critical,CA:TRUE
keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign
extendedKeyUsage=serverAuth
subjectAltName=DNS:s3.backup-store.svc
CONF
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$test_dir/store.cnf" -keyout "$test_dir/private.key" -out "$test_dir/public.crt" 2>/dev/null
"${k[@]}" -n backup-store create secret generic store-tls --from-file=private.key="$test_dir/private.key" --from-file=public.crt="$test_dir/public.crt"
for namespace in databases backup-store; do
  "${k[@]}" -n "$namespace" create secret generic store-auth --from-file=accessKeyID="$test_dir/accessKeyID" --from-file=secretAccessKey="$test_dir/secretAccessKey"
done
"${k[@]}" -n databases create secret generic store-ca --from-file=ca.crt="$test_dir/public.crt"
"${k[@]}" -n databases create secret generic archive-key --from-file=passphrase="$test_dir/passphrase"
"${k[@]}" apply -f - <<'YAML'
apiVersion: v1
kind: Service
metadata:
  name: s3
  namespace: backup-store
spec:
  selector: {app: s3}
  ports: [{port: 9000, targetPort: 9000}]
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: s3
  namespace: backup-store
spec:
  replicas: 1
  selector:
    matchLabels: {app: s3}
  template:
    metadata:
      labels: {app: s3}
    spec:
      automountServiceAccountToken: false
      nodeSelector: {node-role.kubernetes.io/control-plane: ""}
      tolerations: [{key: node-role.kubernetes.io/control-plane, operator: Exists, effect: NoSchedule}]
      securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 1000, runAsNonRoot: true}
      containers:
      - name: s3
        image: postgres-manager-s3-test:dev
        imagePullPolicy: Never
        args: [server, /data, --address, ':9000', --console-address, ':9001', --certs-dir, /certs]
        env:
        - name: MINIO_ROOT_USER
          valueFrom: {secretKeyRef: {name: store-auth, key: accessKeyID}}
        - name: MINIO_ROOT_PASSWORD
          valueFrom: {secretKeyRef: {name: store-auth, key: secretAccessKey}}
        readinessProbe:
          httpGet: {path: /minio/health/ready, port: 9000, scheme: HTTPS}
          periodSeconds: 2
        volumeMounts:
        - {name: data, mountPath: /data}
        - {name: tls, mountPath: /certs, readOnly: true}
      volumes:
      - name: data
        emptyDir: {}
      - name: tls
        secret: {secretName: store-tls, defaultMode: 0444}
YAML
"${k[@]}" -n backup-store rollout status deployment/s3 --timeout=180s
"${k[@]}" apply -f - <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: s3-client
  namespace: backup-store
spec:
  automountServiceAccountToken: false
  securityContext: {runAsUser: 1000, runAsGroup: 1000, runAsNonRoot: true}
  containers:
  - name: client
    image: postgres-manager-s3-test:dev
    imagePullPolicy: Never
    command: [/bin/sh, -ec]
    args:
    - |
      mkdir -p /tmp/.mc/certs/CAs
      cp /certs/public.crt /tmp/.mc/certs/CAs/store.crt
      until mc alias set store https://s3.backup-store.svc:9000 "$(cat /credentials/accessKeyID)" "$(cat /credentials/secretAccessKey)" >/dev/null 2>&1; do sleep 2; done
      touch /tmp/store-ready
      sleep infinity
    env: [{name: HOME, value: /tmp}]
    readinessProbe:
      exec: {command: [/bin/sh, -ec, 'test -f /tmp/store-ready']}
      periodSeconds: 2
    volumeMounts:
    - {name: tls, mountPath: /certs, readOnly: true}
    - {name: credentials, mountPath: /credentials, readOnly: true}
  volumes:
  - name: tls
    secret: {secretName: store-tls, defaultMode: 0444}
  - name: credentials
    secret: {secretName: store-auth, defaultMode: 0444}
YAML
"${k[@]}" -n backup-store wait pod/s3-client --for=condition=Ready --timeout=120s
mc() { "${k[@]}" -n backup-store exec s3-client -- mc "$@"; }
mc mb store/test-backups
"${k[@]}" apply -f - <<'YAML'
apiVersion: postgres.example.com/v1alpha1
kind: PostgresBackupRepository
metadata:
  name: s3
  namespace: databases
spec:
  engine: PgBackRest
  type: S3
  s3:
    bucket: test-backups
    region: us-east-1
    endpoint: s3.backup-store.svc
    port: 9000
    uriStyle: path
    prefix: postgres
    authentication: Secret
    credentialsSecretRef: {name: store-auth}
    caSecretRef: {name: store-ca}
  encryptionSecretRef: {name: archive-key}
YAML
"${k[@]}" -n databases wait postgresbackuprepository/s3 --for=condition=ConfigurationReady --timeout=60s
repository_uid=$("${k[@]}" -n databases get postgresbackuprepository s3 -o jsonpath='{.metadata.uid}')

cluster_create() {
  name=$1; instances=$2; mode=$3; source=${4:-}; target_type=${5:-BackupEnd}; target_value=${6:-}; target_timeline=${7:-}
  for secret in bootstrap replication; do
    openssl rand -hex 24 > "$test_dir/$name-$secret"
    "${k[@]}" -n databases create secret generic "$name-$secret" --from-file=password="$test_dir/$name-$secret"
  done
  cat > "$test_dir/$name.cnf" <<CONF
[req]
distinguished_name=dn
x509_extensions=extensions
prompt=no
[dn]
CN=$name
[extensions]
basicConstraints=critical,CA:TRUE
keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign
extendedKeyUsage=serverAuth
subjectAltName=DNS:*.$name-instances.databases.svc,DNS:$name-rw,DNS:$name-rw.databases.svc
CONF
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$test_dir/$name.cnf" -keyout "$test_dir/$name.key" -out "$test_dir/$name.crt" 2>/dev/null
  "${k[@]}" -n databases create secret generic "$name-tls" --from-file=tls.crt="$test_dir/$name.crt" --from-file=ca.crt="$test_dir/$name.crt" --from-file=tls.key="$test_dir/$name.key"
  cat > "$test_dir/$name.yaml" <<YAML
apiVersion: postgres.example.com/v1alpha1
kind: PostgresCluster
metadata: {name: $name, namespace: databases}
spec:
  region: local
  instances: $instances
  postgres:
    image: postgres-manager-postgres:dev
    parameters: {max_connections: '30', shared_buffers: 32MB}
  replication:
    mode: $mode
    dataLossPolicy: Lossless
    credentialsSecretRef: {name: $name-replication}
    tlsSecretRef: {name: $name-tls}
  backup:
    repositoryRef: {name: s3, uid: $repository_uid}
  storage:
    data: {size: 1Gi}
  resources:
    requests: {cpu: 50m, memory: 96Mi}
    limits: {memory: 512Mi}
  bootstrap:
YAML
  if [ -z "$source" ]; then
    cat >> "$test_dir/$name.yaml" <<YAML
    initdb:
      superuserSecretRef: {name: $name-bootstrap}
YAML
  else
    source_uid=$("${k[@]}" -n databases get postgresbackup "$source" -o jsonpath='{.metadata.uid}')
    cat >> "$test_dir/$name.yaml" <<YAML
    restore:
      backupRef: {name: $source, uid: $source_uid}
      superuserSecretRef: {name: $name-bootstrap}
      timeoutSeconds: 600
      target:
        type: $target_type
YAML
    if [ "$target_type" != BackupEnd ]; then
      cat >> "$test_dir/$name.yaml" <<YAML
        value: '$target_value'
        timeline: $target_timeline
YAML
    fi
  fi
  "${k[@]}" apply --validate=strict -f "$test_dir/$name.yaml"
}
primary() { "${k[@]}" -n databases get postgrescluster "$1" -o jsonpath='{.status.primaryInstance}'; }
ready() {
  "${k[@]}" -n databases wait "postgrescluster/$1" --for=condition=Ready --timeout=300s
  # EndpointSlice propagation can lag the controller's Ready observation.
  for attempt in $(seq 1 30); do
    if sql "$1" 'SELECT 1' >/dev/null 2>&1; then return; fi
    sleep 1
  done
  echo 'FAIL: ready writer Service did not become reachable' >&2; return 1
}
sql() {
  "${k[@]}" -n databases exec "$(primary "$1")" -- sh -ec 'export PGPASSWORD="$(cat /etc/postgres-bootstrap/password)" PGSSLMODE=verify-full PGSSLROOTCERT=/etc/postgres-tls/ca.crt; exec psql -X -h "$1-rw" -U postgres -At -v ON_ERROR_STOP=1 -c "$2"' -- "$1" "$2"
}
backup_create() {
  cluster_uid=$("${k[@]}" -n databases get postgrescluster "$1" -o jsonpath='{.metadata.uid}')
  "${k[@]}" apply -f - <<YAML
apiVersion: postgres.example.com/v1alpha1
kind: PostgresBackup
metadata: {name: $2, namespace: databases}
spec:
  clusterRef: {name: $1, uid: $cluster_uid}
  repositoryRef: {name: s3, uid: $repository_uid}
  type: Full
  timeoutSeconds: 180
  maxAttempts: 3
YAML
}
backup_ready() { "${k[@]}" -n databases wait "postgresbackup/$1" --for=condition=Ready --timeout=360s; }
wait_phase() { "${k[@]}" -n databases wait "postgresbackup/$1" --for="jsonpath={.status.phase}=$2" --timeout=180s; }
archive_flush() {
  segment=$(sql "$1" "SELECT pg_walfile_name(pg_create_restore_point('test_archive_flush'))")
  sql "$1" 'SELECT pg_switch_wal()' >/dev/null
  for attempt in $(seq 1 90); do
    if [ "$(sql "$1" "SELECT (pg_stat_file('pg_wal/archive_status/$segment.done',true)).size IS NOT NULL")" = t ]; then return; fi
    sleep 2
  done
  echo 'FAIL: WAL did not reach the archive' >&2; return 1
}
wait_primary_change() {
  for attempt in $(seq 1 90); do
    if [ "$(primary source)" != "$1" ]; then return; fi
    sleep 2
  done
  echo 'FAIL: primary did not change' >&2; return 1
}
rejoin() {
  cluster_uid=$("${k[@]}" -n databases get postgrescluster source -o jsonpath='{.metadata.uid}')
  "${k[@]}" apply -f - <<YAML
apiVersion: postgres.example.com/v1alpha1
kind: PostgresOperation
metadata: {name: $1, namespace: databases}
spec:
  clusterName: source
  clusterUID: $cluster_uid
  type: Rejoin
  targetInstance: $2
YAML
  "${k[@]}" -n databases wait "postgresoperation/$1" --for=jsonpath='{.status.phase}'=Succeeded --timeout=180s
  ready source
}

cluster_create source 3 Synchronous
ready source
sql source 'CREATE TABLE ledger(id integer PRIMARY KEY); INSERT INTO ledger SELECT generate_series(1,10);'
archive_flush source
backup_create source initial
backup_ready initial
"${k[@]}" -n databases get postgresbackup initial -o json > "$test_dir/initial.json"
jq -e '.status.artifact | .manifestSHA256 | length == 64' "$test_dir/initial.json"
echo 'PASS: encrypted S3 full backup, manifest verification and continuous WAL archiving'

sql source 'INSERT INTO ledger VALUES (20)'
target_time=$(sql source 'SELECT to_char(clock_timestamp() AT TIME ZONE '\''UTC'\'', '\''YYYY-MM-DD"T"HH24:MI:SS.US"Z"'\'')')
target_lsn=$(sql source 'SELECT pg_current_wal_lsn()')
timeline=$(jq -r '.status.artifact.timeline' "$test_dir/initial.json")
sleep 1
sql source 'INSERT INTO ledger VALUES (30)'
archive_flush source
cluster_create clone 1 Asynchronous initial
ready clone
test "$(sql clone 'SELECT count(*) FROM ledger')" = 10
cluster_create pitr 1 Asynchronous initial Time "$target_time" "$timeline"
ready pitr
test "$(sql pitr 'SELECT count(*) FROM ledger')" = 11
test "$(sql pitr 'SELECT count(*) FROM ledger WHERE id=30')" = 0
backup_create clone clone-backup
backup_ready clone-backup
source_path=$(jq -r '.status.artifact.repositoryPath' "$test_dir/initial.json")
clone_path=$("${k[@]}" -n databases get postgresbackup clone-backup -o jsonpath='{.status.artifact.repositoryPath}')
test "$source_path" != "$clone_path"
echo 'PASS: backup-end clone, exact time recovery, new credentials and independent archive paths'

"${k[@]}" -n backup-store patch service s3 --type=merge -p '{"spec":{"selector":{"app":"offline"}}}'
backup_create source retry-outage
wait_phase retry-outage Retrying
"${k[@]}" -n backup-store patch service s3 --type=merge -p '{"spec":{"selector":{"app":"s3"}}}'
backup_ready retry-outage
test "$("${k[@]}" -n databases get postgresbackup retry-outage -o jsonpath='{.status.attempts}')" -ge 2
archive_flush source
echo 'PASS: repository outage reports failure, retains WAL and retries backup successfully'

backup_create source controller-restart
wait_phase controller-restart Running
"${k[@]}" -n postgres-manager-system rollout restart deployment/postgres-manager
"${k[@]}" -n postgres-manager-system rollout status deployment/postgres-manager --timeout=180s
backup_ready controller-restart
echo 'PASS: controller restart resumes a durable backup request'

"${k[@]}" -n backup-store patch service s3 --type=merge -p '{"spec":{"selector":{"app":"offline"}}}'
backup_create source failover-backup
wait_phase failover-backup Running
sleep 4
old_primary=$(primary source)
"${k[@]}" -n databases exec "$old_primary" -- sh -ec 'kill -QUIT "$(head -n1 "$PGDATA/postmaster.pid")"'
wait_primary_change "$old_primary"
"${k[@]}" -n backup-store patch service s3 --type=merge -p '{"spec":{"selector":{"app":"s3"}}}'
rejoin backup-rejoin "$old_primary"
backup_ready failover-backup
test "$("${k[@]}" -n databases get postgresbackup failover-backup -o jsonpath='{.status.attempts}')" -ge 2
sql source 'INSERT INTO ledger VALUES (40)'
archive_flush source
echo 'PASS: primary failover cancels the old backup and retries against the new authority'

# Remove a post-backup segment required for the explicit recovery target.
future_wal=$(sql source "SELECT pg_walfile_name('$target_lsn'::pg_lsn)")
# The target was on the original timeline, before the promotion above.
future_wal=$(printf '%08X%s' "$timeline" "${future_wal:8}")
missing_object=$(mc find "store/test-backups$source_path/archive" --name "$future_wal-*" | head -n 1)
test -n "$missing_object"
mc mv "$missing_object" "$missing_object.saved"
cluster_create missing 1 Asynchronous initial LSN "$target_lsn" "$timeline"
"${k[@]}" -n databases wait postgrescluster/missing --for=jsonpath='{.status.conditions[?(@.type=="RestoreReady")].reason}'=RestoreBlocked --timeout=180s
missing_pod=$(primary missing)
missing_pod_uid=$("${k[@]}" -n databases get pod "$missing_pod" -o jsonpath='{.metadata.uid}')
if sql missing 'SELECT 1' 2>/dev/null; then echo 'FAIL: incomplete recovery exposed a writer' >&2; exit 1; fi
restore_started=$("${k[@]}" -n databases exec "$missing_pod" -- cat /var/lib/postgresql/data/instance-journal.json | jq -r '.payload.restoreStartedAt')
test "$restore_started" != null
restart_count=$("${k[@]}" -n databases get pod "$missing_pod" -o jsonpath='{.status.containerStatuses[0].restartCount}')
# A namespace init process cannot be SIGKILLed by its peers. Inject the crash
# from the parent Kind node PID namespace, targeting only this container.
restore_node=$("${k[@]}" -n databases get pod "$missing_pod" -o jsonpath='{.spec.nodeName}')
restore_container=$("${k[@]}" -n databases get pod "$missing_pod" -o jsonpath='{.status.containerStatuses[0].containerID}')
restore_container=${restore_container#containerd://}
restore_pid=$(docker exec "$restore_node" crictl inspect "$restore_container" | jq -r '.info.pid')
test "$restore_pid" -gt 1
docker exec "$restore_node" kill -KILL "$restore_pid"
restarted=0
for attempt in $(seq 1 60); do
  current_restarts=$("${k[@]}" -n databases get pod "$missing_pod" -o jsonpath='{.status.containerStatuses[0].restartCount}')
  running_since=$("${k[@]}" -n databases get pod "$missing_pod" -o jsonpath='{.status.containerStatuses[0].state.running.startedAt}')
  if [ "${current_restarts:-0}" -gt "$restart_count" ] && [ -n "$running_since" ]; then restarted=1; break; fi
  sleep 2
done
test "$restarted" = 1
test "$("${k[@]}" -n databases exec "$missing_pod" -- cat /var/lib/postgresql/data/instance-journal.json | jq -r '.payload.restoreStartedAt')" = "$restore_started"
mc mv "$missing_object.saved" "$missing_object"
ready missing
test "$("${k[@]}" -n databases get pod "$missing_pod" -o jsonpath='{.metadata.uid}')" = "$missing_pod_uid"
test "$(sql missing 'SELECT count(*) FROM ledger')" = 11
echo 'PASS: missing WAL blocks promotion; recovery preserves its deadline across a container restart and resumes on the same volume'

backup_id=$(jq -r '.status.artifact.id' "$test_dir/initial.json")
corrupt_object=$(mc find "store/test-backups$source_path/backup/database/$backup_id/bundle" --name '*' | head -n 1)
test -n "$corrupt_object"
mc cp "$corrupt_object" "$corrupt_object.saved"
mc cp "$corrupt_object" /tmp/corrupt-bundle
"${k[@]}" -n backup-store exec s3-client -- dd if=/dev/zero of=/tmp/corrupt-bundle bs=1 seek=128 count=16 conv=notrunc status=none
mc cp /tmp/corrupt-bundle "$corrupt_object"
"${k[@]}" -n backup-store exec s3-client -- rm /tmp/corrupt-bundle
cluster_create corrupt 1 Asynchronous initial
"${k[@]}" -n databases wait postgrescluster/corrupt --for=jsonpath='{.status.conditions[?(@.type=="RestoreReady")].reason}'=RestoreBlocked --timeout=180s
if sql corrupt 'SELECT 1' 2>/dev/null; then echo 'FAIL: corrupt recovery exposed a writer' >&2; exit 1; fi
mc mv "$corrupt_object.saved" "$corrupt_object"
ready corrupt
test "$(sql corrupt 'SELECT count(*) FROM ledger')" = 10
echo 'PASS: corrupted backup data is rejected and a repaired artifact can be restored'

"${k[@]}" -n databases delete postgrescluster source --timeout=180s
"${k[@]}" -n databases get postgresbackup initial -o name
cluster_create orphan 1 Asynchronous initial
ready orphan
test "$(sql orphan 'SELECT count(*) FROM ledger')" = 10
echo 'PASS: backup metadata and S3 artifacts survive source deletion and restore independently'
