//go:build integration

package controller

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	pgv1 "github.com/vsamidurai/PostgresManager/api/v1alpha1"
	"github.com/vsamidurai/PostgresManager/internal/backup"
	"github.com/vsamidurai/PostgresManager/internal/ha"
	"github.com/vsamidurai/PostgresManager/internal/postgres"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func newBackupFixture(t *testing.T) (*fixture, *pgv1.PostgresBackupRepository) {
	t.Helper()
	var repo *pgv1.PostgresBackupRepository
	f := newHAFixture(t, func(c *pgv1.PostgresCluster) {
		repo = &pgv1.PostgresBackupRepository{ObjectMeta: metav1.ObjectMeta{Name: "repository", Namespace: c.Namespace}, Spec: pgv1.PostgresBackupRepositorySpec{S3: pgv1.S3RepositorySpec{Bucket: "backups", Endpoint: "s3.example.test", Region: "us-east-1", Prefix: "postgres", Authentication: "Secret", CredentialsSecretRef: &pgv1.SecretReference{Name: "s3-credentials"}}, EncryptionSecretRef: pgv1.SecretReference{Name: "s3-cipher"}}}
		must(t, testClient.Create(t.Context(), repo))
		must(t, testClient.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3-credentials", Namespace: c.Namespace}, Data: map[string][]byte{"accessKeyID": []byte("access"), "secretAccessKey": []byte("secret")}}))
		must(t, testClient.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3-cipher", Namespace: c.Namespace}, Data: map[string][]byte{"passphrase": []byte(strings.Repeat("s", 32))}}))
		c.Spec.Backup = &pgv1.ClusterBackupSpec{RepositoryRef: pgv1.ObjectIdentity{Name: repo.Name, UID: string(repo.UID)}}
	})
	cm, s := f.haState(t)
	f.observeHA(t, s, string(cm.UID), s.Primary, ha.Primary)
	f.reconcile(t)
	return f, repo
}

func newBackup(t *testing.T, f *fixture, name string) *pgv1.PostgresBackup {
	t.Helper()
	b := &pgv1.PostgresBackup{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.c.Namespace}, Spec: pgv1.PostgresBackupSpec{ClusterRef: pgv1.ObjectIdentity{Name: f.c.Name, UID: string(f.c.UID)}, RepositoryRef: f.c.Spec.Backup.RepositoryRef, MaxAttempts: 2, TimeoutSeconds: 60}}
	must(t, testClient.Create(t.Context(), b))
	return b
}

func reconcileBackup(t *testing.T, f *fixture, b *pgv1.PostgresBackup) {
	t.Helper()
	r := &PostgresBackupReconciler{f.r}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)})
	must(t, err)
	must(t, testClient.Get(t.Context(), client.ObjectKeyFromObject(b), b))
}

func verifiedArtifact(t *testing.T, f *fixture) pgv1.BackupArtifact {
	t.Helper()
	config, err := f.r.readBackupConfig(t.Context(), f.c)
	must(t, err)
	return pgv1.BackupArtifact{ID: "20261111-220000F", RepositoryUID: config.Repository.UID, RepositoryHash: config.Repository.Hash(), RepositoryPath: config.Repository.Path(), ClusterUID: string(f.c.UID), SystemIdentifier: "739000123", PostgresVersion: 17, Timeline: 1, StartLSN: "0/1000028", StopLSN: "0/2000050", StartWAL: "000000010000000000000001", StopWAL: "000000010000000000000002", StartedAt: metav1.NewTime(time.Now().Add(-time.Minute)), CompletedAt: metav1.NewTime(time.Now().Add(-30 * time.Second)), VerifiedAt: metav1.Now(), ManifestSHA256: strings.Repeat("a", 64)}
}

func TestBackupRepositoryValidationAndImmutableBinding(t *testing.T) {
	f, repo := newBackupFixture(t)
	r := &PostgresBackupRepositoryReconciler{f.r}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(repo)})
	must(t, err)
	must(t, testClient.Get(t.Context(), client.ObjectKeyFromObject(repo), repo))
	if !meta.IsStatusConditionTrue(repo.Status.Conditions, "ConfigurationReady") {
		t.Fatal("valid repository not accepted")
	}
	repo.Spec.S3.Prefix = "another"
	if testClient.Update(t.Context(), repo) == nil {
		t.Fatal("repository path changed under active archives")
	}
	cm := &corev1.ConfigMap{}
	must(t, testClient.Get(t.Context(), f.key(backupConfigName(f.c)), cm))
	if cm.Immutable == nil || !*cm.Immutable {
		t.Fatal("repository snapshot is mutable")
	}
	cm.Data["config.json"] = "{}"
	if testClient.Update(t.Context(), cm) == nil {
		t.Fatal("frozen configuration changed")
	}
	p := f.pod(t)
	for _, e := range p.Spec.Containers[0].Env {
		if strings.Contains(e.Value, "secretAccessKey") || e.Value == strings.Repeat("s", 32) {
			t.Fatal("cloud credentials embedded in Pod")
		}
	}
	secret := &corev1.Secret{}
	must(t, testClient.Get(t.Context(), f.key("s3-cipher"), secret))
	secret.Data["passphrase"] = []byte("too-short")
	must(t, testClient.Update(t.Context(), secret))
	_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(repo)})
	must(t, err)
	must(t, testClient.Get(t.Context(), client.ObjectKeyFromObject(repo), repo))
	if meta.IsStatusConditionTrue(repo.Status.Conditions, "ConfigurationReady") {
		t.Fatal("invalid encryption material accepted")
	}
}

func TestNewBackupRefusesRecreatedRepository(t *testing.T) {
	f, repo := newBackupFixture(t)
	b := newBackup(t, f, "replaced-repository")
	must(t, testClient.Delete(t.Context(), repo))
	replacement := &pgv1.PostgresBackupRepository{ObjectMeta: metav1.ObjectMeta{Name: repo.Name, Namespace: repo.Namespace}, Spec: repo.Spec}
	must(t, testClient.Create(t.Context(), replacement))
	reconcileBackup(t, f, b)
	if b.Status.Phase != "Failed" || b.Status.Attempts != 0 {
		t.Fatal("new backup adopted a recreated repository")
	}
	_, s := f.haState(t)
	if s.Backup != nil {
		t.Fatal("invalid repository received a backup assignment")
	}
}

func TestBackupAcceptsOnlyBoundVerifiedCompletion(t *testing.T) {
	f, _ := newBackupFixture(t)
	b := newBackup(t, f, "bound")
	reconcileBackup(t, f, b)
	reconcileBackup(t, f, b)
	cm, s := f.haState(t)
	if s.Backup == nil || s.Backup.AttemptID != b.Status.AttemptID {
		t.Fatal("attempt was not durably assigned")
	}
	a := verifiedArtifact(t, f)
	o := f.observeHA(t, s, string(cm.UID), s.Primary, ha.Primary)
	o.Backup = &backup.Result{RequestUID: string(b.UID), AttemptID: "stale", Artifact: &a}
	f.writeHAObservation(t, o)
	reconcileBackup(t, f, b)
	if b.Status.Phase != "Running" {
		t.Fatal("stale completion accepted")
	}
	o.Backup.AttemptID = b.Status.AttemptID
	o.PodUID = "replaced"
	f.writeHAObservation(t, o)
	reconcileBackup(t, f, b)
	if b.Status.Phase != "Running" {
		t.Fatal("foreign Pod completion accepted")
	}
	m, _ := s.Member(s.Primary)
	o.PodUID = m.PodUID
	f.writeHAObservation(t, o)
	reconcileBackup(t, f, b)
	if b.Status.Phase != "Succeeded" || b.Status.Artifact == nil {
		t.Fatal("verified backup not completed")
	}
	reconcileBackup(t, f, b)
	reconcileBackup(t, f, b)
	_, s = f.haState(t)
	if s.Backup != nil {
		t.Fatal("completed backup reserved execution")
	}
	must(t, testClient.Get(t.Context(), client.ObjectKeyFromObject(f.c), f.c))
	if !meta.IsStatusConditionTrue(f.c.Status.Conditions, "BackupReady") {
		t.Fatal("cluster backup condition not published")
	}
	if len(b.OwnerReferences) != 0 {
		t.Fatal("backup metadata will be garbage collected with the database")
	}
}

func TestBackupRetryDoesNotAcceptOldAttemptAndIsBounded(t *testing.T) {
	f, _ := newBackupFixture(t)
	clock := clocktesting.NewFakeClock(time.Now())
	f.r.Clock = clock
	b := newBackup(t, f, "retry")
	reconcileBackup(t, f, b)
	reconcileBackup(t, f, b)
	first := b.Status.AttemptID
	cm, s := f.haState(t)
	s.Phase = ha.Fencing
	s.Operation = "failover"
	must(t, f.r.saveHA(t.Context(), cm, s))
	reconcileBackup(t, f, b)
	if b.Status.Phase != "Retrying" {
		t.Fatal("authority transition did not interrupt backup")
	}
	reconcileBackup(t, f, b)
	cm, s = f.haState(t)
	s.Phase = ha.Running
	must(t, f.r.saveHA(t.Context(), cm, s))
	clock.Step(11 * time.Second)
	reconcileBackup(t, f, b)
	reconcileBackup(t, f, b)
	if b.Status.Attempts != 2 || b.Status.AttemptID == first {
		t.Fatal("retry did not use a new attempt identity")
	}
	cm, s = f.haState(t)
	a := verifiedArtifact(t, f)
	o := f.observeHA(t, s, string(cm.UID), s.Primary, ha.Primary)
	o.At = clock.Now()
	o.Backup = &backup.Result{RequestUID: string(b.UID), AttemptID: first, Artifact: &a}
	f.writeHAObservation(t, o)
	reconcileBackup(t, f, b)
	if b.Status.Phase != "Running" {
		t.Fatal("old attempt completed a new request")
	}
	clock.Step(61 * time.Second)
	reconcileBackup(t, f, b)
	if b.Status.Phase != "Failed" {
		t.Fatal("attempt count/deadline did not bound retries")
	}
	reconcileBackup(t, f, b)
	_, s = f.haState(t)
	if s.Backup != nil {
		t.Fatal("failed request was not released")
	}
}

func TestDeletedBackupRequestDoesNotHoldExecution(t *testing.T) {
	f, _ := newBackupFixture(t)
	b := newBackup(t, f, "deleted")
	reconcileBackup(t, f, b)
	reconcileBackup(t, f, b)
	must(t, testClient.Delete(t.Context(), b))
	f.reconcile(t)
	_, s := f.haState(t)
	if s.Backup != nil || s.Phase != ha.Running {
		t.Fatal("deleted backup held HA or backup execution")
	}
}

func TestConcurrentBackupsUseOneAuthorityReservation(t *testing.T) {
	f, _ := newBackupFixture(t)
	one := newBackup(t, f, "one")
	two := newBackup(t, f, "two")
	r := &PostgresBackupReconciler{f.r}
	var wg sync.WaitGroup
	errors := make(chan error, 8)
	for i := 0; i < 8; i++ {
		b := one
		if i%2 == 0 {
			b = two
		}
		key := client.ObjectKeyFromObject(b)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			if err != nil && !apierrors.IsConflict(err) {
				errors <- err
			}
		}()
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		must(t, err)
	}
	for i := 0; i < 3; i++ {
		reconcileBackup(t, f, one)
		reconcileBackup(t, f, two)
	}
	_, s := f.haState(t)
	if s.Backup == nil || (s.Backup.UID != string(one.UID) && s.Backup.UID != string(two.UID)) {
		t.Fatal("missing serialized request")
	}
	first := *s.Backup
	reconcileBackup(t, f, one)
	reconcileBackup(t, f, two)
	_, s = f.haState(t)
	if *s.Backup != first {
		t.Fatal("competing backup replaced active assignment")
	}
}

func TestRestoreSourceIsFrozenAndHasIndependentArchive(t *testing.T) {
	f, _ := newBackupFixture(t)
	b := newBackup(t, f, "source")
	a := verifiedArtifact(t, f)
	b.Status.Phase = "Succeeded"
	b.Status.Artifact = &a
	must(t, testClient.Status().Update(t.Context(), b))
	c := &pgv1.PostgresCluster{ObjectMeta: metav1.ObjectMeta{Name: "restored", Namespace: f.c.Namespace}, Spec: *f.c.Spec.DeepCopy()}
	c.Spec.Bootstrap = pgv1.BootstrapSpec{Restore: &pgv1.RestoreSpec{BackupRef: pgv1.ObjectIdentity{Name: b.Name, UID: string(b.UID)}, SuperuserSecretRef: pgv1.SecretReference{Name: "bootstrap"}}}
	must(t, testClient.Create(t.Context(), c))
	config, err := f.r.ensureBackupConfig(t.Context(), c)
	must(t, err)
	if config.Repository.Path() == config.Restore.Repository.Path() || config.Repository.ClusterUID != string(c.UID) {
		t.Fatal("clone shares source archive write identity")
	}
	if config.Restore.Artifact.ManifestSHA256 != a.ManifestSHA256 {
		t.Fatal("source verification evidence missing")
	}
	must(t, testClient.Delete(t.Context(), b))
	again, err := f.r.ensureBackupConfig(t.Context(), c)
	must(t, err)
	if backup.Digest(config) != backup.Digest(again) {
		t.Fatal("bootstrap source was resolved again")
	}
	c2 := c.DeepCopy()
	c2.Name = "missing-source"
	c2.UID = ""
	c2.ResourceVersion = ""
	c2.Status = pgv1.PostgresClusterStatus{}
	must(t, testClient.Create(t.Context(), c2))
	if _, err = f.r.ensureBackupConfig(t.Context(), c2); err == nil {
		t.Fatal("new restore accepted missing source metadata")
	}
}

func TestBackupAPIRejectsUnsafeEdits(t *testing.T) {
	f, _ := newBackupFixture(t)
	b := newBackup(t, f, "immutable")
	b.Spec.ClusterRef.UID = "other"
	if testClient.Update(t.Context(), b) == nil {
		t.Fatal("backup source was changed")
	}
	f.c.Spec.Backup.RepositoryRef.UID = "other"
	if testClient.Update(t.Context(), f.c) == nil {
		t.Fatal("archive binding changed after bootstrap")
	}
	must(t, testClient.Get(t.Context(), client.ObjectKeyFromObject(f.c), f.c))
	for _, target := range []pgv1.RecoveryTarget{{Type: "Latest"}, {Type: "Time", Value: "2026-11-11T12:00:00Z"}, {Type: "LSN", Timeline: 1}} {
		c := &pgv1.PostgresCluster{ObjectMeta: metav1.ObjectMeta{GenerateName: "invalid-", Namespace: f.c.Namespace}, Spec: *f.c.Spec.DeepCopy()}
		c.Spec.Bootstrap = pgv1.BootstrapSpec{Restore: &pgv1.RestoreSpec{BackupRef: pgv1.ObjectIdentity{Name: "source", UID: "backup"}, SuperuserSecretRef: pgv1.SecretReference{Name: "bootstrap"}, Target: target}}
		if testClient.Create(t.Context(), c) == nil {
			t.Fatalf("unsafe target admitted: %+v", target)
		}
	}
}

func TestBackupControllerWatchesRealAPIObservations(t *testing.T) {
	f, repo := newBackupFixture(t)
	mgr, err := ctrl.NewManager(testConfig, ctrl.Options{Scheme: testScheme, Cache: CacheOptions(f.c.Namespace), Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0"})
	must(t, err)
	r := &PostgresClusterReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Scheme: testScheme}
	must(t, (&PostgresBackupReconciler{r}).SetupWithManager(mgr))
	must(t, (&PostgresBackupRepositoryReconciler{r}).SetupWithManager(mgr))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() { cancel(); must(t, <-done) })
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		t.Fatal("backup controller cache did not start")
	}
	b := newBackup(t, f, "watched")
	eventually(t, func() (bool, error) {
		cm := &corev1.ConfigMap{}
		if err := testClient.Get(ctx, f.key(postgres.HAControlName(f.c)), cm); err != nil {
			return false, err
		}
		s, err := ha.Decode(cm.Data["state.json"])
		return s.Backup != nil, err
	})
	must(t, testClient.Get(ctx, client.ObjectKeyFromObject(b), b))
	cm, s := f.haState(t)
	a := verifiedArtifact(t, f)
	o := f.observeHA(t, s, string(cm.UID), s.Primary, ha.Primary)
	o.Backup = &backup.Result{RequestUID: string(b.UID), AttemptID: b.Status.AttemptID, Artifact: &a}
	data, _ := json.Marshal(o)
	observation := &corev1.ConfigMap{}
	must(t, testClient.Get(ctx, f.key(postgres.ObservationName(s.Primary)), observation))
	observation.Data["observation.json"] = string(data)
	must(t, testClient.Update(ctx, observation))
	eventually(t, func() (bool, error) {
		if err := testClient.Get(ctx, client.ObjectKeyFromObject(b), b); err != nil {
			return false, err
		}
		return b.Status.Phase == "Succeeded", nil
	})
	must(t, testClient.Get(ctx, client.ObjectKeyFromObject(repo), repo))
	if !meta.IsStatusConditionTrue(repo.Status.Conditions, "ConfigurationReady") {
		t.Fatal("repository controller did not run")
	}
}
