package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	pgv1 "github.com/vsamidurai/PostgresManager/api/v1alpha1"
	"github.com/vsamidurai/PostgresManager/internal/backup"
	"github.com/vsamidurai/PostgresManager/internal/ha"
	"github.com/vsamidurai/PostgresManager/internal/postgres"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const backupClusterIndex = "backup.clusterUID"

type PostgresBackupReconciler struct{ *PostgresClusterReconciler }

func (r *PostgresBackupReconciler) status(ctx context.Context, b *pgv1.PostgresBackup, mutate func(), reason, message string) (ctrl.Result, error) {
	before := b.DeepCopy()
	mutate()
	b.Status.ObservedGeneration = b.Generation
	ready := metav1.ConditionFalse
	if b.Status.Phase == "Succeeded" {
		ready = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&b.Status.Conditions, metav1.Condition{Type: "Ready", Status: ready, Reason: reason, Message: message, ObservedGeneration: b.Generation})
	if !reflect.DeepEqual(before.Status, b.Status) {
		if err := r.Status().Patch(ctx, b, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
}

func (r *PostgresBackupReconciler) failedAttempt(ctx context.Context, b *pgv1.PostgresBackup, reason, message string) (ctrl.Result, error) {
	return r.status(ctx, b, func() {
		b.Status.Phase = "Retrying"
		next := metav1.NewTime(r.now().Add(10 * time.Second))
		b.Status.RetryAfter = &next
		if b.Status.Attempts >= b.Spec.MaxAttempts {
			b.Status.Phase = "Failed"
			b.Status.RetryAfter = nil
		}
	}, reason, message)
}

func (r *PostgresBackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	b := &pgv1.PostgresBackup{}
	if err := r.reader().Get(ctx, req.NamespacedName, b); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	c := &pgv1.PostgresCluster{}
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: b.Namespace, Name: b.Spec.ClusterRef.Name}, c); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if b.Status.Phase == "Succeeded" || b.Status.Phase == "Failed" {
			return ctrl.Result{}, nil
		}
		return r.status(ctx, b, func() { b.Status.Phase = "Failed" }, "SourceUnavailable", "The source cluster cannot be read; existing repository artifacts are retained")
	}
	if string(c.UID) != b.Spec.ClusterRef.UID || c.Spec.Backup == nil || c.Spec.Replication == nil || c.Spec.Backup.RepositoryRef != b.Spec.RepositoryRef {
		if b.Status.Phase == "Succeeded" || b.Status.Phase == "Failed" {
			return ctrl.Result{}, nil
		}
		return r.status(ctx, b, func() { b.Status.Phase = "Failed" }, "IdentityMismatch", "Backup source or repository identity does not match the requested cluster incarnation")
	}
	cm := &corev1.ConfigMap{}
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: b.Namespace, Name: postgres.HAControlName(c)}, cm); err != nil {
		return ctrl.Result{}, err
	}
	s, err := ha.Decode(cm.Data["state.json"])
	if err != nil || !metav1.IsControlledBy(cm, c) || s.ClusterUID != string(c.UID) || s.ContractHash != postgres.ContractHash(c) {
		return ctrl.Result{}, fmt.Errorf("backup cannot use invalid regional authority")
	}
	// Release only this request's reservation, after its result is durable.
	if (b.Status.Phase != "Running" || !b.DeletionTimestamp.IsZero()) && s.Backup != nil && s.Backup.UID == string(b.UID) {
		s.Backup = nil
		return ctrl.Result{RequeueAfter: time.Second}, r.saveHA(ctx, cm, s)
	}
	if !b.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if b.Status.Phase == "Succeeded" {
		return ctrl.Result{}, r.backupReady(ctx, c, b)
	}
	if b.Status.Phase == "Failed" {
		return ctrl.Result{}, nil
	}
	if !c.DeletionTimestamp.IsZero() {
		return r.status(ctx, b, func() { b.Status.Phase = "Failed" }, "SourceDeleting", "Backup cancelled because the source cluster is deleting")
	}
	config, err := r.readBackupConfig(ctx, c)
	if err != nil {
		return ctrl.Result{}, err
	}
	if s.BackupConfigHash != backup.Digest(config) {
		return ctrl.Result{}, fmt.Errorf("backup repository configuration differs from authority")
	}
	if b.Spec.Type != "Full" || b.Spec.MaxAttempts < 1 || b.Spec.MaxAttempts > 5 || b.Spec.TimeoutSeconds < 30 || b.Spec.TimeoutSeconds > 86400 {
		return r.status(ctx, b, func() { b.Status.Phase = "Failed" }, "InvalidRequest", "Unsupported backup request")
	}
	primary := &corev1.ConfigMap{}
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: b.Namespace, Name: postgres.ObservationName(s.Primary)}, primary); err != nil {
		return ctrl.Result{}, err
	}
	var o ha.Observation
	_ = json.Unmarshal([]byte(primary.Data["observation.json"]), &o)
	bound := metav1.IsControlledBy(primary, c) && ha.Bound(s, string(cm.UID), o)
	if b.Status.Phase == "Running" {
		if b.Status.AuthorityTerm != s.Term || b.Status.Instance != s.Primary || s.Phase != ha.Running {
			return r.failedAttempt(ctx, b, "AuthorityChanged", "Backup attempt interrupted by a primary or authority transition")
		}
		if b.Status.Deadline == nil || !r.now().Before(b.Status.Deadline.Time) {
			return r.failedAttempt(ctx, b, "AttemptTimeout", "Backup verification did not complete before its deadline")
		}
		if bound && o.Backup != nil && o.Backup.RequestUID == string(b.UID) && o.Backup.AttemptID == b.Status.AttemptID && ha.Fresh(o, r.now()) {
			result := o.Backup
			if result.Error != "" {
				return r.failedAttempt(ctx, b, "BackupFailed", result.Error)
			}
			if result.Artifact != nil {
				if err := backup.ValidateArtifact(*result.Artifact, config.Repository); err != nil {
					return r.failedAttempt(ctx, b, "VerificationFailed", err.Error())
				}
				if result.Artifact.SystemIdentifier != s.SystemID || result.Artifact.Timeline != s.Timeline || o.Timeline != s.Timeline || o.Role != ha.Primary {
					return r.failedAttempt(ctx, b, "IdentityMismatch", "Verified backup does not match the source database")
				}
				return r.status(ctx, b, func() { b.Status.Phase = "Succeeded"; b.Status.Artifact = result.Artifact; b.Status.RetryAfter = nil }, "Verified", "Backup files, metadata, manifest and required WAL verified by pgBackRest")
			}
		}
	}
	if s.Backup != nil {
		// Orphaned requests cannot reserve backup execution forever. They never
		// reserve HA: promotion and fencing continue independently.
		owner := &pgv1.PostgresBackup{}
		err := r.reader().Get(ctx, types.NamespacedName{Namespace: b.Namespace, Name: s.Backup.Name}, owner)
		if client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
		if err != nil || string(owner.UID) != s.Backup.UID || !owner.DeletionTimestamp.IsZero() || owner.Status.Phase == "Succeeded" || owner.Status.Phase == "Failed" || !r.now().Before(s.Backup.Deadline) {
			s.Backup = nil
			return ctrl.Result{RequeueAfter: time.Second}, r.saveHA(ctx, cm, s)
		}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}
	if !bound || !ha.Fresh(o, r.now()) || o.Role != ha.Primary || o.Timeline != s.Timeline || s.SystemID == "" || s.Phase != ha.Running || s.Request != nil {
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}
	if b.Status.Phase == "Running" {
		s.Backup = &ha.BackupRequest{Name: b.Name, UID: string(b.UID), AttemptID: b.Status.AttemptID, Term: s.Term, Deadline: b.Status.Deadline.Time}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, r.saveHA(ctx, cm, s)
	}
	if b.Status.RetryAfter != nil && r.now().Before(b.Status.RetryAfter.Time) {
		return ctrl.Result{RequeueAfter: b.Status.RetryAfter.Sub(r.now())}, nil
	}
	// Existing archiving uses the frozen snapshot, but a new request cannot
	// silently adopt a deleted or recreated repository object.
	repository := &pgv1.PostgresBackupRepository{}
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: b.Namespace, Name: b.Spec.RepositoryRef.Name}, repository); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		return r.status(ctx, b, func() { b.Status.Phase = "Failed" }, "RepositoryUnavailable", "The bound repository no longer exists")
	}
	if !repository.DeletionTimestamp.IsZero() || string(repository.UID) != config.Repository.UID || backup.Digest(repository.Spec) != config.Repository.Hash() {
		return r.status(ctx, b, func() { b.Status.Phase = "Failed" }, "RepositoryChanged", "The repository identity or configuration no longer matches the archive")
	}
	return r.status(ctx, b, func() {
		b.Status.Phase = "Running"
		b.Status.Attempts++
		b.Status.AttemptID = string(uuid.NewUUID())
		b.Status.Instance = s.Primary
		b.Status.AuthorityTerm = s.Term
		deadline := metav1.NewTime(r.now().Add(time.Duration(b.Spec.TimeoutSeconds) * time.Second))
		b.Status.Deadline = &deadline
		b.Status.RetryAfter = nil
	}, "Requested", "Backup attempt recorded before assigning work to the current primary")
}

func (r *PostgresBackupReconciler) backupReady(ctx context.Context, c *pgv1.PostgresCluster, b *pgv1.PostgresBackup) error {
	if b.Status.Artifact == nil {
		return nil
	}
	before := c.DeepCopy()
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: "BackupReady", Status: metav1.ConditionTrue, Reason: "VerifiedBackup", Message: "Verified backup " + b.Name + " (" + b.Status.Artifact.ID + ") at " + b.Status.Artifact.VerifiedAt.Format(time.RFC3339), ObservedGeneration: c.Generation})
	if reflect.DeepEqual(before.Status, c.Status) {
		return nil
	}
	return r.Status().Patch(ctx, c, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

func (r *PostgresBackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &pgv1.PostgresBackup{}, backupClusterIndex, func(o client.Object) []string { return []string{o.(*pgv1.PostgresBackup).Spec.ClusterRef.UID} }); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).For(&pgv1.PostgresBackup{}).Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		uid := o.GetLabels()[postgres.ClusterUIDLabel]
		if uid == "" {
			return nil
		}
		var list pgv1.PostgresBackupList
		if err := mgr.GetClient().List(ctx, &list, client.InNamespace(o.GetNamespace()), client.MatchingFields{backupClusterIndex: uid}); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "Cannot enqueue backups")
			return nil
		}
		var requests []reconcile.Request
		for _, b := range list.Items {
			if b.Status.Phase != "Succeeded" && b.Status.Phase != "Failed" {
				requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&b)})
			}
		}
		return requests
	})).Complete(r)
}
