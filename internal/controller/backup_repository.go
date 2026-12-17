package controller

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	pgv1 "github.com/vsamidurai/PostgresManager/api/v1alpha1"
	"github.com/vsamidurai/PostgresManager/internal/backup"
	"github.com/vsamidurai/PostgresManager/internal/postgres"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// +kubebuilder:rbac:groups=postgres.example.com,resources=postgresbackuprepositories;postgresbackups,verbs=get;list;watch
// +kubebuilder:rbac:groups=postgres.example.com,resources=postgresbackuprepositories/status;postgresbackups/status,verbs=get;patch

type PostgresBackupRepositoryReconciler struct{ *PostgresClusterReconciler }

func (r *PostgresBackupRepositoryReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	repo := &pgv1.PostgresBackupRepository{}
	if err := r.reader().Get(ctx, req.NamespacedName, repo); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before := repo.DeepCopy()
	status, reason, message := metav1.ConditionTrue, "Validated", "Repository configuration and credential references validated; remote access is checked by pgBackRest"
	if err := r.validateRepository(ctx, repo); err != nil {
		status, reason, message = metav1.ConditionFalse, "InvalidConfiguration", err.Error()
	}
	repo.Status.ObservedGeneration = repo.Generation
	meta.SetStatusCondition(&repo.Status.Conditions, metav1.Condition{Type: "ConfigurationReady", Status: status, Reason: reason, Message: message, ObservedGeneration: repo.Generation})
	if !reflect.DeepEqual(before.Status, repo.Status) {
		if err := r.Status().Patch(ctx, repo, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

func (r *PostgresBackupRepositoryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&pgv1.PostgresBackupRepository{}).Complete(r)
}

func (r *PostgresClusterReconciler) validateRepository(ctx context.Context, repo *pgv1.PostgresBackupRepository) error {
	if !repo.DeletionTimestamp.IsZero() {
		return fmt.Errorf("repository is deleting")
	}
	if err := backup.ValidateRepository(repo.Spec); err != nil {
		return err
	}
	get := func(name string) (*corev1.Secret, error) {
		s := &corev1.Secret{}
		if err := r.reader().Get(ctx, types.NamespacedName{Namespace: repo.Namespace, Name: name}, s); err != nil {
			return nil, fmt.Errorf("repository Secret %s is unavailable", name)
		}
		return s, nil
	}
	check := func(s *corev1.Secret, key string, min int) error {
		v := strings.TrimSuffix(string(s.Data[key]), "\n")
		if len(v) < min || strings.ContainsAny(v, "\n\r\x00") {
			return fmt.Errorf("repository Secret %s has an invalid %s key", s.Name, key)
		}
		return nil
	}
	s, err := get(repo.Spec.EncryptionSecretRef.Name)
	if err != nil {
		return err
	}
	if err = check(s, "passphrase", 32); err != nil {
		return err
	}
	if ref := repo.Spec.S3.CredentialsSecretRef; ref != nil {
		s, err = get(ref.Name)
		if err != nil {
			return err
		}
		for _, key := range []string{"accessKeyID", "secretAccessKey"} {
			if err = check(s, key, 1); err != nil {
				return err
			}
		}
		if _, ok := s.Data["sessionToken"]; ok {
			if err = check(s, "sessionToken", 1); err != nil {
				return err
			}
		}
	}
	if ref := repo.Spec.S3.CASecretRef; ref != nil {
		s, err = get(ref.Name)
		if err != nil {
			return err
		}
		if !x509.NewCertPool().AppendCertsFromPEM(s.Data["ca.crt"]) {
			return fmt.Errorf("repository CA Secret requires valid ca.crt")
		}
	}
	return nil
}

func (r *PostgresClusterReconciler) repositoryBinding(ctx context.Context, namespace string, ref pgv1.ObjectIdentity, clusterUID string) (backup.Repository, error) {
	repo := &pgv1.PostgresBackupRepository{}
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, repo); err != nil {
		return backup.Repository{}, err
	}
	if string(repo.UID) != ref.UID {
		return backup.Repository{}, fmt.Errorf("repository UID changed")
	}
	if err := r.validateRepository(ctx, repo); err != nil {
		return backup.Repository{}, err
	}
	return backup.Repository{Name: repo.Name, UID: string(repo.UID), ClusterUID: clusterUID, Spec: repo.Spec}, nil
}

func backupConfigName(c *pgv1.PostgresCluster) string {
	return postgres.ResourceNames(c).Instance + "-backup"
}

func (r *PostgresClusterReconciler) readBackupConfig(ctx context.Context, c *pgv1.PostgresCluster) (*backup.Config, error) {
	cm := &corev1.ConfigMap{}
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: backupConfigName(c)}, cm); err != nil {
		return nil, err
	}
	if !metav1.IsControlledBy(cm, c) || cm.Immutable == nil || !*cm.Immutable || !cm.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("backup configuration ownership or immutability changed")
	}
	var config backup.Config
	if err := json.Unmarshal([]byte(cm.Data["config.json"]), &config); err != nil {
		return nil, err
	}
	if config.ClusterUID != string(c.UID) || c.Spec.Backup == nil || config.Repository.UID != c.Spec.Backup.RepositoryRef.UID || config.Repository.Name != c.Spec.Backup.RepositoryRef.Name {
		return nil, fmt.Errorf("backup configuration binding changed")
	}
	return &config, config.Validate()
}

func (r *PostgresClusterReconciler) ensureBackupConfig(ctx context.Context, c *pgv1.PostgresCluster) (*backup.Config, error) {
	if c.Spec.Backup == nil {
		return nil, nil
	}
	config, err := r.readBackupConfig(ctx, c)
	if err == nil {
		return config, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}
	if controllerutil.ContainsFinalizer(c, finalizer) {
		return nil, fmt.Errorf("frozen backup configuration is missing; refusing to resolve a new source")
	}
	repo, err := r.repositoryBinding(ctx, c.Namespace, c.Spec.Backup.RepositoryRef, string(c.UID))
	if err != nil {
		return nil, err
	}
	config = &backup.Config{ClusterUID: string(c.UID), Repository: repo}
	if restore := c.Spec.Bootstrap.Restore; restore != nil {
		b := &pgv1.PostgresBackup{}
		if err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: restore.BackupRef.Name}, b); err != nil {
			return nil, err
		}
		if string(b.UID) != restore.BackupRef.UID || !b.DeletionTimestamp.IsZero() || b.Status.Phase != "Succeeded" || b.Status.Artifact == nil {
			return nil, fmt.Errorf("restore requires the requested UID of a verified successful backup")
		}
		source, err := r.repositoryBinding(ctx, c.Namespace, b.Spec.RepositoryRef, b.Spec.ClusterRef.UID)
		if err != nil {
			return nil, err
		}
		config.Restore = &backup.Restore{Repository: source, BackupUID: string(b.UID), Artifact: *b.Status.Artifact, Target: restore.Target}
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: backupConfigName(c), Namespace: c.Namespace, Labels: postgres.Labels(c)}, Immutable: ptr.To(true), Data: map[string]string{"config.json": string(data)}}
	if err := controllerutil.SetControllerReference(c, cm, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.Create(ctx, cm); err != nil {
		return nil, err
	}
	return config, nil
}
