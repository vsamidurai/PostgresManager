package postgres

import (
	"strconv"

	pgv1 "github.com/vsamidurai/PostgresManager/api/v1alpha1"
	"github.com/vsamidurai/PostgresManager/internal/backup"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
)

func ConfigureBackupPod(p *corev1.Pod, c *pgv1.PostgresCluster, config *backup.Config) {
	if config == nil {
		return
	}
	container := &p.Spec.Containers[0]
	if restore := c.Spec.Bootstrap.Restore; restore != nil {
		container.Env = append(container.Env, corev1.EnvVar{Name: "PGM_RESTORE_TIMEOUT", Value: strconv.Itoa(int(restore.TimeoutSeconds))})
	}
	container.Env = append(container.Env, corev1.EnvVar{Name: "PGM_BACKUP_HASH", Value: backup.Digest(config)})
	p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "backup-config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: ResourceNames(c).Instance + "-backup"}}}})
	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{Name: "backup-config", MountPath: "/etc/postgres-backup/config", ReadOnly: true})
	webIdentity := false
	for _, entry := range []struct {
		kind string
		repo *backup.Repository
	}{{"write", &config.Repository}, {"source", sourceRepository(config)}} {
		if entry.repo == nil {
			continue
		}
		repo := entry.repo
		mount := func(suffix, name string) {
			volume := "backup-" + entry.kind + "-" + suffix
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: volume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: name, DefaultMode: ptr.To(int32(0440))}}})
			container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{Name: volume, MountPath: "/etc/postgres-backup/" + entry.kind + "/" + suffix, ReadOnly: true})
		}
		mount("encryption", repo.Spec.EncryptionSecretRef.Name)
		if ref := repo.Spec.S3.CredentialsSecretRef; ref != nil {
			mount("credentials", ref.Name)
		}
		if ref := repo.Spec.S3.CASecretRef; ref != nil {
			mount("ca", ref.Name)
		}
		webIdentity = webIdentity || repo.Spec.S3.Authentication == "WebIdentity"
	}
	if webIdentity {
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "backup-identity", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{DefaultMode: ptr.To(int32(0440)), Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: "sts.amazonaws.com", ExpirationSeconds: ptr.To(int64(3600)), Path: "token"}}}}}})
		container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{Name: "backup-identity", MountPath: "/var/run/postgres-backup", ReadOnly: true})
	}
}

func sourceRepository(c *backup.Config) *backup.Repository {
	if c.Restore != nil {
		return &c.Restore.Repository
	}
	return nil
}
