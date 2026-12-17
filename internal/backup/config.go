// Package backup integrates pgBackRest without granting it database authority.
package backup

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	pgv1 "github.com/vsamidurai/PostgresManager/api/v1alpha1"
)

const (
	ConfigFile = "/etc/postgres-backup/config/config.json"
	DataDir    = "/var/lib/postgresql/data/pgdata"
	Stanza     = "database"
)

type Repository struct {
	Name       string                            `json:"name"`
	UID        string                            `json:"uid"`
	ClusterUID string                            `json:"clusterUID"`
	Spec       pgv1.PostgresBackupRepositorySpec `json:"spec"`
}

func (r Repository) Path() string { return path.Join("/", r.Spec.S3.Prefix, r.UID, r.ClusterUID) }
func (r Repository) Hash() string { return Digest(r.Spec) }

type Restore struct {
	Repository Repository          `json:"repository"`
	BackupUID  string              `json:"backupUID"`
	Artifact   pgv1.BackupArtifact `json:"artifact"`
	Target     pgv1.RecoveryTarget `json:"target"`
}

// Config is frozen in an immutable, cluster-owned ConfigMap and hash-pinned in
// both the authority record and Pod. It contains references, never secret data.
type Config struct {
	ClusterUID string     `json:"clusterUID"`
	Repository Repository `json:"repository"`
	Restore    *Restore   `json:"restore,omitempty"`
}

func Digest(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

var identity = regexp.MustCompile(`^[a-zA-Z0-9-]{1,64}$`)
var prefix = regexp.MustCompile(`^[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*$`)
var hostname = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.-]{0,251}[a-zA-Z0-9]$`)
var bucket = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
var region = regexp.MustCompile(`^[a-z0-9-]{1,63}$`)
var roleARN = regexp.MustCompile(`^arn:aws(-us-gov|-cn)?:iam::[0-9]{12}:role/[a-zA-Z0-9+=,.@_/-]+$`)
var backupID = regexp.MustCompile(`^[0-9]{8}-[0-9]{6}F$`)
var walName = regexp.MustCompile(`^[0-9A-F]{24}$`)

func ValidateRepository(s pgv1.PostgresBackupRepositorySpec) error {
	r := s.S3
	if s.Type != "S3" || s.Engine != "PgBackRest" || !bucket.MatchString(r.Bucket) || !hostname.MatchString(r.Endpoint) || !region.MatchString(r.Region) || !prefix.MatchString(r.Prefix) || len(r.Prefix) > 256 || r.Port < 1 || r.Port > 65535 || (r.URIStyle != "host" && r.URIStyle != "path") || s.EncryptionSecretRef.Name == "" {
		return fmt.Errorf("invalid S3 repository configuration")
	}
	if (r.Authentication == "Secret" && (r.CredentialsSecretRef == nil || r.CredentialsSecretRef.Name == "" || r.RoleARN != "")) || (r.Authentication == "WebIdentity" && (r.CredentialsSecretRef != nil || !roleARN.MatchString(r.RoleARN))) || (r.Authentication != "Secret" && r.Authentication != "WebIdentity") {
		return fmt.Errorf("invalid repository authentication")
	}
	return nil
}

func (r Repository) Validate() error {
	if !identity.MatchString(r.UID) || !identity.MatchString(r.ClusterUID) || r.Name == "" {
		return fmt.Errorf("invalid repository binding")
	}
	return ValidateRepository(r.Spec)
}

func (c Config) Validate() error {
	if !identity.MatchString(c.ClusterUID) || c.Repository.ClusterUID != c.ClusterUID {
		return fmt.Errorf("backup configuration belongs to another cluster")
	}
	if err := c.Repository.Validate(); err != nil {
		return err
	}
	if c.Restore != nil {
		r := c.Restore
		if err := r.Repository.Validate(); err != nil {
			return err
		}
		if !identity.MatchString(r.BackupUID) || r.Repository.ClusterUID == c.ClusterUID {
			return fmt.Errorf("restore must create a new database incarnation")
		}
		if err := ValidateArtifact(r.Artifact, r.Repository); err != nil {
			return err
		}
		return ValidateTarget(r.Target, r.Artifact)
	}
	return nil
}

func LoadConfig() (*Config, error) {
	expected := os.Getenv("PGM_BACKUP_HASH")
	if expected == "" {
		return nil, nil
	}
	b, err := os.ReadFile(ConfigFile)
	if err != nil {
		return nil, err
	}
	var c Config
	if err = json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if Digest(c) != expected || c.ClusterUID != os.Getenv("PGM_CLUSTER_UID") {
		return nil, fmt.Errorf("backup configuration identity changed")
	}
	return &c, c.Validate()
}

func ParseLSN(value string) (uint64, error) {
	p := strings.Split(value, "/")
	if len(p) != 2 {
		return 0, fmt.Errorf("invalid WAL position")
	}
	hi, e1 := strconv.ParseUint(p[0], 16, 32)
	lo, e2 := strconv.ParseUint(p[1], 16, 32)
	if e1 != nil || e2 != nil {
		return 0, fmt.Errorf("invalid WAL position")
	}
	return hi<<32 | lo, nil
}

func ValidateArtifact(a pgv1.BackupArtifact, r Repository) error {
	start, e1 := ParseLSN(a.StartLSN)
	stop, e2 := ParseLSN(a.StopLSN)
	systemID, systemErr := strconv.ParseUint(a.SystemIdentifier, 10, 64)
	manifest, hashErr := hex.DecodeString(a.ManifestSHA256)
	if !backupID.MatchString(a.ID) || a.RepositoryUID != r.UID || a.RepositoryHash != r.Hash() || a.RepositoryPath != r.Path() || a.ClusterUID != r.ClusterUID || a.PostgresVersion != 17 || systemErr != nil || systemID == 0 || a.Timeline < 1 || a.Timeline > 0xffffffff || e1 != nil || e2 != nil || start == 0 || stop < start || !walName.MatchString(a.StartWAL) || !walName.MatchString(a.StopWAL) || a.StartedAt.IsZero() || a.CompletedAt.Before(&a.StartedAt) || a.VerifiedAt.IsZero() || hashErr != nil || len(manifest) != sha256.Size {
		return fmt.Errorf("backup artifact identity, integrity or WAL metadata is invalid")
	}
	timeline := fmt.Sprintf("%08X", a.Timeline)
	if a.StartWAL[:8] != timeline || a.StopWAL[:8] != timeline || a.StartWAL > a.StopWAL {
		return fmt.Errorf("backup WAL range must belong to the verified timeline")
	}
	startSegment, e1 := walIndex(a.StartWAL)
	stopSegment, e2 := walIndex(a.StopWAL)
	if e1 != nil || e2 != nil || start>>24 != startSegment || (stop-1)>>24 != stopSegment {
		return fmt.Errorf("backup WAL files do not match the recorded positions")
	}
	return nil
}

func ValidateTarget(t pgv1.RecoveryTarget, a pgv1.BackupArtifact) error {
	switch t.Type {
	case "BackupEnd":
		if t.Value != "" || t.Timeline != 0 || (t.Inclusive != nil && !*t.Inclusive) {
			return fmt.Errorf("backup-end recovery uses the verified inclusive stop position")
		}
	case "Time":
		value, err := time.Parse(time.RFC3339Nano, t.Value)
		if err != nil || value.Nanosecond()%1000 != 0 || !value.After(a.CompletedAt.Time) || t.Timeline < a.Timeline {
			return fmt.Errorf("time target must be RFC3339 with microsecond precision, later than the backup, on a compatible explicit timeline")
		}
	case "LSN":
		value, err := ParseLSN(t.Value)
		stop, _ := ParseLSN(a.StopLSN)
		if err != nil || value < stop || t.Timeline < a.Timeline || (value == stop && t.Inclusive != nil && !*t.Inclusive) {
			return fmt.Errorf("LSN target must include the backup stop position on a compatible explicit timeline")
		}
	default:
		return fmt.Errorf("unsupported recovery target")
	}
	return nil
}

// ResolveTarget translates the API's RFC3339 timestamp and finite default into
// PostgreSQL recovery settings. Keep the original target in the frozen config.
func ResolveTarget(t pgv1.RecoveryTarget, a pgv1.BackupArtifact) (pgv1.RecoveryTarget, error) {
	if err := ValidateTarget(t, a); err != nil {
		return t, err
	}
	if t.Type == "BackupEnd" {
		t.Type, t.Value, t.Timeline = "LSN", a.StopLSN, a.Timeline
	} else if t.Type == "Time" {
		value, _ := time.Parse(time.RFC3339Nano, t.Value)
		t.Value = value.UTC().Format("2006-01-02 15:04:05.999999999-07:00")
	}
	return t, nil
}
