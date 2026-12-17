package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	pgv1 "github.com/vsamidurai/PostgresManager/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Result struct {
	RequestUID string               `json:"requestUID"`
	AttemptID  string               `json:"attemptID"`
	Artifact   *pgv1.BackupArtifact `json:"artifact,omitempty"`
	Error      string               `json:"error,omitempty"`
}

// Engine keeps pgBackRest arguments separate from configuration and credentials.
// No user-supplied shell commands or arbitrary pgBackRest options are accepted.
type Engine struct {
	Repository Repository
	Source     bool
	secretDir  string
}

func (e Engine) secretRoot() string {
	if e.secretDir != "" {
		return e.secretDir
	}
	if e.Source {
		return "/etc/postgres-backup/source"
	}
	return "/etc/postgres-backup/write"
}

func secretLine(file string) (string, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("repository credential file is unavailable")
	}
	v := strings.TrimSuffix(string(b), "\n")
	if v == "" || strings.ContainsAny(v, "\n\r\x00") {
		return "", fmt.Errorf("repository credentials must be nonempty single lines")
	}
	return v, nil
}

func (e Engine) configuration() (string, []string, error) {
	if err := e.Repository.Validate(); err != nil {
		return "", nil, err
	}
	r := e.Repository.Spec.S3
	values := []string{"[global]", "repo1-type=s3", "repo1-path=" + e.Repository.Path(), "repo1-s3-bucket=" + r.Bucket, "repo1-s3-endpoint=" + r.Endpoint, "repo1-s3-region=" + r.Region, "repo1-s3-uri-style=" + r.URIStyle, "repo1-storage-port=" + strconv.Itoa(int(r.Port)), "repo1-storage-verify-tls=y", "repo1-cipher-type=aes-256-cbc", "archive-async=n", "archive-check=y", "archive-mode-check=y", "expire-auto=n", "start-fast=y", "process-max=2", "compress-type=gz", "repo1-bundle=y", "lock-path=/tmp/pgbackrest", "log-level-console=off", "log-level-stderr=off", "log-level-file=off", "io-timeout=10", "archive-timeout=60", "db-timeout=90", "protocol-timeout=120"}
	pass, err := secretLine(filepath.Join(e.secretRoot(), "encryption", "passphrase"))
	if err != nil {
		return "", nil, err
	}
	if len(pass) < 32 {
		return "", nil, fmt.Errorf("repository encryption passphrase must contain at least 32 bytes")
	}
	// Secrets are environment options, never command arguments or public config.
	env := []string{"PGBACKREST_REPO1_CIPHER_PASS=" + pass}
	if r.Authentication == "Secret" {
		key, err := secretLine(filepath.Join(e.secretRoot(), "credentials", "accessKeyID"))
		if err != nil {
			return "", nil, err
		}
		secret, err := secretLine(filepath.Join(e.secretRoot(), "credentials", "secretAccessKey"))
		if err != nil {
			return "", nil, err
		}
		values = append(values, "repo1-s3-key-type=shared")
		env = append(env, "PGBACKREST_REPO1_S3_KEY="+key, "PGBACKREST_REPO1_S3_KEY_SECRET="+secret)
		if _, err := os.Stat(filepath.Join(e.secretRoot(), "credentials", "sessionToken")); err == nil {
			token, err := secretLine(filepath.Join(e.secretRoot(), "credentials", "sessionToken"))
			if err != nil {
				return "", nil, err
			}
			env = append(env, "PGBACKREST_REPO1_S3_TOKEN="+token)
		} else if !os.IsNotExist(err) {
			return "", nil, err
		}
	} else {
		suffix := "amazonaws.com"
		if strings.HasPrefix(r.RoleARN, "arn:aws-cn:") {
			suffix += ".cn"
		}
		values = append(values, "repo1-s3-key-type=web-id", "repo1-s3-sts-host=sts."+r.Region+"."+suffix)
		env = append(env, "AWS_ROLE_ARN="+r.RoleARN, "AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/postgres-backup/token", "AWS_ROLE_SESSION_NAME=postgres-manager")
	}
	if r.CASecretRef != nil {
		values = append(values, "repo1-storage-ca-file="+filepath.Join(e.secretRoot(), "ca", "ca.crt"))
	}
	values = append(values, "["+Stanza+"]", "pg1-path="+DataDir, "pg1-socket-path=/var/run/postgresql", "pg1-user=postgres")
	return strings.Join(values, "\n") + "\n", env, nil
}

// A cancelled operation kills the complete subprocess group, including parallel
// pgBackRest workers. Fencing never waits for a long backup timeout.
func (e Engine) run(ctx context.Context, out io.Writer, args ...string) error {
	config, env, err := e.configuration()
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("/tmp", "pgm-backrest-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	configPath := filepath.Join(dir, "pgbackrest.conf")
	includePath := filepath.Join(dir, "include")
	if err = os.Mkdir(includePath, 0700); err != nil {
		return err
	}
	if err = os.WriteFile(configPath, []byte(config), 0600); err != nil {
		return err
	}
	base := []string{"--config=" + configPath, "--config-include-path=" + includePath}
	operation := args[len(args)-1]
	if args[0] == "archive-push" || args[0] == "archive-get" || args[0] == "repo-get" {
		operation = args[0]
	}
	if operation != "repo-get" {
		base = append(base, "--stanza="+Stanza)
	}
	cmd := exec.CommandContext(ctx, "pgbackrest", append(base, args...)...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Env = append(cmd.Env, "LC_ALL=C")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if err == syscall.ESRCH {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = 3 * time.Second
	cmd.Stdout = out
	// Keep pgBackRest diagnostics out of public errors: providers can echo auth
	// material. Its exit code, attempt identity and phase are safe to report.
	if err = cmd.Run(); err != nil {
		return fmt.Errorf("pgBackRest %s failed: %w", operation, err)
	}
	return nil
}

type limitedBuffer struct{ bytes.Buffer }

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.Len()+len(p) > 8<<20 {
		return 0, fmt.Errorf("pgBackRest metadata exceeds 8 MiB")
	}
	return b.Buffer.Write(p)
}
func (e Engine) output(ctx context.Context, args ...string) ([]byte, error) {
	var b limitedBuffer
	err := e.run(ctx, &b, args...)
	return b.Bytes(), err
}

func (e Engine) StanzaCreate(ctx context.Context) error {
	return e.run(ctx, io.Discard, "stanza-create")
}

type backupInfo struct {
	Name   string `json:"name"`
	Status struct {
		Code int `json:"code"`
	} `json:"status"`
	DB []struct {
		ID       int         `json:"id"`
		SystemID json.Number `json:"system-id"`
		Version  string      `json:"version"`
	} `json:"db"`
	Backups []struct {
		Label      string            `json:"label"`
		Type       string            `json:"type"`
		Error      bool              `json:"error"`
		Annotation map[string]string `json:"annotation"`
		Database   struct {
			ID      int `json:"id"`
			RepoKey int `json:"repo-key"`
		} `json:"database"`
		Archive struct {
			Start string `json:"start"`
			Stop  string `json:"stop"`
		} `json:"archive"`
		LSN struct {
			Start string `json:"start"`
			Stop  string `json:"stop"`
		} `json:"lsn"`
		Timestamp struct {
			Start int64 `json:"start"`
			Stop  int64 `json:"stop"`
		} `json:"timestamp"`
	} `json:"backup"`
}

func ParseInfo(data []byte, r Repository, requestUID, attemptID, set string) (pgv1.BackupArtifact, error) {
	var stanzas []backupInfo
	if err := json.Unmarshal(data, &stanzas); err != nil {
		return pgv1.BackupArtifact{}, fmt.Errorf("invalid pgBackRest metadata")
	}
	for _, s := range stanzas {
		if s.Name != Stanza || s.Status.Code != 0 {
			continue
		}
		for _, b := range s.Backups {
			if (set != "" && b.Label != set) || (set == "" && (b.Annotation["pgm-request"] != requestUID || b.Annotation["pgm-attempt"] != attemptID)) {
				continue
			}
			if b.Type != "full" || b.Error || b.Database.RepoKey != 1 || !walName.MatchString(b.Archive.Start) || !walName.MatchString(b.Archive.Stop) {
				return pgv1.BackupArtifact{}, fmt.Errorf("backup reports invalid metadata or checksum errors")
			}
			timeline, err := strconv.ParseInt(b.Archive.Stop[:8], 16, 64)
			if err != nil {
				return pgv1.BackupArtifact{}, err
			}
			a := pgv1.BackupArtifact{ID: b.Label, RepositoryUID: r.UID, RepositoryHash: r.Hash(), RepositoryPath: r.Path(), ClusterUID: r.ClusterUID, Timeline: timeline, StartLSN: b.LSN.Start, StopLSN: b.LSN.Stop, StartWAL: b.Archive.Start, StopWAL: b.Archive.Stop, StartedAt: metav1.NewTime(time.Unix(b.Timestamp.Start, 0).UTC()), CompletedAt: metav1.NewTime(time.Unix(b.Timestamp.Stop, 0).UTC())}
			for _, d := range s.DB {
				if d.ID == b.Database.ID {
					a.SystemIdentifier = d.SystemID.String()
					v, _ := strconv.Atoi(d.Version)
					a.PostgresVersion = int32(v)
				}
			}
			return a, nil
		}
	}
	return pgv1.BackupArtifact{}, fmt.Errorf("requested completed backup is not present in the repository")
}

func (e Engine) Verify(ctx context.Context, a pgv1.BackupArtifact) (pgv1.BackupArtifact, error) {
	if !backupID.MatchString(a.ID) {
		return a, fmt.Errorf("invalid backup set")
	}
	report, err := e.output(ctx, "--set="+a.ID, "--verbose", "--output=text", "verify")
	if err != nil {
		return a, err
	}
	// pgBackRest 2.60 reports integrity failures in the report even when the
	// process exits successfully. Never treat its exit status as verification.
	if err := ValidateVerification(report, a); err != nil {
		return a, err
	}
	hash := sha256.New()
	if err := e.run(ctx, hash, "repo-get", "backup/"+Stanza+"/"+a.ID+"/backup.manifest"); err != nil {
		return a, err
	}
	a.ManifestSHA256 = hex.EncodeToString(hash.Sum(nil))
	a.VerifiedAt = metav1.Now()
	return a, ValidateArtifact(a, e.Repository)
}

var archiveVerification = regexp.MustCompile(`^archiveId: 17-[0-9]+, total WAL checked: ([0-9]+), total valid WAL: ([0-9]+)$`)
var fileVerification = regexp.MustCompile(`^backup: ([0-9]{8}-[0-9]{6}F), status: valid, total files checked: ([0-9]+), total valid files: ([0-9]+)$`)

func walIndex(name string) (uint64, error) {
	if !walName.MatchString(name) {
		return 0, fmt.Errorf("invalid WAL segment name")
	}
	log, _ := strconv.ParseUint(name[8:16], 16, 32)
	segment, _ := strconv.ParseUint(name[16:], 16, 32)
	// Managed initdb uses PostgreSQL's default 16 MiB WAL segments.
	if segment > 255 {
		return 0, fmt.Errorf("unsupported WAL segment size")
	}
	return log*256 + segment, nil
}

func ValidateVerification(report []byte, a pgv1.BackupArtifact) error {
	failure := fmt.Errorf("pgBackRest verification did not prove valid backup files and the complete required WAL range")
	start, e1 := walIndex(a.StartWAL)
	stop, e2 := walIndex(a.StopWAL)
	if e1 != nil || e2 != nil || stop < start || a.StartWAL[:8] != a.StopWAL[:8] {
		return failure
	}
	lines := strings.Split(strings.TrimSpace(string(report)), "\n")
	if len(lines) < 4 || lines[0] != "stanza: "+Stanza || lines[1] != "status: ok" {
		return failure
	}
	archives, backups, counters := 0, 0, 0
	for _, raw := range lines[2:] {
		line := strings.TrimSpace(raw)
		switch {
		case archiveVerification.MatchString(line):
			m := archiveVerification.FindStringSubmatch(line)
			checked, err := strconv.ParseUint(m[1], 10, 64)
			if err != nil || checked != stop-start+1 || m[1] != m[2] {
				return failure
			}
			archives++
		case fileVerification.MatchString(line):
			m := fileVerification.FindStringSubmatch(line)
			checked, err := strconv.ParseUint(m[2], 10, 64)
			if err != nil || checked == 0 || m[1] != a.ID || m[2] != m[3] {
				return failure
			}
			backups++
		case line == "missing: 0, checksum invalid: 0, size invalid: 0, other: 0":
			counters++
		default:
			return failure
		}
	}
	if archives != 1 || backups != 1 || counters != 2 {
		return failure
	}
	return nil
}

func (e Engine) Backup(ctx context.Context, requestUID, attemptID, systemID string) (pgv1.BackupArtifact, error) {
	if !identity.MatchString(requestUID) || !identity.MatchString(attemptID) {
		return pgv1.BackupArtifact{}, fmt.Errorf("invalid backup request identity")
	}
	if err := e.run(ctx, io.Discard, "check"); err != nil {
		return pgv1.BackupArtifact{}, err
	}
	if err := e.run(ctx, io.Discard, "--type=full", "--annotation=pgm-request="+requestUID, "--annotation=pgm-attempt="+attemptID, "backup"); err != nil {
		return pgv1.BackupArtifact{}, err
	}
	data, err := e.output(ctx, "--output=json", "info")
	if err != nil {
		return pgv1.BackupArtifact{}, err
	}
	a, err := ParseInfo(data, e.Repository, requestUID, attemptID, "")
	if err != nil {
		return a, err
	}
	if a.SystemIdentifier != systemID {
		return a, fmt.Errorf("backup database identity differs from authority")
	}
	return e.Verify(ctx, a)
}

func (e Engine) Restore(ctx context.Context, r Restore, dir string) error {
	if err := ValidateTarget(r.Target, r.Artifact); err != nil {
		return err
	}
	data, err := e.output(ctx, "--output=json", "--set="+r.Artifact.ID, "info")
	if err != nil {
		return err
	}
	a, err := ParseInfo(data, e.Repository, "", "", r.Artifact.ID)
	if err != nil {
		return err
	}
	a, err = e.Verify(ctx, a)
	if err != nil {
		return err
	}
	if a.ManifestSHA256 != r.Artifact.ManifestSHA256 || a.SystemIdentifier != r.Artifact.SystemIdentifier || a.StopLSN != r.Artifact.StopLSN || a.StopWAL != r.Artifact.StopWAL {
		return fmt.Errorf("restore artifact changed since backup verification")
	}
	target, err := ResolveTarget(r.Target, a)
	if err != nil {
		return err
	}
	args := []string{"--pg1-path=" + dir, "--set=" + a.ID, "--type=" + strings.ToLower(target.Type), "--target=" + target.Value, "--target-timeline=" + strconv.FormatInt(target.Timeline, 10), "--target-action=promote", "--recovery-option=restore_command=/usr/local/bin/postgres-manager-instance archive-get %f %p"}
	if target.Inclusive != nil && !*target.Inclusive {
		args = append(args, "--target-exclusive")
	}
	return e.run(ctx, io.Discard, append(args, "restore")...)
}

// ArchiveCommand is invoked by PostgreSQL with fixed, operator-owned commands.
// A nonzero result is propagated to PostgreSQL, which retains/retries the WAL.
func ArchiveCommand(ctx context.Context, op string, args []string) error {
	c, err := LoadConfig()
	if err != nil {
		return err
	}
	if c == nil {
		return fmt.Errorf("archive configuration is missing")
	}
	e := Engine{Repository: c.Repository}
	switch op {
	case "archive-push":
		if len(args) != 1 {
			return fmt.Errorf("archive-push needs one WAL path")
		}
	case "archive-get":
		if len(args) != 2 || strings.ContainsAny(args[0], "/\\\x00") || strings.HasPrefix(args[0], "-") {
			return fmt.Errorf("archive-get needs a WAL name and destination")
		}
		if c.Restore == nil {
			return fmt.Errorf("restore source is missing")
		}
		e = Engine{Repository: c.Restore.Repository, Source: true}
	default:
		return fmt.Errorf("unsupported archive command")
	}
	p := args[len(args)-1]
	if !filepath.IsAbs(p) {
		p = filepath.Join(DataDir, p)
	}
	if !strings.HasPrefix(filepath.Clean(p), DataDir+"/pg_wal/") {
		return fmt.Errorf("archive path must be inside the assigned WAL directory")
	}
	return e.run(ctx, io.Discard, append([]string{op}, args...)...)
}
