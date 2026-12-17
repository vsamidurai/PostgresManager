package backup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pgv1 "github.com/vsamidurai/PostgresManager/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func testRepository() Repository {
	return Repository{Name: "repo", UID: "repository-uid", ClusterUID: "source-cluster", Spec: pgv1.PostgresBackupRepositorySpec{Engine: "PgBackRest", Type: "S3", EncryptionSecretRef: pgv1.SecretReference{Name: "cipher"}, S3: pgv1.S3RepositorySpec{Bucket: "backups", Endpoint: "s3.example.test", Region: "us-east-1", Port: 443, URIStyle: "path", Prefix: "backups", Authentication: "Secret", CredentialsSecretRef: &pgv1.SecretReference{Name: "credentials"}}}}
}

const infoFixture = `[{"name":"database","status":{"code":0},"db":[{"id":1,"system-id":7390000000000001234,"version":"17"}],"backup":[{"label":"20261111-220000F","type":"full","error":false,"annotation":{"pgm-request":"request","pgm-attempt":"attempt"},"database":{"id":1,"repo-key":1},"archive":{"start":"000000010000000000000001","stop":"000000010000000000000002"},"lsn":{"start":"0/1000028","stop":"0/2000050"},"timestamp":{"start":1794434400,"stop":1794434410}}]}]`

const verificationFixture = `stanza: database
status: ok
  archiveId: 17-1, total WAL checked: 2, total valid WAL: 2
    missing: 0, checksum invalid: 0, size invalid: 0, other: 0
  backup: 20261111-220000F, status: valid, total files checked: 100, total valid files: 100
    missing: 0, checksum invalid: 0, size invalid: 0, other: 0
`

func TestVerificationRequiresExplicitCompleteSuccess(t *testing.T) {
	a := testArtifact(t)
	if err := ValidateVerification([]byte(verificationFixture), a); err != nil {
		t.Fatal(err)
	}
	for name, report := range map[string]string{
		"empty":           "",
		"error":           strings.Replace(verificationFixture, "status: ok", "status: error", 1),
		"invalid file":    strings.Replace(verificationFixture, "status: valid", "status: invalid", 1),
		"missing WAL":     strings.ReplaceAll(verificationFixture, "WAL checked: 2, total valid WAL: 2", "WAL checked: 1, total valid WAL: 1"),
		"partial files":   strings.Replace(verificationFixture, "total valid files: 100", "total valid files: 99", 1),
		"wrong backup":    strings.Replace(verificationFixture, a.ID, "20261111-230000F", 1),
		"missing section": strings.Replace(verificationFixture, "archiveId: 17-1", "archiveId: none", 1),
	} {
		t.Run(name, func(t *testing.T) {
			if ValidateVerification([]byte(report), a) == nil {
				t.Fatal("unverified artifact accepted")
			}
		})
	}
}

func TestZeroExitCodeCannotHideCorruptBackup(t *testing.T) {
	e := testEngine(t)
	dir := t.TempDir()
	script := "#!/bin/sh\nprintf 'stanza: database\\nstatus: error\\n'\nexit 0\n"
	if err := os.WriteFile(filepath.Join(dir, "pgbackrest"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if _, err := e.Verify(t.Context(), testArtifact(t)); err == nil {
		t.Fatal("successful exit hid integrity failure")
	}
}

func testArtifact(t *testing.T) pgv1.BackupArtifact {
	t.Helper()
	a, err := ParseInfo([]byte(infoFixture), testRepository(), "request", "attempt", "")
	if err != nil {
		t.Fatal(err)
	}
	a.ManifestSHA256 = strings.Repeat("a", 64)
	a.VerifiedAt = metav1.Now()
	return a
}

func TestBackupMetadataIdentityAndChecksumFailures(t *testing.T) {
	a := testArtifact(t)
	if a.SystemIdentifier != "7390000000000001234" {
		t.Fatal("64-bit database identity lost precision")
	}
	if err := ValidateArtifact(a, testRepository()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, old, replacement string }{{"checksum", "\"error\":false", "\"error\":true"}, {"attempt", "\"pgm-attempt\":\"attempt\"", "\"pgm-attempt\":\"stale\""}, {"request", "\"pgm-request\":\"request\"", "\"pgm-request\":\"other\""}, {"repository", "\"repo-key\":1", "\"repo-key\":2"}, {"stanza", "\"database\",\"status\"", "\"foreign\",\"status\""}} {
		t.Run(tc.name, func(t *testing.T) {
			data := strings.Replace(infoFixture, tc.old, tc.replacement, 1)
			if _, err := ParseInfo([]byte(data), testRepository(), "request", "attempt", ""); err == nil {
				t.Fatal("invalid backup metadata accepted")
			}
		})
	}
	r := testRepository()
	r.UID = "replacement"
	if ValidateArtifact(a, r) == nil {
		t.Fatal("recreated repository adopted old artifact")
	}
	r = testRepository()
	r.ClusterUID = "clone"
	if r.Path() == testRepository().Path() || ValidateArtifact(a, r) == nil {
		t.Fatal("clone reused source archive identity")
	}
}

func TestRecoveryTargetsFailClosed(t *testing.T) {
	a := testArtifact(t)
	valid := []pgv1.RecoveryTarget{{Type: "BackupEnd"}, {Type: "LSN", Value: a.StopLSN, Timeline: 1}, {Type: "Time", Value: a.CompletedAt.Add(time.Second).Format(time.RFC3339Nano), Timeline: 1}}
	for _, target := range valid {
		if err := ValidateTarget(target, a); err != nil {
			t.Fatal(err)
		}
	}
	invalid := []pgv1.RecoveryTarget{{Type: "Latest"}, {Type: "LSN", Value: "0/1", Timeline: 1}, {Type: "LSN", Value: a.StopLSN, Timeline: 1, Inclusive: ptr.To(false)}, {Type: "Time", Value: "tomorrow", Timeline: 1}, {Type: "Time", Value: a.StartedAt.Format(time.RFC3339), Timeline: 1}, {Type: "LSN", Value: a.StopLSN}, {Type: "BackupEnd", Value: "0/1"}, {Type: "BackupEnd", Inclusive: ptr.To(false)}}
	for _, target := range invalid {
		if ValidateTarget(target, a) == nil {
			t.Fatalf("unsafe target accepted: %+v", target)
		}
	}
}

func TestRecoveryTimeUsesPostgresSyntaxAndPreservesInstant(t *testing.T) {
	a := testArtifact(t)
	target := pgv1.RecoveryTarget{Type: "Time", Value: "2026-11-12T04:30:00.123456+05:30", Timeline: 1}
	resolved, err := ResolveTarget(target, a)
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Value != "2026-11-11 23:00:00.123456+00:00" {
		t.Fatalf("incorrect PostgreSQL timestamp %q", resolved.Value)
	}
	target.Value = "2026-11-12T00:00:00.000000001Z"
	if _, err := ResolveTarget(target, a); err == nil {
		t.Fatal("sub-microsecond recovery target was silently rounded")
	}
	resolved, err = ResolveTarget(pgv1.RecoveryTarget{Type: "BackupEnd"}, a)
	if err != nil || resolved.Type != "LSN" || resolved.Value != a.StopLSN || resolved.Timeline != a.Timeline {
		t.Fatal("backup end did not resolve to the verified stop position")
	}
}

func TestArtifactRejectsMalformedIntegrityAndTimeline(t *testing.T) {
	for name, corrupt := range map[string]func(*pgv1.BackupArtifact){
		"nonhex manifest":   func(a *pgv1.BackupArtifact) { a.ManifestSHA256 = strings.Repeat("x", 64) },
		"invalid system ID": func(a *pgv1.BackupArtifact) { a.SystemIdentifier = "foreign" },
		"zero system ID":    func(a *pgv1.BackupArtifact) { a.SystemIdentifier = "0" },
		"mixed timeline":    func(a *pgv1.BackupArtifact) { a.StopWAL = "000000020000000000000002" },
		"reverse WAL":       func(a *pgv1.BackupArtifact) { a.StartWAL = "000000010000000000000003" },
	} {
		t.Run(name, func(t *testing.T) {
			a := testArtifact(t)
			corrupt(&a)
			if ValidateArtifact(a, testRepository()) == nil {
				t.Fatal("malformed artifact accepted")
			}
		})
	}
}

func testEngine(t *testing.T) Engine {
	t.Helper()
	root := t.TempDir()
	for file, value := range map[string]string{"encryption/passphrase": strings.Repeat("s", 32), "credentials/accessKeyID": "access", "credentials/secretAccessKey": "secret"} {
		p := filepath.Join(root, file)
		if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return Engine{Repository: testRepository(), secretDir: root}
}

func TestRepositoryConfigurationCannotInjectCommandsOrLeakCredentials(t *testing.T) {
	e := testEngine(t)
	config, env, err := e.configuration()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(config, strings.Repeat("s", 32)) || strings.Contains(config, "=secret") || len(env) != 3 {
		t.Fatal("credential material entered public configuration")
	}
	if !strings.Contains(config, "archive-async=n") || !strings.Contains(config, "expire-auto=n") || !strings.Contains(config, "repo1-storage-verify-tls=y") {
		t.Fatal("unsafe repository defaults")
	}
	for _, bad := range []string{"good\nrepo1-storage-verify-tls=n", "../../source", "with spaces", ";sh"} {
		e.Repository.Spec.S3.Prefix = bad
		if _, _, err := e.configuration(); err == nil {
			t.Fatal("configuration injection accepted")
		}
	}
}

func TestCancellationStopsDescendantBackupProcesses(t *testing.T) {
	e := testEngine(t)
	dir := t.TempDir()
	probe := filepath.Join(dir, "survived")
	script := "#!/bin/sh\n(sleep 1; echo survived > \"$BACKREST_PROBE\") &\nwait\n"
	if err := os.WriteFile(filepath.Join(dir, "pgbackrest"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("BACKREST_PROBE", probe)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := e.StanzaCreate(ctx); err == nil {
		t.Fatal("cancelled backup command succeeded")
	}
	time.Sleep(1200 * time.Millisecond)
	if _, err := os.Stat(probe); !os.IsNotExist(err) {
		t.Fatal("backup child process survived cancellation")
	}
}

func TestWebIdentityUsesProjectedTokenAndRegionalSTS(t *testing.T) {
	for _, partition := range []struct{ arn, region, host string }{
		{"arn:aws:iam::123456789012:role/backup", "eu-west-1", "sts.eu-west-1.amazonaws.com"},
		{"arn:aws-cn:iam::123456789012:role/backup", "cn-north-1", "sts.cn-north-1.amazonaws.com.cn"},
	} {
		e := testEngine(t)
		e.Repository.Spec.S3.Authentication = "WebIdentity"
		e.Repository.Spec.S3.CredentialsSecretRef = nil
		e.Repository.Spec.S3.RoleARN = partition.arn
		e.Repository.Spec.S3.Region = partition.region
		config, env, err := e.configuration()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(config, "repo1-s3-sts-host="+partition.host) || !strings.Contains(strings.Join(env, "\n"), "AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/postgres-backup/token") {
			t.Fatal("web identity did not bind the projected token and regional endpoint")
		}
	}
}
