package instance

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/vsamidurai/PostgresManager/internal/backup"
	"github.com/vsamidurai/PostgresManager/internal/ha"
)

type restoreMarker struct {
	ClusterUID string `json:"clusterUID"`
	ControlUID string `json:"controlUID"`
	Instance   string `json:"instance"`
	PVCUID     string `json:"pvcUID"`
	ConfigHash string `json:"configHash"`
	Recovered  bool   `json:"recovered"`
}

func (a *Manager) restoreIdentity() restoreMarker {
	return restoreMarker{ClusterUID: a.cfg.ClusterUID, ControlUID: a.cfg.ControlUID, Instance: a.cfg.Instance, PVCUID: a.cfg.PVCUID, ConfigHash: backup.Digest(a.cfg.Backup)}
}

func writeRestoreMarker(dir string, m restoreMarker) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return ha.AtomicWrite(filepath.Join(dir, ".pgm-restored.json"), data, 0600)
}

func (a *Manager) readRestoreMarker() (restoreMarker, error) {
	data, err := os.ReadFile(filepath.Join(a.cfg.DataDir, ".pgm-restored.json"))
	if err != nil {
		return restoreMarker{}, err
	}
	var marker restoreMarker
	if err = json.Unmarshal(data, &marker); err != nil {
		return marker, err
	}
	expected := a.restoreIdentity()
	expected.Recovered = marker.Recovered
	if marker != expected {
		return marker, fmt.Errorf("installed restore belongs to another assignment or recovery target")
	}
	return marker, nil
}

func (a *Manager) bootstrapAuthority(ctx context.Context, s ha.State) error {
	fresh, err := a.readState(ctx)
	if err != nil {
		return err
	}
	if fresh.Primary != a.cfg.Instance || fresh.Term != s.Term || fresh.Phase != ha.Running || fresh.SystemID != "" {
		return fmt.Errorf("restore bootstrap authority changed")
	}
	return a.current(fresh)
}

// Keep observing authority during slow repository IO. The worker touches only
// unpublished scratch data, never the volume journal or running PostgreSQL.
func (a *Manager) guardedRestore(ctx context.Context, s ha.State, work func(context.Context) error) error {
	worker, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- work(worker) }()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			if err != nil {
				return err
			}
			return a.bootstrapAuthority(ctx, s)
		case <-ticker.C:
			if err := a.bootstrapAuthority(ctx, s); err != nil {
				cancel()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					return fmt.Errorf("restore worker shutdown is not confirmed")
				}
				return err
			}
		case <-ctx.Done():
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				return fmt.Errorf("restore worker shutdown is not confirmed")
			}
			return ctx.Err()
		}
	}
}

func restoreRecoveryConfiguration(r backup.Restore) ([]byte, error) {
	t, err := backup.ResolveTarget(r.Target, r.Artifact)
	if err != nil {
		return nil, err
	}
	values := map[string]string{"restore_command": "/usr/local/bin/postgres-manager-instance archive-get %f %p", "recovery_target_action": "promote", "recovery_target_timeline": strconv.FormatInt(t.Timeline, 10), "recovery_target_inclusive": "on", "recovery_target_" + strings.ToLower(t.Type): t.Value}
	if t.Inclusive != nil && !*t.Inclusive {
		values["recovery_target_inclusive"] = "off"
	}
	var keys []string
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var config strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&config, "%s = %s\n", k, sqlQuote(values[k]))
	}
	return []byte(config.String()), nil
}

func (a *Manager) restore(ctx context.Context, s ha.State) error {
	if a.cfg.Backup == nil || a.cfg.Backup.Restore == nil || s.Term != 1 || s.Primary != a.cfg.Instance || s.SystemID != "" {
		return fmt.Errorf("restore requires an uninitialized, newly assigned primary")
	}
	if a.j.RestoreStartedAt.IsZero() {
		a.j.RestoreStartedAt = time.Now()
		if err := a.save(); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithDeadline(ctx, a.j.RestoreStartedAt.Add(time.Duration(a.cfg.RestoreTimeoutSeconds)*time.Second))
	defer cancel()
	defer a.pg.stop()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("restore deadline exceeded; installed data retained")
	}
	o := a.observation(s)
	o.Role = "Restoring"
	if a.lastPublished.Role == "Restoring" {
		o.Message = a.lastPublished.Message
	}
	if err := a.publish(ctx, o); err != nil {
		return err
	}
	source := a.cfg.Backup.Restore
	if _, err := os.Stat(a.cfg.DataDir); os.IsNotExist(err) {
		staging := filepath.Join(a.root, "restore-in-progress")
		// This scratch directory has never served PostgreSQL. Installed/restored
		// data is never removed automatically, even when recovery fails.
		if err := os.RemoveAll(staging); err != nil {
			return err
		}
		engine := backup.Engine{Repository: source.Repository, Source: true}
		if err := a.guardedRestore(ctx, s, func(worker context.Context) error { return engine.Restore(worker, *source, staging) }); err != nil {
			return err
		}
		info, err := controlData(ctx, staging)
		if err != nil {
			return err
		}
		if info["Database system identifier"] != source.Artifact.SystemIdentifier || info["Data page checksum version"] != "1" {
			return fmt.Errorf("restored data identity or checksum configuration is invalid")
		}
		// Discard source ALTER SYSTEM settings and streaming credentials. Only
		// validated target recovery options may override the target config.
		recoveryConfig, err := restoreRecoveryConfiguration(*source)
		if err != nil {
			return err
		}
		if err := ha.AtomicWrite(filepath.Join(staging, "postgresql.auto.conf"), recoveryConfig, 0600); err != nil {
			return err
		}
		if err := writeRestoreMarker(staging, a.restoreIdentity()); err != nil {
			return err
		}
		if err := os.Rename(staging, a.cfg.DataDir); err != nil {
			return err
		}
		dir, err := os.Open(a.root)
		if err != nil {
			return err
		}
		err = dir.Sync()
		_ = dir.Close()
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	marker, err := a.readRestoreMarker()
	if err != nil {
		return err
	}
	info, err := controlData(ctx, a.cfg.DataDir)
	if err != nil {
		return err
	}
	if info["Database system identifier"] != source.Artifact.SystemIdentifier {
		return fmt.Errorf("installed restore database identity changed")
	}
	if !marker.Recovered {
		if err := a.bootstrapAuthority(ctx, s); err != nil {
			return err
		}
		if err := a.config(s, true); err != nil {
			return err
		}
		if err := a.pg.start(func() error { return a.current(s) }); err != nil {
			return err
		}
		for {
			if err := a.bootstrapAuthority(ctx, s); err != nil {
				return err
			}
			if !a.pg.running() {
				return fmt.Errorf("recovery stopped before the requested target; restore remains blocked")
			}
			value, err := query(ctx, "SELECT NOT pg_is_in_recovery()")
			if err == nil && value == "t" {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2 * time.Second):
			}
		}
		// TCP stays disabled throughout recovery and credential replacement.
		if err := a.restoreCredentials(ctx); err != nil {
			return err
		}
		if _, err := query(ctx, "CHECKPOINT"); err != nil {
			return err
		}
		if err := a.pg.stop(); err != nil {
			return err
		}
		marker.Recovered = true
		if err := writeRestoreMarker(a.cfg.DataDir, marker); err != nil {
			return err
		}
	}
	if err := ha.AtomicWrite(filepath.Join(a.cfg.DataDir, "postgresql.auto.conf"), nil, 0600); err != nil {
		return err
	}
	info, err = controlData(ctx, a.cfg.DataDir)
	if err != nil {
		return err
	}
	if info["Database cluster state"] != "shut down" {
		return fmt.Errorf("restore did not finish recovery and shut down cleanly")
	}
	timeline, err := strconv.ParseInt(info["Latest checkpoint's TimeLineID"], 10, 64)
	if err != nil || timeline <= source.Artifact.Timeline {
		return fmt.Errorf("restore has not established a new timeline")
	}
	if err := a.bootstrapAuthority(ctx, s); err != nil {
		return err
	}
	a.j.SystemID = source.Artifact.SystemIdentifier
	a.j.Timeline = timeline
	a.j.Initialized = true
	return a.save()
}

func (a *Manager) restoreCredentials(ctx context.Context) error {
	superuser, err := os.ReadFile("/etc/postgres-bootstrap/password")
	if err != nil {
		return err
	}
	replication, err := os.ReadFile("/etc/postgres-replication/password")
	if err != nil {
		return err
	}
	sql := "SET standard_conforming_strings=on; ALTER ROLE postgres PASSWORD " + sqlQuote(strings.TrimSuffix(string(superuser), "\n")) + "; DO $pgm$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='pgm_replicator') THEN CREATE ROLE pgm_replicator WITH REPLICATION LOGIN; END IF; END $pgm$; ALTER ROLE pgm_replicator PASSWORD " + sqlQuote(strings.TrimSuffix(string(replication), "\n")) + ";"
	_, err = query(ctx, sql)
	return err
}
