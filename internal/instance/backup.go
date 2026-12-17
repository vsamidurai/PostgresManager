package instance

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/vsamidurai/PostgresManager/internal/backup"
	"github.com/vsamidurai/PostgresManager/internal/ha"
)

type backupTask struct {
	mu         sync.Mutex
	key        string
	term       int64
	cancel     context.CancelFunc
	done       chan struct{}
	result     *backup.Result
	setupTerm  int64
	setupError string
	lastSetup  time.Time
}

func (a *Manager) cancelBackup() {
	a.backup.mu.Lock()
	defer a.backup.mu.Unlock()
	if a.backup.cancel != nil {
		a.backup.cancel()
	}
}

func (a *Manager) stopBackup() error {
	a.backup.mu.Lock()
	if a.backup.cancel != nil {
		a.backup.cancel()
	}
	done := a.backup.done
	a.backup.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			return fmt.Errorf("backup subprocess shutdown is not confirmed")
		}
	}
	return nil
}

func (a *Manager) cancelInvalidBackup(s ha.State) {
	a.backup.mu.Lock()
	defer a.backup.mu.Unlock()
	if a.backup.cancel == nil {
		return
	}
	valid := a.cfg.Backup != nil && s.Primary == a.cfg.Instance && s.Phase == ha.Running && s.Term == a.backup.term && a.revoked.Load() < s.Term
	if a.backup.key != "setup" {
		valid = valid && s.Backup != nil && s.Backup.AttemptID == a.backup.key && s.Backup.Term == s.Term && time.Now().Before(s.Backup.Deadline)
	}
	if !valid {
		a.backup.cancel()
	}
}

func (a *Manager) backupObservation(ctx context.Context, s ha.State, o *ha.Observation) error {
	if a.cfg.Backup == nil || o.Role != ha.Primary || s.Phase != ha.Running {
		return nil
	}
	a.backup.mu.Lock()
	defer a.backup.mu.Unlock()
	busy := false
	if a.backup.done != nil {
		select {
		case <-a.backup.done:
		default:
			busy = true
		}
	}
	engine := backup.Engine{Repository: a.cfg.Backup.Repository}
	if a.backup.setupTerm != s.Term {
		o.ArchiveStatus = "Pending"
		if a.backup.setupError != "" {
			o.ArchiveStatus = "Failed"
			o.Message = a.backup.setupError
		}
		if !busy && time.Since(a.backup.lastSetup) > 10*time.Second {
			worker, cancel := context.WithTimeout(ctx, 2*time.Minute)
			a.backup.cancel = cancel
			a.backup.key = "setup"
			a.backup.term = s.Term
			a.backup.done = make(chan struct{})
			done := a.backup.done
			a.backup.lastSetup = time.Now()
			go func() {
				err := engine.StanzaCreate(worker)
				cancel()
				a.backup.mu.Lock()
				defer a.backup.mu.Unlock()
				if err == nil {
					a.backup.setupTerm = s.Term
					a.backup.setupError = ""
				} else {
					a.backup.setupError = err.Error()
				}
				close(done)
			}()
		}
		return nil
	}
	value, err := query(ctx, "SELECT COALESCE(last_archived_wal,''), CASE WHEN last_failed_time IS NOT NULL AND (last_archived_time IS NULL OR last_failed_time > last_archived_time) THEN 'failed' ELSE 'ok' END FROM pg_stat_archiver")
	if err != nil {
		return err
	}
	parts := strings.Split(value, "|")
	o.ArchiveStatus = "Pending"
	if len(parts) == 2 {
		o.LastArchivedWAL = parts[0]
		if parts[0] != "" {
			o.ArchiveStatus = "Ready"
		}
		if parts[1] == "failed" {
			o.ArchiveStatus = "Failed"
		}
	}
	request := s.Backup
	if request == nil || request.Term != s.Term || !time.Now().Before(request.Deadline) {
		return nil
	}
	if a.backup.result != nil && a.backup.result.AttemptID == request.AttemptID {
		o.Backup = a.backup.result
		return nil
	}
	if busy {
		return nil
	}
	worker, cancel := context.WithDeadline(ctx, request.Deadline)
	a.backup.cancel = cancel
	a.backup.key = request.AttemptID
	a.backup.term = s.Term
	a.backup.done = make(chan struct{})
	done := a.backup.done
	copyRequest := *request
	go func() {
		artifact, err := engine.Backup(worker, copyRequest.UID, copyRequest.AttemptID, s.SystemID)
		cancel()
		result := &backup.Result{RequestUID: copyRequest.UID, AttemptID: copyRequest.AttemptID}
		if err != nil {
			result.Error = err.Error()
		} else {
			result.Artifact = &artifact
		}
		a.backup.mu.Lock()
		defer a.backup.mu.Unlock()
		a.backup.result = result
		close(done)
	}()
	return nil
}
