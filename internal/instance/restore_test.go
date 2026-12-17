package instance

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/vsamidurai/PostgresManager/internal/backup"
	"github.com/vsamidurai/PostgresManager/internal/ha"
)

func TestInstalledRestoreCannotBeRebound(t *testing.T) {
	a, _, _ := managerFixture(t)
	a.cfg.Backup = &backup.Config{ClusterUID: a.cfg.ClusterUID}
	if err := os.MkdirAll(a.cfg.DataDir, 0700); err != nil {
		t.Fatal(err)
	}
	marker := a.restoreIdentity()
	marker.Recovered = true
	if err := writeRestoreMarker(a.cfg.DataDir, marker); err != nil {
		t.Fatal(err)
	}
	if got, err := a.readRestoreMarker(); err != nil || !got.Recovered {
		t.Fatalf("durable completion lost: %+v %v", got, err)
	}
	for _, field := range []string{"pvc", "cluster", "control", "configuration"} {
		bad := marker
		switch field {
		case "pvc":
			bad.PVCUID = "other"
		case "cluster":
			bad.ClusterUID = "other"
		case "control":
			bad.ControlUID = "other"
		case "configuration":
			bad.ConfigHash = "other"
		}
		if err := writeRestoreMarker(a.cfg.DataDir, bad); err != nil {
			t.Fatal(err)
		}
		if _, err := a.readRestoreMarker(); err == nil {
			t.Fatalf("restore adopted changed %s", field)
		}
	}
}

func TestRepositoryWorkStopsWhenBootstrapAuthorityChanges(t *testing.T) {
	a, s, cm := managerFixture(t)
	s.Phase = ha.Stopping
	s.Operation = "delete"
	data, _ := json.Marshal(s)
	cm.Data["state.json"] = string(data)
	if err := a.api.Update(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	err := a.guardedRestore(ctx, s, func(ctx context.Context) error { <-ctx.Done(); close(stopped); return ctx.Err() })
	if err == nil {
		t.Fatal("authority loss accepted")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("restore worker continued after authority changed")
	}
}
