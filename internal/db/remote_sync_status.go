package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	remoteSyncOKPrefix      = "remote_sync_ok:"
	remoteSyncSkippedPrefix = "remote_sync_skipped:"
	remoteSyncErrorPrefix   = "remote_sync_error:"
)

// RemoteSyncStatus records the last successful pass and the latest failure.
type RemoteSyncStatus struct {
	LastSync  string
	LastError string
	Skipped   *RemoteSkippedFiles
}

type RemoteSkippedFiles struct {
	Count int      `json:"count" doc:"Number of skipped files"`
	Paths []string `json:"paths" doc:"Paths of skipped files"`
}

type storedRemoteSkippedFiles struct {
	Version int `json:"version"`
	RemoteSkippedFiles
}

// RecordRemoteSyncOutcome retains the last success when a pass fails.
func (db *DB) RecordRemoteSyncOutcome(ctx context.Context, host string, at time.Time, summary string, skipped *RemoteSkippedFiles) error {
	if err := db.requireWritable(); err != nil {
		return err
	}
	okKey := remoteSyncOKPrefix + host
	errorKey := remoteSyncErrorPrefix + host
	skippedKey := remoteSyncSkippedPrefix + host
	return db.Update(ctx, func(tx *sql.Tx) error {
		key, value := errorKey, summary
		if summary != "" {
			if _, err := tx.ExecContext(ctx, `DELETE FROM archive_metadata WHERE key = ?`, skippedKey); err != nil {
				return err
			}
		}
		if summary == "" {
			key, value = okKey, at.UTC().Format(time.RFC3339)
			if skipped == nil || skipped.Count == 0 {
				if _, err := tx.ExecContext(ctx, `DELETE FROM archive_metadata WHERE key = ?`, skippedKey); err != nil {
					return err
				}
			} else {
				data, err := json.Marshal(storedRemoteSkippedFiles{Version: 1, RemoteSkippedFiles: *skipped})
				if err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO archive_metadata (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')`, skippedKey, string(data)); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM archive_metadata WHERE key = ?`, errorKey); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO archive_metadata (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')`, key, value)
		if err != nil {
			return fmt.Errorf("recording remote sync status: %w", err)
		}
		return nil
	})
}

// RemoteSyncStatuses returns all recorded remote host states.
func (db *DB) RemoteSyncStatuses(ctx context.Context) (map[string]RemoteSyncStatus, error) {
	statuses := make(map[string]RemoteSyncStatus)
	rows, err := db.getReader().QueryContext(ctx, `SELECT key, value FROM archive_metadata WHERE key GLOB 'remote_sync_ok:*' OR key GLOB 'remote_sync_error:*' OR key GLOB 'remote_sync_skipped:*'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		prefix := remoteSyncErrorPrefix
		if strings.HasPrefix(key, remoteSyncOKPrefix) {
			prefix = remoteSyncOKPrefix
		} else if strings.HasPrefix(key, remoteSyncSkippedPrefix) {
			prefix = remoteSyncSkippedPrefix
		}
		host := strings.TrimPrefix(key, prefix)
		status := statuses[host]
		if prefix == remoteSyncOKPrefix {
			status.LastSync = value
		} else if prefix == remoteSyncSkippedPrefix {
			var skipped storedRemoteSkippedFiles
			if err := json.Unmarshal([]byte(value), &skipped); err != nil {
				return nil, fmt.Errorf("decoding remote skipped files for %s: %w", host, err)
			}
			if skipped.Version != 1 {
				return nil, fmt.Errorf("unsupported remote skipped files version %d for %s", skipped.Version, host)
			}
			status.Skipped = &skipped.RemoteSkippedFiles
		} else {
			status.LastError = value
		}
		statuses[host] = status
	}
	return statuses, rows.Err()
}
