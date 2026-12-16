package remotesync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	syncpkg "go.kenn.io/agentsview/internal/sync"
	"go.kenn.io/agentsview/internal/testjsonl"
)

// dirSource serves one remote directory tree in-process with the same
// package functions the remote side uses.
type dirSource struct {
	// ignoreAppends serves like a server that predates DeltaAppends.
	ignoreAppends bool

	targets  TargetSet
	encoding ArchiveEncoding
}

func (s dirSource) Targets(context.Context) (TargetSet, error) { return s.targets, nil }

func (s dirSource) Manifest(
	ctx context.Context, targets TargetSet, visit func(ManifestEntry) error,
) (bool, error) {
	manifest, err := BuildManifest(ctx, targets)
	if err != nil {
		return false, err
	}
	for _, entry := range manifest.Files {
		if err := visit(entry); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s dirSource) Archive(ctx context.Context, request ArchiveRequest) (*ArchiveStream, error) {
	var buf bytes.Buffer
	var out io.Writer = &buf
	var zw *zstd.Encoder
	if s.encoding == ArchiveEncodingZstd {
		var err error
		zw, err = NewZstdWriter(&buf, zstd.SpeedDefault)
		if err != nil {
			return nil, err
		}
		out = zw
	}
	var err error
	if request.DeltaFiles != nil {
		appends := appendBasesByPath(request.DeltaAppends)
		if s.ignoreAppends {
			appends = nil
		}
		err = writeArchiveFiles(ctx, out, s.targets, request.DeltaFiles, appends)
	} else {
		err = WriteArchive(ctx, out, request.TargetSet)
	}
	if err != nil {
		return nil, err
	}
	if zw != nil {
		if err := zw.Close(); err != nil {
			return nil, err
		}
	}
	return &ArchiveStream{Body: io.NopCloser(&buf), Encoding: s.encoding}, nil
}

func TestRemoteSyncImportsThroughNonHTTPSource(t *testing.T) {
	for _, encoding := range []ArchiveEncoding{ArchiveEncodingNone, ArchiveEncodingZstd} {
		t.Run(string(encoding)+"encoding", func(t *testing.T) {
			remoteDir := filepath.Join(t.TempDir(), "claude-projects")
			sessionPath := filepath.Join(remoteDir, "project-a", "session.jsonl")
			require.NoError(t, os.MkdirAll(filepath.Dir(sessionPath), 0o755))
			require.NoError(t, os.WriteFile(sessionPath, []byte(
				testjsonl.NewSessionBuilder().
					AddClaudeUser("2024-01-01T00:00:00Z", "through a source").
					String(),
			), 0o644))
			database, err := db.Open(t.Context(), filepath.Join(t.TempDir(), "test.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, database.Close()) })

			stats, err := RemoteSync{
				Host:    "devbox",
				DataDir: t.TempDir(),
				DB:      database,
				Source: dirSource{
					targets: TargetSet{Dirs: map[parser.AgentType][]string{
						parser.AgentClaude: {remoteDir},
					}},
					encoding: encoding,
				},
			}.Run(t.Context())

			require.NoError(t, err)
			assert.Equal(t, 1, stats.SessionsSynced)
		})
	}
}

type unreadableManifestSource struct {
	dirSource
	unreadable string
}

func (s unreadableManifestSource) Manifest(ctx context.Context, targets TargetSet, visit func(ManifestEntry) error) (bool, error) {
	return s.dirSource.Manifest(ctx, targets, func(entry ManifestEntry) error {
		if entry.Path == s.unreadable {
			entry = ManifestEntry{Path: entry.Path, Unreadable: true}
		}
		return visit(entry)
	})
}

func TestRemoteManifestUnreadableStatus(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	require.NoError(t, os.MkdirAll(project, 0o755))
	good := filepath.Join(project, "good.jsonl")
	bad := filepath.Join(project, "bad.jsonl")
	content := []byte(testjsonl.NewSessionBuilder().AddClaudeUser("2024-01-01T00:00:00Z", "hello").String())
	require.NoError(t, os.WriteFile(good, content, 0o644))
	require.NoError(t, os.WriteFile(bad, content, 0o644))
	database, err := db.Open(t.Context(), filepath.Join(t.TempDir(), "test.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	source := unreadableManifestSource{dirSource: dirSource{targets: TargetSet{Dirs: map[parser.AgentType][]string{parser.AgentClaude: {root}}}}, unreadable: bad}
	hs := RemoteSync{Host: "devbox", DataDir: t.TempDir(), DB: database, Source: source}
	stats, err := hs.Run(t.Context())
	require.NoError(t, err)
	assert.Equal(t, SkippedFiles{Count: 1, Paths: []string{bad}}, stats.SkippedFiles)
	statuses, err := database.RemoteSyncStatuses(t.Context())
	require.NoError(t, err)
	assert.Equal(t, &db.RemoteSkippedFiles{Count: 1, Paths: []string{bad}}, statuses["devbox"].Skipped)
	stats, err = hs.Run(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, stats.SkippedFiles.Count)
	prepared, err := hs.Prepare(t.Context())
	require.NoError(t, err)
	_, err = prepared.RebuildContributor(t.Context())
	assert.ErrorContains(t, err, "unreadable source files")
	require.NoError(t, prepared.Close())
	require.NoError(t, os.Remove(good))
	_, err = hs.Run(t.Context())
	assert.ErrorContains(t, err, "no readable source files")
	statuses, err = database.RemoteSyncStatuses(t.Context())
	require.NoError(t, err)
	assert.NotEmpty(t, statuses["devbox"].LastError)
	hs.Source = source.dirSource
	stats, err = hs.Run(t.Context())
	require.NoError(t, err)
	assert.Zero(t, stats.SkippedFiles.Count)
}

func TestRemoteUnreadableSessionWithReadableMetadata(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	require.NoError(t, os.MkdirAll(project, 0o755))
	bad := filepath.Join(project, "bad.jsonl")
	good := filepath.Join(project, "good.jsonl")
	content := []byte(testjsonl.NewSessionBuilder().AddClaudeUser("2024-01-01T00:00:00Z", "hello").String())
	require.NoError(t, os.WriteFile(bad, content, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(root, "settings.json"), []byte(`{}`), 0o644))
	database, err := db.Open(t.Context(), filepath.Join(t.TempDir(), "test.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	source := unreadableManifestSource{dirSource: dirSource{targets: TargetSet{Dirs: map[parser.AgentType][]string{parser.AgentClaude: {root}}}}, unreadable: bad}
	hs := RemoteSync{Host: "devbox", DataDir: t.TempDir(), DB: database, Source: source.dirSource}
	_, err = hs.Run(t.Context())
	require.NoError(t, err)
	hs.Source = source
	_, err = hs.Run(t.Context())
	assert.ErrorContains(t, err, "no readable source files")
	require.NoError(t, os.WriteFile(good, content, 0o644))
	for range 2 {
		stats, runErr := hs.Run(t.Context())
		require.NoError(t, runErr)
		assert.Equal(t, 1, stats.SkippedFiles.Count)
	}
	require.NoError(t, os.Remove(good))
	_, err = hs.Run(t.Context())
	assert.ErrorContains(t, err, "no readable source files")
}

func TestRemoteManifestAndImporterCountUnreadableOnce(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	require.NoError(t, os.MkdirAll(project, 0o755))
	good := filepath.Join(project, "good.jsonl")
	bad := filepath.Join(project, "bad.jsonl")
	other := filepath.Join(project, "other.jsonl")
	content := []byte(testjsonl.NewSessionBuilder().AddClaudeUser("2024-01-01T00:00:00Z", "hello").String())
	require.NoError(t, os.WriteFile(good, content, 0o644))
	require.NoError(t, os.WriteFile(bad, content, 0o644))
	require.NoError(t, os.WriteFile(other, content, 0o644))
	database, err := db.Open(t.Context(), filepath.Join(t.TempDir(), "test.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	source := unreadableManifestSource{dirSource: dirSource{targets: TargetSet{Dirs: map[parser.AgentType][]string{parser.AgentClaude: {root}}}}, unreadable: bad}
	hs := RemoteSync{Host: "devbox", DataDir: t.TempDir(), DB: database, Source: source.dirSource, Full: true}
	_, err = hs.Run(t.Context())
	require.NoError(t, err)
	for _, path := range []string{bad, other} {
		mirrored, mapErr := safeRemappedRemotePath(MirrorDir(hs.DataDir, hs.Host), path)
		require.NoError(t, mapErr)
		require.NoError(t, os.Chmod(mirrored, 0))
		t.Cleanup(func() { _ = os.Chmod(mirrored, 0o600) })
		if f, openErr := os.Open(mirrored); openErr == nil {
			_ = f.Close()
			t.Skip("file permissions are not enforced")
		}
	}
	hs.Source = source
	stats, err := hs.Run(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, stats.Failed)
	assert.Equal(t, 2, stats.SkippedFiles.Count)
	assert.ElementsMatch(t, []string{bad, other}, stats.SkippedFiles.Paths)
}

func TestUnreadablePathsDeduplicatePastSampleLimit(t *testing.T) {
	var prepared PreparedRemote
	for i := range 300 {
		prepared.addUnreadable(fmt.Sprintf("/sessions/%03d.jsonl", i))
	}
	prepared.addUnreadable("/sessions/299.jsonl")
	prepared.addUnreadable("/sessions/300.jsonl")
	assert.Equal(t, 301, prepared.unreadable.Count)
	assert.Len(t, prepared.unreadable.Paths, 256)
}

// paddedSource lists the remote's files plus enough made-up new files that
// the fetch list passes its memory limit and the journal's entry limit. It
// records the paths of every delta archive request and can refuse them.
type paddedSource struct {
	dirSource
	padDir      string
	deltaStatus int
	failBatch   int
	deltas      *[]int
}

func (s paddedSource) Manifest(
	ctx context.Context, targets TargetSet, visit func(ManifestEntry) error,
) (bool, error) {
	manifest, err := BuildManifest(ctx, targets)
	if err != nil {
		return false, err
	}
	// Short enough for any filesystem, and enough of them to need two
	// batches.
	for size, i := 0, 0; size <= mirrorBatchBytes; i++ {
		path := filepath.Join(
			s.padDir, fmt.Sprintf("%03d", i/1000),
			fmt.Sprintf("%08d-", i)+strings.Repeat("a", 200),
		)
		size += len(path)
		manifest.Files = append(manifest.Files, ManifestEntry{
			Path: path, Size: 1, MtimeNS: 1,
		})
	}
	sortManifestByMirrorPath(manifest.Files)
	for _, entry := range manifest.Files {
		if err := visit(entry); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s paddedSource) Archive(ctx context.Context, request ArchiveRequest) (*ArchiveStream, error) {
	if request.DeltaFiles != nil {
		size := 0
		for _, path := range request.DeltaFiles {
			size += len(path)
		}
		*s.deltas = append(*s.deltas, size)
		if s.deltaStatus != 0 && len(*s.deltas) == s.failBatch {
			return nil, &StatusError{Code: s.deltaStatus, Status: fmt.Sprintf("%d %s", s.deltaStatus, http.StatusText(s.deltaStatus))}
		}
	}
	return s.dirSource.Archive(ctx, request)
}

func TestRemoteSyncAppliesAChangeTooLargeToHoldInMemory(t *testing.T) {
	tests := []struct {
		name        string
		deltaStatus int
		failBatch   int
		wantDeltas  int
		wantErr     bool
	}{
		{"in delta batches", 0, 0, 2, false},
		{"from the full archive after a refused delta", 400, 1, 1, false},
		{"server error in second batch", 500, 2, 2, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			remoteDir := filepath.Join(t.TempDir(), "claude-projects")
			writeSession := func(project, message string) {
				path := filepath.Join(remoteDir, project, project+".jsonl")
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
				require.NoError(t, os.WriteFile(path, []byte(
					testjsonl.NewSessionBuilder().
						AddClaudeUser("2024-01-01T00:00:00Z", message).
						String(),
				), 0o644))
			}
			writeSession("project-a", "first session")
			database, err := db.Open(t.Context(), filepath.Join(t.TempDir(), "test.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, database.Close()) })
			dataDir := t.TempDir()
			source := dirSource{targets: TargetSet{Dirs: map[parser.AgentType][]string{
				parser.AgentClaude: {remoteDir},
			}}}
			_, err = RemoteSync{Host: "devbox", DataDir: dataDir, DB: database, Source: source}.Run(t.Context())
			require.NoError(t, err)
			mirrorRoot := MirrorDir(dataDir, "devbox")
			stale := writeMirrorFile(t, mirrorRoot,
				filepath.Join(remoteDir, "gone", "session.jsonl"), "old",
				time.Date(2026, 7, 8, 10, 0, 0, 0, time.UTC))
			writeSession("project-b", "second session")
			// The manifest lists this padding file as changed, but the remote
			// has no such file, as if it vanished after the manifest.
			padDir := filepath.Join(remoteDir, "padding")
			vanished := writeMirrorFile(t, mirrorRoot,
				filepath.Join(padDir, "000", "00000000-"+strings.Repeat("a", 200)), "old",
				time.Date(2026, 7, 8, 10, 0, 0, 0, time.UTC))
			var deltas []int
			var progress []syncpkg.Progress

			stats, err := RemoteSync{
				Host: "devbox", DataDir: dataDir, DB: database,
				Source: paddedSource{
					dirSource: source, padDir: padDir,
					deltaStatus: tt.deltaStatus, failBatch: tt.failBatch, deltas: &deltas,
				},
				Progress: func(p syncpkg.Progress) { progress = append(progress, p) },
			}.Run(t.Context())

			if tt.wantErr {
				require.Error(t, err)
				assert.Len(t, deltas, tt.wantDeltas)
				_, err = RemoteSync{
					Host: "devbox", DataDir: dataDir, DB: database,
					Source: paddedSource{dirSource: source, padDir: padDir, deltas: &deltas},
				}.Run(t.Context())
				require.NoError(t, err)
				sessions, err := database.ListSessions(t.Context(), db.SessionFilter{})
				require.NoError(t, err)
				assert.Len(t, sessions.Sessions, 2)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, FullImportJournalOverflow, stats.FullReason)
			assert.Len(t, deltas, tt.wantDeltas)
			for _, size := range deltas {
				assert.LessOrEqual(t, size, mirrorBatchBytes)
			}
			details := uniqueProgressDetails(progress)
			assert.Contains(t, details, "Planning import from devbox: every session will be re-read")
			batch := regexp.MustCompile(
				`^Downloading batch (\d) \((\d+) of (\d+) changed files\) from devbox$`,
			)
			var batches []string
			for _, detail := range details {
				if m := batch.FindStringSubmatch(detail); m != nil {
					batches = append(batches, m[1])
					if m[1] == "2" {
						assert.Equal(t, m[3], m[2], "the last batch completes the change")
					}
				}
			}
			fallback := "devbox refused a partial download; downloading the full session archive instead"
			if tt.deltaStatus != 0 {
				// The first batch is refused before any of it downloads.
				assert.Empty(t, batches)
				assert.Contains(t, details, fallback)
			} else {
				assert.Equal(t, []string{"1", "2"}, batches)
				assert.NotContains(t, details, fallback)
			}
			assert.NoFileExists(t, stale)
			assert.FileExists(t, vanished)
			added, err := safeRemappedRemotePath(mirrorRoot, filepath.Join(remoteDir, "project-b", "project-b.jsonl"))
			require.NoError(t, err)
			assert.FileExists(t, added)
			sessions, err := database.ListSessions(t.Context(), db.SessionFilter{})
			require.NoError(t, err)
			assert.Len(t, sessions.Sessions, 2)
			// The delta lists' temporary files are gone.
			entries, err := os.ReadDir(filepath.Dir(mirrorRoot))
			require.NoError(t, err)
			for _, entry := range entries {
				assert.NotContains(t, entry.Name(), "-fetch-")
				assert.NotContains(t, entry.Name(), "-deletions-")
			}
		})
	}
}

type archiveOmittingSource struct {
	Source
	path string
}

func (s archiveOmittingSource) Archive(ctx context.Context, request ArchiveRequest) (*ArchiveStream, error) {
	hidden := s.path + ".hidden"
	if err := os.Rename(s.path, hidden); err != nil {
		return nil, err
	}
	stream, err := s.Source.Archive(ctx, request)
	return stream, errors.Join(err, os.Rename(hidden, s.path))
}

func TestRemoteSyncReportsArchiveOmissionAndRetries(t *testing.T) {
	remote := newMirrorTestRemote(t)
	path := remote.writeSession(t, "session.jsonl", time.Now(), "original")
	database, hs := newMirrorSync(t, remote, t.TempDir())
	_, err := hs.Run(t.Context())
	require.NoError(t, err)
	mirror := remappedRemotePath(MirrorDir(hs.DataDir, hs.Host), path)
	before, err := os.ReadFile(mirror)
	require.NoError(t, err)
	remote.writeSession(t, "session.jsonl", time.Now().Add(time.Second), "replacement")
	original := hs.Source
	hs.Source = archiveOmittingSource{Source: original, path: path}
	_, err = hs.Run(t.Context())
	require.NoError(t, err)
	after, err := os.ReadFile(mirror)
	require.NoError(t, err)
	assert.Equal(t, before, after)
	statuses, err := database.RemoteSyncStatuses(t.Context())
	require.NoError(t, err)
	require.NotNil(t, statuses[hs.Host].Skipped)
	assert.Contains(t, statuses[hs.Host].Skipped.Paths, path)
	hs.Source = original
	_, err = hs.Run(t.Context())
	require.NoError(t, err)
	after, err = os.ReadFile(mirror)
	require.NoError(t, err)
	assert.Contains(t, string(after), "replacement")
	statuses, err = database.RemoteSyncStatuses(t.Context())
	require.NoError(t, err)
	assert.Nil(t, statuses[hs.Host].Skipped)
}
