package remotesync

import (
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	_ "github.com/mattn/go-sqlite3"

	"go.kenn.io/agentsview/internal/ctxio"
	syncpkg "go.kenn.io/agentsview/internal/sync"
)

// downloadedArchive owns an isolated directory containing a spool of the raw
// archive stream, an HTTP response body or ssh output, until Close. Keeping
// the wire representation separate from extraction makes transfer progress
// independent from tar processing and preserves meaningful Content-Length
// totals for compressed responses.
type downloadedArchive struct {
	dir      string
	path     string
	encoding ArchiveEncoding
	bytes    int64
	open     func() (io.ReadCloser, error)
	remove   func(string) error
}

type httpBodyReadError struct{ err error }

func (e *httpBodyReadError) Error() string { return e.err.Error() }
func (e *httpBodyReadError) Unwrap() error { return e.err }

type httpBodyReader struct {
	r   io.Reader
	err error
}

func (r *httpBodyReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		r.err = &httpBodyReadError{err: err}
	}
	return n, err
}

// downloadedArchiveCleanupError retains a spool whose removal failed so the
// process-level cleanup registry can retry it before another HTTP sync starts.
type downloadedArchiveCleanupError struct {
	mu      sync.Mutex
	cause   error
	archive *downloadedArchive
	root    string
	remove  func(string) error
}

func (e *downloadedArchiveCleanupError) Error() string { return e.cause.Error() }
func (e *downloadedArchiveCleanupError) Unwrap() error { return e.cause }
func (e *downloadedArchiveCleanupError) RetryCleanup() error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	var cleanupErr error
	if e.archive != nil {
		if err := e.archive.Close(); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		} else {
			e.archive = nil
		}
	}
	if e.root != "" {
		remove := e.remove
		if remove == nil {
			remove = os.RemoveAll
		}
		if err := remove(e.root); err != nil {
			cleanupErr = errors.Join(cleanupErr,
				fmt.Errorf("remove extracted archive root: %w", err))
		} else {
			e.root = ""
		}
	}
	return cleanupErr
}

func retainDownloadedArchiveCleanup(
	cause error, archive *downloadedArchive, root string,
) error {
	return &downloadedArchiveCleanupError{
		cause: cause, archive: archive, root: root,
	}
}

func (hs RemoteSync) downloadArchive(
	ctx context.Context,
	stream *ArchiveStream,
	label string,
	spoolDir string,
) (result *downloadedArchive, err error) {
	var owned *downloadedArchive
	defer func() {
		err = errors.Join(err, stream.Body.Close())
		if err != nil && owned != nil {
			if cleanupErr := owned.Close(); cleanupErr != nil {
				err = &downloadedArchiveCleanupError{
					cause: errors.Join(err, cleanupErr), archive: owned,
				}
			}
			result = nil
		}
	}()
	if err := os.MkdirAll(spoolDir, 0o700); err != nil {
		return nil, fmt.Errorf("create archive spool dir: %w", err)
	}
	tempDir, err := os.MkdirTemp(spoolDir, "agentsview-http-archive-*")
	if err != nil {
		return nil, fmt.Errorf("create archive spool dir: %w", err)
	}
	owned = &downloadedArchive{
		dir:      tempDir,
		path:     filepath.Join(tempDir, "archive"),
		encoding: stream.Encoding,
		remove:   hs.removeArchiveSpool,
	}
	spool, err := os.Create(owned.path)
	if err != nil {
		return nil, fmt.Errorf("create archive spool: %w", err)
	}

	total := stream.Size
	hs.report(syncpkg.Progress{Detail: label, BytesTotal: total})
	reader := &progressReader{
		r:     ctxio.Reader{Context: ctx, Reader: stream.Body},
		total: total,
		report: func(done, total int64) {
			hs.report(syncpkg.Progress{
				Detail:     label,
				BytesDone:  done,
				BytesTotal: total,
			})
		},
	}
	written, copyErr := io.Copy(spool, reader)
	owned.bytes = written
	closeErr := spool.Close()
	if copyErr != nil {
		return nil, errors.Join(
			&httpBodyReadError{
				err: fmt.Errorf("download archive: %w", copyErr),
			},
			closeErr,
		)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close archive spool: %w", closeErr)
	}
	return owned, nil
}

func (a *downloadedArchive) extract(
	ctx context.Context,
	dst string,
	report syncpkg.ProgressFunc,
	label string,
) (err error) {
	return a.extractWithSelection(ctx, dst, nil, nil, report, label, false)
}

func (a *downloadedArchive) extractSelected(
	ctx context.Context,
	dst string,
	selected map[string]struct{},
	report syncpkg.ProgressFunc,
	label string,
) error {
	return a.extractWithSelection(ctx, dst, selected, nil, report, label, false)
}

func (a *downloadedArchive) extractWithSelection(
	ctx context.Context,
	dst string,
	selected map[string]struct{}, found func(string) error,
	report syncpkg.ProgressFunc,
	label string,
	scanOnly bool,
) (err error) {
	if report != nil {
		report(syncpkg.Progress{Detail: label})
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return fmt.Errorf("create extraction dir: %w", err)
	}
	open := a.open
	if open == nil {
		open = func() (io.ReadCloser, error) { return os.Open(a.path) }
	}
	archive, err := open()
	if err != nil {
		return fmt.Errorf("open archive spool: %w", err)
	}
	defer func() { err = errors.Join(err, archive.Close()) }()

	var stream io.Reader = ctxio.Reader{Context: ctx, Reader: archive}
	switch a.encoding {
	case ArchiveEncodingNone:
	case ArchiveEncodingGzip:
		gz, gzipErr := gzip.NewReader(stream)
		if gzipErr != nil {
			return fmt.Errorf("decode archive gzip: %w", gzipErr)
		}
		defer func() { err = errors.Join(err, gz.Close()) }()
		stream = gz
	case ArchiveEncodingZstd:
		zr, zstdErr := NewZstdReader(stream)
		if zstdErr != nil {
			return fmt.Errorf("decode archive zstd: %w", zstdErr)
		}
		defer zr.Close()
		stream = zr
	default:
		return fmt.Errorf("unsupported archive encoding %q", a.encoding)
	}
	stream = ctxio.Reader{Context: ctx, Reader: stream}
	if _, err := extractTarStream(ctx, stream, dst, selected, found, scanOnly); err != nil {
		return fmt.Errorf("extract archive: %w", err)
	}
	return nil
}

func (a *downloadedArchive) Close() error {
	if a == nil || a.dir == "" {
		return nil
	}
	remove := a.remove
	if remove == nil {
		remove = os.RemoveAll
	}
	if err := remove(a.dir); err != nil {
		return fmt.Errorf("remove archive spool dir: %w", err)
	}
	a.dir = ""
	a.path = ""
	return nil
}

// archiveFiles finds requested files before any mirror copy is removed.
// It also handles older peers that silently omit files from their archives.
func (a *downloadedArchive) archiveFiles(ctx context.Context, fetch []string, omitted func(string)) ([]string, error) {
	selected := make(map[string]struct{}, len(fetch))
	for _, path := range fetch {
		name, err := safeRemotePathArchiveName(path)
		if err != nil {
			return nil, err
		}
		selected[filepath.ToSlash(filepath.Clean(name))] = struct{}{}
	}
	found := make(map[string]struct{}, len(selected))
	if err := a.extractWithSelection(ctx, a.dir, selected, func(name string) error {
		found[name] = struct{}{}
		return nil
	}, nil, "", true); err != nil {
		return nil, err
	}
	present := make([]string, 0, len(fetch))
	for _, path := range fetch {
		name, _ := safeRemotePathArchiveName(path)
		if _, ok := found[filepath.ToSlash(filepath.Clean(name))]; ok {
			present = append(present, path)
		} else if omitted != nil {
			omitted(path)
		}
	}
	return present, nil
}

// indexArchiveFiles scans a large archive once, keeping its names on disk so
// each fetch batch can check for omissions without rescanning the archive.
func (a *downloadedArchive) indexArchiveFiles(ctx context.Context) (_ *sql.DB, err error) {
	dbPath, err := filepath.Abs(filepath.Join(a.dir, "files.db"))
	if err != nil {
		return nil, err
	}
	path := filepath.ToSlash(dbPath)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	dsn := (&url.URL{Scheme: "file", Path: path}).String()
	index, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, index.Close())
		}
	}()
	if _, err = index.ExecContext(ctx, "CREATE TABLE files (name TEXT PRIMARY KEY) WITHOUT ROWID"); err != nil {
		return nil, err
	}
	tx, err := index.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	stmt, err := tx.PrepareContext(ctx, "INSERT OR IGNORE INTO files VALUES (?)")
	if err != nil {
		return nil, err
	}
	err = a.extractWithSelection(ctx, a.dir, nil, func(name string) error {
		_, insertErr := stmt.ExecContext(ctx, name)
		return insertErr
	}, nil, "", true)
	err = errors.Join(err, stmt.Close())
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return index, nil
}

func indexedArchiveFiles(ctx context.Context, index *sql.DB, fetch []string, omitted func(string)) ([]string, error) {
	stmt, err := index.PrepareContext(ctx, "SELECT 1 FROM files WHERE name = ?")
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	present := make([]string, 0, len(fetch))
	for _, path := range fetch {
		name, err := safeRemotePathArchiveName(path)
		if err != nil {
			return nil, err
		}
		var exists int
		err = stmt.QueryRowContext(ctx, filepath.ToSlash(filepath.Clean(name))).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			if omitted != nil {
				omitted(path)
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		present = append(present, path)
	}
	return present, nil
}
