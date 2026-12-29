package filemanager

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

const atomicTestTemporaryMarker = ".tmp-"

func assertNoAtomicTemporary(t *testing.T, directory, name string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	prefix := name + atomicTestTemporaryMarker
	for _, entry := range entries {
		require.False(t, strings.HasPrefix(entry.Name(), prefix),
			"temporary file left behind: %s", entry.Name())
	}
}

func TestWriteFileAtomicReplacesAndCreates(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		managed  bool
		existing bool
	}{
		{name: "os replace", existing: true},
		{name: "managed replace", managed: true, existing: true},
		{name: "os create"},
		{name: "managed create", managed: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			directory := t.TempDir()
			target := filepath.Join(directory, "state.json")
			if testCase.existing {
				require.NoError(t, os.WriteFile(target, []byte("old contents"), 0o644))
			}
			ctx := context.Background()
			name := target
			if testCase.managed {
				ctx = WithDefault(ctx, directory, directory, os.Getuid(), os.Getgid())
				name = "state.json"
			}
			payload := []byte("complete replacement contents")
			require.NoError(t, WriteFileAtomic(ctx, name, payload, 0o600))

			content, err := os.ReadFile(target)
			require.NoError(t, err)
			require.Equal(t, payload, content)
			if runtime.GOOS != "windows" {
				info, err := os.Stat(target)
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			}
			assertNoAtomicTemporary(t, directory, "state.json")
		})
	}
}

type atomicHookManager struct {
	Manager
	openFile func(name string, flag int, perm os.FileMode) (*os.File, error)
	rename   func(oldPath, newPath string) error

	access  sync.Mutex
	removed []string
}

func (m *atomicHookManager) OpenFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	if m.openFile != nil {
		return m.openFile(name, flag, perm)
	}
	return m.Manager.OpenFile(name, flag, perm)
}

func (m *atomicHookManager) Rename(oldPath, newPath string) error {
	if m.rename != nil {
		return m.rename(oldPath, newPath)
	}
	return m.Manager.Rename(oldPath, newPath)
}

func (m *atomicHookManager) Remove(path string) error {
	m.access.Lock()
	m.removed = append(m.removed, path)
	m.access.Unlock()
	return m.Manager.Remove(path)
}

func (m *atomicHookManager) removedPaths() []string {
	m.access.Lock()
	defer m.access.Unlock()
	return append([]string(nil), m.removed...)
}

func TestWriteFileAtomicCleansUpInjectedFailures(t *testing.T) {
	for _, stage := range []string{"write", "rename"} {
		t.Run(stage, func(t *testing.T) {
			directory := t.TempDir()
			target := filepath.Join(directory, "target.bin")
			require.NoError(t, os.WriteFile(target, []byte("original"), 0o600))
			base := &defaultManager{basePath: directory, tempPath: directory}
			manager := &atomicHookManager{Manager: base}
			renameErr := errors.New("injected rename failure")
			switch stage {
			case "write":
				manager.openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
					file, err := base.OpenFile(name, flag, perm)
					if err != nil {
						return nil, err
					}
					require.NoError(t, file.Close())
					return file, nil
				}
			case "rename":
				manager.rename = func(string, string) error { return renameErr }
			}
			ctx := service.ContextWith[Manager](context.Background(), manager)
			err := WriteFileAtomic(ctx, target, []byte("replacement"), 0o600)
			require.Error(t, err)
			if stage == "rename" {
				require.ErrorIs(t, err, renameErr)
			}

			content, readErr := os.ReadFile(target)
			require.NoError(t, readErr)
			require.Equal(t, []byte("original"), content, "a failed replacement must preserve the target")
			removed := manager.removedPaths()
			require.Len(t, removed, 1)
			require.True(t, strings.HasPrefix(filepath.Base(removed[0]), "target.bin"+atomicTestTemporaryMarker))
			assertNoAtomicTemporary(t, directory, "target.bin")
		})
	}
}

func TestWriteFileAtomicCleansUpAfterRenameFailure(t *testing.T) {
	directory := t.TempDir()
	target := filepath.Join(directory, "destination")
	require.NoError(t, os.Mkdir(target, 0o700))
	sentinel := filepath.Join(target, "keep")
	require.NoError(t, os.WriteFile(sentinel, []byte("keep"), 0o600))

	require.Error(t, WriteFileAtomic(context.Background(), target, []byte("replacement"), 0o600))
	content, err := os.ReadFile(sentinel)
	require.NoError(t, err)
	require.Equal(t, []byte("keep"), content)
	assertNoAtomicTemporary(t, directory, "destination")
}

func TestWriteFileAtomicOpenFailureLeavesNoTemporary(t *testing.T) {
	directory := t.TempDir()
	target := filepath.Join(directory, "missing", "state.json")
	require.Error(t, WriteFileAtomic(context.Background(), target, []byte("data"), 0o600))
	_, err := os.Stat(target)
	require.ErrorIs(t, err, os.ErrNotExist)
	assertNoAtomicTemporary(t, directory, "state.json")
}

func TestWriteFileAtomicConcurrentReplacementsRemainWhole(t *testing.T) {
	directory := t.TempDir()
	target := filepath.Join(directory, "target.bin")
	require.NoError(t, os.WriteFile(target, bytes.Repeat([]byte{'0'}, 32*1024), 0o600))

	const (
		writers  = 8
		attempts = 50
		payload  = 32 * 1024
	)
	payloads := make([][]byte, writers)
	for writer := range writers {
		payloads[writer] = bytes.Repeat([]byte{byte('A' + writer)}, payload)
	}
	completed := make([]bool, writers)
	var waitGroup sync.WaitGroup
	for writer := range writers {
		waitGroup.Add(1)
		go func(writer int) {
			defer waitGroup.Done()
			for range attempts {
				err := WriteFileAtomic(context.Background(), target, payloads[writer], 0o600)
				if err == nil {
					completed[writer] = true
					return
				}
			}
		}(writer)
	}
	waitGroup.Wait()
	for writer, success := range completed {
		require.True(t, success, "writer %d never completed an atomic replacement", writer)
	}

	content, err := os.ReadFile(target)
	require.NoError(t, err)
	matched := false
	for _, candidate := range payloads {
		if bytes.Equal(content, candidate) {
			matched = true
			break
		}
	}
	require.True(t, matched, "the final file must be exactly one complete writer payload")
	assertNoAtomicTemporary(t, directory, "target.bin")
}
