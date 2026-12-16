package vector

import (
	"errors"
	"fmt"
	"os"
	"path"
	"sync"
	"sync/atomic"

	"github.com/zincsearch/zincsearch/pkg/config"
	"github.com/zincsearch/zincsearch/pkg/meta"
	vectorstore "github.com/zincsearch/zincsearch/pkg/vector"
	"github.com/zincsearch/zincsearch/pkg/zutils"

	"github.com/rs/zerolog/log"
)

var (
	ErrClosed                    = errors.New("vector runtime is closed")
	ErrVecIndexCorruption        = errors.New("vector index storage does not match metadata")
	ErrVectorMemoryLimitExceeded = errors.New("vector index memory usage exceeds limit")

	vectorMemoryBytes atomic.Int64
)

// VecIndexManager manages VectorIndex instances for one Index.
// Callers must hold the Index reference and appropriate metadata lock.
type VecIndexManager struct {
	name        string
	storeName   string
	storageType string

	mutex  sync.Mutex
	fields map[string]VectorIndex
	files  *indexFileStorage
	closed bool
}

// NewVecIndexManager creates a VecIndexManager without opening storage resources.
func NewVecIndexManager(name, storeName, storageType string) *VecIndexManager {
	return &VecIndexManager{
		name:        name,
		storeName:   storeName,
		storageType: storageType,
		fields:      make(map[string]VectorIndex),
	}
}

// Delete removes all vector fields of an index without opening vector resources.
// storeName is the validated hashed or legacy plain index storage path. Callers
// must first close any runtime vector resources before removing their storage.
func Delete(storeName, storageType string) error {
	if storageType != config.Global.StorageType {
		return fmt.Errorf("configured storage backend is %s, index uses %s", config.Global.StorageType, storageType)
	}
	store, err := vectorstore.GetVectorStorage()
	if err != nil {
		return err
	}
	err = store.RemoveDir(storeName)
	if err != nil {
		return err
	}
	return os.RemoveAll(path.Join(config.Global.DataPath, vectorstore.VecPrefix, storeName))
}

// Get returns or creates the VectorIndex for field using the given metadata.
// It initializes shared storage resources before creating the first field runtime.
func (m *VecIndexManager) Get(field string, ref *meta.VecIndex) (VectorIndex, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if m.closed {
		return nil, ErrClosed
	}
	err := validateLayout(ref)
	if err != nil {
		return nil, err
	}
	if m.storageType != config.Global.StorageType {
		return nil, fmt.Errorf("configured storage backend is %s, index uses %s", config.Global.StorageType, m.storageType)
	}
	cfg := configFromMeta(ref)
	if runtime := m.fields[field]; runtime != nil {
		if runtime.config() != cfg {
			return nil, fmt.Errorf("vector field %s configuration changed", field)
		}
		return runtime, nil
	}
	name := path.Join(m.name, field)
	err = checkVectorMemoryLimit(name)
	if err != nil {
		return nil, err
	}
	if m.files == nil {
		files, err := newIndexFileStorage()
		if err != nil {
			return nil, fmt.Errorf("initialize vector resources: %w", err)
		}
		m.files = files
	}
	subPath := field
	if ref.StoreWithHash {
		subPath = zutils.GetHashEncode(field)
	}
	storeName := path.Join(m.storeName, subPath)
	var runtime VectorIndex
	switch cfg.TargetType {
	case vectorstore.Flat:
		runtime = &FlatIndex{
			baseIndex: baseIndex{
				name:      name,
				storeName: storeName,
				settings:  cfg,
				files:     m.files,
			},
		}
	case vectorstore.IVFPQ:
		runtime = &IvfPqIndex{
			baseIndex: baseIndex{
				name:      name,
				storeName: storeName,
				settings:  cfg,
				files:     m.files,
			},
			segments: make(map[int]*IVFPQSegment),
		}
	case vectorstore.HNSW:
		runtime = &HNSWIndex{
			baseIndex: baseIndex{
				name:      name,
				storeName: storeName,
				settings:  cfg,
				files:     m.files,
			},
			segment: newHNSWSegment(storeName, cfg.Dims, m.files),
		}
	default:
		return nil, fmt.Errorf("invalid vector index type %q", cfg.TargetType)
	}
	m.fields[field] = runtime
	return runtime, nil
}

// Close closes all cached field indexes. Callers must ensure no operations are in flight.
func (m *VecIndexManager) Close() {
	m.mutex.Lock()
	if m.closed {
		m.mutex.Unlock()
		return
	}
	m.closed = true
	fields := m.fields
	m.fields = nil
	m.files = nil
	m.mutex.Unlock()

	for _, runtime := range fields {
		runtime.Close()
	}
}

type indexFileStorage struct {
	storage vectorstore.ObjStore
	tmpDir  string
}

func newIndexFileStorage() (*indexFileStorage, error) {
	storage, err := vectorstore.GetVectorStorage()
	if err != nil {
		return nil, err
	}
	tmpDir := path.Join(config.Global.DataPath, vectorstore.VecPrefix, "tmp")
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, err
	}
	return &indexFileStorage{storage: storage, tmpDir: tmpDir}, nil
}

// Disk SaveFile moves the temporary file, whereas object backends may leave it.
// Cleanup is best-effort and must not invalidate a published snapshot.
func removeMaintenanceFile(name string) {
	_ = os.Remove(name)
}

// VectorMemoryBytes returns the current tracked memory usage of opened vector indexes in bytes.
func VectorMemoryBytes() int64 {
	return vectorMemoryBytes.Load()
}

func checkVectorMemoryLimit(indexName string) error {
	limit := config.Global.VectorConfig.MaxMemory
	if limit <= 0 {
		return nil
	}
	used := vectorMemoryBytes.Load()
	if used >= limit {
		log.Warn().
			Str("index", indexName).
			Int64("used_bytes", used).
			Int64("limit_bytes", limit).
			Msg("refused to open vector index: memory limit exceeded")
		return fmt.Errorf("%w: used=%d limit=%d", ErrVectorMemoryLimitExceeded, used, limit)
	}
	return nil
}

// updateTrackedMemory updates the global counter by the delta between newBytes and *tracked.
// Callers must hold the lock that protects *tracked.
func updateTrackedMemory(tracked *int64, newBytes int64) {
	if newBytes < 0 {
		newBytes = 0
	}
	delta := newBytes - *tracked
	if delta == 0 {
		return
	}
	*tracked = newBytes
	vectorMemoryBytes.Add(delta)
}
