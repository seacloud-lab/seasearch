package vector

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/zincsearch/zincsearch/pkg/bluge/directory"
	"github.com/zincsearch/zincsearch/pkg/config"
	"github.com/zincsearch/zincsearch/pkg/meta"
	"github.com/zincsearch/zincsearch/pkg/uquery/query"
	"github.com/zincsearch/zincsearch/pkg/vector"
	"github.com/zincsearch/zincsearch/pkg/zutils"
	"github.com/zincsearch/zincsearch/pkg/zutils/base62"

	"github.com/DataIntelligenceCrew/go-faiss"
	"github.com/blugelabs/bluge"
	"github.com/rs/zerolog/log"
)

// we store original vectors with a fixed field.
const internalVecField = "vec"

type IVFPQSegment struct {
	baseIndex *baseIndex
	id        int
	index     faiss.Index
	// cache for search
	cachedVectorsCache []float32
	// vector idx -> docId
	ids []int64

	faissMemBytes   int64
	trackedMemBytes int64

	// For growing segments, protects cached vectors; for sealed segments, guards concurrent faiss access.
	sync.RWMutex

	vecStoreWriter *bluge.Writer
	writerLock     sync.RWMutex
}

func openIVFPQSegment(base *baseIndex, ref *meta.VectorSegment) (*IVFPQSegment, error) {
	seg := &IVFPQSegment{baseIndex: base, id: ref.Id}
	if ref.Status == vector.StatusSealed {
		if err := checkVectorMemoryLimit(seg.getName()); err != nil {
			return nil, err
		}
		if err := seg.loadFaissIndexFile(); err != nil {
			seg.Close()
			return nil, fmt.Errorf("open seg faiss index err: %w", err)
		}
	}
	return seg, nil
}

func (s *IVFPQSegment) openVecStoreReader(ctx context.Context, segRef *meta.VectorSegment) (*bluge.Reader, error) {
	s.writerLock.RLock()
	if s.vecStoreWriter != nil {
		reader, err := s.vecStoreWriter.Reader()
		s.writerLock.RUnlock()
		return reader, err
	}
	s.writerLock.RUnlock()
	dataPath := config.Global.DataPath
	name := path.Join(vector.VecPrefix, s.baseIndex.storeName, fmt.Sprintf("%04x", s.id), "stored_vec")
	var cfg bluge.Config
	switch config.Global.StorageType {
	case "disk":
		cfg = directory.GetDiskConfig(dataPath, name)
	case "s3":
		cfg = directory.GetS3Config(dataPath, name)
	case "oss":
		cfg = directory.GetOssConfig(dataPath, name)
	default:
		return nil, fmt.Errorf("invalid storage type: %s", config.Global.StorageType)
	}

	var err error
	var r *bluge.Reader
	for range 3 {
		err = ctx.Err()
		if err != nil {
			return nil, err
		}
		r, err = bluge.OpenReader(cfg)
		if err != nil {
			// it's a new empty index, without any document
			if errors.Is(err, directory.ErrPathNotExists) && segRef.Status == vector.StatusGrowing && segRef.Count == 0 {
				return nil, nil
			}
			// When opening the reader, the writer may be writing and generating new snapshots concurrently.
			// The snapshots listed by the reader may have expired and been cleaned up at this time.
			// In this case, we should try to get the latest snapshot again.
			if strings.Contains(err.Error(), "unable to find a usable snapshot") {
				log.Warn().Msgf("failed to open reader for %s: %v, retrying", s.getName(), err)
				timer := time.NewTimer(time.Duration(zutils.RandInt(100, 300)) * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				case <-timer.C:
				}
				continue
			}
			return nil, fmt.Errorf("open %s err: %w", s.getName(), err)
		}
		return r, nil
	}
	return r, err
}

func (s *IVFPQSegment) openVecStoreWriter() (*bluge.Writer, error) {
	s.writerLock.Lock()
	defer s.writerLock.Unlock()

	if s.vecStoreWriter != nil {
		return s.vecStoreWriter, nil
	}
	dataPath := config.Global.DataPath
	name := path.Join(vector.VecPrefix, s.baseIndex.storeName, fmt.Sprintf("%04x", s.id), "stored_vec")
	var cfg bluge.Config
	switch config.Global.StorageType {
	case "disk":
		cfg = directory.GetDiskConfig(dataPath, name)
	case "s3":
		cfg = directory.GetS3Config(dataPath, name)
	case "oss":
		cfg = directory.GetOssConfig(dataPath, name)
	default:
		return nil, fmt.Errorf("invalid storage type: %s", config.Global.StorageType)
	}

	writer, err := bluge.OpenWriter(cfg)
	if err != nil {
		return nil, err
	}
	s.vecStoreWriter = writer
	return writer, nil
}

func (s *IVFPQSegment) getName() string {
	return fmt.Sprintf("%s_%d", s.baseIndex.name, s.id)
}

func (s *IVFPQSegment) saveFaissIndex(index faiss.Index) error {
	f, err := os.CreateTemp(s.baseIndex.files.tmpDir, "temp_index")
	if err != nil {
		return err
	}
	defer removeMaintenanceFile(f.Name())
	f.Close()

	err = faiss.WriteIndex(index, f.Name())
	if err != nil {
		return err
	}
	var fileSize int64
	info, err := os.Stat(f.Name())
	if err == nil {
		fileSize = info.Size()
	}
	err = s.baseIndex.files.storage.SaveFile(f.Name(), s.getFaissIndexPath())
	if err != nil {
		return err
	}
	s.faissMemBytes = fileSize
	return nil
}

func (s *IVFPQSegment) loadFaissIndexFile() error {
	localFile, closer, err := s.baseIndex.files.storage.LoadFile(s.getFaissIndexPath())
	if err != nil {
		return err
	}
	defer func() {
		_ = closer.Close()
	}()
	var fileSize int64
	info, err := os.Stat(localFile)
	if err == nil {
		fileSize = info.Size()
	}
	idx, err := faiss.ReadIndex(localFile, faiss.IOFlagReadOnly)
	if err != nil {
		return err
	}
	s.Lock()
	s.index = idx
	s.faissMemBytes = fileSize
	s.syncMemoryUsage()
	s.Unlock()
	return nil
}

func (s *IVFPQSegment) getFaissIndexPath() string {
	return path.Join(s.baseIndex.storeName, fmt.Sprintf("%04x", s.id), "faiss")
}

func (s *IVFPQSegment) Batch(ctx context.Context, segRef *meta.VectorSegment, batch *segBatch) error {
	s.Lock()
	defer s.Unlock()

	var writeErr error
	if len(batch.deleteIds) > 0 {
		writeErr = s.removeIDs(segRef, batch.deleteIds)
	}
	if writeErr == nil && len(batch.addVectors) > 0 {
		writeErr = s.addVectors(segRef, batch.addVectors, batch.addIds)
	}
	// Refresh count and clear cache even if part of the batch failed or ctx was canceled.
	return errors.Join(writeErr, s.save(context.WithoutCancel(ctx), segRef))
}

// addVectors requires the caller to hold the segment's write lock.
func (s *IVFPQSegment) addVectors(segRef *meta.VectorSegment, vectors [][]float32, ids []int64) error {
	// this should never have happened
	if segRef.Status != vector.StatusGrowing {
		return fmt.Errorf("cannot add vectors to a non-Growing segment")
	}
	batch := bluge.NewBatch()
	for i, vec := range vectors {
		doc := bluge.NewDocument(base62.Encode(ids[i]))
		var bts []byte
		if s.baseIndex.settings.StoreWithFloat16 {
			bts = zutils.VectorToFloat16Bytes(vec)
		} else {
			bts = zutils.VectorToBytes(vec)
		}
		doc.AddField(bluge.NewStoredOnlyField(internalVecField, bts))
		batch.Insert(doc)
	}
	writer, err := s.openVecStoreWriter()
	if err != nil {
		return err
	}

	err = writer.Batch(batch)
	if err != nil {
		return fmt.Errorf("add vectors to bluge err: %w", err)
	}
	return nil
}

// removeIDs requires the caller to hold the segment's write lock.
func (s *IVFPQSegment) removeIDs(segRef *meta.VectorSegment, ids []int64) error {
	if segRef.Status == vector.StatusSealed {
		selector, err := faiss.NewIDSelectorBatch(ids)
		if err != nil {
			return err
		}
		defer selector.Delete()
		_, err = s.index.RemoveIDs(selector)
		if err != nil {
			return fmt.Errorf("remove seg faiss index err: %w", err)
		}
	}
	// remove vec_store
	batch := bluge.NewBatch()
	for _, id := range ids {
		batch.Delete(bluge.Identifier(base62.Encode(id)))
	}
	writer, err := s.openVecStoreWriter()
	if err != nil {
		return err
	}
	err = writer.Batch(batch)
	if err != nil {
		return fmt.Errorf("remove seg bluge index err: %w", err)
	}
	return nil
}

// GetExistsIds returns the subset of ids that exist in this segment.
func (s *IVFPQSegment) GetExistsIds(ctx context.Context, segRef *meta.VectorSegment, ids []int64) ([]int64, error) {
	r, err := s.openVecStoreReader(ctx, segRef)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return []int64{}, nil
	}
	defer r.Close()
	q := bluge.NewBooleanQuery()
	for _, id := range ids {
		sub := bluge.NewTermQuery(base62.Encode(id)).SetField("_id")
		q.AddShould(sub)
	}
	req := bluge.NewAllMatches(q)
	dmi, err := r.Search(ctx, req)
	if err != nil {
		return nil, err
	}
	result := make([]int64, 0)
	for {
		next, err := dmi.Next()
		if err != nil {
			return nil, err
		}
		if next == nil {
			break
		}
		var id string
		err = next.VisitStoredFields(func(f string, value []byte) bool {
			if f == "_id" {
				id = string(value)
				return false
			}
			return true
		})
		if err != nil {
			return nil, err
		}
		result = append(result, base62.Decode(id))
	}
	return result, nil
}

// save updates segRef.Count and persists a sealed faiss index.
// Callers must hold the segment's write lock.
func (s *IVFPQSegment) save(ctx context.Context, segRef *meta.VectorSegment) error {
	if segRef.Status != vector.StatusSealed {
		// the vectors have been updated, we clear the cache
		s.freeCache()

		// update count
		r, err := s.openVecStoreReader(ctx, segRef)
		if err != nil {
			return err
		}
		if r == nil {
			segRef.Count = 0
			return nil
		}
		defer r.Close()
		c, err := r.Count()
		if err != nil {
			return err
		}
		segRef.Count = int64(c)
		return nil
	}
	segRef.Count = s.index.Ntotal()
	err := s.saveFaissIndex(s.index)
	s.syncMemoryUsage()
	return err
}

func (s *IVFPQSegment) Close() {
	s.Lock()
	defer s.Unlock()

	if s.index != nil {
		s.index.Delete()
		s.index = nil
	}
	s.faissMemBytes = 0
	s.writerLock.Lock()
	defer s.writerLock.Unlock()
	if s.vecStoreWriter != nil {
		err := s.vecStoreWriter.Close()
		s.vecStoreWriter = nil
		if err != nil {
			log.Warn().Err(err).Str("index", s.baseIndex.name).Int("segment", s.id).Msg("failed to close IVFPQ stored-vector Writer")
		}
	}
	s.ids = nil
	s.cachedVectorsCache = nil
	s.syncMemoryUsage()
}

// freeCache requires the caller to hold the segment's write lock.
func (s *IVFPQSegment) freeCache() {
	s.ids = nil
	s.cachedVectorsCache = nil
	s.syncMemoryUsage()
}

// syncMemoryUsage recalculates memory used by the faiss index and vector cache,
// and updates the global tracker.
// The caller must hold the segment's write lock.
func (s *IVFPQSegment) syncMemoryUsage() {
	var total int64
	if s.index != nil {
		total += s.faissMemBytes
	}
	total += int64(len(s.cachedVectorsCache))*4 + int64(len(s.ids))*8
	updateTrackedMemory(&s.trackedMemBytes, total)
	log.Debug().Str("segment", s.getName()).Int64("segment_bytes", total).Int64("total_vector_bytes", VectorMemoryBytes()).Msg("updated IVFPQ vector memory usage")
}

func (s *IVFPQSegment) Search(ctx context.Context, segRef *meta.VectorSegment, vec []float32, k int64, nprobe int) (map[string]float32, error) {
	if segRef.Status == vector.StatusGrowing {
		return s.searchFlat(ctx, segRef, vec, k)
	}
	return s.searchIvfPq(ctx, segRef, vec, k, nprobe)
}

func (s *IVFPQSegment) searchFlat(ctx context.Context, segRef *meta.VectorSegment, vec []float32, k int64) (map[string]float32, error) {
	s.Lock()
	ids, xb, err := s.getVecCaches(ctx, segRef)
	s.Unlock()

	if err != nil {
		return nil, err
	}

	return flatSearch(ids, xb, vec, int(k), s.baseIndex.settings.Dims)
}

// getVecCaches requires the caller to hold the segment's write lock.
func (s *IVFPQSegment) getVecCaches(ctx context.Context, segRef *meta.VectorSegment) ([]int64, []float32, error) {
	var cacheVectors []float32
	var cacheIds []int64

	if s.cachedVectorsCache != nil && s.ids != nil {
		cacheVectors = s.cachedVectorsCache
		cacheIds = s.ids
	} else {
		err := checkVectorMemoryLimit(s.getName())
		if err != nil {
			return nil, nil, err
		}
		s.cachedVectorsCache, s.ids, err = s.getAllVectors(ctx, segRef)
		if err != nil {
			s.freeCache()
			return nil, nil, err
		}
		s.syncMemoryUsage()
		cacheVectors = s.cachedVectorsCache
		cacheIds = s.ids
	}
	return cacheIds, cacheVectors, nil
}

func flatSearch(baseIDs []int64, base []float32, query []float32, k, dim int) (map[string]float32, error) {
	ids, distances, err := ExactSearch(baseIDs, base, query, dim, k)
	if err != nil {
		return nil, err
	}
	result := make(map[string]float32, len(ids))
	for i, id := range ids {
		result[base62.Encode(id)] = distances[i]
	}
	return result, nil
}

func (s *IVFPQSegment) searchIvfPq(ctx context.Context, segRef *meta.VectorSegment, vec []float32, k int64, nprobe int) (map[string]float32, error) {
	s.Lock()
	defer s.Unlock()

	var ids []int64
	var err error
	ps, err := faiss.NewParameterSpace()
	if err != nil {
		return nil, err
	}
	defer ps.Delete()

	err = ps.SetIndexParameter(s.index, "nprobe", float64(nprobe))
	if err != nil {
		return nil, err
	}

	result := make(map[string]float32)
	_, ids, err = s.index.Search(vec, int64(k))
	if err != nil {
		return nil, err
	}

	docIds := make([]string, 0)
	for i := range ids {
		if ids[i] == -1 {
			continue
		}
		docIds = append(docIds, base62.Encode(ids[i]))
	}
	if len(docIds) == 0 {
		return result, nil
	}
	// for ivf_pq, we need to get vector and calculate the real distance
	q, err := query.TermsQuery(map[string]any{
		"_id": docIds,
	}, nil)
	if err != nil {
		return nil, err
	}
	req := bluge.NewAllMatches(q)
	vectors, ids, err := s.getVectors(ctx, segRef, int64(len(docIds)), req)
	if err != nil {
		return nil, err
	}
	for i := range ids {
		realVector := vectors[i*s.baseIndex.settings.Dims : (i+1)*s.baseIndex.settings.Dims]
		dis, err := L2Distance(vec, realVector)
		if err != nil {
			return nil, err
		}
		result[base62.Encode(ids[i])] = dis
	}
	return result, nil
}

func L2Distance(slice1, slice2 []float32) (float32, error) {
	if len(slice1) != len(slice2) {
		return 0, fmt.Errorf("invalid vectors")
	}

	var sum float32
	for i := range slice1 {
		diff := slice1[i] - slice2[i]
		sum += diff * diff
	}

	return sum, nil
}

func (s *IVFPQSegment) SearchByIDs(ctx context.Context, segRef *meta.VectorSegment, vec []float32, k int64, filter []string) ([]DocDistance, error) {
	zq, err := query.TermsQuery(map[string]any{"_id": filter}, nil)
	if err != nil {
		return nil, err
	}
	req := bluge.NewAllMatches(zq)
	vectors, ids, err := s.getVectors(ctx, segRef, -1, req)
	if err != nil {
		return nil, err
	}

	dimensions := s.baseIndex.settings.Dims
	docIDs, distances, err := ExactSearch(ids, vectors, vec, dimensions, int(k))
	if err != nil {
		return nil, fmt.Errorf("failed to exact search: %w", err)
	}
	var items []DocDistance
	for i, docID := range docIDs {
		items = append(items, DocDistance{
			DocID:    base62.Encode(docID),
			Distance: distances[i],
		})
	}
	return items, nil
}

// Seal builds an IVFPQ index for the segment. Callers must hold the index metadata write lock.
func (s *IVFPQSegment) Seal(ctx context.Context, segRef *meta.VectorSegment) error {
	s.Lock()
	defer s.Unlock()

	err := ctx.Err()
	if err != nil {
		return err
	}

	ids, vectors, err := s.getVecCaches(ctx, segRef)
	if err != nil {
		return err
	}
	if len(vectors) == 0 || len(ids) == 0 {
		// do nothing
		log.Warn().Msgf("try to seal ivf_pq index %s segment %d but there are no vectors", s.baseIndex.name, s.id)
		return nil
	}

	nlist := int(4 * math.Sqrt(float64(len(ids))))
	idx, err := faiss.IndexFactory(s.baseIndex.settings.Dims, fmt.Sprintf("IVF%d,PQ%dx%d", nlist, s.baseIndex.settings.M, s.baseIndex.settings.NBits), faiss.MetricL2)
	if err != nil {
		return err
	}
	err = idx.Train(vectors)
	if err != nil {
		idx.Delete()
		return err
	}
	err = ctx.Err()
	if err != nil {
		idx.Delete()
		return err
	}

	err = idx.AddWithIDs(vectors, ids)
	if err != nil {
		idx.Delete()
		return err
	}
	err = ctx.Err()
	if err != nil {
		idx.Delete()
		return err
	}
	err = s.saveFaissIndex(idx)
	if err != nil {
		idx.Delete()
		return err
	}
	old := s.index
	s.index = idx
	if old != nil {
		old.Delete()
	}
	segRef.Status = vector.StatusSealed
	s.freeCache()
	return nil
}

// Recall calculates recall for the whole segment.
func (s *IVFPQSegment) Recall(ctx context.Context, segRef *meta.VectorSegment, count int, k int64, nprobe int) (float32, error) {
	if segRef.Status == vector.StatusGrowing {
		return 1, nil
	}
	// get some really vectors as query vector
	xq, err := s.getQueryVectors(ctx, segRef, count)
	if err != nil {
		return 0, err
	}

	xb, idb, err := s.getAllVectors(ctx, segRef)
	if err != nil {
		return 0, err
	}

	correct := 0
	total := 0
	for _, q := range xq {
		err := ctx.Err()
		if err != nil {
			return 0, err
		}
		results, err := s.searchIvfPq(ctx, segRef, q, k, nprobe)
		if err != nil {
			return 0, err
		}

		flatRes, err := flatSearch(idb, xb, q, int(k), s.baseIndex.settings.Dims)
		if err != nil {
			return 0, err
		}
		total += len(flatRes)
		for id := range results {
			if _, ok := flatRes[id]; ok {
				correct++
			}
		}
	}

	if total == 0 {
		return 1, nil
	}
	recall := float32(correct) / float32(total)

	return recall, nil
}

// getQueryVectors samples stored vectors for Recall.
func (s *IVFPQSegment) getQueryVectors(ctx context.Context, segRef *meta.VectorSegment, n int) ([][]float32, error) {
	q := bluge.NewMatchAllQuery()
	req := bluge.NewTopNSearch(n, q)
	vectors, _, err := s.getVectors(ctx, segRef, int64(n), req)
	if err != nil {
		return nil, err
	}
	res := make([][]float32, 0, n)
	dim := s.baseIndex.settings.Dims
	for i := range len(vectors) / dim {
		res = append(res, vectors[i*dim:(i+1)*dim])
	}
	return res, nil
}

func (s *IVFPQSegment) getAllVectors(ctx context.Context, segRef *meta.VectorSegment) ([]float32, []int64, error) {
	q := bluge.NewMatchAllQuery()
	req := bluge.NewAllMatches(q)
	return s.getVectors(ctx, segRef, segRef.Count, req)
}

func (s *IVFPQSegment) getVectors(ctx context.Context, segRef *meta.VectorSegment, count int64, searchReq bluge.SearchRequest) ([]float32, []int64, error) {
	reader, err := s.openVecStoreReader(ctx, segRef)
	if err != nil {
		return nil, nil, err
	}
	if reader == nil {
		return []float32{}, []int64{}, nil
	}
	defer reader.Close()
	var vectors []float32
	var ids []int64
	if count > 0 {
		vectors = make([]float32, 0, int(count)*s.baseIndex.settings.Dims)
		ids = make([]int64, 0, count)
	}

	dmi, err := reader.Search(ctx, searchReq)
	if err != nil {
		return nil, nil, err
	}
	for {
		next, err := dmi.Next()
		if err != nil {
			return vectors, ids, err
		}
		if next == nil {
			break
		}
		var id string
		var vec []float32
		err = next.VisitStoredFields(func(f string, value []byte) bool {
			if f == "_id" {
				id = string(value)
				return vec == nil
			}
			if f == internalVecField {
				if s.baseIndex.settings.StoreWithFloat16 {
					vec = zutils.Float16BytesToVector(value)
				} else {
					vec = zutils.BytesToVector(value)
				}
				return id == ""
			}
			return true
		})
		if err != nil {
			return vectors, ids, err
		}
		if len(vec) != s.baseIndex.settings.Dims {
			return vectors, ids, fmt.Errorf("invalid stored vector dimensions: %d", len(vec))
		}
		vectors = append(vectors, vec...)
		ids = append(ids, base62.Decode(id))
	}

	return vectors, ids, nil
}
