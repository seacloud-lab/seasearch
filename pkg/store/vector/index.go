package vector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/zincsearch/zincsearch/pkg/config"
	"github.com/zincsearch/zincsearch/pkg/meta"
	vectorstore "github.com/zincsearch/zincsearch/pkg/vector"
	"github.com/zincsearch/zincsearch/pkg/zutils/base62"

	"golang.org/x/sync/errgroup"
)

type DocDistance struct {
	DocID    string
	Distance float32
}

type BatchResult struct {
	NeedBuildHNSW bool
}

// VectorIndex defines vector operations for a single field.
// Callers must hold the index metadata write lock for Batch, ReconcileLayout,
// Seal, and BuildHNSW, and the read lock for all other operations.
type VectorIndex interface {
	Batch(context.Context, *meta.VecIndex, [][]float32, []int64, []int64) (BatchResult, error)
	Search(context.Context, *meta.VecIndex, []float32, int64, int) (map[string]float32, error)
	SearchByIDs(context.Context, *meta.VecIndex, []float32, int64, []string) ([]DocDistance, error)
	ReconcileLayout(context.Context, *meta.VecIndex) error
	Seal(context.Context, *meta.VecIndex) error
	BuildHNSW(context.Context, *meta.VecIndex) error
	Recall(context.Context, *meta.VecIndex, int, int64, int) (float32, error)
	Close()
	config() fieldConfig
}

// fieldConfig holds a copy of immutable field settings from metadata.
type fieldConfig struct {
	TargetType                      string
	Dims, M, NBits                  int
	NList                           int
	LayoutVersion                   float64
	StoreWithHash, StoreWithFloat16 bool
}

func configFromMeta(ref *meta.VecIndex) fieldConfig {
	return fieldConfig{
		TargetType:       ref.TargetType,
		Dims:             ref.Dims,
		M:                ref.M,
		NBits:            ref.NBits,
		NList:            ref.NList,
		LayoutVersion:    ref.LayoutVersion,
		StoreWithHash:    ref.StoreWithHash,
		StoreWithFloat16: ref.StoreWithFloat16,
	}
}

func validateLayout(ref *meta.VecIndex) error {
	if ref == nil || ref.Dims <= 0 {
		return fmt.Errorf("invalid vector configuration")
	}
	switch ref.TargetType {
	case vectorstore.Flat, vectorstore.IVFPQ, vectorstore.HNSW:
	default:
		return fmt.Errorf("invalid vector index type %q", ref.TargetType)
	}
	if len(ref.Segments) == 0 || ref.CurrentSegmentId < 0 || ref.CurrentSegmentId >= len(ref.Segments) {
		return fmt.Errorf("invalid vector segment layout")
	}
	for id, seg := range ref.Segments {
		if seg == nil || seg.Id != id || seg.Count < 0 || (seg.Status != vectorstore.StatusGrowing && seg.Status != vectorstore.StatusSealed) {
			return fmt.Errorf("invalid vector segment %d", id)
		}
	}
	if ref.TargetType != vectorstore.IVFPQ && (len(ref.Segments) != 1 || ref.CurrentSegmentId != 0) {
		return fmt.Errorf("invalid single-segment vector layout")
	}
	if ref.TargetType == vectorstore.IVFPQ && ref.Segments[ref.CurrentSegmentId].Status != vectorstore.StatusGrowing {
		return fmt.Errorf("current vector segment is not growing")
	}
	if ref.TargetType == vectorstore.IVFPQ && ref.CurrentSegmentId != len(ref.Segments)-1 {
		return fmt.Errorf("current vector segment is not the layout tail")
	}
	if ref.TargetType == vectorstore.Flat && ref.Segments[0].Status != vectorstore.StatusGrowing {
		return fmt.Errorf("flat vector segment is not growing")
	}
	return nil
}

type baseIndex struct {
	name, storeName string
	settings        fieldConfig
	files           *indexFileStorage
	mutex           sync.Mutex
	closed          bool
}

type segBatch struct {
	addIds, deleteIds []int64
	addVectors        [][]float32
}

func checkIndexState(ctx context.Context, base *baseIndex, ref *meta.VecIndex) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	base.mutex.Lock()
	closed := base.closed
	base.mutex.Unlock()
	if closed {
		return ErrClosed
	}
	if err := validateLayout(ref); err != nil {
		return err
	}
	if configFromMeta(ref) != base.settings {
		return fmt.Errorf("vector field %s configuration changed", base.name)
	}
	return nil
}

func checkQueryParams(ctx context.Context, base *baseIndex, ref *meta.VecIndex, query []float32, k int64) error {
	if err := checkIndexState(ctx, base, ref); err != nil {
		return err
	}
	if len(query) != base.settings.Dims || k <= 0 {
		return fmt.Errorf("invalid vector query dimensions or k")
	}
	return nil
}

func validateBatchInput(dims int, vectors [][]float32, addIDs []int64) error {
	if len(vectors) != len(addIDs) {
		return fmt.Errorf("vector and ID counts differ")
	}
	for _, vec := range vectors {
		if len(vec) != dims {
			return fmt.Errorf("wrong vector dimensions: %d", len(vec))
		}
	}
	return nil
}

func sortDistances(items []DocDistance) {
	slices.SortFunc(items, func(a, b DocDistance) int {
		return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.DocID, b.DocID))
	})
}

func deduplicateDistances(items []DocDistance, k int64) []DocDistance {
	merged := make(map[string]float32, len(items))
	for _, item := range items {
		if old, ok := merged[item.DocID]; !ok || item.Distance < old {
			merged[item.DocID] = item.Distance
		}
	}
	result := items[:0]
	for id, distance := range merged {
		result = append(result, DocDistance{DocID: id, Distance: distance})
	}
	sortDistances(result)
	return result[:min(len(result), int(k))]
}

type FlatIndex struct {
	baseIndex
	segment *IVFPQSegment
}

func (f *FlatIndex) config() fieldConfig {
	return f.settings
}

func (f *FlatIndex) getSegment(segRef *meta.VectorSegment) (*IVFPQSegment, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	if f.closed {
		return nil, ErrClosed
	}
	if f.segment == nil {
		seg, err := openIVFPQSegment(&f.baseIndex, segRef)
		if err != nil {
			return nil, err
		}
		f.segment = seg
	}
	return f.segment, nil
}

func (f *FlatIndex) Batch(ctx context.Context, ref *meta.VecIndex, vectors [][]float32, addIDs, deleteIDs []int64) (BatchResult, error) {
	var result BatchResult
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return result, err
	}
	if err := validateBatchInput(f.settings.Dims, vectors, addIDs); err != nil {
		return result, err
	}
	segRef := ref.Segments[0]
	defer func() {
		ref.Count = segRef.Count
	}()
	seg, err := f.getSegment(segRef)
	if err != nil {
		return result, err
	}
	if len(deleteIDs) > 0 {
		ids, err := seg.GetExistsIds(ctx, segRef, deleteIDs)
		if err != nil {
			return result, err
		}
		if len(ids) > 0 {
			if err := seg.Batch(ctx, segRef, &segBatch{deleteIds: ids}); err != nil {
				return result, err
			}
		}
	}
	if len(addIDs) > 0 {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if err := seg.Batch(ctx, segRef, &segBatch{addIds: addIDs, addVectors: vectors}); err != nil {
			return result, err
		}
	}
	return result, nil
}

func (f *FlatIndex) Search(ctx context.Context, ref *meta.VecIndex, query []float32, k int64, nprobe int) (map[string]float32, error) {
	if err := checkQueryParams(ctx, &f.baseIndex, ref, query, k); err != nil {
		return nil, err
	}
	seg, err := f.getSegment(ref.Segments[0])
	if err != nil {
		return nil, err
	}
	result, err := seg.Search(ctx, ref.Segments[0], query, k, nprobe)
	if err != nil {
		return nil, err
	}
	return result, ctx.Err()
}

func (f *FlatIndex) SearchByIDs(ctx context.Context, ref *meta.VecIndex, query []float32, k int64, ids []string) ([]DocDistance, error) {
	if err := checkQueryParams(ctx, &f.baseIndex, ref, query, k); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	seg, err := f.getSegment(ref.Segments[0])
	if err != nil {
		return nil, err
	}
	items, err := seg.SearchByIDs(ctx, ref.Segments[0], query, k, ids)
	if err != nil {
		return nil, err
	}
	return deduplicateDistances(items, k), ctx.Err()
}

func (f *FlatIndex) ReconcileLayout(ctx context.Context, ref *meta.VecIndex) error {
	return checkIndexState(ctx, &f.baseIndex, ref)
}

func (f *FlatIndex) Seal(ctx context.Context, ref *meta.VecIndex) error {
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return err
	}
	return fmt.Errorf("seal requires IVFPQ")
}

func (f *FlatIndex) BuildHNSW(ctx context.Context, ref *meta.VecIndex) error {
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return err
	}
	return fmt.Errorf("build requires HNSW")
}

func (f *FlatIndex) Recall(ctx context.Context, ref *meta.VecIndex, count int, k int64, nprobe int) (float32, error) {
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return 0, err
	}
	if count <= 0 || k <= 0 {
		return 0, fmt.Errorf("invalid recall count or k")
	}
	seg, err := f.getSegment(ref.Segments[0])
	if err != nil {
		return 0, err
	}
	value, err := seg.Recall(ctx, ref.Segments[0], count, k, nprobe)
	if err != nil {
		return 0, err
	}
	return value, ctx.Err()
}

func (f *FlatIndex) Close() {
	f.mutex.Lock()
	if f.closed {
		f.mutex.Unlock()
		return
	}
	f.closed = true
	seg := f.segment
	f.segment = nil
	f.mutex.Unlock()

	if seg != nil {
		seg.Close()
	}
}

type IvfPqIndex struct {
	baseIndex
	segments map[int]*IVFPQSegment
}

func (f *IvfPqIndex) config() fieldConfig {
	return f.settings
}

// ReconcileLayout recovers any unrecorded growing tail segments found in storage.
// Callers must hold the index metadata write lock.
func (f *IvfPqIndex) ReconcileLayout(ctx context.Context, ref *meta.VecIndex) error {
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return err
	}
	stored, err := vectorstore.ListVecSegments(f.storeName)
	if err != nil {
		return err
	}
	for _, segRef := range ref.Segments {
		if _, ok := stored[int64(segRef.Id)]; !ok {
			if segRef.Id == ref.CurrentSegmentId && segRef.Status == vectorstore.StatusGrowing && segRef.Count == 0 {
				continue
			}
			return fmt.Errorf("%w: missing segment %d", ErrVecIndexCorruption, segRef.Id)
		}
	}
	var extra []int
	for id := range stored {
		if id < 0 || id > math.MaxInt {
			return fmt.Errorf("%w: invalid segment %d", ErrVecIndexCorruption, id)
		}
		segmentID := int(id)
		if segmentID >= len(ref.Segments) {
			extra = append(extra, segmentID)
		}
	}
	slices.Sort(extra)
	// A missing empty current segment is legitimate only while it is the tail.
	if len(extra) > 0 {
		if _, ok := stored[int64(ref.CurrentSegmentId)]; !ok {
			return fmt.Errorf("%w: missing segment before unrecorded tail", ErrVecIndexCorruption)
		}
	}
	defer func() {
		ref.Count = 0
		for _, seg := range ref.Segments {
			ref.Count += seg.Count
		}
	}()
	for _, id := range extra {
		err := ctx.Err()
		if err != nil {
			return err
		}
		if id != len(ref.Segments) {
			return fmt.Errorf("%w: non-contiguous segment %d", ErrVecIndexCorruption, id)
		}
		// An orphan native index cannot safely be classified as a growing tail.
		exists, err := f.files.storage.ExistsFile(fmt.Sprintf("%s/%04x/faiss", f.storeName, id))
		if err != nil {
			return err
		}
		if exists {
			return fmt.Errorf("%w: unrecorded sealed segment %d", ErrVecIndexCorruption, id)
		}
		segRef := &meta.VectorSegment{Id: id, Status: vectorstore.StatusGrowing}
		seg, err := openIVFPQSegment(&f.baseIndex, segRef)
		if err != nil {
			return err
		}
		reader, err := seg.openVecStoreReader(ctx, segRef)
		if err != nil {
			seg.Close()
			return err
		}
		if reader == nil {
			seg.Close()
			return fmt.Errorf("%w: empty unrecorded segment %d", ErrVecIndexCorruption, id)
		}
		count, countErr := reader.Count()
		reader.Close()
		seg.Close()
		if countErr != nil {
			return countErr
		}
		segRef.Count = int64(count)
		ref.Segments = append(ref.Segments, segRef)
		ref.CurrentSegmentId = id
	}
	return ctx.Err()
}

func (f *IvfPqIndex) getSegment(segRef *meta.VectorSegment) (*IVFPQSegment, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	if f.closed {
		return nil, ErrClosed
	}
	seg := f.segments[segRef.Id]
	if seg == nil {
		var err error
		seg, err = openIVFPQSegment(&f.baseIndex, segRef)
		if err != nil {
			return nil, err
		}
		f.segments[segRef.Id] = seg
	}
	return seg, nil
}

func (f *IvfPqIndex) Batch(ctx context.Context, ref *meta.VecIndex, vectors [][]float32, addIDs, deleteIDs []int64) (BatchResult, error) {
	var result BatchResult
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return result, err
	}
	if err := validateBatchInput(f.settings.Dims, vectors, addIDs); err != nil {
		return result, err
	}
	defer func() {
		ref.Count = 0
		for _, seg := range ref.Segments {
			ref.Count += seg.Count
		}
	}()
	if err := f.processDel(ctx, ref, deleteIDs); err != nil {
		return result, err
	}
	return result, f.processAdd(ctx, ref, vectors, addIDs)
}

func (f *IvfPqIndex) processDel(ctx context.Context, ref *meta.VecIndex, deleteIDs []int64) error {
	if len(deleteIDs) == 0 {
		return nil
	}
	for _, segRef := range ref.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		seg, err := f.getSegment(segRef)
		if err != nil {
			return err
		}
		ids, err := seg.GetExistsIds(ctx, segRef, deleteIDs)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			continue
		}
		if err := seg.Batch(ctx, segRef, &segBatch{deleteIds: ids}); err != nil {
			return err
		}
	}
	return nil
}

func (f *IvfPqIndex) processAdd(ctx context.Context, ref *meta.VecIndex, vectors [][]float32, addIDs []int64) error {
	if len(addIDs) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	segRef := ref.Segments[ref.CurrentSegmentId]
	seg, err := f.getSegment(segRef)
	if err != nil {
		return err
	}
	if err := seg.Batch(ctx, segRef, &segBatch{addIds: addIDs, addVectors: vectors}); err != nil {
		return err
	}
	if segRef.Count >= config.Global.VectorConfig.IvfPqThreshold {
		id := len(ref.Segments)
		ref.Segments = append(ref.Segments, &meta.VectorSegment{Id: id, Status: vectorstore.StatusGrowing})
		ref.CurrentSegmentId = id
	}
	return nil
}

func (f *IvfPqIndex) Search(ctx context.Context, ref *meta.VecIndex, query []float32, k int64, nprobe int) (map[string]float32, error) {
	if err := checkQueryParams(ctx, &f.baseIndex, ref, query, k); err != nil {
		return nil, err
	}
	results := make([]map[string]float32, len(ref.Segments))
	var workers errgroup.Group
	workers.SetLimit(max(1, config.Global.Shard.GoroutineNum))
	for i, segRef := range ref.Segments {
		workers.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			seg, err := f.getSegment(segRef)
			if err != nil {
				return err
			}
			results[i], err = seg.Search(ctx, segRef, query, k, nprobe)
			return err
		})
	}
	if err := workers.Wait(); err != nil {
		return nil, err
	}
	merged := make(map[string]float32)
	for _, result := range results {
		for id, distance := range result {
			if old, ok := merged[id]; !ok || distance < old {
				merged[id] = distance
			}
		}
	}
	items := make([]DocDistance, 0, len(merged))
	for id, distance := range merged {
		items = append(items, DocDistance{DocID: id, Distance: distance})
	}
	sortDistances(items)
	result := make(map[string]float32)
	for _, item := range items[:min(len(items), int(k))] {
		result[item.DocID] = item.Distance
	}
	return result, ctx.Err()
}

func (f *IvfPqIndex) SearchByIDs(ctx context.Context, ref *meta.VecIndex, query []float32, k int64, ids []string) ([]DocDistance, error) {
	if err := checkQueryParams(ctx, &f.baseIndex, ref, query, k); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	var items []DocDistance
	for _, segRef := range ref.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		seg, err := f.getSegment(segRef)
		if err != nil {
			return nil, err
		}
		result, err := seg.SearchByIDs(ctx, segRef, query, k, ids)
		if err != nil {
			return nil, err
		}
		items = append(items, result...)
	}
	return deduplicateDistances(items, k), ctx.Err()
}

func (f *IvfPqIndex) Seal(ctx context.Context, ref *meta.VecIndex) error {
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return err
	}
	for _, segRef := range ref.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if segRef.Id == ref.CurrentSegmentId || segRef.Status != vectorstore.StatusGrowing || segRef.Count < config.Global.VectorConfig.IvfPqThreshold {
			continue
		}
		seg, err := f.getSegment(segRef)
		if err != nil {
			return err
		}
		if err := seg.Seal(ctx, segRef); err != nil {
			return fmt.Errorf("seal segment %d: %w", segRef.Id, err)
		}
	}
	return ctx.Err()
}

func (f *IvfPqIndex) BuildHNSW(ctx context.Context, ref *meta.VecIndex) error {
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return err
	}
	return fmt.Errorf("build requires HNSW")
}

func (f *IvfPqIndex) Recall(ctx context.Context, ref *meta.VecIndex, count int, k int64, nprobe int) (float32, error) {
	if err := checkIndexState(ctx, &f.baseIndex, ref); err != nil {
		return 0, err
	}
	if count <= 0 || k <= 0 {
		return 0, fmt.Errorf("invalid recall count or k")
	}
	var total float32
	for _, segRef := range ref.Segments {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		seg, err := f.getSegment(segRef)
		if err != nil {
			return 0, err
		}
		value, err := seg.Recall(ctx, segRef, count, k, nprobe)
		if err != nil {
			return 0, err
		}
		total += value
	}
	return total / float32(len(ref.Segments)), ctx.Err()
}

func (f *IvfPqIndex) Close() {
	f.mutex.Lock()
	if f.closed {
		f.mutex.Unlock()
		return
	}
	f.closed = true
	segments := f.segments
	f.segments = nil
	f.mutex.Unlock()

	for _, seg := range segments {
		seg.Close()
	}
}

type HNSWIndex struct {
	baseIndex
	segment *HNSWSegment
}

func (h *HNSWIndex) config() fieldConfig {
	return h.settings
}

func (h *HNSWIndex) Batch(ctx context.Context, ref *meta.VecIndex, vectors [][]float32, addIDs, deleteIDs []int64) (BatchResult, error) {
	var result BatchResult
	if err := checkIndexState(ctx, &h.baseIndex, ref); err != nil {
		return result, err
	}
	if err := validateBatchInput(h.settings.Dims, vectors, addIDs); err != nil {
		return result, err
	}
	_, err := h.segment.Batch(ctx, addIDs, vectors, deleteIDs)
	count, countErr := h.segment.Count(context.WithoutCancel(ctx))
	if countErr == nil {
		ref.Count = count
		ref.Segments[0].Count = count
	}
	need, needErr := h.segment.NeedRebuildHNSW(ctx)
	result.NeedBuildHNSW = need
	return result, errors.Join(err, countErr, needErr)
}

func (h *HNSWIndex) Search(ctx context.Context, ref *meta.VecIndex, query []float32, k int64, nprobe int) (map[string]float32, error) {
	if err := checkQueryParams(ctx, &h.baseIndex, ref, query, k); err != nil {
		return nil, err
	}
	ids, distances, err := h.segment.Search(ctx, query, k)
	if err != nil {
		return nil, err
	}
	result := make(map[string]float32, len(ids))
	for i, id := range ids {
		result[base62.Encode(id)] = distances[i]
	}
	return result, ctx.Err()
}

func (h *HNSWIndex) SearchByIDs(ctx context.Context, ref *meta.VecIndex, query []float32, k int64, ids []string) ([]DocDistance, error) {
	if err := checkQueryParams(ctx, &h.baseIndex, ref, query, k); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	filter := make([]int64, len(ids))
	for i, id := range ids {
		filter[i] = base62.Decode(id)
	}
	matched, distances, err := h.segment.SearchByIDs(ctx, query, k, filter)
	if err != nil {
		return nil, err
	}
	items := make([]DocDistance, 0, len(matched))
	for i, id := range matched {
		items = append(items, DocDistance{
			DocID:    base62.Encode(id),
			Distance: distances[i],
		})
	}
	return deduplicateDistances(items, k), ctx.Err()
}

func (h *HNSWIndex) ReconcileLayout(ctx context.Context, ref *meta.VecIndex) error {
	return checkIndexState(ctx, &h.baseIndex, ref)
}

func (h *HNSWIndex) Seal(ctx context.Context, ref *meta.VecIndex) error {
	if err := checkIndexState(ctx, &h.baseIndex, ref); err != nil {
		return err
	}
	return fmt.Errorf("seal requires IVFPQ")
}

func (h *HNSWIndex) BuildHNSW(ctx context.Context, ref *meta.VecIndex) error {
	if err := checkIndexState(ctx, &h.baseIndex, ref); err != nil {
		return err
	}
	need, err := h.segment.NeedRebuildHNSW(ctx)
	if err != nil {
		return err
	}
	if need {
		return h.segment.BuildHNSW(ctx)
	}
	return ctx.Err()
}

func (h *HNSWIndex) Recall(ctx context.Context, ref *meta.VecIndex, count int, k int64, nprobe int) (float32, error) {
	if err := checkIndexState(ctx, &h.baseIndex, ref); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("recall is not supported for HNSW")
}

func (h *HNSWIndex) Close() {
	h.mutex.Lock()
	if h.closed {
		h.mutex.Unlock()
		return
	}
	h.closed = true
	seg := h.segment
	h.segment = nil
	h.mutex.Unlock()

	if seg != nil {
		seg.Close()
	}
}
