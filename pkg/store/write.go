package store

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/blugelabs/bluge"
	blugeindex "github.com/blugelabs/bluge/index"
	"github.com/zincsearch/zincsearch/pkg/config"
	"github.com/zincsearch/zincsearch/pkg/meta"
	"github.com/zincsearch/zincsearch/pkg/store/text"
	"github.com/zincsearch/zincsearch/pkg/vector"
)

// writeOperation holds normalized data for one document write or delete within
// one already selected first shard. Delete operations need no document.
type writeOperation struct {
	docID    string
	action   string
	shardID  int64
	document *text.Document
}

type mergedOperation struct {
	first string
	last  writeOperation
}

type targetBatch struct {
	text    *text.PreparedBatch
	vectors []*vector.VecAction
}

type textAction uint8

const (
	textNone textAction = iota
	textInsert
	textUpdate
	textDelete
)

// commit writes the operations in bounded batches, then updates and saves
// metadata even if a batch failed after a partial write. The caller must hold
// index.mutex's write lock throughout.
func (index *Index) commit(shard *text.IndexShard, operations []writeOperation) error {
	batchSize := config.Global.BatchSize
	if batchSize <= 0 {
		return errors.Join(fmt.Errorf("batch size must be positive"), index.save())
	}
	if len(operations) > 0 {
		if err := index.prepareVectors(); err != nil {
			return errors.Join(err, index.save())
		}
	}

	var result text.ShardWriteResult
	var errs []error
	for start := 0; start < len(operations); {
		end := start + min(batchSize, len(operations)-start)
		batches, err := index.prepareBatches(operations[start:end])
		if err != nil {
			errs = append(errs, fmt.Errorf("prepare first shard %s: %w", shard.GetID(), err))
			break
		}
		var readyVectors [][]*vector.VecAction
		for _, id := range slices.Sorted(maps.Keys(batches)) {
			batch := batches[id]
			if batch.text != nil {
				if err := shard.ExecuteBatch(id, batch.text, &result); err != nil {
					errs = append(errs, fmt.Errorf("write first shard %s: %w", shard.GetID(), err))
					break
				}
			}
			if len(batch.vectors) > 0 {
				readyVectors = append(readyVectors, batch.vectors)
			}
		}
		if err := shard.RefreshWriteStats(&result); err != nil {
			errs = append(errs, fmt.Errorf("write first shard %s: %w", shard.GetID(), err))
		}
		// A text error must not discard earlier confirmed target batches.
		for _, actions := range readyVectors {
			if err := index.batchVectors(actions); err != nil {
				errs = append(errs, fmt.Errorf("first shard %s: %w", shard.GetID(), err))
				break
			}
		}
		if len(errs) > 0 {
			break
		}
		start = end
	}

	ref := index.ref.Shards[shard.GetID()]
	if err := index.applyWriteResults(shard, ref, result.Seconds); err != nil {
		errs = append(errs, err)
	}
	if index.dirty {
		index.ref.Stats.DocNum = ref.Stats.DocNum
		index.ref.Stats.StorageSize = ref.Stats.StorageSize
	}
	return errors.Join(append(errs, index.save())...)
}

// prepareBatches merges repeated operations for the same document within one
// target shard and window: the first action determines insert versus update
// semantics, and the last action and payload determine the final effect.
// The caller holds index.mutex's write lock throughout.
func (index *Index) prepareBatches(operations []writeOperation) (map[int64]*targetBatch, error) {
	groups := make(map[int64]map[string]*mergedOperation)
	order := make([]*mergedOperation, 0, len(operations))
	for _, op := range operations {
		switch op.action {
		case meta.ActionTypeInsert, meta.ActionTypeUpdate, meta.ActionTypeDelete, meta.ActionTypeDeleteVecOnly:
		default:
			return nil, fmt.Errorf("invalid document action %q", op.action)
		}
		if op.shardID < text.ShardIDNeedUpdate {
			return nil, fmt.Errorf("invalid second shard ID %d", op.shardID)
		}
		group := groups[op.shardID]
		if group == nil {
			group = make(map[string]*mergedOperation)
			groups[op.shardID] = group
		}
		merged := group[op.docID]
		if merged == nil {
			merged = &mergedOperation{first: op.action}
			group[op.docID] = merged
			order = append(order, merged)
		}
		merged.last = op
	}

	batches := make(map[int64]*targetBatch, len(groups))
	for _, merged := range order {
		op := merged.last
		textAct, vecAct := mergeActions(merged.first, op.action)
		if textAct == textNone && vecAct == vector.None {
			continue
		}
		batch := batches[op.shardID]
		if batch == nil {
			batch = &targetBatch{}
			batches[op.shardID] = batch
		}
		if textAct != textNone {
			if batch.text == nil {
				batch.text = &text.PreparedBatch{
					Batch:        blugeindex.NewBatch(),
					DeleteOthers: blugeindex.NewBatch(),
				}
			}
			prepared := batch.text
			switch textAct {
			case textDelete:
				id := bluge.Identifier(op.docID)
				prepared.Batch.Delete(id)
				prepared.DeleteOthers.Delete(id)
				prepared.DeleteOperations++
			case textInsert, textUpdate:
				bdoc, err := text.BuildDocument(index.name, op.docID, op.document, index.ref.Mappings, index.analyzers)
				if err != nil {
					return nil, err
				}
				if textAct == textInsert {
					prepared.Batch.Insert(bdoc)
				} else {
					prepared.Batch.Update(bdoc.ID(), bdoc)
					prepared.DeleteOthers.Delete(bdoc.ID())
					prepared.DeleteOperations++
				}
				prepared.Timestamps = append(prepared.Timestamps, op.document.Timestamp)
			}
		}
		switch vecAct {
		case vector.Delete:
			for field := range index.ref.VecIndexes {
				batch.vectors = append(batch.vectors, &vector.VecAction{
					DocId:  op.docID,
					Action: vecAct,
					Index:  index.name,
					Field:  field,
				})
			}
		case vector.Insert, vector.Update:
			actions, err := index.appendVectorActions(batch.vectors, op, vecAct)
			if err != nil {
				return nil, err
			}
			batch.vectors = actions
		}
	}
	return batches, nil
}

// appendVectorActions uses the same mapping as BuildDocument. Preparing later
// documents in this request may have changed a field's mapping.
func (index *Index) appendVectorActions(actions []*vector.VecAction, op writeOperation, action vector.Action) ([]*vector.VecAction, error) {
	for field, value := range op.document.Fields {
		if value == nil {
			continue
		}
		prop, ok := index.ref.Mappings.GetProperty(field)
		if !ok || !prop.Index || prop.Type != "vector" {
			continue
		}
		values, ok := value.([]any)
		if !ok || len(values) != prop.Dims {
			return nil, fmt.Errorf("invalid prepared vector field %s", field)
		}
		vec := make([]float32, len(values))
		for i, value := range values {
			number, ok := value.(float64)
			if !ok {
				return nil, fmt.Errorf("invalid prepared vector field %s at %d", field, i)
			}
			vec[i] = float32(number)
		}
		actions = append(actions, &vector.VecAction{
			DocId:  op.docID,
			Action: action,
			Index:  index.name,
			Field:  field,
			Vector: vec,
		})
	}
	return actions, nil
}

func mergeActions(first, last string) (textAction, vector.Action) {
	switch last {
	case meta.ActionTypeInsert, meta.ActionTypeUpdate:
		if first == meta.ActionTypeInsert {
			return textInsert, vector.Insert
		}
		return textUpdate, vector.Update
	case meta.ActionTypeDelete:
		if first == meta.ActionTypeInsert {
			return textNone, vector.None
		}
		return textDelete, vector.Delete
	case meta.ActionTypeDeleteVecOnly:
		return textNone, vector.Delete
	default:
		return textNone, vector.None
	}
}

// applyWriteResults updates statistics and checks for second-shard expansion
// once after all batches. The caller holds index.mutex's write lock.
func (index *Index) applyWriteResults(shard *text.IndexShard, ref *meta.IndexShard, results map[int64]*text.SecondWriteResult) error {
	if len(results) == 0 {
		return nil
	}
	index.dirty = true
	for id, result := range results {
		stats := &ref.Shards[id].Stats
		if result.CountValid {
			stats.DocNum = result.DocNum
		}
		if result.SizeValid {
			stats.StorageSize = result.StorageSize
		}
		for _, timestamp := range result.Timestamps {
			includeTimestamp(stats, timestamp)
		}
	}

	ref.Stats.DocNum, ref.Stats.StorageSize = 0, 0
	for _, second := range ref.Shards {
		ref.Stats.DocNum += second.Stats.DocNum
		ref.Stats.StorageSize += second.Stats.StorageSize
	}
	latest := ref.Shards[len(ref.Shards)-1]
	ref.Stats.DocTimeMin = latest.Stats.DocTimeMin
	ref.Stats.DocTimeMax = latest.Stats.DocTimeMax
	if result := results[latest.ID]; result != nil && result.SizeValid && latest.Stats.StorageSize > uint64(config.Global.Shard.MaxSize) {
		return shard.AppendShard(ref)
	}
	return nil
}

func includeTimestamp(stats *meta.IndexStat, timestamp int64) {
	if stats.DocTimeMin == 0 || timestamp < stats.DocTimeMin {
		stats.DocTimeMin = timestamp
	}
	if stats.DocTimeMax == 0 || timestamp > stats.DocTimeMax {
		stats.DocTimeMax = timestamp
	}
}
