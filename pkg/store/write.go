package store

import (
	"errors"
	"fmt"

	"github.com/zincsearch/zincsearch/pkg/config"
	"github.com/zincsearch/zincsearch/pkg/meta"
	"github.com/zincsearch/zincsearch/pkg/store/text"
)

// commit writes the operations in bounded batches, then updates and saves
// metadata even if a batch failed after a partial write. The caller must hold
// index.mutex's write lock throughout.
func (index *Index) commit(shard *text.IndexShard, operations []text.Operation) error {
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
		batches, err := text.PrepareBatches(index.name, index.ref.Mappings, index.analyzers, index.ref.VecIndexes, operations[start:end])
		if err != nil {
			errs = append(errs, fmt.Errorf("prepare first shard %s: %w", shard.GetID(), err))
			break
		}
		if err := shard.ExecuteBatches(batches, &result); err != nil {
			errs = append(errs, fmt.Errorf("write first shard %s: %w", shard.GetID(), err))
		}
		// A text error must not discard earlier confirmed target batches.
		for _, actions := range result.ReadyVectors {
			if err := index.batchVectors(actions); err != nil {
				errs = append(errs, fmt.Errorf("first shard %s: %w", shard.GetID(), err))
				break
			}
		}
		result.ReadyVectors = nil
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
