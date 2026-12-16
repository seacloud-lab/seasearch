package text

import (
	"errors"
	"fmt"

	blugeindex "github.com/blugelabs/bluge/index"
	"github.com/zincsearch/zincsearch/pkg/meta"
)

const (
	ShardIDNeedLatest int64 = -1
	ShardIDNeedUpdate int64 = -2
)

// PreparedBatch holds Bluge batches and timestamps for one target shard.
// ExecuteBatch resolves routing sentinels and applies DeleteOthers to old shards
// only when the target is ShardIDNeedUpdate.
type PreparedBatch struct {
	Batch            *blugeindex.Batch
	DeleteOthers     *blugeindex.Batch
	Timestamps       []int64
	DeleteOperations int
}

// ShardWriteResult accumulates per-second-shard write results across batches,
// including results from partial writes. The store applies statistics after writing.
type ShardWriteResult struct {
	Seconds map[int64]*SecondWriteResult
}

type SecondWriteResult struct {
	DocNum      uint64
	CountValid  bool
	StorageSize uint64
	SizeValid   bool
	Timestamps  []int64
}

// ExecuteBatch writes one prepared batch to its target second shard and cleans
// up old copies when id is ShardIDNeedUpdate. The caller holds the metadata
// write lock and calls RefreshWriteStats after finishing or aborting a window.
func (s *IndexShard) ExecuteBatch(id int64, batch *PreparedBatch, result *ShardWriteResult) error {
	target := id
	if target < 0 {
		target = s.GetLatestShardID()
	}
	writer, err := s.GetWriter(target)
	if err != nil {
		return err
	}
	second := result.second(target)
	// Include attempted timestamps conservatively: an error from Batch does
	// not promise rollback. Wider time bounds are safe; narrower bounds could
	// hide a partially committed document from time-filtered queries.
	second.Timestamps = append(second.Timestamps, batch.Timestamps...)
	err = writer.Batch(batch.Batch)
	if err != nil {
		return fmt.Errorf("write shard %s/%d: %w", s.name, target, err)
	}
	if id == ShardIDNeedUpdate && batch.DeleteOperations > 0 {
		for old := range target {
			writer, err := s.GetWriter(old)
			if err != nil {
				return err
			}
			result.second(old)
			err = writer.Batch(batch.DeleteOthers)
			if err != nil {
				return fmt.Errorf("delete old copies in shard %s/%d: %w", s.name, old, err)
			}
		}
	}
	return nil
}

// RefreshWriteStats reads storage size and document count for every attempted
// second shard in result. Writers remain cached; RefreshWriteStats closes every
// statistics Reader before returning.
func (s *IndexShard) RefreshWriteStats(result *ShardWriteResult) error {
	// Never replace an existing count with zero when reading it fails.
	var errs []error
	for id, second := range result.Seconds {
		writer, err := s.GetWriter(id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		_, second.StorageSize = writer.DirectoryStats()
		second.SizeValid = true
		reader, err := writer.Reader()
		if err != nil {
			second.CountValid = false
			errs = append(errs, fmt.Errorf("read shard %s/%d statistics: %w", s.name, id, err))
			continue
		}
		count, countErr := reader.Count()
		second.CountValid = countErr == nil
		if countErr == nil {
			second.DocNum = count
		}
		reader.Close()
		if countErr != nil {
			errs = append(errs, fmt.Errorf("read shard %s/%d statistics: %w", s.name, id, countErr))
		}
	}
	return errors.Join(errs...)
}

func (r *ShardWriteResult) second(id int64) *SecondWriteResult {
	if r.Seconds == nil {
		r.Seconds = make(map[int64]*SecondWriteResult)
	}
	if r.Seconds[id] == nil {
		r.Seconds[id] = new(SecondWriteResult)
	}
	return r.Seconds[id]
}

// AppendShard publishes a new empty runtime shard and its borrowed metadata
// together. The store must hold its Index metadata mutex exclusively and mark
// metadata dirty first.
// No Writer is opened and no persistence is performed here.
func (s *IndexShard) AppendShard(ref *meta.IndexShard) error {
	s.lock.Lock()
	defer s.lock.Unlock()

	if s.closed {
		return ErrClosed
	}
	if s.options.ReadOnly {
		return ErrReadOnly
	}
	if ref == nil || ref.ID != s.id || ref.ShardNum != int64(len(s.shards)) || len(ref.Shards) != len(s.shards) {
		return fmt.Errorf("inconsistent layout for shard %s", s.name)
	}
	id := int64(len(s.shards))
	ref.Shards = append(ref.Shards, &meta.IndexSecondShard{ID: id})
	ref.ShardNum++
	// First-shard time bounds track the active second shard in the legacy format.
	ref.Stats.DocTimeMin = 0
	ref.Stats.DocTimeMax = 0
	s.shards = append(s.shards, &IndexSecondShard{id: id})
	return nil
}
