package text

import (
	"context"
	"fmt"

	"github.com/blugelabs/bluge/analysis"
	zincsearch "github.com/zincsearch/zincsearch/pkg/bluge/search"
	"github.com/zincsearch/zincsearch/pkg/meta"
	"github.com/zincsearch/zincsearch/pkg/uquery"
	"github.com/zincsearch/zincsearch/pkg/uquery/timerange"
)

// SearchTarget specifies a text index and its shards. An empty SecondShardIDs
// list selects all shards within the query's time range.
type SearchTarget struct {
	Index          *Index
	Shards         map[string]*meta.IndexShard
	SecondShardIDs []int
}

// Search runs a full-text query across the targets and closes all Readers before
// returning. The caller must hold the Index references and metadata locks until
// Search returns. Search may modify query. It only reads mappings, analyzers,
// and stats. Nil stats uses ordinary scoring.
func Search(ctx context.Context, query *meta.ZincQuery, mappings *meta.Mappings, analyzers map[string]*analysis.Analyzer, stats *zincsearch.UnifiedStats, targets ...SearchTarget) (*meta.SearchResponse, error) {
	if query == nil {
		return nil, fmt.Errorf("query must not be nil")
	}
	if err := uquery.NormalizeQuery(query, mappings, analyzers); err != nil {
		return nil, err
	}
	// Validate the query even if no shards match.
	if _, err := uquery.ParseQueryDSL(query, mappings, analyzers); err != nil {
		return nil, err
	}

	timeMin, timeMax := timerange.Query(query.Query)
	var searchers []zincsearch.Searcher
	for _, target := range targets {
		var bases []*SimpleSearcher
		if len(target.SecondShardIDs) == 0 {
			bases = target.Index.GetSearchers(target.Shards, timeMin, timeMax)
		} else {
			bases = target.Index.GetSearchersByID(target.Shards, timeMin, timeMax, target.SecondShardIDs...)
		}
		for _, base := range bases {
			if stats == nil {
				searchers = append(searchers, base)
			} else {
				searchers = append(searchers, NewUnifiedSearcher(base, stats))
			}
		}
	}
	return zincsearch.MultiZincSearch(ctx, query, mappings, analyzers, searchers...)
}
