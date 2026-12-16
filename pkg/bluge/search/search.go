/* Copyright 2022 Zinc Labs Inc. and Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*     http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
 */

package search

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"

	"github.com/zincsearch/zincsearch/pkg/config"
	"github.com/zincsearch/zincsearch/pkg/meta"
	"github.com/zincsearch/zincsearch/pkg/uquery"
	"github.com/zincsearch/zincsearch/pkg/uquery/fields"
	"github.com/zincsearch/zincsearch/pkg/uquery/source"
	"github.com/zincsearch/zincsearch/pkg/zutils/flex"

	"github.com/blugelabs/bluge"
	"github.com/blugelabs/bluge/analysis"
	"github.com/blugelabs/bluge/search"
	"github.com/blugelabs/bluge/search/aggregations"
	"github.com/blugelabs/bluge/search/highlight"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
)

// SearchAndVisitStoredFields executes a search and returns an iterator over
// the stored fields of each matching document. Each yielded item represents
// one matching document as an iterator of (field name, field value) pairs,
// equivalent to iterating over a map[string][]byte without materializing the
// map.
func SearchAndVisitStoredFields(ctx context.Context, reader *bluge.Reader, request bluge.SearchRequest) flex.Iter[iter.Seq2[string, []byte]] {
	return flex.NewIter(func(yield func(iter.Seq2[string, []byte]) bool) error {
		it, err := reader.Search(ctx, request)
		if err != nil {
			return err
		}
		for {
			match, err := it.Next()
			if err != nil {
				return err
			} else if match == nil {
				break
			}

			seq := func(yield func(string, []byte) bool) {
				err = match.VisitStoredFields(yield)
			}
			if !yield(seq) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// MultiZincSearch searches the given Searchers and may modify query. It closes
// every Searcher before returning.
func MultiZincSearch(
	ctx context.Context,
	query *meta.ZincQuery,
	mappings *meta.Mappings,
	analyzers map[string]*analysis.Analyzer,
	searchers ...Searcher,
) (response *meta.SearchResponse, err error) {
	// We wrap each Searcher in a requestSearcher so that Close can be called
	// safely more than once. searchShard closes its searcher as soon as a shard
	// finishes, and the deferred cleanup below calls Close on every searcher
	// again to close any still-open ones (for example, on early return or in
	// the single-shard path) and collect close errors.
	requestSearchers := make([]*requestSearcher, len(searchers))
	for i, searcher := range searchers {
		requestSearchers[i] = &requestSearcher{Searcher: searcher}
	}
	defer func() {
		for _, searcher := range requestSearchers {
			err = errors.Join(err, searcher.Close())
		}
	}()

	if query == nil {
		return nil, fmt.Errorf("query must not be nil")
	}

	if len(requestSearchers) == 0 {
		return &meta.SearchResponse{Hits: meta.Hits{Hits: []meta.Hit{}}}, nil
	} else if len(requestSearchers) == 1 {
		return getSingleReaderResult(ctx, query, mappings, analyzers, requestSearchers[0])
	}

	requests, results, err := prepareMultiSearch(query, mappings, analyzers, len(requestSearchers))
	if err != nil {
		return nil, err
	}
	if err := collectShardResults(ctx, query, mappings, requestSearchers, requests, results); err != nil {
		return nil, err
	}
	return multiSearchResponse(ctx, query, results)
}

func prepareMultiSearch(
	query *meta.ZincQuery,
	mappings *meta.Mappings,
	analyzers map[string]*analysis.Analyzer,
	shardCount int,
) ([]bluge.SearchRequest, *shardResults, error) {
	results := &shardResults{
		bucket: search.NewBucket("", map[string]search.Aggregation{"duration": aggregations.Duration()}),
		from:   query.From,
		size:   query.Size,
	}
	// Apply the offset after merging results from all shards.
	query.Size += query.From
	query.From = 0

	if err := uquery.NormalizeQuery(query, mappings, analyzers); err != nil {
		return nil, nil, err
	}

	// Parse all shard requests before starting any goroutines.
	requests := make([]bluge.SearchRequest, shardCount)
	for i := range requests {
		req, err := uquery.ParseQueryDSL(query, mappings, analyzers)
		if err != nil {
			return nil, nil, err
		}
		requests[i] = req
	}
	if req, ok := requests[0].(*bluge.TopNSearch); ok {
		results.sort = req.SortOrder().Copy()
	}
	return requests, results, nil
}

func collectShardResults(
	ctx context.Context,
	query *meta.ZincQuery,
	mappings *meta.Mappings,
	searchers []*requestSearcher,
	requests []bluge.SearchRequest,
	results *shardResults,
) error {
	docs := make(chan searchDocument, len(searchers)*10)
	aggs := make(chan *search.Bucket, len(searchers))

	var mergers sync.WaitGroup
	mergers.Go(func() {
		for doc := range docs {
			results.docs = append(results.docs, doc)
		}
	})
	mergers.Go(func() {
		for agg := range aggs {
			results.bucket.Merge(agg)
		}
	})

	var workers errgroup.Group
	workers.SetLimit(config.Global.Shard.GoroutineNum)
	for i, searcher := range searchers {
		workers.Go(func() error {
			return searchShard(ctx, query, mappings, searcher, requests[i], docs, aggs)
		})
	}
	err := workers.Wait()
	close(docs)
	close(aggs)
	mergers.Wait()
	if err != nil {
		return err
	}
	return ctx.Err()
}

func searchShard(
	ctx context.Context,
	query *meta.ZincQuery,
	mappings *meta.Mappings,
	searcher *requestSearcher,
	request bluge.SearchRequest,
	docs chan<- searchDocument,
	aggs chan<- *search.Bucket,
) error {
	defer searcher.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	matches, err := searcher.Search(ctx, request)
	if err != nil {
		return err
	}
	for {
		match, err := matches.Next()
		if err != nil || match == nil {
			aggs <- matches.Aggregations()
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		hit, err := visitMatchedDoc(match, query, mappings)
		if err != nil {
			return err
		}
		select {
		case docs <- searchDocument{hit: &hit, match: match}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func multiSearchResponse(ctx context.Context, query *meta.ZincQuery, results *shardResults) (*meta.SearchResponse, error) {
	start := min(max(0, results.from), len(results.docs))
	count := min(max(0, results.size), len(results.docs)-start)
	if count > 0 {
		slices.SortFunc(results.docs, func(a, b searchDocument) int {
			return results.sort.Compare(a.match, b.match)
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	bucket := results.bucket
	bucket.Aggregation("duration").Finish()
	resp := &meta.SearchResponse{
		Took: int(bucket.Duration().Milliseconds()),
		Hits: meta.Hits{
			Hits:     make([]meta.Hit, 0, count),
			Total:    meta.Total{Value: int(bucket.Count())},
			MaxScore: bucket.Metric("max_score"),
		},
	}
	for _, doc := range results.docs[start : start+count] {
		resp.Hits.Hits = append(resp.Hits.Hits, *doc.hit)
	}
	if err := uquery.FormatResponse(resp, query, bucket); err != nil {
		log.Error().Msgf("search.MultiSearch: error format response: %s", err.Error())
	}
	return resp, nil
}

// requestSearcher lets workers close their Searchers as soon as they finish.
// The cleanup in MultiZincSearch closes only those that are still open.
type requestSearcher struct {
	Searcher
	once sync.Once
	err  error
}

func (s *requestSearcher) Close() error {
	s.once.Do(func() { s.err = s.Searcher.Close() })
	return s.err
}

func getSingleReaderResult(ctx context.Context,
	query *meta.ZincQuery,
	mappings *meta.Mappings,
	analyzers map[string]*analysis.Analyzer,
	reader Searcher) (*meta.SearchResponse, error) {
	err := uquery.NormalizeQuery(query, mappings, analyzers)
	if err != nil {
		return nil, err
	}
	req, err := uquery.ParseQueryDSL(query, mappings, analyzers)
	if err != nil {
		return nil, err
	}
	dmi, err := reader.Search(ctx, req)
	if err != nil {
		return nil, err
	}
	resp := &meta.SearchResponse{
		Hits: meta.Hits{Hits: []meta.Hit{}},
	}

	next, err := dmi.Next()
	for err == nil && next != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hit, err2 := visitMatchedDoc(next, query, mappings)
		if err2 != nil {
			err = err2
			break
		}
		resp.Hits.Hits = append(resp.Hits.Hits, hit)
		next, err = dmi.Next()
	}
	if err != nil {
		return nil, fmt.Errorf("search.MultiSearch: error iterating results: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp.Took = int(dmi.Aggregations().Duration().Milliseconds())
	resp.Hits.Total = meta.Total{Value: int(dmi.Aggregations().Count())}
	resp.Hits.MaxScore = dmi.Aggregations().Metric("max_score")
	if err := uquery.FormatResponse(resp, query, dmi.Aggregations()); err != nil {
		log.Error().Msgf("search.MultiSearch: error format response: %s", err.Error())
	}

	return resp, nil
}

// visitMatchedDoc
// visit matched document's all fields, this must be called before reader close.
func visitMatchedDoc(next *search.DocumentMatch, query *meta.ZincQuery, mappings *meta.Mappings) (meta.Hit, error) {
	// highlight
	var highlighter *highlight.SimpleHighlighter
	if query.Highlight != nil {
		if len(query.Highlight.PreTags) > 0 && len(query.Highlight.PostTags) > 0 {
			highlighter = highlight.NewHTMLHighlighterTags(query.Highlight.PreTags[0], query.Highlight.PostTags[0])
		} else {
			highlighter = highlight.NewHTMLHighlighter()
		}
	}

	var id string
	var indexName string

	var sourceData map[string]interface{}
	var fieldsData map[string]interface{}
	var highlightData map[string]interface{}
	if query.Highlight != nil {
		highlightData = make(map[string]interface{})
	}
	err := next.VisitStoredFields(func(field string, value []byte) bool {
		switch field {
		case "_id":
			id = string(value)
		case "_index":
			indexName = string(value)
		case "_source":
			sourceData = source.Response(query.Source.(*meta.Source), value)
			if query.Fields != nil {
				fieldsData = fields.Response(query.Fields.([]*meta.Field), value, mappings)
			}
		default:
			// highlight
			if query.Highlight != nil && query.Highlight.Fields != nil {
				if options, ok := query.Highlight.Fields[field]; ok {
					if v, ok := next.Locations[field]; ok {
						if len(options.PreTags) > 0 && len(options.PostTags) > 0 {
							highlighter := highlight.NewHTMLHighlighterTags(options.PreTags[0], options.PostTags[0])
							highlightData[field] = highlighter.BestFragments(v, value, options.NumberOfFragments)
						} else {
							highlightData[field] = highlighter.BestFragments(v, value, options.NumberOfFragments)
						}
					}
				}
			}
		}

		return true
	})
	if err != nil {
		return meta.Hit{}, fmt.Errorf("search.MultiSearch: error accessing stored fields: %w", err)
	}

	hit := meta.Hit{
		Index:     indexName,
		Type:      "_doc",
		ID:        id,
		Score:     next.Score,
		Source:    sourceData,
		Fields:    fieldsData,
		Highlight: highlightData,
	}
	if query.Explain {
		hit.Explain = next.Explanation
	}

	return hit, nil
}

type searchDocument struct {
	hit   *meta.Hit
	match *search.DocumentMatch
}

type shardResults struct {
	from   int
	size   int
	docs   []searchDocument
	bucket *search.Bucket
	sort   search.SortOrder
}
