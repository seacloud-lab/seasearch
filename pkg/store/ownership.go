package store

import (
	"errors"
	"fmt"

	"github.com/zincsearch/zincsearch/pkg/cluster"
)

// cleanUnassigned copies index names under the Locker mutex to include loads
// that have not entered the cache yet. It releases that mutex before checking
// current assignments. It rechecks ownership under the lifecycle lock and, if
// it finds an unassigned cache entry, again after existing references are
// released. Failed cleanup is not queued for retry.
func (cache *Cache) cleanUnassigned() error {
	locker.mutex.Lock()
	names := make([]string, 0, len(locker.items))
	for name := range locker.items {
		names = append(names, name)
	}
	locker.mutex.Unlock()

	var errs []error
	for _, name := range names {
		select {
		case <-closer.HasBeenClosed():
			return errors.Join(errs...)
		default:
		}
		if cluster.AssignCheck(name) {
			continue
		}
		err := cache.cleanUnassignedIndex(name)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (cache *Cache) cleanUnassignedIndex(name string) error {
	lifecycle := locker.Lifecycle(name)
	lifecycle.Lock()
	defer lifecycle.Unlock()

	select {
	case <-closer.HasBeenClosed():
		return nil
	default:
	}
	if cluster.AssignCheck(name) {
		return nil
	}

	cache.mutex.Lock()
	item, ok := cache.items[name]
	if !ok {
		cache.mutex.Unlock()
		return nil
	}
	idle := item.idle
	cache.mutex.Unlock()

	// The lifecycle lock keeps this entry stable and excludes new
	// acquisitions. Release needs neither this lock nor the metadata lock.
	select {
	case <-closer.HasBeenClosed():
		return nil
	case <-idle:
	}
	select {
	case <-closer.HasBeenClosed():
		return nil
	default:
	}
	if cluster.AssignCheck(name) {
		return nil
	}
	index := item.index
	// Retain the only current metadata on save failure. A later assignment hint,
	// ordinary TTL eviction or Stop may try again; there is no periodic retry.
	err := writeIndex(index)
	if err != nil {
		return fmt.Errorf("unassign index %s: %w", name, err)
	}
	cache.Del(name)
	index.closeResources()
	return nil
}
