package store

import "sync"

// Locker coordinates operations on indexes by name.
type Locker struct {
	mutex sync.Mutex
	items map[string]*sync.Mutex
}

func newLocker() *Locker {
	return &Locker{
		items: make(map[string]*sync.Mutex),
	}
}

// Lifecycle returns the mutex that serializes owner index opens, creates,
// deletes, and cache cleanup for the same name. It protects acquiring a cache
// reference; using or releasing an existing reference does not require it.
func (locker *Locker) Lifecycle(name string) *sync.Mutex {
	locker.mutex.Lock()
	defer locker.mutex.Unlock()

	lifecycle, ok := locker.items[name]
	if !ok {
		lifecycle = new(sync.Mutex)
		locker.items[name] = lifecycle
	}

	return lifecycle
}
