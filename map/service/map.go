package service

import (
	"errors"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"

	m "custommap/map"
)

const (
	initialBuckets   = 8
	bucketGrowFactor = 8
	maxChainLength   = 4
)

type Impl[T any] struct {
	active           atomic.Pointer[Map[T]]
	secondary        atomic.Pointer[Map[T]]
	isResizing       atomic.Bool
	TransferProgress atomic.Pointer[TransferProgress]
}

type TransferProgress struct {
	TransferMap         []int64
	IsSecondaryMapReady bool
}

type Map[T any] struct {
	Len       int
	RowLength []atomic.Int64
	rows      []*Row[T]
}

type Row[T any] struct {
	Len   atomic.Int64
	Items atomic.Pointer[Item[T]]
}

func NewImpl[T any]() *Impl[T] {
	i := &Impl[T]{}
	activeMap := &Map[T]{
		Len:  initialBuckets,
		rows: make([]*Row[T], initialBuckets),
	}
	for index := range activeMap.rows {
		newRow := &Row[T]{}
		newRow.Items.Store(&Item[T]{})
		newRow.Len.Add(1)
		activeMap.rows[index] = newRow
	}
	i.active.Store(activeMap)
	return i
}

var notFound = errors.New("not Found")

func assertImpl[T any]() {
	var _ m.Map[T] = (*Impl[T])(nil)
}

type Item[T any] struct {
	Value atomic.Pointer[T]
	Key   string
	Hash  uint64
	Next  atomic.Pointer[Item[T]]
}

func (i *Item[T]) copy() *Item[T] {
	newItem := &Item[T]{
		Key:  i.Key,
		Hash: i.Hash,
	}
	newItem.Value.Store(i.Value.Load())
	return newItem
}

func (i *Impl[T]) Get(key string) (T, error) {
	hash := xxhash.Sum64String(key)
	currentMap := i.active.Load()
	bucket := int(hash % uint64(currentMap.Len))
	item := currentMap.rows[bucket].Items.Load()
	for item != nil {
		if item.Hash == hash && item.Key == key {
			return *item.Value.Load(), nil
		}
		item = item.Next.Load()
	}
	var zero T
	return zero, notFound
}

func (i *Impl[T]) Put(key string, value T) {
	hash := xxhash.Sum64String(key)
	valuePtr := &value

	for {
		currentActive := i.active.Load()
		bucket := int(hash % uint64(currentActive.Len))

		newItem := &Item[T]{Key: key, Hash: hash}
		newItem.Value.Store(valuePtr)
		i.addToMapWithBucket(currentActive, bucket, newItem)

		if i.isResizing.Load() {
			if tp := i.TransferProgress.Load(); tp != nil && tp.IsSecondaryMapReady {
				if currentSecondary := i.secondary.Load(); currentSecondary != nil {
					secondaryBucket := int(hash % uint64(currentSecondary.Len))
					secondaryItem := &Item[T]{Key: key, Hash: hash}
					secondaryItem.Value.Store(valuePtr)
					i.addToMapWithBucket(currentSecondary, secondaryBucket, secondaryItem)
				}
			}
		}

		if i.active.Load() == currentActive {
			return
		}
	}
}

func (i *Impl[T]) addToMapWithBucket(currentMap *Map[T], bucket int, newItem *Item[T]) {
	item := currentMap.rows[bucket].Items.Load()
	valuePtr := newItem.Value.Load()

	for item.Next.Load() != nil {
		if item.Hash == newItem.Hash && item.Key == newItem.Key {
			item.Value.Store(valuePtr)
			return
		}
		item = item.Next.Load()
	}
	if item.Hash == newItem.Hash && item.Key == newItem.Key {
		item.Value.Store(valuePtr)
		return
	}

	for !item.Next.CompareAndSwap(nil, newItem) {
		newNext := item.Next.Load()
		if newNext != nil {
			item = newNext
		}
	}
	if currentMap.rows[bucket].Len.Add(1) >= maxChainLength {
		go i.IncreaseBucketCount(i.active.Load().Len * bucketGrowFactor)
	}
}

func (i *Impl[T]) addToMap(currentMap *Map[T], newItem *Item[T]) {
	if currentMap == nil {
		return
	}
	bucket := int(newItem.Hash % uint64(currentMap.Len))
	i.addToMapWithBucket(currentMap, bucket, newItem)
}

func (i *Impl[T]) IncreaseBucketCount(newBucketCount int) {
	if !i.TransferProgress.CompareAndSwap(nil, &TransferProgress{}) {
		return
	}
	i.isResizing.Store(true)

	currentActive := i.active.Load()
	if currentActive.Len >= newBucketCount {
		i.isResizing.Store(false)
		i.TransferProgress.Store(nil)
		return
	}

	newSecondary := &Map[T]{
		Len:  newBucketCount,
		rows: make([]*Row[T], newBucketCount),
	}
	for index := range newSecondary.rows {
		newRow := &Row[T]{}
		newRow.Items.Store(&Item[T]{})
		newRow.Len.Add(1)
		newSecondary.rows[index] = newRow
	}
	i.secondary.Store(newSecondary)
	i.TransferProgress.Store(&TransferProgress{
		IsSecondaryMapReady: true,
	})

	initMap := make([]int64, currentActive.Len)
	for idx, row := range currentActive.rows {
		initMap[idx] = row.Len.Load()
	}

	i.TransferProgress.Store(&TransferProgress{
		TransferMap:         initMap,
		IsSecondaryMapReady: true,
	})

	for index, row := range currentActive.rows {
		var j int64
		item := row.Items.Load()
		for j = 0; j < initMap[index]; j++ {
			i.addToMap(i.secondary.Load(), item.copy())
			item = item.Next.Load()
		}
	}
	i.active.Store(i.secondary.Load())
	i.isResizing.Store(false)
	i.TransferProgress.Store(nil)
	i.secondary.Store(nil)
}
