package service

import (
	m "custommap/map"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"
)

type Impl[T any] struct {
	Active *Map[T]
}

type Map[T any] struct {
	len  int
	rows []*Row[T]
}

func NewImpl[T any]() *Impl[T] {
	go func() {
		for {
			time.Sleep(5 * time.Second)
			fmt.Println(maxLength)
		}

	}()
	return &Impl[T]{
		Active: &Map[T]{
			len:  1000000,
			rows: make([]*Row[T], 1000000),
		},
	}
}

var notFound = errors.New("not Found")

func assertImpl[T any]() {
	var _ m.Map[T] = (*Impl[T])(nil)
}

type Item[T any] struct {
	Value T
	Key   string
}

type Row[T any] struct {
	End    *Item[T]
	Hashes []uint64
	Keys   []string
	Items  []*Item[T]
	Size   int
	sync.Mutex
}

var maxLength int

func (r *Row[T]) insert(item *Item[T]) {
	r.Lock()
	defer r.Unlock()
	r.Items = append(r.Items, item)
	maxLength = max(len(r.Items), maxLength)
	r.Keys = append(r.Keys, item.Key)
	r.Hashes = append(r.Hashes, hashString(item.Key))
}

func hashString(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}

func (i *Impl[T]) Get(key string) (T, error) {
	hash := i.hashFunction(key)
	row := i.Active.rows[hash]
	if row == nil {
		var zero T
		return zero, notFound
	}
	if row.Items == nil {
		var zero T
		return zero, notFound
	}
	hashKey := hashString(key)
	for i := range row.Hashes {
		if row.Hashes[i] == hashKey && row.Keys[i] == key {
			return row.Items[i].Value, nil
		}
	}
	var zero T
	return zero, notFound
}

func (i *Impl[T]) Put(key string, value T) {
	hash := i.hashFunction(key)
	if i.Active.rows[hash] == nil {
		i.Active.rows[hash] = &Row[T]{}
	}
	i.Active.rows[hash].insert(&Item[T]{Value: value, Key: key})
}

func (i *Impl[T]) hashFunction(key string) int {
	var hash int
	for i := 0; i < len(key); i++ {
		hash = hash*31 + int(key[i])
	}
	hash = hash % i.Active.len
	if hash < 0 {
		return -hash
	}
	return hash
}
