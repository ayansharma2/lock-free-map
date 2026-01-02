package _map

type Map[T any] interface {
	Get(key string) (T, error)
	Put(key string, value T)
}
