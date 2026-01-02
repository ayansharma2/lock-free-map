package main

import (
	"encoding/json"
	"log"
	"net/http"
	_ "net/http/pprof"
	"sync"
)

// HashMap with thread-safe operations
type HashMap struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewHashMap() *HashMap {
	return &HashMap{
		data: make(map[string]string),
	}
}

func (h *HashMap) Set(key, value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.data[key] = value
}

func (h *HashMap) Get(key string) (string, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	value, exists := h.data[key]
	return value, exists
}

// Request/Response structs
type SetRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type GetResponse struct {
	Value string `json:"value"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

var hashMap = NewHashMap()

func setHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req SetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "Invalid JSON"})
		return
	}

	if req.Key == "" {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "Key cannot be empty"})
		return
	}

	hashMap.Set(req.Key, req.Value)
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func getHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "Key parameter required"})
		return
	}

	value, exists := hashMap.Get(key)
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "Key not found"})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(GetResponse{Value: value})
}

func main() {

	http.HandleFunc("/set", setHandler)
	http.HandleFunc("/get", getHandler)

	port := ":8080"
	log.Printf("Server starting on port %s", port)
	if err := http.ListenAndServe(port, nil); err != nil {
		log.Fatal(err)
	}
}
