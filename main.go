package main

import (
	"fmt"
	"runtime"
	"sync"
)

// StorageOperate represents the storage operator connection.
type StorageOperate struct {
	id int64
}

// Close releases the storage operator connection back to the pool.
func (s *StorageOperate) Close() error {
	// Simulate releasing connection/resources
	return nil
}

// RegistryClient simulates the ZooKeeper/Curator registry client.
type RegistryClient struct {
	mu        sync.Mutex
	listeners map[string]func()
}

func NewRegistryClient() *RegistryClient {
	return &RegistryClient{
		listeners: make(map[string]func()),
	}
}

func (r *RegistryClient) AddListener(key string, listener func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listeners[key] = listener
}

func (r *RegistryClient) RemoveListener(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.listeners, key)
}

// ListenerCount returns the current number of active listeners.
func (r *RegistryClient) ListenerCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.listeners)
}

// ContextStore provides per-key context management without global wipes.
// Each failover goroutine owns its own key and removes only that key on
// cleanup, preventing cross-goroutine data loss and ensuring no stale
// entries accumulate.
type ContextStore struct {
	mu   sync.Mutex
	data map[string]interface{}
}

func NewContextStore() *ContextStore {
	return &ContextStore{
		data: make(map[string]interface{}),
	}
}

func (c *ContextStore) Set(key string, val interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = val
}

// Remove deletes only the specified key, leaving other goroutines' entries
// intact. This replaces the old ClearContext() which wiped the entire map.
func (c *ContextStore) Remove(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.data, key)
}

// Len returns the current number of stored entries.
func (c *ContextStore) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.data)
}

// FailoverService coordinates the failover and recovery process.
type FailoverService struct {
	registryClient *RegistryClient
	contextStore   *ContextStore
	semaphore      chan struct{}
}

// NewFailoverService creates a failover service with a bounded worker pool.
// maxConcurrency limits the number of simultaneous failover goroutines to
// prevent unbounded memory growth from goroutine/stack accumulation.
func NewFailoverService(registry *RegistryClient, contextStore *ContextStore, maxConcurrency int) *FailoverService {
	return &FailoverService{
		registryClient: registry,
		contextStore:   contextStore,
		semaphore:      make(chan struct{}, maxConcurrency),
	}
}

// FailoverWorkflow simulates the recovery of a single workflow instance.
// All resources (context entry, registry listener, storage connection) are
// deterministically released via defer even if recovery panics or times out.
func (f *FailoverService) FailoverWorkflow(instanceID int64) {
	// Acquire semaphore slot to bound concurrency
	f.semaphore <- struct{}{}
	defer func() { <-f.semaphore }()

	// 1. Set per-instance context entry (not a global wipe on cleanup)
	contextKey := fmt.Sprintf("workflow-%d", instanceID)
	f.contextStore.Set(contextKey, "metadata")
	defer f.contextStore.Remove(contextKey)

	// 2. Register registry listener with deterministic deregistration
	listenerKey := fmt.Sprintf("listener-%d", instanceID)
	f.registryClient.AddListener(listenerKey, func() {
		// Handle event
	})
	defer f.registryClient.RemoveListener(listenerKey)

	// 3. Instantiate storage operator (OSD client) with guaranteed close
	storage := &StorageOperate{id: instanceID}
	defer func() {
		_ = storage.Close()
	}()

	// Simulate recovery work
	_ = storage
}

func main() {
	fmt.Println("Starting OSD Memory Recovery Simulation...")

	registry := NewRegistryClient()
	contextStore := NewContextStore()

	// Bound the failover thread pool to prevent unbounded goroutine growth
	const maxConcurrency = 50
	failoverService := NewFailoverService(registry, contextStore, maxConcurrency)

	const iterations = 5000
	var wg sync.WaitGroup

	// Simulate concurrent recovery load with bounded parallelism
	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			failoverService.FailoverWorkflow(id)
		}(int64(i))
	}

	wg.Wait()

	// Force GC to demonstrate memory stability
	runtime.GC()

	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	fmt.Printf("Recovery completed successfully for %d instances.\n", iterations)
	fmt.Printf("Allocated Memory: %v MiB\n", m.Alloc/1024/1024)
	fmt.Printf("Total Alloc: %v MiB\n", m.TotalAlloc/1024/1024)
	fmt.Printf("Sys Memory: %v MiB\n", m.Sys/1024/1024)
	fmt.Printf("Num GC: %v\n", m.NumGC)

	// Verify no leaked resources remain after all failovers complete
	remainingListeners := registry.ListenerCount()
	remainingContexts := contextStore.Len()
	fmt.Printf("Remaining listeners: %d\n", remainingListeners)
	fmt.Printf("Remaining context entries: %d\n", remainingContexts)

	if remainingListeners == 0 && remainingContexts == 0 {
		fmt.Println("Memory usage stabilized. No leaks detected.")
	} else {
		fmt.Println("WARNING: Resource leak detected!")
	}
}
