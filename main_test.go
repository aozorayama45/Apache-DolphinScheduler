package main

import (
	"fmt"
	"sync"
	"testing"
)

// TestContextStoreRemoveOnlyTargetKey verifies that removing one goroutine's
// context entry does not wipe entries owned by other concurrent goroutines.
// This is the regression guard for the original ClearContext() bug, which
// nuked the entire map on every cleanup and caused cross-goroutine state loss.
func TestContextStoreRemoveOnlyTargetKey(t *testing.T) {
	store := NewContextStore()
	store.Set("a", 1)
	store.Set("b", 2)
	store.Set("c", 3)

	store.Remove("b")

	if store.Len() != 2 {
		t.Fatalf("expected 2 entries after removing 'b', got %d", store.Len())
	}
}

// TestFailoverWorkflowReleasesAllResources verifies that after running a batch
// of concurrent failovers, no listeners or context entries remain. This is the
// primary acceptance criterion: memory must return to baseline.
func TestFailoverWorkflowReleasesAllResources(t *testing.T) {
	registry := NewRegistryClient()
	contextStore := NewContextStore()
	svc := NewFailoverService(registry, contextStore, 16)

	const iterations = 1000
	var wg sync.WaitGroup
	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			svc.FailoverWorkflow(id)
		}(int64(i))
	}
	wg.Wait()

	if got := registry.ListenerCount(); got != 0 {
		t.Errorf("listener leak: expected 0 remaining listeners, got %d", got)
	}
	if got := contextStore.Len(); got != 0 {
		t.Errorf("context leak: expected 0 remaining entries, got %d", got)
	}
}

// TestBoundedConcurrency verifies the semaphore prevents unbounded goroutine
// fan-out by limiting in-flight failovers to maxConcurrency.
func TestBoundedConcurrency(t *testing.T) {
	registry := NewRegistryClient()
	contextStore := NewContextStore()
	const maxConcurrency = 4
	svc := NewFailoverService(registry, contextStore, maxConcurrency)

	if cap(svc.semaphore) != maxConcurrency {
		t.Fatalf("expected semaphore capacity %d, got %d", maxConcurrency, cap(svc.semaphore))
	}
}

// TestRegistryListenerLifecycle verifies that AddListener followed by
// RemoveListener leaves the registry empty.
func TestRegistryListenerLifecycle(t *testing.T) {
	registry := NewRegistryClient()
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("listener-%d", i)
		registry.AddListener(key, func() {})
	}
	if registry.ListenerCount() != 100 {
		t.Fatalf("expected 100 listeners after add, got %d", registry.ListenerCount())
	}
	for i := 0; i < 100; i++ {
		registry.RemoveListener(fmt.Sprintf("listener-%d", i))
	}
	if registry.ListenerCount() != 0 {
		t.Fatalf("expected 0 listeners after remove, got %d", registry.ListenerCount())
	}
}
