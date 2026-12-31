package http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestHTTPDriverConcurrentSendBatches(t *testing.T) {
	const (
		batchSize          = 10
		producers          = 8
		recordsPerProducer = 100
		totalRecords       = producers * recordsPerProducer
		expectedBatches    = totalRecords / batchSize
	)

	var mu sync.Mutex
	received := make(map[string]int, totalRecords)
	batches := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
			return
		}
		if got := r.Header.Get("X-Test"); got != "test-token" {
			http.Error(w, "missing auth header", http.StatusUnauthorized)
			return
		}

		var batch []map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			http.Error(w, "invalid batch", http.StatusBadRequest)
			return
		}

		mu.Lock()
		batches++
		for _, record := range batch {
			id, _ := record["id"].(string)
			received[id]++
		}
		mu.Unlock()

		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	driver := &HTTPDriver{
		httpDestination:     srv.URL,
		httpAuthHeader:      "X-Test",
		httpAuthCredentials: "test-token",
		batchSize:           batchSize,
	}
	if err := driver.Init(); err != nil {
		t.Fatalf("Init() error: %v", err)
	}
	defer driver.Close()

	var wg sync.WaitGroup
	for producer := 0; producer < producers; producer++ {
		wg.Add(1)
		go func(producer int) {
			defer wg.Done()
			for i := 0; i < recordsPerProducer; i++ {
				data, err := json.Marshal(map[string]interface{}{
					"id": fmt.Sprintf("%d-%d", producer, i),
				})
				if err != nil {
					t.Errorf("marshal record: %v", err)
					return
				}
				if err := driver.Send(nil, data); err != nil {
					t.Errorf("Send() error: %v", err)
					return
				}
			}
		}(producer)
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if batches != expectedBatches {
		t.Errorf("got %d batches, want %d", batches, expectedBatches)
	}
	if len(received) != totalRecords {
		t.Errorf("got %d unique records, want %d", len(received), totalRecords)
	}
	for producer := 0; producer < producers; producer++ {
		for i := 0; i < recordsPerProducer; i++ {
			id := fmt.Sprintf("%d-%d", producer, i)
			if got := received[id]; got != 1 {
				t.Errorf("record %s received %d times, want 1", id, got)
			}
		}
	}
}
