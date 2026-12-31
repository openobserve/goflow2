package http

import (
	"bytes"
	"encoding/json"
	"flag"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/netsampler/goflow2/v3/transport"
)

type HTTPDriver struct {
	httpDestination     string
	httpAuthHeader      string
	httpAuthCredentials string
	lock                *sync.RWMutex
	q                   chan bool
	batchSize           int
	batchData           []map[string]interface{}
}

func (d *HTTPDriver) Prepare() error {
	defaultBatchSize := 1000

	flag.StringVar(&d.httpDestination, "transport.http.destination", "", "HTTP endpoint for output")
	flag.StringVar(&d.httpAuthHeader, "transport.http.auth.header", "", "HTTP header to set for credentials")
	flag.StringVar(&d.httpAuthCredentials, "transport.http.auth.credentials", "", "credentials for the header")
	flag.IntVar(&d.batchSize, "transport.http.batchSize", defaultBatchSize, "Batch size for sending records")

	if d.batchSize <= 0 {
		d.batchSize = defaultBatchSize // default batch size
	}

	return nil
}

func (d *HTTPDriver) Init() error {
	d.q = make(chan bool, 1)
	d.batchData = make([]map[string]interface{}, 0, d.batchSize)
	if d.lock == nil {
		d.lock = &sync.RWMutex{}
	}
	return nil
}

func (d *HTTPDriver) Send(key, data []byte) error {
	batchData := make(map[string]interface{})
	err := json.Unmarshal(data, &batchData)
	if err != nil {
		return err
	}

	d.lock.Lock()
	d.batchData = append(d.batchData, batchData)
	if len(d.batchData) < d.batchSize {
		d.lock.Unlock()
		return nil
	}

	batch := make([]map[string]interface{}, len(d.batchData))
	copy(batch, d.batchData)
	d.batchData = d.batchData[:0]
	d.lock.Unlock()

	jsonData, err := json.Marshal(batch)
	if err != nil {
		return err
	}

	maxRetries := 3
	delay := time.Millisecond * 500 // initial delay
	client := &http.Client{}

	for i := 0; i < maxRetries; i++ {
		req, err := http.NewRequest("POST", d.httpDestination, bytes.NewBuffer(jsonData))
		if err != nil {
			return err
		}

		req.Header.Set("Content-Type", "application/json")
		if d.httpAuthHeader != "" {
			req.Header.Set(d.httpAuthHeader, d.httpAuthCredentials)
		}

		resp, err := client.Do(req)
		status := 0
		if resp != nil {
			status = resp.StatusCode
			_ = resp.Body.Close()
		}
		if err == nil && status >= 200 && status < 300 {
			return nil
		}
		if i == maxRetries-1 {
			slog.Error("http transport send failed", slog.Any("error", err), slog.Int("status", status))
			return nil
		}
		time.Sleep(delay * time.Duration(math.Pow(2, float64(i)))) // exponential backoff
	}

	return nil
}

func (d *HTTPDriver) Close() error {
	close(d.q)
	return nil
}

func init() {
	d := &HTTPDriver{
		lock: &sync.RWMutex{},
	}
	transport.RegisterTransportDriver("http", d)
}
