package ingest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/oguzkzlts/go-stream-processor/internal/model"
)

func TestHandler_RejectsNonGzipRequests(t *testing.T) {
	ingestChan := make(chan model.RawBatch, 1)
	handler := NewHandler(ingestChan, nil)

	req := httptest.NewRequest(http.MethodPost, "/ingest", http.NoBody)
	rr := httptest.NewRecorder()

	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected status %d, got %d", http.StatusUnsupportedMediaType, rr.Code)
	}

	if len(ingestChan) != 0 {
		t.Fatal("request should not have been accepted into the pipeline")
	}
}
