package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	bigav1 "github.com/biga-app/server/internal/wirepb/biga/v1"
)

func TestUnencodableResponseIsStillAValidError(t *testing.T) {
	t.Parallel()
	w := httptest.NewRecorder()
	respondJSON(w, httptest.NewRequest(http.MethodGet, "/", nil), http.StatusOK, make(chan int))

	var body envelope
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %q is not JSON: %v", w.Body, err)
	}
	if w.Code != http.StatusInternalServerError || body.OK || body.Error == nil || body.Error.Code != bigav1.ErrorCodeInternalError {
		t.Errorf("answered %d %s", w.Code, w.Body)
	}
}

func TestAcceptsGzipReadsTheQualityValue(t *testing.T) {
	t.Parallel()
	for header, want := range map[string]bool{
		"gzip": true, "br, gzip;q=0.5": true, "GZIP; q=1.0": true,
		"gzip;q=0": false, "gzip; q=0.000": false, "br": false, "": false,
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Accept-Encoding", header)
		if got := acceptsGzip(r); got != want {
			t.Errorf("acceptsGzip(%q) = %v, want %v", header, got, want)
		}
	}
}
