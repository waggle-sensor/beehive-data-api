package httpapi

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"beehive-data-api/internal/testutil"
)

func TestFilterValuesNoQuery(t *testing.T) {
	svc := NewService(&ServiceConfig{Backend: &testutil.Backend{}})
	r := httptest.NewRequest(http.MethodPost, "/api/v1/filter-values", bytes.NewBufferString(""))
	w := httptest.NewRecorder()
	svc.ServeFilterValues(w, r)
	resp := w.Result()
	assertStatusCode(t, resp, http.StatusBadRequest)
	assertReadBody(t, resp, []byte("error: no query provided\n"))
}
