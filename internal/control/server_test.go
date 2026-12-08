package control

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"osint-engine/internal/plugin"
	"osint-engine/internal/worker"
)

func TestControlServerPluginLifecycleAndAuth(t *testing.T) {
	pool := worker.NewPool(1, 2*time.Second, nil)
	mgr := plugin.NewManager(pool, nil, 2*time.Second, nil)
	srv := NewServer(":0", "secret-token", mgr, nil)

	// 1. Unauthorized without token
	req := httptest.NewRequest(http.MethodGet, "/plugins", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /plugins without auth = %d, want 401", rec.Code)
	}

	// 2. Register plugin via POST /plugins
	body := `{"name":"sample-plugin","kind":"http","version":"1.0.0","endpoint":"http://127.0.0.1:9090/execute"}`
	req = httptest.NewRequest(http.MethodPost, "/plugins", bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /plugins = %d (%s), want 201", rec.Code, rec.Body.String())
	}

	// 3. List plugins via GET /plugins
	req = httptest.NewRequest(http.MethodGet, "/plugins", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /plugins = %d, want 200", rec.Code)
	}

	var listResp struct {
		Plugins []plugin.Manifest `json:"plugins"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode GET /plugins: %v", err)
	}
	if len(listResp.Plugins) != 1 || listResp.Plugins[0].Name != "sample-plugin" {
		t.Fatalf("unexpected plugins list: %+v", listResp.Plugins)
	}

	// 4. Uninstall plugin via DELETE /plugins/{name}
	req = httptest.NewRequest(http.MethodDelete, "/plugins/sample-plugin", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE /plugins/sample-plugin = %d, want 200", rec.Code)
	}

	// 5. Deleting again returns 404
	req = httptest.NewRequest(http.MethodDelete, "/plugins/sample-plugin", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("second DELETE = %d, want 404", rec.Code)
	}

	_ = srv.Shutdown(context.Background())
}
