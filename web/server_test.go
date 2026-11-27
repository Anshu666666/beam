package web

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServer_StaticAssetServing(t *testing.T) {
	tempDir := t.TempDir()
	indexFile := filepath.Join(tempDir, "index.html")
	if err := os.WriteFile(indexFile, []byte("<h1>Beam Online</h1>"), 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}

	server := NewServer(tempDir)
	ts := httptest.NewServer(server.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 OK, got %d", resp.StatusCode)
	}
}

func TestServer_StreamEndpointMissingURL(t *testing.T) {
	server := NewServer(t.TempDir())
	ts := httptest.NewServer(server.Handler())
	defer ts.Close()

	// Calling stream endpoint without url query parameter should return an SSE error payload
	resp, err := http.Get(ts.URL + "/api/download/stream")
	if err != nil {
		t.Fatalf("GET /api/download/stream failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 OK for SSE stream, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Errorf("expected Content-Type text/event-stream, got %s", resp.Header.Get("Content-Type"))
	}
}

func TestServer_NotFoundServesCustomPage(t *testing.T) {
	tempDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tempDir, "404.html"), []byte("<h1>CUSTOM-404-MARKER</h1>"), 0644); err != nil {
		t.Fatalf("failed to write 404 page: %v", err)
	}

	ts := httptest.NewServer(NewServer(tempDir).Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/does-not-exist")
	if err != nil {
		t.Fatalf("GET /does-not-exist failed: %v", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404, got %d", resp.StatusCode)
	}
	if !strings.Contains(string(body), "CUSTOM-404-MARKER") {
		t.Errorf("expected custom 404 page body, got %q", string(body))
	}
}

func TestServer_NotFoundFallsBackWithoutPage(t *testing.T) {
	ts := httptest.NewServer(NewServer(t.TempDir()).Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/missing")
	if err != nil {
		t.Fatalf("GET /missing failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404, got %d", resp.StatusCode)
	}
}

func TestServer_ExistingStaticFileServed(t *testing.T) {
	tempDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tempDir, "app.js"), []byte("console.log('ok')"), 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}

	ts := httptest.NewServer(NewServer(tempDir).Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/app.js")
	if err != nil {
		t.Fatalf("GET /app.js failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 OK, got %d", resp.StatusCode)
	}
}

func TestServer_WebManifestContentType(t *testing.T) {
	tempDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tempDir, "site.webmanifest"), []byte("{}"), 0644); err != nil {
		t.Fatalf("failed to write manifest: %v", err)
	}

	ts := httptest.NewServer(NewServer(tempDir).Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/site.webmanifest")
	if err != nil {
		t.Fatalf("GET /site.webmanifest failed: %v", err)
	}
	defer resp.Body.Close()

	if got := resp.Header.Get("Content-Type"); got != "application/manifest+json" {
		t.Errorf("expected application/manifest+json, got %q", got)
	}
}
