package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"m31labs.dev/corkscrewdb"
)

func startGRPCMemoryClients(t *testing.T) *DBClients {
	t.Helper()
	db, err := corkscrewdb.Open(t.TempDir(), corkscrewdb.WithToken("secret"))
	if err != nil {
		t.Fatalf("open server db: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = db.Close()
		t.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- db.Serve(lis) }()
	t.Cleanup(func() {
		_ = lis.Close()
		<-done
		_ = db.Close()
	})

	rw, err := corkscrewdb.Connect(lis.Addr().String(), corkscrewdb.WithToken("secret"))
	if err != nil {
		t.Fatalf("connect rw: %v", err)
	}
	ro, err := corkscrewdb.Connect(lis.Addr().String(), corkscrewdb.WithToken("secret"))
	if err != nil {
		_ = rw.Close()
		t.Fatalf("connect ro: %v", err)
	}
	t.Cleanup(func() {
		_ = rw.Close()
		_ = ro.Close()
	})
	return &DBClients{rw: rw, ro: ro}
}

func TestLocksHandler_OverGRPC(t *testing.T) {
	clients := startGRPCMemoryClients(t)
	cfg := Config{
		AgentTokens: map[string]string{
			"agent-alpha": "tok-alpha",
			"agent-beta":  "tok-beta",
		},
		AdminToken: "admin-tok",
	}
	handler := NewHandler(cfg, clients, nil)

	const goSrc = "package p\n\nfunc Alpha() int { return 1 }\n\nfunc Beta() int { return 2 }\n"

	doReq := func(method, path, token string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			if err := json.NewEncoder(&buf).Encode(body); err != nil {
				t.Fatal(err)
			}
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// Agent Alpha acquires Alpha().
	recA := doReq(http.MethodPost, "/locks/acquire", "tok-alpha", map[string]any{
		"file_path": "pkg/ops.go",
		"entity":    "Alpha",
		"source":    goSrc,
		"ttl_ms":    10000,
	})
	if recA.Code != http.StatusOK {
		t.Fatalf("acquire Alpha status=%d body=%s", recA.Code, recA.Body.String())
	}
	var leaseA corkscrewdb.EntityLease
	if err := json.Unmarshal(recA.Body.Bytes(), &leaseA); err != nil {
		t.Fatal(err)
	}

	// Agent Beta concurrently acquires Beta() in the SAME file -> 200 OK.
	recB := doReq(http.MethodPost, "/locks/acquire", "tok-beta", map[string]any{
		"file_path": "pkg/ops.go",
		"entity":    "Beta",
		"source":    goSrc,
		"ttl_ms":    10000,
	})
	if recB.Code != http.StatusOK {
		t.Fatalf("acquire Beta in same file status=%d body=%s", recB.Code, recB.Body.String())
	}

	// Agent Beta trying to acquire Alpha() -> 409 Conflict with holder="agent-alpha".
	recConflict := doReq(http.MethodPost, "/locks/acquire", "tok-beta", map[string]any{
		"file_path": "pkg/ops.go",
		"entity":    "Alpha",
		"source":    goSrc,
	})
	if recConflict.Code != http.StatusConflict {
		t.Fatalf("conflict status=%d want 409 body=%s", recConflict.Code, recConflict.Body.String())
	}
	var conflict lockConflictResponse
	if err := json.Unmarshal(recConflict.Body.Bytes(), &conflict); err != nil {
		t.Fatal(err)
	}
	if conflict.Holder.Owner != "agent-alpha" {
		t.Fatalf("conflict holder = %+v, want agent-alpha", conflict.Holder)
	}

	// List locks on pkg/ops.go -> 2 leases.
	recList := doReq(http.MethodGet, "/locks?file=pkg/ops.go", "tok-alpha", nil)
	if recList.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", recList.Code, recList.Body.String())
	}
	var listPayload struct {
		Leases []corkscrewdb.EntityLease `json:"leases"`
	}
	if err := json.Unmarshal(recList.Body.Bytes(), &listPayload); err != nil {
		t.Fatal(err)
	}
	if len(listPayload.Leases) != 2 {
		t.Fatalf("leases len = %d, want 2", len(listPayload.Leases))
	}

	// Renew and release Alpha() by agent-alpha.
	recRenew := doReq(http.MethodPost, "/locks/renew", "tok-alpha", map[string]any{
		"lease_id": leaseA.LeaseID,
		"ttl_ms":   20000,
	})
	if recRenew.Code != http.StatusOK {
		t.Fatalf("renew status=%d body=%s", recRenew.Code, recRenew.Body.String())
	}
	recRelease := doReq(http.MethodPost, "/locks/release", "tok-alpha", map[string]any{
		"lease_id": leaseA.LeaseID,
	})
	if recRelease.Code != http.StatusNoContent {
		t.Fatalf("release status=%d body=%s", recRelease.Code, recRelease.Body.String())
	}

	// Now Agent Beta can acquire Alpha().
	recB2 := doReq(http.MethodPost, "/locks/acquire", "tok-beta", map[string]any{
		"file_path": "pkg/ops.go",
		"entity":    "Alpha",
		"source":    goSrc,
	})
	if recB2.Code != http.StatusOK {
		t.Fatalf("acquire Alpha after release status=%d body=%s", recB2.Code, recB2.Body.String())
	}
}
