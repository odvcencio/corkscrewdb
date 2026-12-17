package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"m31labs.dev/corkscrewdb"
)

// LocksHandler serves AST per-entity code lock endpoints backed by CorkScrewDB.
type LocksHandler struct {
	clients *DBClients
	logger  *log.Logger
}

// NewLocksHandler returns a handler wired to clients.
func NewLocksHandler(clients *DBClients, logger *log.Logger) *LocksHandler {
	if logger == nil {
		logger = log.Default()
	}
	return &LocksHandler{clients: clients, logger: logger}
}

// Register installs the lock routes on mux (intended to be wrapped by AgentAuth).
func (h *LocksHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /locks/acquire", h.handleAcquire)
	mux.HandleFunc("POST /locks/renew", h.handleRenew)
	mux.HandleFunc("POST /locks/release", h.handleRelease)
	mux.HandleFunc("GET /locks", h.handleList)
}

type acquireLockRequest struct {
	FilePath  string `json:"file_path"`
	Entity    string `json:"entity"`
	Source    string `json:"source,omitempty"`
	StartByte uint32 `json:"start_byte,omitempty"`
	EndByte   uint32 `json:"end_byte,omitempty"`
	TTLMS     int64  `json:"ttl_ms,omitempty"`
}

type renewLockRequest struct {
	LeaseID string `json:"lease_id"`
	TTLMS   int64  `json:"ttl_ms,omitempty"`
}

type releaseLockRequest struct {
	LeaseID string `json:"lease_id"`
}

type lockConflictResponse struct {
	Error           string                  `json:"error"`
	RequestedFile   string                  `json:"requested_file"`
	RequestedEntity string                  `json:"requested_entity"`
	Holder          corkscrewdb.EntityLease `json:"holder"`
}

func (h *LocksHandler) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	if err := json.NewEncoder(w).Encode(v); err != nil {
		h.logger.Printf("locks: encode response: %v", err)
	}
}

func (h *LocksHandler) writeError(w http.ResponseWriter, status int, msg string) {
	h.writeJSON(w, status, map[string]string{"error": msg})
}

func (h *LocksHandler) writeLockError(w http.ResponseWriter, err error) {
	var conflict *corkscrewdb.EntityLockConflictError
	if errors.As(err, &conflict) {
		h.writeJSON(w, http.StatusConflict, lockConflictResponse{
			Error:           conflict.Error(),
			RequestedFile:   conflict.RequestedFile,
			RequestedEntity: conflict.RequestedEntity,
			Holder:          conflict.Holder,
		})
		return
	}
	if errors.Is(err, corkscrewdb.ErrEntityLocked) {
		h.writeError(w, http.StatusConflict, err.Error())
		return
	}
	if strings.Contains(err.Error(), "not found") || strings.Contains(err.Error(), "expired") {
		h.writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if strings.Contains(err.Error(), "required") ||
		strings.Contains(err.Error(), "ambiguous") ||
		strings.Contains(err.Error(), "invalid") ||
		strings.Contains(err.Error(), "must be") ||
		strings.Contains(err.Error(), "exceeds") ||
		strings.Contains(err.Error(), "parse ") {
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.logger.Printf("locks: internal error: %v", err)
	h.writeError(w, http.StatusInternalServerError, "internal")
}

func (h *LocksHandler) handleAcquire(w http.ResponseWriter, r *http.Request) {
	agent, ok := AgentFromContext(r.Context())
	if !ok {
		h.writeError(w, http.StatusInternalServerError, "internal")
		return
	}
	var req acquireLockRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid json")
		return
	}
	if strings.TrimSpace(req.FilePath) == "" {
		h.writeError(w, http.StatusBadRequest, "file_path is required")
		return
	}
	lease, err := h.clients.WriteClient().AcquireEntityLock(corkscrewdb.EntityLockRequest{
		FilePath:  req.FilePath,
		Entity:    req.Entity,
		Source:    []byte(req.Source),
		StartByte: req.StartByte,
		EndByte:   req.EndByte,
		Owner:     agent,
		TTL:       time.Duration(req.TTLMS) * time.Millisecond,
	})
	if err != nil {
		h.writeLockError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, lease)
}

func (h *LocksHandler) handleRenew(w http.ResponseWriter, r *http.Request) {
	agent, ok := AgentFromContext(r.Context())
	if !ok {
		h.writeError(w, http.StatusInternalServerError, "internal")
		return
	}
	var req renewLockRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid json")
		return
	}
	if strings.TrimSpace(req.LeaseID) == "" {
		h.writeError(w, http.StatusBadRequest, "lease_id is required")
		return
	}
	lease, err := h.clients.WriteClient().RenewEntityLock(req.LeaseID, agent, time.Duration(req.TTLMS)*time.Millisecond)
	if err != nil {
		h.writeLockError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, lease)
}

func (h *LocksHandler) handleRelease(w http.ResponseWriter, r *http.Request) {
	agent, ok := AgentFromContext(r.Context())
	if !ok {
		h.writeError(w, http.StatusInternalServerError, "internal")
		return
	}
	var req releaseLockRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid json")
		return
	}
	if strings.TrimSpace(req.LeaseID) == "" {
		h.writeError(w, http.StatusBadRequest, "lease_id is required")
		return
	}
	if err := h.clients.WriteClient().ReleaseEntityLock(req.LeaseID, agent); err != nil {
		h.writeLockError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *LocksHandler) handleList(w http.ResponseWriter, r *http.Request) {
	if _, ok := AgentFromContext(r.Context()); !ok {
		h.writeError(w, http.StatusInternalServerError, "internal")
		return
	}
	filePath := strings.TrimSpace(r.URL.Query().Get("file"))
	leases, err := h.clients.WriteClient().ListEntityLocks(filePath)
	if err != nil {
		h.logger.Printf("locks: list error: %v", err)
		h.writeError(w, http.StatusInternalServerError, "internal")
		return
	}
	if leases == nil {
		leases = []corkscrewdb.EntityLease{}
	}
	h.writeJSON(w, http.StatusOK, map[string]any{"leases": leases})
}
