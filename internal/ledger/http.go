package ledger

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
)

const MaxRequestBytes = 64 << 10

type HTTPConfig struct {
	WriterBearerToken string
	ReaderBearerToken string
	WriterID          string
}

type httpHandler struct {
	service                  *Service
	writerToken, readerToken string
	writerID                 string
}

func NewHTTPHandler(service *Service, cfg HTTPConfig) (http.Handler, error) {
	if service == nil {
		return nil, errors.New("ledger service is required")
	}
	if len(cfg.WriterBearerToken) < 32 || len(cfg.ReaderBearerToken) < 32 {
		return nil, errors.New("ledger writer and reader bearer tokens must each contain at least 32 bytes")
	}
	if len(cfg.WriterBearerToken) == len(cfg.ReaderBearerToken) && subtle.ConstantTimeCompare([]byte(cfg.WriterBearerToken), []byte(cfg.ReaderBearerToken)) == 1 {
		return nil, errors.New("ledger writer and reader credentials must be distinct")
	}
	if err := validateName(cfg.WriterID, "writer_id"); err != nil {
		return nil, err
	}
	return &httpHandler{service: service, writerToken: cfg.WriterBearerToken, readerToken: cfg.ReaderBearerToken, writerID: cfg.WriterID}, nil
}

func (h *httpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
	readOnlyProof := r.Method == http.MethodGet && len(parts) == 6 && parts[0] == "v1" && parts[1] == "partitions" && parts[3] == "sources" && parts[5] == "proof"
	token := h.writerToken
	if readOnlyProof {
		token = h.readerToken
	}
	if !authorized(r, token) {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if len(parts) == 2 && parts[0] == "v1" && parts[1] == "receipts" {
		if r.Method != http.MethodPost {
			methodNotAllowed(w, "POST")
			return
		}
		var receipt Receipt
		if !decodeBody(w, r, &receipt) {
			return
		}
		if err := h.service.RecordReceipt(r.Context(), receipt); err != nil {
			writeLedgerError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if len(parts) == 6 && parts[0] == "v1" && parts[1] == "partitions" && parts[3] == "sources" && parts[5] == "proof" {
		if r.Method != http.MethodGet {
			methodNotAllowed(w, "GET")
			return
		}
		proof, err := h.service.GetProof(r.Context(), parts[2], parts[4])
		if err != nil {
			writeLedgerError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, proof)
		return
	}
	if len(parts) == 6 && parts[0] == "v1" && parts[1] == "partitions" && parts[3] == "targets" && parts[5] == "seal" {
		if r.Method != http.MethodPost {
			methodNotAllowed(w, "POST")
			return
		}
		var body struct {
			FirstSequence uint64 `json:"first_sequence"`
			LastSequence  uint64 `json:"last_sequence"`
		}
		if !decodeBody(w, r, &body) {
			return
		}
		seal := Seal{PartitionDate: parts[2], Target: parts[4], FirstSequence: body.FirstSequence,
			LastSequence: body.LastSequence, SealedBy: h.writerID}
		if err := h.service.SealPartition(r.Context(), seal); err != nil {
			writeLedgerError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeError(w, http.StatusNotFound, "not found")
}

func authorized(r *http.Request, token string) bool {
	const prefix = "Bearer "
	value := r.Header.Get("Authorization")
	if !strings.HasPrefix(value, prefix) {
		return false
	}
	got := strings.TrimPrefix(value, prefix)
	if len(got) != len(token) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(token)) == 1
}

func decodeBody(w http.ResponseWriter, r *http.Request, target any) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "content type must be application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "request body must contain one JSON object")
		return false
	}
	return true
}

func writeLedgerError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrConflict) {
		writeError(w, http.StatusServiceUnavailable, "concurrent ledger update; retry")
	} else if errors.Is(err, ErrInvalidInput) {
		writeError(w, http.StatusBadRequest, "invalid ledger request")
	} else {
		writeError(w, http.StatusServiceUnavailable, "ledger temporarily unavailable")
	}
}

func methodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
