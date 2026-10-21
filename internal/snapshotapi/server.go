// Package snapshotapi implements the authenticated HTTP protocol used to
// expose VictoriaLogs snapshots to a separate archive controller.
package snapshotapi

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"logvault/internal/archive"
)

// NewHandler creates an authenticated snapshot sidecar handler. Snapshot IDs
// exposed by the handler are slash-separated paths relative to root. The
// source must implement archive.SnapshotSource; file operations are served
// directly from root.
func NewHandler(source archive.SnapshotSource, root, bearerToken string) (http.Handler, error) {
	if source == nil {
		return nil, errors.New("snapshot source is required")
	}
	if strings.TrimSpace(bearerToken) == "" {
		return nil, errors.New("snapshot bearer token is required")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, errors.New("resolve snapshot root")
	}
	resolved, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return nil, errors.New("resolve snapshot root")
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.IsDir() {
		return nil, errors.New("snapshot root must be an existing directory")
	}
	h := &handler{source: source, root: resolved, token: bearerToken}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/snapshots", h.snapshots)
	mux.HandleFunc("/v1/snapshot-files", h.snapshotFiles)
	mux.HandleFunc("/v1/snapshot-file", h.snapshotFile)
	return mux, nil
}

type handler struct {
	source archive.SnapshotSource
	root   string
	token  string
}

type snapshotsResponse struct {
	SnapshotIDs []string `json:"snapshot_ids"`
}

type filesResponse struct {
	Files []fileResponse `json:"files"`
}

type fileResponse struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

func (h *handler) authorize(w http.ResponseWriter, r *http.Request) bool {
	const prefix = "Bearer "
	value := r.Header.Get("Authorization")
	provided := ""
	if strings.HasPrefix(value, prefix) {
		provided = strings.TrimSpace(strings.TrimPrefix(value, prefix))
	}
	valid := len(provided) != 0 && len(provided) == len(h.token) && subtle.ConstantTimeCompare([]byte(provided), []byte(h.token)) == 1
	if !valid {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}
	return valid
}

func (h *handler) snapshots(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	switch r.Method {
	case http.MethodPost:
		var request struct {
			PartitionDate string `json:"partition_date"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || !validPartitionDate(request.PartitionDate) {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		paths, err := h.source.CreateSnapshot(r.Context(), request.PartitionDate)
		if err != nil {
			http.Error(w, "snapshot operation failed", http.StatusBadGateway)
			return
		}
		ids, ok := h.snapshotIDs(paths)
		if !ok {
			http.Error(w, "snapshot operation failed", http.StatusBadGateway)
			return
		}
		writeJSON(w, snapshotsResponse{SnapshotIDs: ids})
	case http.MethodGet:
		paths, err := h.source.ListSnapshots(r.Context())
		if err != nil {
			http.Error(w, "snapshot operation failed", http.StatusBadGateway)
			return
		}
		ids, ok := h.snapshotIDs(paths)
		if !ok {
			http.Error(w, "snapshot operation failed", http.StatusBadGateway)
			return
		}
		writeJSON(w, snapshotsResponse{SnapshotIDs: ids})
	case http.MethodDelete:
		if r.URL.Query().Has("snapshot_id") == false || len(r.URL.Query()["snapshot_id"]) != 1 {
			http.Error(w, "invalid snapshot id", http.StatusBadRequest)
			return
		}
		id := r.URL.Query().Get("snapshot_id")
		if _, err := h.snapshotPath(id); err != nil {
			http.Error(w, "invalid snapshot id", http.StatusBadRequest)
			return
		}
		if err := h.source.DeleteSnapshot(r.Context(), filepath.Join(h.root, filepath.FromSlash(id))); err != nil {
			http.Error(w, "snapshot operation failed", http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		w.Header().Set("Allow", "GET, POST, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (h *handler) snapshotIDs(paths []string) ([]string, bool) {
	ids := make([]string, 0, len(paths))
	for _, path := range paths {
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return nil, false
		}
		rel, err := filepath.Rel(h.root, resolved)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			return nil, false
		}
		id := filepath.ToSlash(rel)
		if _, err := h.snapshotPath(id); err != nil {
			return nil, false
		}
		ids = append(ids, id)
	}
	return ids, true
}

func (h *handler) snapshotFiles(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id, err := oneQueryValue(r, "snapshot_id")
	if err != nil {
		http.Error(w, "invalid snapshot id", http.StatusBadRequest)
		return
	}
	dir, err := h.snapshotPath(id)
	if err != nil {
		http.Error(w, "invalid snapshot id", http.StatusBadRequest)
		return
	}
	files := make([]fileResponse, 0)
	err = filepath.WalkDir(dir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == dir {
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errors.New("symlink")
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			rel, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			files = append(files, fileResponse{Path: filepath.ToSlash(rel), Size: info.Size()})
		}
		return nil
	})
	if err != nil {
		http.Error(w, "snapshot files unavailable", http.StatusNotFound)
		return
	}
	writeJSON(w, filesResponse{Files: files})
}

func (h *handler) snapshotFile(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id, err := oneQueryValue(r, "snapshot_id")
	if err != nil {
		http.Error(w, "invalid snapshot id", http.StatusBadRequest)
		return
	}
	rel, err := oneQueryValue(r, "path")
	if err != nil || !validRelativePath(rel) {
		http.Error(w, "invalid file path", http.StatusBadRequest)
		return
	}
	dir, err := h.snapshotPath(id)
	if err != nil {
		http.Error(w, "invalid snapshot id", http.StatusBadRequest)
		return
	}
	filePath, err := h.safePath(dir, rel)
	if err != nil {
		http.Error(w, "snapshot file unavailable", http.StatusNotFound)
		return
	}
	f, err := os.Open(filePath)
	if err != nil {
		http.Error(w, "snapshot file unavailable", http.StatusNotFound)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		http.Error(w, "snapshot file unavailable", http.StatusNotFound)
		return
	}
	http.ServeContent(w, r, filepath.Base(filePath), info.ModTime(), f)
}

func (h *handler) snapshotPath(id string) (string, error) {
	if !validRelativePath(id) {
		return "", errors.New("invalid snapshot id")
	}
	return h.safePath(h.root, id)
}

func (h *handler) safePath(base, relative string) (string, error) {
	if !validRelativePath(relative) {
		return "", errors.New("invalid relative path")
	}
	path := filepath.Join(base, filepath.FromSlash(relative))
	rel, err := filepath.Rel(base, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", errors.New("path escapes root")
	}
	current := base
	for _, segment := range strings.Split(filepath.FromSlash(relative), string(filepath.Separator)) {
		current = filepath.Join(current, segment)
		info, err := os.Lstat(current)
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("symlink path")
		}
	}
	return path, nil
}

func validRelativePath(path string) bool {
	if path == "" || len(path) > 4096 || strings.Contains(path, "\\") || strings.HasPrefix(path, "/") || filepath.IsAbs(path) {
		return false
	}
	for _, part := range strings.Split(path, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

func validPartitionDate(value string) bool {
	if len(value) != 8 {
		return false
	}
	_, err := time.Parse("20060102", value)
	return err == nil
}

func oneQueryValue(r *http.Request, key string) (string, error) {
	values, ok := r.URL.Query()[key]
	if !ok || len(values) != 1 || values[0] == "" {
		return "", errors.New("missing or repeated query parameter")
	}
	return values[0], nil
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
