package sidecarcmd

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestParseConfigRequiredAndDefaults(t *testing.T) {
	root := t.TempDir()
	env := map[string]string{
		"LOGVAULT_SNAPSHOT_ROOT":         root,
		"LOGVAULT_VICTORIALOGS_URL":      "http://127.0.0.1:9428",
		"LOGVAULT_VICTORIALOGS_AUTH_KEY": "victoria-key",
		"LOGVAULT_SIDECAR_BEARER_TOKEN":  "test-token",
	}
	cfg, err := parseConfig(nil, func(key string) string { return env[key] })
	if err != nil {
		t.Fatalf("parseConfig() error = %v", err)
	}
	if cfg.listenAddr != defaultListenAddress {
		t.Fatalf("listen address = %q, want %q", cfg.listenAddr, defaultListenAddress)
	}
	if cfg.snapshotRoot != root || cfg.vlogsURL != env["LOGVAULT_VICTORIALOGS_URL"] || cfg.vlogsAuthKey != env["LOGVAULT_VICTORIALOGS_AUTH_KEY"] || cfg.bearerToken != env["LOGVAULT_SIDECAR_BEARER_TOKEN"] {
		t.Fatal("parsed configuration did not preserve the expected settings")
	}

	for _, missing := range []string{"LOGVAULT_SNAPSHOT_ROOT", "LOGVAULT_VICTORIALOGS_URL", "LOGVAULT_SIDECAR_BEARER_TOKEN"} {
		missing := missing
		t.Run("missing "+missing, func(t *testing.T) {
			copyEnv := map[string]string{}
			for k, v := range env {
				copyEnv[k] = v
			}
			delete(copyEnv, missing)
			if _, err := parseConfig(nil, func(key string) string { return copyEnv[key] }); err == nil {
				t.Fatalf("parseConfig() succeeded without %s", missing)
			}
		})
	}
}

func TestParseConfigListenerSecurity(t *testing.T) {
	base := map[string]string{
		"LOGVAULT_SNAPSHOT_ROOT":        t.TempDir(),
		"LOGVAULT_VICTORIALOGS_URL":     "https://vlogs.example.test",
		"LOGVAULT_SIDECAR_BEARER_TOKEN": "test-token",
	}
	parse := func(overrides map[string]string) (config, error) {
		env := make(map[string]string, len(base)+len(overrides))
		for k, v := range base {
			env[k] = v
		}
		for k, v := range overrides {
			env[k] = v
		}
		return parseConfig(nil, func(key string) string { return env[key] })
	}
	for _, address := range []string{"127.0.0.1:9465", "[::1]:9465", "localhost:9465"} {
		if _, err := parse(map[string]string{"LOGVAULT_SIDECAR_LISTEN_ADDR": address}); err != nil {
			t.Errorf("loopback address %q rejected: %v", address, err)
		}
	}
	for _, address := range []string{":9465", "0.0.0.0:9465", "192.0.2.1:9465"} {
		if _, err := parse(map[string]string{"LOGVAULT_SIDECAR_LISTEN_ADDR": address}); err == nil {
			t.Errorf("non-loopback address %q accepted without TLS", address)
		}
	}
	if _, err := parse(map[string]string{
		"LOGVAULT_SIDECAR_LISTEN_ADDR":   "0.0.0.0:9465",
		"LOGVAULT_SIDECAR_TLS_CERT_FILE": "/cert.pem",
		"LOGVAULT_SIDECAR_TLS_KEY_FILE":  "/key.pem",
	}); err != nil {
		t.Fatalf("TLS-protected non-loopback listener rejected: %v", err)
	}
	if _, err := parse(map[string]string{"LOGVAULT_SIDECAR_TLS_CERT_FILE": "/cert.pem"}); err == nil {
		t.Fatal("accepted unpaired TLS certificate")
	}
}

func TestParseConfigRejectsURLSecretsAndTokenNewlines(t *testing.T) {
	root := t.TempDir()
	for name, env := range map[string]map[string]string{
		"URL credentials": {
			"LOGVAULT_SNAPSHOT_ROOT": root, "LOGVAULT_VICTORIALOGS_URL": "http://" + "user" + ":" + "secret" + "@localhost:9428",
			"LOGVAULT_SIDECAR_BEARER_TOKEN": "test-token",
		},
		"token newline": {
			"LOGVAULT_SNAPSHOT_ROOT": root, "LOGVAULT_VICTORIALOGS_URL": "http://localhost:9428",
			"LOGVAULT_SIDECAR_BEARER_TOKEN": "test-token\nInjected: yes",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseConfig(nil, func(key string) string { return env[key] }); err == nil {
				t.Fatal("parseConfig() succeeded for invalid setting")
			}
		})
	}
}

func TestServeGracefulShutdown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	started := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		_, _ = io.WriteString(w, "ready")
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, server, listener, "", "") }()

	client := &http.Client{Timeout: time.Second}
	var response *http.Response
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		response, err = client.Get("http://" + addr)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		cancel()
		t.Fatalf("server did not accept a request: %v", err)
	}
	body, readErr := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if readErr != nil || string(body) != "ready" {
		t.Fatalf("response body = %q, read error = %v", body, readErr)
	}
	select {
	case <-started:
	default:
		t.Fatal("handler did not start")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve() after cancellation = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serve() did not stop after cancellation")
	}
	if _, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
		t.Fatal("listener remained open after graceful shutdown")
	}
}
