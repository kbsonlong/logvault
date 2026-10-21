package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"logvault/internal/archive"
	"logvault/internal/snapshotapi"
	"logvault/internal/vlogs"
)

const defaultListenAddress = "127.0.0.1:9465"

type config struct {
	snapshotRoot string
	vlogsURL     string
	vlogsAuthKey string
	bearerToken  string
	listenAddr   string
	tlsCertFile  string
	tlsKeyFile   string
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv); err != nil {
		// Configuration and network errors can contain sensitive values. Keep
		// process output stable and avoid printing the underlying error.
		fmt.Fprintln(os.Stderr, "logvault-sidecar: startup or server failure")
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string) error {
	cfg, err := parseConfig(args, getenv)
	if err != nil {
		return err
	}
	source, err := vlogs.NewClient(cfg.vlogsURL, nil, cfg.vlogsAuthKey, cfg.snapshotRoot)
	if err != nil {
		return errors.New("configure VictoriaLogs snapshot source")
	}
	var snapshotSource archive.SnapshotSource = source
	handler, err := snapshotapi.NewHandler(snapshotSource, cfg.snapshotRoot, cfg.bearerToken)
	if err != nil {
		return errors.New("configure snapshot sidecar API")
	}
	listener, err := net.Listen("tcp", cfg.listenAddr)
	if err != nil {
		return errors.New("start snapshot sidecar listener")
	}
	if cfg.tlsCertFile == "" && !listenerIsLoopback(listener) {
		_ = listener.Close()
		return errors.New("plaintext snapshot sidecar listener is not loopback")
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	return serve(ctx, server, listener, cfg.tlsCertFile, cfg.tlsKeyFile)
}

func parseConfig(args []string, getenv func(string) string) (config, error) {
	if len(args) != 0 {
		return config{}, errors.New("command line arguments are not supported")
	}
	if getenv == nil {
		return config{}, errors.New("environment lookup is required")
	}
	required := func(name string) (string, error) {
		value := strings.TrimSpace(getenv(name))
		if value == "" {
			return "", fmt.Errorf("required setting %s is missing", name)
		}
		return value, nil
	}
	var cfg config
	var err error
	if cfg.snapshotRoot, err = required("LOGVAULT_SNAPSHOT_ROOT"); err != nil {
		return config{}, err
	}
	if cfg.vlogsURL, err = required("LOGVAULT_VICTORIALOGS_URL"); err != nil {
		return config{}, err
	}
	cfg.vlogsAuthKey = strings.TrimSpace(getenv("LOGVAULT_VICTORIALOGS_AUTH_KEY"))
	parsedURL, err := url.Parse(cfg.vlogsURL)
	if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Host == "" || parsedURL.User != nil || parsedURL.RawQuery != "" || parsedURL.Fragment != "" {
		return config{}, errors.New("LOGVAULT_VICTORIALOGS_URL must be an absolute HTTP(S) URL without credentials, query, or fragment")
	}
	if cfg.bearerToken, err = required("LOGVAULT_SIDECAR_BEARER_TOKEN"); err != nil {
		return config{}, err
	}
	if strings.ContainsAny(cfg.bearerToken, "\r\n") {
		return config{}, errors.New("LOGVAULT_SIDECAR_BEARER_TOKEN contains an invalid character")
	}
	cfg.listenAddr = strings.TrimSpace(getenv("LOGVAULT_SIDECAR_LISTEN_ADDR"))
	if cfg.listenAddr == "" {
		cfg.listenAddr = defaultListenAddress
	}
	cfg.tlsCertFile = strings.TrimSpace(getenv("LOGVAULT_SIDECAR_TLS_CERT_FILE"))
	cfg.tlsKeyFile = strings.TrimSpace(getenv("LOGVAULT_SIDECAR_TLS_KEY_FILE"))
	if (cfg.tlsCertFile == "") != (cfg.tlsKeyFile == "") {
		return config{}, errors.New("LOGVAULT_SIDECAR_TLS_CERT_FILE and LOGVAULT_SIDECAR_TLS_KEY_FILE must be configured together")
	}
	loopback, err := validateListenAddress(cfg.listenAddr)
	if err != nil {
		return config{}, errors.New("invalid LOGVAULT_SIDECAR_LISTEN_ADDR")
	}
	if !loopback && cfg.tlsCertFile == "" {
		return config{}, errors.New("non-loopback sidecar listeners require TLS")
	}
	return cfg, nil
}

// validateListenAddress returns whether the host is explicitly loopback. Host
// names other than localhost are treated as externally reachable; this avoids
// relying on DNS when deciding whether plaintext HTTP is safe.
func validateListenAddress(address string) (bool, error) {
	host, rawPort, err := net.SplitHostPort(address)
	if err != nil {
		return false, err
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil || port < 1 || port > 65535 {
		return false, errors.New("listen port must be between 1 and 65535")
	}
	if strings.EqualFold(host, "localhost") {
		return true, nil
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback(), nil
}

func listenerIsLoopback(listener net.Listener) bool {
	address, ok := listener.Addr().(*net.TCPAddr)
	return ok && address.IP != nil && address.IP.IsLoopback()
}

func serve(ctx context.Context, server *http.Server, listener net.Listener, certFile, keyFile string) error {
	serveResult := make(chan error, 1)
	go func() {
		var err error
		if certFile != "" {
			err = server.ServeTLS(listener, certFile, keyFile)
		} else {
			err = server.Serve(listener)
		}
		serveResult <- err
	}()

	select {
	case err := <-serveResult:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.New("snapshot sidecar server failed")
		}
		return nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			<-serveResult
			return errors.New("stop snapshot sidecar server")
		}
		err := <-serveResult
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.New("snapshot sidecar server failed")
		}
		return nil
	}
}
