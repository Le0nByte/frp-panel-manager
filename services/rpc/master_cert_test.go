package rpc

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/VaalaCat/frp-panel/conf"
	"github.com/VaalaCat/frp-panel/pb"
	"github.com/VaalaCat/frp-panel/services/app"
	"google.golang.org/protobuf/proto"
)

func certApp(apiURL string, skip bool) app.Application {
	cfg := conf.Config{}
	cfg.Client.APIUrl = apiURL
	cfg.Client.TLSInsecureSkipVerify = skip
	a := app.NewApp()
	a.SetConfig(cfg)
	return a
}

func certHandler(t *testing.T, cert []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := proto.Marshal(&pb.GetClientCertResponse{Cert: cert})
		if err != nil {
			t.Errorf("marshal: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(body)
	}
}

// TestGetClientCertSurfacesFailures pins that every bootstrap failure is
// returned as an error instead of a silent nil (which later turned into an
// empty RootCAs pool and an endless x509 reconnect loop). No real network or
// secrets are used: all servers are local httptest instances.
func TestGetClientCertSurfacesFailures(t *testing.T) {
	const fakeCA = "-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n"

	t.Run("success returns cert", func(t *testing.T) {
		srv := httptest.NewServer(certHandler(t, []byte(fakeCA)))
		defer srv.Close()
		got, err := GetClientCert(certApp(srv.URL, false), "id", "secret", pb.ClientType_CLIENT_TYPE_FRPC)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(got) != fakeCA {
			t.Fatalf("cert mismatch: %q", got)
		}
	})

	t.Run("self-signed api without skip fails with tls error", func(t *testing.T) {
		srv := httptest.NewTLSServer(certHandler(t, []byte(fakeCA)))
		defer srv.Close()
		_, err := GetClientCert(certApp(srv.URL, false), "id", "secret", pb.ClientType_CLIENT_TYPE_FRPC)
		if err == nil {
			t.Fatal("expected tls verification error, got nil")
		}
		if !strings.Contains(err.Error(), "x509") && !strings.Contains(err.Error(), "certificate") {
			t.Errorf("error should mention certificate verification, got %v", err)
		}
		if !strings.Contains(err.Error(), "--tls-insecure-skip-verify") {
			t.Errorf("tls error should hint the skip flag, got %v", err)
		}
	})

	t.Run("self-signed api with explicit skip succeeds", func(t *testing.T) {
		srv := httptest.NewTLSServer(certHandler(t, []byte(fakeCA)))
		defer srv.Close()
		if _, err := GetClientCert(certApp(srv.URL, true), "id", "secret", pb.ClientType_CLIENT_TYPE_FRPC); err != nil {
			t.Fatalf("unexpected error with skip: %v", err)
		}
	})

	t.Run("non-2xx status is an error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusForbidden)
		}))
		defer srv.Close()
		_, err := GetClientCert(certApp(srv.URL, false), "id", "secret", pb.ClientType_CLIENT_TYPE_FRPC)
		if err == nil || !strings.Contains(err.Error(), "403") {
			t.Fatalf("expected status 403 error, got %v", err)
		}
	})

	t.Run("empty cert is an error", func(t *testing.T) {
		srv := httptest.NewServer(certHandler(t, nil))
		defer srv.Close()
		if _, err := GetClientCert(certApp(srv.URL, false), "id", "secret", pb.ClientType_CLIENT_TYPE_FRPC); err == nil {
			t.Fatal("expected empty cert error, got nil")
		}
	})

	t.Run("unreachable api is an error", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		_, err = GetClientCert(certApp("http://"+addr, false), "id", "secret", pb.ClientType_CLIENT_TYPE_FRPC)
		if err == nil {
			t.Fatal("expected connection error, got nil")
		}
		if strings.Contains(err.Error(), "self-signed") {
			t.Errorf("non-tls failure must not blame certificates, got %v", err)
		}
	})
}
