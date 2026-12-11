package shared

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/VaalaCat/frp-panel/conf"
	"github.com/VaalaCat/frp-panel/pb"
	"github.com/VaalaCat/frp-panel/services/app"
	"github.com/spf13/cobra"
)

func newFlagCmd(t *testing.T, args ...string) *cobra.Command {
	t.Helper()
	cmd := &cobra.Command{Use: "client", Run: func(*cobra.Command, []string) {}}
	AddCommonFlags(cmd)
	if err := cmd.Flags().Parse(args); err != nil {
		t.Fatalf("parse %v: %v", args, err)
	}
	return cmd
}

func appWithSkip(skip bool) app.Application {
	cfg := conf.Config{}
	cfg.Client.TLSInsecureSkipVerify = skip
	a := app.NewApp()
	a.SetConfig(cfg)
	return a
}

// TestTLSInsecureSkipVerifyFlag pins the --tls-insecure-skip-verify flag:
// explicit values override the env-derived config, and an absent flag keeps
// CLIENT_TLS_INSECURE_SKIP_VERIFY untouched (the flag default must not reset
// an env value of true).
func TestTLSInsecureSkipVerifyFlag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		envSkip bool
		want    bool
	}{
		{name: "absent keeps env false", args: nil, envSkip: false, want: false},
		{name: "absent keeps env true", args: nil, envSkip: true, want: true},
		{name: "flag enables", args: []string{"--tls-insecure-skip-verify"}, envSkip: false, want: true},
		{name: "flag=false overrides env true", args: []string{"--tls-insecure-skip-verify=false"}, envSkip: true, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := GetCommonArgs(newFlagCmd(t, tc.args...))
			got := patchConfig(appWithSkip(tc.envSkip), args).Client.TLSInsecureSkipVerify
			if got != tc.want {
				t.Fatalf("TLSInsecureSkipVerify = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPatchConfigApiHostIndependentOfRpcHost pins the deprecated --api-host
// override: it used to be gated on len(*RpcHost), so --api-host alone was
// silently ignored.
func TestPatchConfigApiHostIndependentOfRpcHost(t *testing.T) {
	args := GetCommonArgs(newFlagCmd(t, "--api-host", "api.example.com"))
	got := patchConfig(appWithSkip(false), args).Master.APIHost
	if got != "api.example.com" {
		t.Fatalf("Master.APIHost = %q, want api.example.com", got)
	}
}

// TestNewBootstrapCredNeverHidesBootstrapErrors pins that skipping TLS
// verification does not swallow non-TLS bootstrap failures such as a 403
// from a wrong client secret.
func TestNewBootstrapCredNeverHidesBootstrapErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	for _, skip := range []bool{false, true} {
		a := newProviderApp(t, srv.URL, skip)
		if _, err := newBootstrapCred(a, "id", "secret", pb.ClientType_CLIENT_TYPE_FRPC); err == nil {
			t.Errorf("skip=%v: expected 403 error, got nil", skip)
		}
	}
}
