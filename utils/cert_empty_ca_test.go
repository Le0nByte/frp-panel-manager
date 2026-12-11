package utils_test

import (
	"testing"

	"github.com/VaalaCat/frp-panel/utils"
)

// TestTLSClientCertWithSkipVerifyRejectsUnusableCA pins that a verifying
// client never silently starts with an empty RootCAs pool. Before the fix a
// nil/garbage CA (e.g. a failed cert bootstrap) returned (cred, nil) and the
// failure only surfaced later as "x509: certificate signed by unknown
// authority" on every gRPC reconnect.
func TestTLSClientCertWithSkipVerifyRejectsUnusableCA(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ca      []byte
		skip    bool
		wantErr bool
	}{
		{name: "nil ca with verify", ca: nil, skip: false, wantErr: true},
		{name: "garbage ca with verify", ca: []byte("not a pem"), skip: false, wantErr: true},
		{name: "nil ca with explicit skip", ca: nil, skip: true, wantErr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cred, err := utils.TLSClientCertWithSkipVerify(tc.ca, tc.skip)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error for unusable CA, got nil")
				}
				if cred != nil {
					t.Error("expected nil credentials on error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if cred == nil {
				t.Fatal("expected credentials")
			}
		})
	}
}
