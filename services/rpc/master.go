package rpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"

	"github.com/VaalaCat/frp-panel/conf"
	"github.com/VaalaCat/frp-panel/defs"
	"github.com/VaalaCat/frp-panel/pb"
	"github.com/VaalaCat/frp-panel/services/app"
	"github.com/VaalaCat/frp-panel/utils"
	"github.com/VaalaCat/frp-panel/utils/logger"
	"github.com/VaalaCat/frp-panel/utils/wsgrpc"
	"github.com/imroc/req/v3"
	"github.com/samber/lo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type masterClient struct {
	cli         pb.MasterClient
	inited      bool
	appInstance app.Application
}

func (m *masterClient) Call() pb.MasterClient {
	if !m.inited {
		m.cli = newMasterCli(m.appInstance)
		m.inited = true
	}
	return m.cli
}

func NewMasterCli(appInstance app.Application) *masterClient {
	logger.Logger(context.Background()).Debugf("creating new master client")
	return &masterClient{
		inited:      false,
		appInstance: appInstance,
	}
}

func newMasterCli(appInstance app.Application) pb.MasterClient {
	connInfo := conf.GetRPCConnInfo(appInstance.GetConfig())
	ctx := context.Background()

	opt := []grpc.DialOption{}

	switch connInfo.Scheme {
	case conf.GRPC:
		if appInstance.GetConfig().Client.TLSRpc {
			logger.Logger(ctx).Infof("use tls rpc")
			opt = append(opt, grpc.WithTransportCredentials(appInstance.GetRPCCred()))
		} else {
			logger.Logger(ctx).Infof("use insecure rpc")
			opt = append(opt, grpc.WithTransportCredentials(insecure.NewCredentials()))
		}
	case conf.WS, conf.WSS:
		logger.Logger(ctx).Infof("use ws/wss rpc")

		wsURL := fmt.Sprintf("%s://%s/wsgrpc", connInfo.Scheme, connInfo.Host)
		header := http.Header{}
		wsDialer := wsgrpc.WebsocketDialer(wsURL,
			header,
			appInstance.GetConfig().Client.TLSInsecureSkipVerify,
			logger.Logger(ctx),
		)
		opt = append(opt, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(wsDialer))
	}

	logger.Logger(ctx).Debugf("creating new grpc client to [%s]", utils.MarshalForJson(connInfo))
	conn, err := grpc.NewClient(connInfo.Host, opt...)

	if err != nil {
		logger.Logger(ctx).Fatalf("did not connect: %v", err)
	}

	logger.Logger(ctx).Debugf("grpc client created")

	return pb.NewMasterClient(conn)
}

// httpCli builds the HTTP client used for the cert-bootstrap and join API.
// TLS verification honors CLIENT_TLS_INSECURE_SKIP_VERIFY instead of being
// unconditionally bypassed (spec §10.5); with skip=false the system root
// pool is used, so the API's Let's Encrypt certificate verifies normally.
func httpCli(cfg conf.Config) *req.Client {
	c := req.C()
	c.TLSClientConfig = &tls.Config{InsecureSkipVerify: cfg.Client.TLSInsecureSkipVerify}
	return c
}

// GetClientCert fetches the master CA used to verify the RPC endpoint. Every
// failure is returned (never a silent nil): a nil CA used to produce an empty
// RootCAs pool and an endless "certificate signed by unknown authority" loop.
func GetClientCert(appInstance app.Application, clientID, clientSecret string, clientType pb.ClientType) ([]byte, error) {
	apiEndpoint := conf.GetAPIURL(appInstance.GetConfig())
	c := httpCli(appInstance.GetConfig())
	url := apiEndpoint + "/api/v1/auth/cert"

	rawReq, err := proto.Marshal(&pb.GetClientCertRequest{
		ClientId:     clientID,
		ClientSecret: clientSecret,
		ClientType:   clientType,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal cert request: %w", err)
	}
	r, err := c.R().SetHeader("Content-Type", "application/x-protobuf").
		SetBodyBytes(rawReq).Post(url)
	if err != nil {
		var certErr *tls.CertificateVerificationError
		if errors.As(err, &certErr) {
			return nil, fmt.Errorf("request %s: %w (self-signed master api? trust its CA, or set CLIENT_TLS_INSECURE_SKIP_VERIFY=true / --tls-insecure-skip-verify)", url, err)
		}
		return nil, fmt.Errorf("request %s: %w", url, err)
	}
	if !r.IsSuccessState() {
		return nil, fmt.Errorf("request %s: unexpected status %d", url, r.StatusCode)
	}

	resp := &pb.GetClientCertResponse{}
	if err := proto.Unmarshal(r.Bytes(), resp); err != nil {
		return nil, fmt.Errorf("decode cert response from %s: %w", url, err)
	}
	if len(resp.Cert) == 0 {
		return nil, fmt.Errorf("master returned empty cert from %s (check client id / secret)", url)
	}
	return resp.Cert, nil
}

func InitClient(cfg conf.Config, clientID, joinToken string, ephemeral *bool) (*pb.InitClientResponse, error) {
	apiEndpoint := conf.GetAPIURL(cfg)

	c := httpCli(cfg)

	if ephemeral == nil {
		ephemeral = lo.ToPtr(true) // default to ephemeral
	}

	rawReq, err := proto.Marshal(&pb.InitClientRequest{
		ClientId:  &clientID,
		Ephemeral: ephemeral,
	})
	if err != nil {
		return nil, err
	}

	r, err := c.R().SetHeader("Content-Type", "application/x-protobuf").
		SetHeader(defs.AuthorizationKey, joinToken).
		SetBodyBytes(rawReq).Post(apiEndpoint + "/api/v1/client/init")
	if err != nil {
		return nil, err
	}

	resp := &pb.InitClientResponse{}
	err = proto.Unmarshal(r.Bytes(), resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func GetClient(cfg conf.Config, clientID, joinToken string) (*pb.GetClientResponse, error) {
	apiEndpoint := conf.GetAPIURL(cfg)
	c := httpCli(cfg)

	rawReq, err := proto.Marshal(&pb.GetClientRequest{
		ClientId: &clientID,
	})
	if err != nil {
		return nil, err
	}

	r, err := c.R().SetHeader("Content-Type", "application/x-protobuf").
		SetHeader(defs.AuthorizationKey, joinToken).
		SetBodyBytes(rawReq).Post(apiEndpoint + "/api/v1/client/get")
	if err != nil {
		return nil, err
	}

	resp := &pb.GetClientResponse{}
	err = proto.Unmarshal(r.Bytes(), resp)
	if err != nil {
		return nil, err
	}
	if resp.GetStatus().GetCode() != pb.RespCode_RESP_CODE_SUCCESS {
		return nil, errors.New(resp.GetStatus().GetMessage())
	}
	return resp, nil
}
