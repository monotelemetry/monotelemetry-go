package otlp

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"google.golang.org/grpc"
)

type httpConfig struct {
	headers   http.Header
	transport http.RoundTripper
}

type HTTPOption func(*httpConfig)

func WithHeaders(headers http.Header) HTTPOption {
	return func(cfg *httpConfig) { cfg.headers = headers.Clone() }
}

func WithTransport(transport http.RoundTripper) HTTPOption {
	return func(cfg *httpConfig) { cfg.transport = transport }
}

func HTTP(endpoint string, options ...HTTPOption) (mtel.Sink, error) {
	e, err := httpExporter(endpoint, options...)
	if err != nil {
		return nil, err
	}
	return (&stream{processor: sdklog.NewSimpleProcessor(e)}).emit, nil
}

type queryTransport struct {
	base  http.RoundTripper
	query string
}

func (t queryTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	req.URL.RawQuery = t.query
	return t.base.RoundTrip(req)
}

func httpExporter(endpoint string, options ...HTTPOption) (*exporter, error) {
	target, err := url.Parse(endpoint)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		return nil, errors.New("otlp: expected an HTTP or HTTPS endpoint")
	}
	if !strings.HasSuffix(strings.TrimRight(target.Path, "/"), "/v1/logs") {
		target = target.JoinPath("v1/logs")
	}
	var cfg httpConfig
	for _, option := range options {
		option(&cfg)
	}
	if cfg.transport == nil {
		cfg.transport = http.DefaultTransport
	}
	if target.RawQuery != "" {
		cfg.transport = queryTransport{cfg.transport, target.RawQuery}
	}
	headers := make(map[string]string, len(cfg.headers))
	for name, values := range cfg.headers {
		headers[name] = strings.Join(values, ",")
	}
	client := &http.Client{
		Transport:     cfg.transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	e, err := otlploghttp.New(context.Background(), otlploghttp.WithEndpointURL(target.String()), otlploghttp.WithHTTPClient(client), otlploghttp.WithHeaders(headers))
	if err != nil {
		return nil, err
	}
	return &exporter{Exporter: e}, nil
}

func GRPC(conn *grpc.ClientConn) mtel.Sink {
	e, err := grpcExporter(conn)
	if err != nil {
		return func(context.Context, mtel.Record) error { return err }
	}
	return (&stream{processor: sdklog.NewSimpleProcessor(e)}).emit
}

func grpcExporter(conn *grpc.ClientConn) (*exporter, error) {
	if conn == nil {
		return nil, errors.New("otlp: missing gRPC connection")
	}
	e, err := otlploggrpc.New(context.Background(), otlploggrpc.WithGRPCConn(conn), otlploggrpc.WithHeaders(map[string]string{}))
	if err != nil {
		return nil, err
	}
	return &exporter{Exporter: e}, nil
}

type resultKey struct{}

type exporter struct {
	sdklog.Exporter
	failure atomic.Pointer[error]
}

func (e *exporter) Export(ctx context.Context, records []sdklog.Record) error {
	target, cancel := context.WithTimeout(context.WithValue(context.Background(), bridge.Suppress{}, true), 5*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	err := ctx.Err()
	if err == nil {
		err = e.Exporter.Export(target, records)
	}
	if result, ok := ctx.Value(resultKey{}).(*error); ok {
		*result = err
		return nil
	}
	if err != nil {
		e.failure.CompareAndSwap(nil, &err)
	}
	return err
}
