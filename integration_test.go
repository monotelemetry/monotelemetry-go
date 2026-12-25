package mtel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/mtelgrpc"
	"github.com/monotelemetry/monotelemetry-go/mtelhttp"
	"github.com/monotelemetry/monotelemetry-go/opentelemetry"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/slim/otlp/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func groupFields(attrs map[string]*common.AnyValue, group string) map[string]*common.AnyValue {
	fields := make(map[string]*common.AnyValue)
	for key, value := range attrs {
		if field, ok := strings.CutPrefix(key, group+"."); ok {
			fields[field] = value
		}
	}
	return fields
}

func values(fields []*common.KeyValue) map[string]*common.AnyValue {
	result := make(map[string]*common.AnyValue, len(fields))
	for _, f := range fields {
		result[f.Key] = f.Value
	}
	return result
}

type monitor struct {
	pb.UnimplementedHealthServer
	service *mtel.Emitter
}

func (s monitor) Check(ctx context.Context, r *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	err := s.service.Event(ctx, "service.checked", mtel.Fields{"target": r.Service, "readings": []int{1, 2}, "priority": 9})
	return &pb.HealthCheckResponse{Status: pb.HealthCheckResponse_SERVING}, err
}

func (s monitor) Watch(r *pb.HealthCheckRequest, stream pb.Health_WatchServer) error {
	if err := s.service.Event(stream.Context(), "service.watched", mtel.Fields{"target": r.Service}); err != nil {
		return err
	}
	return stream.Send(&pb.HealthCheckResponse{Status: pb.HealthCheckResponse_SERVING})
}

func TestHTTPToGRPCToCollector(t *testing.T) {
	const clients = 12
	const note = "lang=中文, 50%"
	received := make(chan *collector.ExportLogsServiceRequest, clients*2)
	receiver := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Tenant") != "app" || r.URL.Path != "/v1/logs" || r.Method != "POST" || r.Header.Get("Content-Type") != "application/x-protobuf" || r.Header.Get("Baggage") != "" {
			t.Errorf("wrong request: %s %s %v", r.Method, r.URL, r.Header)
		}
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var req collector.ExportLogsServiceRequest
		if err := proto.Unmarshal(payload, &req); err != nil {
			t.Error(err)
			return
		}
		received <- &req
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer receiver.Close()
	sink := httpSink(t, receiver.URL, otlploghttp.WithHTTPClient(receiver.Client()), otlploghttp.WithHeaders(map[string]string{"X-Tenant": "app"}))
	service := mtel.New(mtel.Fields{"service": "monitor", "env": "test", "priority": "node"}, sink)
	p := mtel.Propagation()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.StatsHandler(mtelgrpc.NewServerHandler(p)))
	pb.RegisterHealthServer(server, monitor{service: service})
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(mtelgrpc.NewClientHandler(p)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	probe := pb.NewHealthClient(conn)
	gateway := httptest.NewServer(mtelhttp.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if baggage := strings.Join(r.Header.Values("Baggage"), ","); !strings.Contains(baggage, "note=lang%3D") {
			t.Errorf("unescaped equals sign in baggage: %s", baggage)
		}
		ctx := mtel.With(r.Context(), "region", "east")
		req := &pb.HealthCheckRequest{Service: r.URL.Path[1:]}
		if _, err := probe.Check(ctx, req); err != nil {
			t.Error(err)
			return
		}
		stream, err := probe.Watch(ctx, req)
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := stream.Recv(); err != nil {
			t.Error(err)
		}
	}), p))
	defer gateway.Close()
	client := &http.Client{Transport: mtelhttp.Transport(nil, mtel.Propagation()), Timeout: 10 * time.Second}
	ctx := mtel.With(t.Context(), "note", note)
	ctx = mtel.With(ctx, "tenant_id", "T42")
	var wg sync.WaitGroup
	for i := range clients {
		wg.Go(func() {
			target := fmt.Sprintf("t%d", i)
			req, err := http.NewRequestWithContext(mtel.With(ctx, "request_id", target), "GET", gateway.URL+"/"+target, nil)
			if err != nil {
				t.Error(err)
				return
			}
			req.Header.Add("Baggage", "priority=normal;source=test")
			resp, err := client.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			resp.Body.Close()
			if len(req.Header.Values("Baggage")) != 1 {
				t.Error("mutated request")
			}
		})
	}
	wg.Wait()
	if len(received) != clients*2 {
		t.Fatalf("got %d OTLP exports", len(received))
	}
	names := map[string]int{}
	for range clients * 2 {
		req := <-received
		resource := req.ResourceLogs[0]
		res := values(resource.Resource.Attributes)
		if res["service.name"].GetStringValue() != "monitor" || res["deployment.environment.name"].GetStringValue() != "test" || res["priority"] != nil {
			t.Fatal(resource)
		}
		log := resource.ScopeLogs[0].LogRecords[0]
		names[log.EventName]++
		attrs := values(log.Attributes)
		body := groupFields(attrs, "body")
		source := groupFields(attrs, "source")
		inherited := groupFields(attrs, "context")
		if len(attrs) != 3+len(body)+len(source)+len(inherited) || !strings.Contains(attrs["code.function.name"].GetStringValue(), ".monitor.") || log.TimeUnixNano == 0 || log.ObservedTimeUnixNano < log.TimeUnixNano || attrs["code.line.number"].GetIntValue() == 0 || attrs["code.file.path"].GetStringValue() != "integration_test.go" {
			t.Fatal(log)
		}
		if inherited["note"].GetStringValue() != note || inherited["request_id"].GetStringValue() != body["target"].GetStringValue() || inherited["region"].GetStringValue() != "east" || inherited["tenant_id"].GetStringValue() != "T42" {
			t.Fatal(log)
		}
		if source["priority"].GetStringValue() != "node" || inherited["priority"].GetStringValue() != "normal" || source["service"] != nil || source["location"] != nil || source["env"] != nil {
			t.Fatal(log)
		}
		if log.EventName == "service.checked" && (body["priority"].GetIntValue() != 9 || len(body["readings"].GetArrayValue().Values) != 2) {
			t.Fatal(log)
		}
		if log.EventName == "service.watched" && body["priority"] != nil {
			t.Fatal(log)
		}
	}
	if names["service.watched"] != clients || names["service.checked"] != clients {
		t.Fatal(names)
	}
}

func TestHTTPRedirectsAndJSON(t *testing.T) {
	var out bytes.Buffer
	receiver := mtel.New(mtel.Fields{"service": "receiver"}, mtel.JSON(&out))
	p := mtel.Propagation()
	target := httptest.NewServer(mtelhttp.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := receiver.Event(r.Context(), "request.received", nil); err != nil {
			t.Error(err)
		}
	}), p))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	client := &http.Client{Transport: mtelhttp.Transport(nil, p)}
	ctx := mtel.With(t.Context(), "user_id", "U7")
	for i, endpoint := range []string{target.URL, redirect.URL, target.URL, redirect.URL} {
		req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		if i >= 2 {
			req.Header.Set("Baggage", "user_id=explicit")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
	}
	sink := httpSink(t, redirect.URL, otlploghttp.WithHTTPClient(&http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}))
	if err := mtel.New(nil, sink).Event(ctx, "private.event", nil); err != nil {
		t.Fatal(err)
	}
	d := json.NewDecoder(&out)
	for _, id := range []string{"U7", "", "explicit", ""} {
		var r mtel.Record
		if err := d.Decode(&r); err != nil {
			t.Fatal(err)
		}
		if r.Context == nil || r.Context["user_id"] != id || r.Body == nil || r.Source["service"] != "receiver" || r.Name != "request.received" {
			t.Fatal(r)
		}
	}
	if d.Decode(new(mtel.Record)) != io.EOF {
		t.Fatal("collector redirected")
	}
}

func TestGRPCCollector(t *testing.T) {
	traceID := trace.TraceID{1, 15: 2}
	spanID := trace.SpanID{3, 7: 4}
	const flags = 0x81
	const localID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	var received atomic.Int32
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); method != "/opentelemetry.proto.collector.logs.v1.LogsService/Export" {
			t.Error(method)
		}
		md, _ := metadata.FromIncomingContext(stream.Context())
		if len(md.Get("baggage")) > 0 || len(md.Get("authorization")) > 0 {
			t.Error("application metadata sent to collector")
		}
		var req collector.ExportLogsServiceRequest
		if err := stream.RecvMsg(&req); err != nil {
			return err
		}
		var ack collector.ExportLogsServiceResponse
		for _, resource := range req.ResourceLogs {
			for _, scope := range resource.ScopeLogs {
				for _, entry := range scope.LogRecords {
					attrs := values(entry.Attributes)
					ctx := groupFields(attrs, "context")
					if ctx["user_id"].GetStringValue() != "U7" || ctx["trace_id"].GetStringValue() != localID {
						t.Error(entry)
					}
					if entry.EventName == "cart.item_added" {
						body := groupFields(attrs, "body")
						if body["quantity"].GetIntValue() != 2 || !bytes.Equal(entry.TraceId, traceID[:]) || !bytes.Equal(entry.SpanId, spanID[:]) || entry.Flags != flags {
							t.Error(entry)
						}
					} else if len(entry.TraceId) != 0 || len(entry.SpanId) != 0 || entry.Flags != 0 {
						t.Error("linked event without a valid span", entry)
					}
					if entry.EventName == "unsupported.event" {
						ack.PartialSuccess = &collector.ExportLogsPartialSuccess{RejectedLogRecords: 1, ErrorMessage: "record rejected"}
					}
					received.Add(1)
				}
			}
		}
		return stream.SendMsg(&ack)
	}))
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(mtelgrpc.NewClientHandler(mtel.Propagation())))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := mtel.With(t.Context(), "user_id", "U7")
	ctx = mtel.With(ctx, "trace_id", localID)
	ctx = mtel.With(ctx, "span_id", "bbbbbbbbbbbbbbbb")
	ctx = mtel.With(ctx, "trace_flags", "01")
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "client-test")
	valid := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: flags}))
	invalid := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, TraceFlags: flags}))
	for _, batch := range []bool{false, true} {
		exporter, err := otlploggrpc.New(t.Context(), otlploggrpc.WithGRPCConn(conn))
		if err != nil {
			t.Fatal(err)
		}
		var processor sdklog.Processor
		if batch {
			processor = sdklog.NewBatchProcessor(exporter)
		} else {
			processor = sdklog.NewSimpleProcessor(exporter)
		}
		provider := sdklog.NewLoggerProvider(sdklog.WithProcessor(processor))
		sink := opentelemetry.NewSink(provider)
		emitter := mtel.New(mtel.Fields{"service": "frontend"}, sink)
		if err := emitter.Event(valid, "cart.item_added", mtel.Fields{"quantity": 2}); err != nil {
			t.Fatal(err)
		}
		if err := emitter.Event(ctx, "cart.opened", nil); err != nil {
			t.Fatal(err)
		}
		if err := emitter.Event(invalid, "cart.closed", nil); err != nil {
			t.Fatal(err)
		}
		if err := emitter.Event(ctx, "unsupported.event", nil); err != nil {
			t.Fatalf("collector feedback reached the call site: %v", err)
		}
		if err := provider.Shutdown(t.Context()); err != nil && !strings.Contains(err.Error(), "record rejected") {
			t.Fatal(err)
		}
	}
	if got := received.Load(); got != 8 {
		t.Fatalf("got %d records", got)
	}
}

func TestBatchWhileCollectorIsBusy(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var first sync.Once
	var mu sync.Mutex
	var sizes []int
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Tenant") != "app" || r.URL.Path != "/prefix/v1/logs" {
			t.Error(r.URL, r.Header)
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var req collector.ExportLogsServiceRequest
		if err := proto.Unmarshal(data, &req); err != nil {
			t.Error(err)
			return
		}
		n := 0
		for _, resource := range req.ResourceLogs {
			for _, scope := range resource.ScopeLogs {
				for _, log := range scope.LogRecords {
					n++
					attrs := values(log.Attributes)
					for _, key := range []string{"body", "source", "context"} {
						if attrs[key] != nil {
							t.Errorf("unexpected group %s", key)
						}
					}
					body := groupFields(attrs, "body")
					if log.EventName == "flag.evaluated" && body["tags"].GetArrayValue().Values[0].GetStringValue() != "original" {
						t.Error("exported a later mutation")
					}
				}
			}
		}
		mu.Lock()
		sizes = append(sizes, n)
		mu.Unlock()
		first.Do(func() { close(started); <-release })
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	exporter := httpExporter(t, receiver.URL+"/prefix", otlploghttp.WithHeaders(map[string]string{"X-Tenant": "app"}))
	processor := sdklog.NewBatchProcessor(exporter, sdklog.WithMaxQueueSize(2048), sdklog.WithExportMaxBatchSize(512), sdklog.WithExportInterval(time.Second))
	provider := sdklog.NewLoggerProvider(sdklog.WithProcessor(processor))
	service := mtel.New(mtel.Fields{"service": "flags"}, opentelemetry.NewSink(provider))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := service.Event(ctx, "flags.loaded", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := range 1536 {
		tags := []string{"original"}
		err := service.Event(ctx, "flag.evaluated", mtel.Fields{"tags": tags, "index": i})
		tags[0] = "modified"
		if err != nil {
			t.Fatal(err)
		}
	}
	resume()
	if err := provider.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	received := 0
	for _, n := range sizes {
		received += n
	}
	if received != 1537 || len(sizes) >= received {
		t.Fatalf("got %d records in batches %v", received, sizes)
	}
}

func TestCommentsAcrossServices(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "go", "run", "./testdata/comments")
	cmd.Env = append(os.Environ(), "OTEL_EXPORTER_OTLP_ENDPOINT=")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	d := json.NewDecoder(bytes.NewReader(output))
	for _, service := range []struct{ name, event string }{{"comments", "comment.posted"}, {"notifications", "notification.sent"}} {
		var r mtel.Record
		if err := d.Decode(&r); err != nil {
			t.Fatal(err)
		}
		if r.Name != service.event || r.Source["service"] != service.name || r.Context["user_id"] != "U7" || r.Context["post_id"] != "P42" || r.Context["comment_id"] != "C9" {
			t.Fatal(r)
		}
		if r.Name == "notification.sent" && (len(r.Body) != 1 || r.Body["recipient_id"] != "U2") {
			t.Fatal(r.Body)
		}
	}
	if d.Decode(new(mtel.Record)) != io.EOF {
		t.Fatal("unexpected additional output")
	}
}
