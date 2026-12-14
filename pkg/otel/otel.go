/*
Copyright 2026. projectsveltos.io. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package otel

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const tracerName = "github.com/projectsveltos/addon-controller"

type tracerHolder struct {
	t trace.Tracer
}

var (
	tracingEnabled atomic.Bool
	globalTracer   atomic.Pointer[tracerHolder]
)

func init() {
	globalTracer.Store(&tracerHolder{t: noop.NewTracerProvider().Tracer(tracerName)})
}

// Config configures OpenTelemetry tracing for addon-controller.
type Config struct {
	ServiceName    string
	ServiceVersion string
	OTLPEndpoint   string
	OTLPInsecure   bool
	TraceFile      string
	SampleRatio    float64
}

// Enabled reports whether OpenTelemetry tracing is active.
// Hot paths can guard attribute allocation behind this fast atomic check.
func Enabled() bool {
	return tracingEnabled.Load()
}

// Tracer returns the active OpenTelemetry tracer (noop when disabled).
func Tracer() trace.Tracer {
	return globalTracer.Load().t
}

// StartSpan starts a span if tracing is enabled; otherwise returns ctx and a noop span
// with minimal overhead.
func StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if !tracingEnabled.Load() {
		return ctx, noopSpan
	}
	if len(attrs) > 0 {
		return Tracer().Start(ctx, name, trace.WithAttributes(attrs...))
	}
	return Tracer().Start(ctx, name)
}

const maxErrorMessageLen = 256

// sanitizeErrorMessage caps error messages exported to OpenTelemetry spans on a valid
// UTF-8 rune boundary so large rendered templates or sensitive payloads are never exported verbatim.
func sanitizeErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if len(msg) > maxErrorMessageLen {
		cut := maxErrorMessageLen
		for cut > 0 && !utf8.RuneStart(msg[cut]) {
			cut--
		}
		msg = msg[:cut] + "...[truncated]"
	}
	return msg
}

// sanitizeURLPath redacts Secret names from Kubernetes API URL paths before recording
// them as OpenTelemetry span attributes.
func sanitizeURLPath(p string) string {
	const seg = "/secrets/"
	idx := strings.Index(p, seg)
	if idx < 0 {
		return p
	}
	rest := p[idx+len(seg):]
	if rest == "" {
		return p
	}
	if slash := strings.IndexByte(rest, '/'); slash >= 0 {
		return p[:idx+len(seg)] + ":redacted" + rest[slash:]
	}
	return p[:idx+len(seg)] + ":redacted"
}

// EndSpan records any error on span (sanitized/truncated) and ends it.
func EndSpan(span trace.Span, err error) {
	if !tracingEnabled.Load() || span == nil {
		return
	}
	if err != nil {
		msg := sanitizeErrorMessage(err)
		span.SetStatus(codes.Error, msg)
		span.SetAttributes(attribute.String("error.message", msg))
	} else {
		span.SetStatus(codes.Ok, "")
	}
	span.End()
}

var noopSpan = trace.SpanFromContext(context.Background())

// Init initializes the global OpenTelemetry TracerProvider.
// If neither OTLPEndpoint nor TraceFile is set, tracing remains disabled (zero overhead).
func Init(ctx context.Context, cfg Config) (func(context.Context) error, error) {
	if cfg.OTLPEndpoint == "" && cfg.TraceFile == "" {
		tracingEnabled.Store(false)
		globalTracer.Store(&tracerHolder{t: noop.NewTracerProvider().Tracer(tracerName)})
		return func(context.Context) error { return nil }, nil
	}

	if cfg.ServiceName == "" {
		cfg.ServiceName = "sveltos-addon-controller"
	}
	if cfg.SampleRatio <= 0 || cfg.SampleRatio > 1 {
		cfg.SampleRatio = 1.0
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(cfg.ServiceName),
			semconv.ServiceVersion(cfg.ServiceVersion),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("create otel resource: %w", err)
	}

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	}

	var closers []func() error

	if cfg.OTLPEndpoint != "" {
		grpcOpts := []otlptracegrpc.Option{
			otlptracegrpc.WithTimeout(5 * time.Second),
			otlptracegrpc.WithCompressor("gzip"),
		}
		lowerEndpoint := strings.ToLower(cfg.OTLPEndpoint)
		if strings.HasPrefix(lowerEndpoint, "http://") || strings.HasPrefix(lowerEndpoint, "https://") {
			grpcOpts = append(grpcOpts, otlptracegrpc.WithEndpointURL(cfg.OTLPEndpoint))
			if strings.HasPrefix(lowerEndpoint, "http://") || cfg.OTLPInsecure {
				grpcOpts = append(grpcOpts, otlptracegrpc.WithInsecure())
			}
		} else {
			grpcOpts = append(grpcOpts, otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint))
			if cfg.OTLPInsecure {
				grpcOpts = append(grpcOpts, otlptracegrpc.WithInsecure())
			}
		}
		exp, expErr := otlptracegrpc.New(ctx, grpcOpts...)
		if expErr != nil {
			return nil, fmt.Errorf("create otlp trace exporter: %w", expErr)
		}
		opts = append(opts, sdktrace.WithBatcher(exp,
			sdktrace.WithBatchTimeout(500*time.Millisecond),
			sdktrace.WithExportTimeout(5*time.Second),
			sdktrace.WithMaxExportBatchSize(2048),
			sdktrace.WithMaxQueueSize(32768),
		))
	}

	if cfg.TraceFile != "" {
		fileExp, fileErr := NewFileSpanExporter(cfg.TraceFile)
		if fileErr != nil {
			return nil, fmt.Errorf("create file trace exporter: %w", fileErr)
		}
		closers = append(closers, fileExp.Close)
		opts = append(opts, sdktrace.WithBatcher(fileExp,
			sdktrace.WithBatchTimeout(200*time.Millisecond),
			sdktrace.WithMaxExportBatchSize(4096),
			sdktrace.WithMaxQueueSize(65536),
		))
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	globalTracer.Store(&tracerHolder{t: tp.Tracer(tracerName)})
	tracingEnabled.Store(true)

	shutdown := func(shutdownCtx context.Context) error {
		tracingEnabled.Store(false)
		globalTracer.Store(&tracerHolder{t: noop.NewTracerProvider().Tracer(tracerName)})
		err := tp.Shutdown(shutdownCtx)
		for _, c := range closers {
			if cerr := c(); cerr != nil && err == nil {
				err = cerr
			}
		}
		return err
	}
	return shutdown, nil
}

// SpanRecord is the compact JSON representation written by FileSpanExporter.
type SpanRecord struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	StartTimeUnixNano int64          `json:"startTimeUnixNano"`
	EndTimeUnixNano   int64          `json:"endTimeUnixNano"`
	DurationMs        float64        `json:"durationMs"`
	Status            string         `json:"status"`
	Error             string         `json:"error,omitempty"`
	Attributes        map[string]any `json:"attributes,omitempty"`
}

// FileSpanExporter writes finished spans as NDJSON lines to a local file for
// deterministic benchmarking and trace waterfall analysis.
type FileSpanExporter struct {
	mu     sync.Mutex
	file   *os.File
	writer *bufio.Writer
	closed bool
}

// NewFileSpanExporter creates or truncates path for NDJSON span output,
// refusing to follow symlinks (O_NOFOLLOW) and using 0600 permissions.
func NewFileSpanExporter(path string) (*FileSpanExporter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	return &FileSpanExporter{
		file:   f,
		writer: bufio.NewWriterSize(f, 256*1024),
	}, nil
}

// ExportSpans encodes spans as NDJSON lines and flushes the buffer.
func (e *FileSpanExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}

	enc := json.NewEncoder(e.writer)
	for _, s := range spans {
		rec := SpanRecord{
			TraceID:           s.SpanContext().TraceID().String(),
			SpanID:            s.SpanContext().SpanID().String(),
			Name:              s.Name(),
			StartTimeUnixNano: s.StartTime().UnixNano(),
			EndTimeUnixNano:   s.EndTime().UnixNano(),
			DurationMs:        float64(s.EndTime().Sub(s.StartTime()).Nanoseconds()) / 1e6,
			Status:            s.Status().Code.String(),
		}
		if s.Parent().IsValid() {
			rec.ParentSpanID = s.Parent().SpanID().String()
		}
		if s.Status().Code == codes.Error && s.Status().Description != "" {
			rec.Error = s.Status().Description
		}
		if attrs := s.Attributes(); len(attrs) > 0 {
			rec.Attributes = make(map[string]any, len(attrs))
			for _, kv := range attrs {
				rec.Attributes[string(kv.Key)] = kv.Value.AsInterface()
			}
		}
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	return e.writer.Flush()
}

// Shutdown flushes and closes the underlying trace file.
func (e *FileSpanExporter) Shutdown(_ context.Context) error {
	return e.Close()
}

// Close flushes and closes the file.
func (e *FileSpanExporter) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	flushErr := e.writer.Flush()
	closeErr := e.file.Close()
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

// WrapTransport wraps an http.RoundTripper to emit lightweight OpenTelemetry spans
// for Kubernetes API calls (tagging discovery requests and HTTP status codes/conflicts).
// Avoids double-wrapping if rt is already a k8sTracingTransport.
func WrapTransport(clusterRole string, rt http.RoundTripper) http.RoundTripper {
	if rt == nil {
		rt = http.DefaultTransport
	}
	if _, already := rt.(*k8sTracingTransport); already {
		return rt
	}
	return &k8sTracingTransport{
		clusterRole: clusterRole,
		base:        rt,
	}
}

type k8sTracingTransport struct {
	clusterRole string
	base        http.RoundTripper
}

// WrappedRoundTripper exposes the underlying transport for client-go helpers.
func (t *k8sTracingTransport) WrappedRoundTripper() http.RoundTripper {
	return t.base
}

// CloseIdleConnections forwards idle connection cleanup through nested wrappers
// so http.Client.CloseIdleConnections() works on LRU eviction and invalidation.
func (t *k8sTracingTransport) CloseIdleConnections() {
	type closeIdler interface {
		CloseIdleConnections()
	}
	type wrapper interface {
		WrappedRoundTripper() http.RoundTripper
	}
	cur := t.base
	for cur != nil {
		if ci, ok := cur.(closeIdler); ok {
			ci.CloseIdleConnections()
			return
		}
		if w, ok := cur.(wrapper); ok {
			cur = w.WrappedRoundTripper()
		} else {
			return
		}
	}
}

func (t *k8sTracingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !tracingEnabled.Load() {
		return t.base.RoundTrip(req)
	}
	path := req.URL.Path
	// Skip long-lived watch streams so we don't hold open spans indefinitely.
	if req.URL.Query().Get("watch") == "true" {
		return t.base.RoundTrip(req)
	}

	isDiscovery := path == "/api" || path == "/apis" || path == "/version" ||
		(req.Method == http.MethodGet && (strings.Count(path, "/") == 2 && strings.HasPrefix(path, "/api/") ||
			strings.Count(path, "/") == 3 && strings.HasPrefix(path, "/apis/")))

	spanName := "k8s.api"
	if isDiscovery {
		spanName = "k8s.discovery"
	}

	ctx, span := Tracer().Start(req.Context(), spanName,
		trace.WithAttributes(
			attribute.String("k8s.cluster_role", t.clusterRole),
			attribute.String("http.method", req.Method),
			attribute.String("url.path", sanitizeURLPath(path)),
			attribute.Bool("k8s.is_discovery", isDiscovery),
		),
	)
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		msg := sanitizeErrorMessage(err)
		span.SetStatus(codes.Error, msg)
		span.SetAttributes(attribute.String("error.message", msg))
		span.End()
		return resp, err
	}
	span.SetAttributes(attribute.Int("http.status_code", resp.StatusCode))
	if resp.StatusCode >= 400 {
		span.SetStatus(codes.Error, resp.Status)
	} else {
		span.SetStatus(codes.Ok, "")
	}
	span.End()
	return resp, nil
}
