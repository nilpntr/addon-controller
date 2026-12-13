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

package otel_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/otel/attribute"

	sveltosotel "github.com/projectsveltos/addon-controller/pkg/otel"
)

func TestFileSpanExporterAndLifecycle(t *testing.T) {
	tmpDir := t.TempDir()
	traceFile := filepath.Join(tmpDir, "traces.jsonl")

	shutdown, err := sveltosotel.Init(context.Background(), sveltosotel.Config{
		ServiceName: "test-addon-controller",
		TraceFile:   traceFile,
		SampleRatio: 1.0,
	})
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	if !sveltosotel.Enabled() {
		t.Fatal("expected tracing to be enabled")
	}

	ctx, parent := sveltosotel.StartSpan(context.Background(), "parent.op",
		attribute.String("test.key", "val"))
	_, child := sveltosotel.StartSpan(ctx, "child.op")
	sveltosotel.EndSpan(child, nil)
	sveltosotel.EndSpan(parent, nil)

	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
	if sveltosotel.Enabled() {
		t.Fatal("expected tracing to be disabled after shutdown")
	}

	f, err := os.Open(traceFile)
	if err != nil {
		t.Fatalf("open trace file: %v", err)
	}
	defer f.Close()

	var records []sveltosotel.SpanRecord
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var rec sveltosotel.SpanRecord
		if err := json.Unmarshal(scanner.Bytes(), &rec); err != nil {
			t.Fatalf("unmarshal span: %v", err)
		}
		records = append(records, rec)
	}
	if len(records) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(records))
	}
	if records[0].TraceID != records[1].TraceID {
		t.Fatalf("expected same traceId for parent and child: %s vs %s", records[0].TraceID, records[1].TraceID)
	}
}
