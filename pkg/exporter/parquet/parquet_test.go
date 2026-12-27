/*
Copyright 2026 Taizeng Wu.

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

package parquet

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/sinks"
)

const testParquetNS = "team-ai"

func TestParquetEncodeStreamAndFileSink(t *testing.T) {
	ws := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	rec := exporter.ExportRecord{
		RecordType:    exporter.RecordTypeUsage,
		UID:           "uid-1",
		Name:          "rec-1",
		Namespace:     testParquetNS,
		ClusterName:   "prod-east",
		MeterRef:      "cluster-default",
		ResourceRef:   exporter.ObjectReference{Kind: "Pod", Name: "train-0", UID: "pod-uid"},
		WorkloadRef:   exporter.ObjectReference{Kind: "PyTorchJob", Name: "llm-run", UID: "wl-1"},
		WindowStart:   ws,
		WindowEnd:     ws.Add(time.Hour),
		ActiveSeconds: 3600,
		Usage: exporter.UsageQuantities{
			CPUMilliCoreSeconds: 7200000,
			MemoryByteSeconds:   1024 * 3600,
			ExtendedSeconds:     map[string]int64{"nvidia.com/gpu": 3600},
		},
		Dimensions: map[string]string{"instanceType": "p4d.24xlarge"},
		ExportedAt: ws.Add(time.Hour + 5*time.Second),
	}

	for _, codec := range []string{"zstd", "snappy", "gzip", "none"} {
		raw, err := exporter.EncodeParquet([]exporter.ExportRecord{rec}, codec)
		if err != nil {
			t.Fatalf("EncodeParquet(%s): %v", codec, err)
		}
		if len(raw) == 0 {
			t.Fatalf("EncodeParquet(%s): empty output", codec)
		}
		f, err := parquetgo.OpenFile(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("OpenFile(%s): %v", codec, err)
		}
		rows, err := parquetgo.Read[Row](bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("Read(%s): %v", codec, err)
		}
		if f.NumRows() != 3 || len(rows) != 3 {
			t.Fatalf("codec %s: got %d rows, want 3", codec, len(rows))
		}
		if rows[0].ClusterName != "prod-east" || rows[0].Namespace != testParquetNS {
			t.Fatalf("unexpected row metadata: %+v", rows[0])
		}
	}
	if err := ValidateCompression("brotli"); err == nil {
		t.Fatalf("expected invalid parquet compression to fail validation")
	}

	// Verify empty StreamWriter produces a valid 0-row Parquet file with intact schema footer.
	var emptyBuf bytes.Buffer
	sw := NewStreamWriter(&emptyBuf, "zstd")
	if err := sw.Close(); err != nil {
		t.Fatalf("empty StreamWriter Close: %v", err)
	}
	if _, err := parquetgo.OpenFile(bytes.NewReader(emptyBuf.Bytes()), int64(emptyBuf.Len())); err != nil {
		t.Fatalf("empty Parquet file invalid: %v", err)
	}

	// Verify FileSink delivers batched Parquet files via registered plugin.
	tmp := t.TempDir()
	built, err := sinks.BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
			Name: "local-lake",
			File: &meteringv1alpha1.FileSinkSpec{
				Directory: "exports", Format: meteringv1alpha1.ExportFormatParquet,
				Compression: meteringv1alpha1.ExportCompressionZstd,
			},
		}},
	}, nil, nil, sinks.Policy{FileRoot: tmp})
	if err != nil || len(built) != 1 {
		t.Fatalf("BuildSinksFromExportSpec: %v", err)
	}
	rec2 := rec
	rec2.UID, rec2.Name = "uid-2", "rec-2"
	if err := built[0].Export(context.Background(), []exporter.ExportRecord{rec, rec2}); err != nil {
		t.Fatalf("FileSink.Export(parquet): %v", err)
	}
	var parquetFiles []string
	_ = filepath.WalkDir(tmp, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".parquet") {
			parquetFiles = append(parquetFiles, p)
		}
		return nil
	})
	if len(parquetFiles) != 1 {
		t.Fatalf("expected 1 batched .parquet file for 2 same-window records, got %v", parquetFiles)
	}
}

func TestParquetStreamWriterSingleLargeRecordFlushesRowGroup(t *testing.T) {
	ws := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	// Exact multiple of parquetRowGroupSize (16384): 1 CPU row + 16383 extended rows = 16384 rows.
	ext := make(map[string]int64, 16383)
	for i := range 16383 {
		ext[fmt.Sprintf("example.com/dev-%05d", i)] = 60
	}
	rec := exporter.ExportRecord{
		RecordType:    exporter.RecordTypeUsage,
		UID:           "uid-large",
		Name:          "rec-large",
		Namespace:     testParquetNS,
		ClusterName:   "prod",
		MeterRef:      "m1",
		WindowStart:   ws,
		WindowEnd:     ws.Add(time.Minute),
		ActiveSeconds: 60,
		Usage: exporter.UsageQuantities{
			CPUMilliCoreSeconds: 60000,
			ExtendedSeconds:     ext,
		},
		ExportedAt: ws.Add(time.Minute),
	}

	var buf bytes.Buffer
	sw := NewStreamWriter(&buf, "snappy")
	if err := sw.WriteRecord(rec); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f, err := parquetgo.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if f.NumRows() != 16384 {
		t.Fatalf("NumRows = %d, want 16384", f.NumRows())
	}
}
