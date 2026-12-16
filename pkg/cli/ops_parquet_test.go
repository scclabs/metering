//go:build !noparquet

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

package cli

import (
	"bytes"
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter/parquet"
)

func TestCLIExportParquet(t *testing.T) {
	opts := newTestServer(t, &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{storageFixture().build()}})
	out, err := runCLI(t, opts, testCmdExport, "-A", flagFormat, "parquet", "--compression", "zstd")
	if err != nil {
		t.Fatalf("export parquet: %v", err)
	}
	raw := []byte(out)
	rows, err := parquetgo.Read[parquet.Row](bytes.NewReader(raw), int64(len(raw)))
	if err != nil || len(rows) == 0 {
		t.Fatalf("read exported parquet: err=%v rows=%d", err, len(rows))
	}
}
