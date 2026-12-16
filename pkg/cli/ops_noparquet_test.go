//go:build noparquet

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
	"strings"
	"testing"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

func TestCLIExportParquetDisabledInMinimalBuild(t *testing.T) {
	opts := newTestServer(t, &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{storageFixture().build()}})
	_, err := runCLI(t, opts, testCmdExport, "-A", flagFormat, "parquet")
	if err == nil || !strings.Contains(err.Error(), "noparquet") {
		t.Fatalf("expected noparquet error, got: %v", err)
	}
}
