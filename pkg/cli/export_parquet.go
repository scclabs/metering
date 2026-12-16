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
	"io"

	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/parquet"
)

func newParquetRecordWriter(w io.Writer, compression string) (recordWriter, error) {
	if err := parquet.ValidateCompression(compression); err != nil {
		return nil, err
	}
	return &parquetRecordWriter{sw: parquet.NewStreamWriter(w, compression)}, nil
}

type parquetRecordWriter struct {
	sw *parquet.StreamWriter
}

func (p *parquetRecordWriter) write(rec exporter.ExportRecord) error {
	return p.sw.WriteRecord(rec)
}

func (p *parquetRecordWriter) close() error {
	return p.sw.Close()
}
