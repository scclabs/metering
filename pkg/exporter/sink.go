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

package exporter

import (
	"context"
	"fmt"
)

// Stable sink type names returned by Sink.Name() and stored in status.exportedSinks.
const (
	SinkWebhook = "webhook"
	SinkS3      = "s3"
	SinkFile    = "file"
)

// Sink exports sealed metering records to a downstream destination. Export must be idempotent
// for the same record set so that retries never duplicate data downstream (objects/files are
// overwritten by deterministic names; webhook receivers should deduplicate by record UID).
type Sink interface {
	Name() string
	Export(ctx context.Context, records []ExportRecord) error
}

// Credentials holds authentication material resolved from a Kubernetes Secret.
type Credentials struct {
	BearerToken     string
	HMACSecret      string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

// String redacts secret material from string formatting.
func (c Credentials) String() string {
	return fmt.Sprintf(
		"Credentials{bearer=%t, hmac=%t, accessKey=%t, secretKey=%t, sessionToken=%t}",
		c.BearerToken != "",
		c.HMACSecret != "",
		c.AccessKeyID != "",
		c.SecretAccessKey != "",
		c.SessionToken != "",
	)
}

// GoString redacts secret material from %#v formatting.
func (c Credentials) GoString() string {
	return c.String()
}
