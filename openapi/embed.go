// Package openapi holds the API's OpenAPI document. The API serves it at
// /openapi.yaml and renders it with Swagger UI at /docs; the tests in
// internal/api check the real handlers against it.
package openapi

import _ "embed"

// Spec is openapi.yaml, the OpenAPI 3.0 description of cmd/api.
//
//go:embed openapi.yaml
var Spec []byte
