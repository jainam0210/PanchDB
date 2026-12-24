// Package server implements the client-facing gRPC services: KV, Cluster and
// Admin. The services are not implemented yet; internal/server/fake stands in
// for them during client and CLI work, and internal/server/apierr defines the
// error format that both share.
package server
