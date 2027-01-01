module github.com/prettysmartdev/botcore/examples/local

go 1.27.0

require github.com/prettysmartdev/botcore/sdk v0.0.0

require (
	connectrpc.com/connect/v2 v2.2.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/coder/acp-go-sdk v0.20.0 // indirect
	github.com/coder/websocket v1.8.17 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/prettysmartdev/botcore/proto v0.0.0-20261230024436-549494a4e9a7 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	github.com/prettysmartdev/botcore/proto => ../../proto
	github.com/prettysmartdev/botcore/sdk => ../../sdk
)
