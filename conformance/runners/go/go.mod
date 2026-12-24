module github.com/prettysmartdev/botcore/conformance/runners/go

go 1.26.0

require github.com/prettysmartdev/botcore/sdk v0.0.0

require (
	connectrpc.com/connect v1.21.1 // indirect
	github.com/coder/acp-go-sdk v0.20.0 // indirect
	github.com/prettysmartdev/botcore/proto v0.0.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	github.com/prettysmartdev/botcore/proto => ../../../proto
	github.com/prettysmartdev/botcore/sdk => ../../../sdk
)
