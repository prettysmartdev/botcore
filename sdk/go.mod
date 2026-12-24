module github.com/prettysmartdev/botcore/sdk

go 1.26.0

require (
	connectrpc.com/connect v1.21.1
	github.com/prettysmartdev/botcore/proto v0.0.0
)

require google.golang.org/protobuf v1.36.12

require github.com/coder/acp-go-sdk v0.20.0

replace github.com/prettysmartdev/botcore/proto => ../proto
