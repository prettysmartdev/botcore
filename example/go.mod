module github.com/prettysmartdev/botcore/example

go 1.26.0

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/prettysmartdev/botcore/sdk v0.0.0
)

require (
	connectrpc.com/connect v1.21.1 // indirect
	github.com/coder/acp-go-sdk v0.20.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/prettysmartdev/botcore/proto v0.0.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	github.com/prettysmartdev/botcore/proto => ../proto
	github.com/prettysmartdev/botcore/sdk => ../sdk
)
