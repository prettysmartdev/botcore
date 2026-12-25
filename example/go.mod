module github.com/prettysmartdev/botcore/example

go 1.26.0

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/prettysmartdev/botcore/sdk v0.0.0
	github.com/prettysmartdev/botcore/server v0.0.0
	github.com/prettysmartdev/botcore/testkit v0.0.0
	modernc.org/sqlite v1.64.0
)

require (
	connectrpc.com/connect v1.21.1 // indirect
	github.com/coder/acp-go-sdk v0.20.0 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/prettysmartdev/botcore/proto v0.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)

replace (
	github.com/prettysmartdev/botcore/proto => ../proto
	github.com/prettysmartdev/botcore/sdk => ../sdk
	github.com/prettysmartdev/botcore/server => ../server
	github.com/prettysmartdev/botcore/testkit => ../testkit
)
