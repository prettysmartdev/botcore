module github.com/prettysmartdev/botcore/awman

go 1.26.0

require github.com/prettysmartdev/botcore/sdk v0.0.0

require (
	connectrpc.com/connect v1.21.1 // indirect
	github.com/BurntSushi/toml v1.6.0
	github.com/prettysmartdev/botcore/proto v0.0.0-20261224172345-5f1e91fb8ebb // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	github.com/prettysmartdev/botcore/proto => ../proto
	github.com/prettysmartdev/botcore/sdk => ../sdk
)
