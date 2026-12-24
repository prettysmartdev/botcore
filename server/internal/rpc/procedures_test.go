package rpc_test

import (
	"net/http"
	"testing"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Every procedure in the schema refuses a call without a token, whatever it is.
// The list is the schema's own, so a new procedure is in it.
func TestEveryProcedureNeedsAToken(t *testing.T) {
	s := newServer(t, command.Config{}, command.AppOptions{})
	n := 0
	for _, file := range []protoreflect.FileDescriptor{botcorev1.File_botcore_v1_runtime_proto, botcorev1.File_botcore_v1_client_proto} {
		for i := range file.Services().Len() {
			service := file.Services().Get(i)
			for j := range service.Methods().Len() {
				method := service.Methods().Get(j)
				name := "/" + string(service.FullName()) + "/" + string(method.Name())
				n++
				// An empty message is a message of every type.
				c := connect.NewClient[emptypb.Empty, emptypb.Empty](http.DefaultClient, s.url+name, connect.WithInterceptors(versioned{}))
				req := connect.NewRequest(&emptypb.Empty{})
				var err error
				if method.IsStreamingServer() {
					stream, e := c.CallServerStream(t.Context(), req)
					if err = e; e == nil {
						if stream.Receive() {
							t.Errorf("%s sent something without a token", name)
						}
						err = stream.Err()
						stream.Close()
					}
				} else {
					_, err = c.CallUnary(t.Context(), req)
				}
				if err == nil {
					t.Errorf("%s was accepted without a token", name)
				} else if got := errorCode(t, err); got != botcorev1.ErrorCode_ERROR_CODE_DENIED {
					t.Errorf("%s without a token: %v; want denied", name, got)
				}
			}
		}
	}
	if n < 19 {
		t.Errorf("found only %d procedures", n)
	}
}

// AcceptTurn is in the schema before botcore can offer a turn. With a token it
// says so, and doesn't look like a turn that is not to be run any more.
func TestAcceptTurnIsUnimplemented(t *testing.T) {
	s := newServer(t, command.Config{}, command.AppOptions{})
	_, err := s.runtime.AcceptTurn(t.Context(), connect.NewRequest(&botcorev1.AcceptTurnRequest{TurnId: "t"}))
	if connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Errorf("AcceptTurn: %v; want unimplemented", err)
	}
}
