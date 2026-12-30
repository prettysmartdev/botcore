package rpc_test

import (
	"net/http"
	"testing"

	"connectrpc.com/connect/v2"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Every procedure in the schema refuses a call without a token, whatever it is.
// The list is the schema's own, so a new procedure is in it.
func TestEveryProcedureNeedsAToken(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	c := dial(http.DefaultClient, s.url, versioned)
	n := 0
	for _, file := range []protoreflect.FileDescriptor{botcorev1.File_botcore_v1_runtime_proto, botcorev1.File_botcore_v1_client_proto} {
		for i := range file.Services().Len() {
			service := file.Services().Get(i)
			for j := range service.Methods().Len() {
				method := service.Methods().Get(j)
				name := "/" + string(service.FullName()) + "/" + string(method.Name())
				n++
				// An empty message is a message of every type.
				spec := connect.Spec{Procedure: name, StreamType: connect.StreamTypeUnary}
				var err error
				if method.IsStreamingServer() {
					spec.StreamType = connect.StreamTypeServer
					stream, e := c.CallServerStream(t.Context(), spec, &emptypb.Empty{})
					if err = e; e == nil {
						if err = stream.Receive(&emptypb.Empty{}); err == nil {
							t.Errorf("%s sent something without a token", name)
						}
						stream.Close()
					}
				} else {
					err = c.CallUnary(t.Context(), spec, &emptypb.Empty{}, &emptypb.Empty{})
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
