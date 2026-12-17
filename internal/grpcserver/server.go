package grpcserver

import (
	"net"

	"google.golang.org/grpc"

	reminderpb "github.com/bulinbulin-nnnnnan/stayclose-grpc/reminder"
)

// Server 承载 reminder 的 gRPC 服务。
type Server struct {
	server   *grpc.Server
	listener net.Listener
}

func New(addr string, service reminderpb.ReminderServiceServer) (*Server, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	server := grpc.NewServer()
	reminderpb.RegisterReminderServiceServer(server, service)

	return &Server{server: server, listener: listener}, nil
}

func (s *Server) Serve() error {
	return s.server.Serve(s.listener)
}

func (s *Server) Stop() {
	s.server.GracefulStop()
}
