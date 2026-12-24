package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/generated/push/v1"
)

type service struct {
	pushv1.UnimplementedPushServiceServer
	logger *slog.Logger
}

func (s service) SendPush(ctx context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	s.logger.InfoContext(ctx, "push accepted",
		"request_id", request.GetRequestId(),
		"recipient_id", request.GetRecipientId(),
		"kind", request.GetKind().String(),
	)
	return &pushv1.SendPushResponse{MessageId: uuid.NewString(), AcceptedAt: timestamppb.Now()}, nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("push stub stopped with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	address := os.Getenv("PUSH_STUB_ADDR")
	if address == "" {
		return errors.New("PUSH_STUB_ADDR is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var cfg net.ListenConfig
	listener, err := cfg.Listen(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", address, err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, service{logger: logger})
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()
	logger.Info("push stub started", "address", listener.Addr().String())
	return server.Serve(listener)
}
