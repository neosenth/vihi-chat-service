package v1

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/service"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/streaming"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	chatv1connect "git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestApplyWorkflowEventRequiresBothViewerScopedViews(t *testing.T) {
	t.Parallel()

	handler := &ChatHandler{}
	ctx := context.WithValue(
		context.Background(),
		middleware.UserIDContextKey{},
		uuid.New().String(),
	)
	req := connect.NewRequest(&chatv1.ApplyWorkflowEventRequest{
		EventId: "evt-1",
		ClientView: &chatv1.ConversationWorkflowView{
			ConversationId:     uuid.New().String(),
			WorkflowInstanceId: uuid.New().String(),
			ViewerId:           uuid.New().String(),
			WorkflowVersion:    2,
		},
	})

	_, err := handler.ApplyWorkflowEvent(ctx, req)
	if err == nil {
		t.Fatal("expected invalid argument error when pro view is missing")
	}

	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		t.Fatalf("expected connect.Error, got %T", err)
	}
	if connectErr.Code() != connect.CodeInvalidArgument {
		t.Fatalf("expected invalid argument error, got %v", connectErr.Code())
	}
}

func TestMessageStreamBootstrapsIdleStreamAndStaysOpen(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("skipping long-lived MessageStream test in short mode")
	}

	cfg := &config.Config{
		Redis: config.RedisConfig{
			KeyPrefix: "chat-stream-test",
		},
		Service: config.ServiceConfig{
			InternalEndpoints: map[string]bool{},
		},
	}
	redisServer, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer redisServer.Close()
	redisClient := redis.NewClient(&redis.Options{
		Addr: redisServer.Addr(),
	})
	chatService := service.New(service.ChatServiceConfig{
		Redis:  redisClient,
		Config: cfg,
	})
	handler := &ChatHandler{
		service: chatService,
		hub:     streaming.NewHub(),
		cfg:     cfg,
	}

	mux := http.NewServeMux()
	path, svcHandler := chatv1connect.NewChatServiceHandler(
		handler,
		connect.WithInterceptors(middleware.NewAuthInterceptor(cfg)),
	)
	mux.Handle(path, svcHandler)

	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	client := chatv1connect.NewChatServiceClient(server.Client(), server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream := client.MessageStream(ctx)
	stream.RequestHeader().Set(middleware.HeaderUserID, "viewer-1")
	stream.RequestHeader().Set(middleware.HeaderAuthenticated, "true")
	stream.RequestHeader().Set(middleware.HeaderStreamSession, "stream-test")

	if err := stream.Send(&chatv1.ChatEvent{
		Event: &chatv1.ChatEvent_Ping{
			Ping: &chatv1.Ping{
				ClientTimeMs: 111,
			},
		},
	}); err != nil {
		t.Fatalf("send initial ping: %v", err)
	}

	type receiveResult struct {
		event *chatv1.ChatEvent
		err   error
	}
	firstCh := make(chan receiveResult, 1)
	go func() {
		event, err := stream.Receive()
		firstCh <- receiveResult{event: event, err: err}
	}()

	select {
	case result := <-firstCh:
		if result.err != nil {
			t.Fatalf("expected bootstrap frame, got error: %v", result.err)
		}
		if result.event == nil || result.event.GetPong() == nil {
			t.Fatalf("expected bootstrap pong, got %#v", result.event)
		}
		if got := result.event.GetPong().GetClientTimeMs(); got != 0 {
			t.Fatalf("expected bootstrap pong client_time_ms=0, got %d", got)
		}
	case <-time.After(time.Second):
		t.Fatal("expected bootstrap frame within 1 second")
	}

	bootstrapAckCh := make(chan receiveResult, 1)
	go func() {
		event, err := stream.Receive()
		bootstrapAckCh <- receiveResult{event: event, err: err}
	}()

	select {
	case result := <-bootstrapAckCh:
		if result.err != nil {
			t.Fatalf("expected pong after initial ping, got error: %v", result.err)
		}
		if result.event == nil || result.event.GetPong() == nil {
			t.Fatalf("expected pong after initial ping, got %#v", result.event)
		}
		if got := result.event.GetPong().GetClientTimeMs(); got != 111 {
			t.Fatalf("expected initial ping echo client_time_ms=111, got %d", got)
		}
	case <-time.After(time.Second):
		t.Fatal("expected pong after initial ping within 1 second")
	}

	time.Sleep(25 * time.Second)

	if err := stream.Send(&chatv1.ChatEvent{
		Event: &chatv1.ChatEvent_Ping{
			Ping: &chatv1.Ping{
				ClientTimeMs: 1234,
			},
		},
	}); err != nil {
		t.Fatalf("expected stream to remain writable after 25 seconds: %v", err)
	}

	secondCh := make(chan receiveResult, 1)
	go func() {
		event, err := stream.Receive()
		secondCh <- receiveResult{event: event, err: err}
	}()

	select {
	case result := <-secondCh:
		if result.err != nil {
			t.Fatalf("expected pong after idle ping, got error: %v", result.err)
		}
		if result.event == nil || result.event.GetPong() == nil {
			t.Fatalf("expected pong after idle ping, got %#v", result.event)
		}
		if got := result.event.GetPong().GetClientTimeMs(); got != 1234 {
			t.Fatalf("expected pong echo client_time_ms=1234, got %d", got)
		}
	case <-time.After(time.Second):
		t.Fatal("expected pong after idle ping within 1 second")
	}

	if err := stream.CloseRequest(); err != nil {
		t.Fatalf("close request: %v", err)
	}
	_, err = stream.Receive()
	if !errors.Is(err, io.EOF) &&
		connect.CodeOf(err) != connect.CodeCanceled &&
		!(connect.CodeOf(err) == connect.CodeUnknown &&
			strings.Contains(strings.ToLower(err.Error()), "eof")) {
		t.Fatalf("expected graceful stream close, got %v", err)
	}
}

func TestWorkflowSmartChatEventForRecipientBuildsPushReadyEvent(t *testing.T) {
	t.Parallel()

	recipientID := uuid.NewString()
	view := &chatv1.ConversationWorkflowView{
		ConversationId:     uuid.NewString(),
		WorkflowInstanceId: uuid.NewString(),
		GigId:              uuid.NewString(),
		WorkflowVersion:    7,
		UpdatedAt:          1710000000000,
		DetailCard: &gigv1.WorkflowCard{
			WorkflowInstanceId: uuid.NewString(),
			ProjectionKey:      "workflow:wf-1:viewer:user:active",
			WorkflowState:      gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETION_REQUESTED,
			StateLabel:         "Completion Requested",
			MediaUrl:           "https://cdn.example.com/workflow.png",
			Version:            7,
			UpdatedAt:          1710000000000,
		},
	}

	event, ok := workflowSmartChatEventForRecipient(
		"evt-42",
		uuid.NewString(),
		recipientID,
		"Aman Kapoor",
		"aman",
		"https://cdn.example.com/aman.png",
		view,
	)
	if !ok {
		t.Fatal("expected workflow smart chat event to be created")
	}
	if event.EventID != "evt-42:"+recipientID {
		t.Fatalf("unexpected event id: %q", event.EventID)
	}
	if event.MessageType != "MESSAGE_TYPE_SMART" {
		t.Fatalf("unexpected message type: %q", event.MessageType)
	}
	if !event.NotificationEligible || event.NotificationKind != "smart_message" {
		t.Fatalf("expected smart-message notification metadata, got eligible=%t kind=%q", event.NotificationEligible, event.NotificationKind)
	}
	if event.MessagePreview != "Gig completion was requested." {
		t.Fatalf("unexpected preview: %q", event.MessagePreview)
	}
	if event.SmartCard == "" {
		t.Fatal("expected smart card snapshot payload")
	}
}
