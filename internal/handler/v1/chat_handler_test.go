package v1

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/middleware"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"github.com/google/uuid"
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
		PosterView: &chatv1.ConversationWorkflowView{
			ConversationId:     uuid.New().String(),
			WorkflowInstanceId: uuid.New().String(),
			ViewerId:           uuid.New().String(),
			WorkflowVersion:    2,
		},
	})

	_, err := handler.ApplyWorkflowEvent(ctx, req)
	if err == nil {
		t.Fatal("expected invalid argument error when worker view is missing")
	}

	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		t.Fatalf("expected connect.Error, got %T", err)
	}
	if connectErr.Code() != connect.CodeInvalidArgument {
		t.Fatalf("expected invalid argument error, got %v", connectErr.Code())
	}
}
