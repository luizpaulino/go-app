package kafka

import (
	"context"

	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/domain"
	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/services"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"
)

type ConsumerHandler struct {
	service *services.FeedService
}

func NewConsumerHandler(s *services.FeedService) *ConsumerHandler {
	return &ConsumerHandler{service: s}
}

func (h *ConsumerHandler) HandleMessage(ctx context.Context, payload []byte) {
	// Inicia a transação distribuída (Trace)
	span := tracer.StartSpan("kafka.consume", tracer.ResourceName("account-created"))
	defer span.Finish()

	ctx := tracer.ContextWithSpan(context.Background(), span)

	// Simula decode do evento
	acc := domain.NewAccount("123456789", 500000)
	acc.Metadata = domain.Metadata{
		EventID:       "evt_123",
		CorrelationID: "corr_999",
	}

	h.service.ProcessFeed(ctx, acc)
}
