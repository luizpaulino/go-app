package services

import (
	"context"

	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/domain"
	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/ports"
	"github.com/itau-corp/itau-hv5-modules-go/pkg/logger"
	"go.uber.org/zap"
)

type FeedService struct {
	repo ports.AccountRepository
}

func NewFeedService(repo ports.AccountRepository) *FeedService {
	return &FeedService{repo: repo}
}

func (s *FeedService) ProcessFeed(ctx context.Context, acc domain.Account) error {
	logger.Info(ctx, "processing feed account", zap.String("chpras", acc.Chpras))

	if err := s.repo.Save(ctx, acc); err != nil {
		logger.Error(ctx, "failed to save account", err)
		return err
	}

	logger.Info(ctx, "account persisted successfully")
	return nil
}
