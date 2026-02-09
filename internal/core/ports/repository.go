package ports

import (
	"context"
	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/domain"
)

type AccountRepository interface {
	Save(ctx context.Context, account domain.Account) error
}
