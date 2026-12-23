package trip

import (
	"context"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/postgres/transaction"
)

type executorProvider interface {
	Executor(ctx context.Context) transaction.Executor
}
