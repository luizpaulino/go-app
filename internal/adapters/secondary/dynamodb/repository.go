package dynamodb

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/domain"
	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/ports"
	"github.com/itau-corp/itau-hv5-modules-go/pkg/errors"
)

type DynamoRepository struct {
	client    *dynamodb.Client
	tableName string
}

func NewDynamoRepository(client *dynamodb.Client, table string) ports.AccountRepository {
	return &DynamoRepository{client: client, tableName: table}
}

// Estrutura interna para salvar no banco (Single Table Design)
type accountItem struct {
	PK          string            `dynamodbav:"pk"`
	SK          string            `dynamodbav:"sk"`
	Chpras      string            `dynamodbav:"chpras"`
	LimitAmount int64             `dynamodbav:"limit_amount"`
	Status      string            `dynamodbav:"status"`
	Metadata    map[string]string `dynamodbav:"_metadata"`
}

func (r *DynamoRepository) Save(ctx context.Context, acc domain.Account) error {
	item := accountItem{
		PK:          fmt.Sprintf("ACC#%s", acc.Chpras),
		SK:          "INFO",
		Chpras:      acc.Chpras,
		LimitAmount: int64(acc.LimitAmount),
		Status:      acc.Status,
		Metadata: map[string]string{
			"event_id":       acc.Metadata.EventID,
			"correlation_id": acc.Metadata.CorrelationID,
		},
	}

	av, err := attributevalue.MarshalMap(item)
	if err != nil {
		return errors.ErrInternal
	}

	_, err = r.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(r.tableName),
		Item:      av,
	})

	if err != nil {
		return fmt.Errorf("dynamo error: %w", err)
	}

	return nil
}
