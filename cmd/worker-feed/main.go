package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/joho/godotenv"

	// ❌ REMOVIDO: "go.uber.org/zap" -> O main não deve saber quem é o Zap

	// Datadog Imports
	awstrace "gopkg.in/DataDog/dd-trace-go.v1/contrib/aws/aws-sdk-go-v2/aws"
	ddkafka "gopkg.in/DataDog/dd-trace-go.v1/contrib/confluentinc/confluent-kafka-go/kafka"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"

	// Seus Imports Internos
	handler "github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/adapters/primary/kafka"
	dynamoAdapter "github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/adapters/secondary/dynamodb"
	"github.com/itau-corp/itau-hv5-app-command-accounts/app/internal/core/services"

	// 👇 O wrapper deve prover tudo que precisamos
	"github.com/itau-corp/itau-hv5-modules-go/pkg/logger"
	"github.com/itau-corp/itau-hv5-modules-go/pkg/tracing"
)

func main() {
	_ = godotenv.Load()

	// 1. Observabilidade
	logger.Init()
	tracing.Start()
	defer tracing.Stop()

	ctx := context.Background()
	logger.Info(ctx, "Starting Worker Feed (CGO Version)...")

	// 2. Infra AWS
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(os.Getenv("AWS_REGION")))
	if err != nil {
		panic(err)
	}
	awstrace.AppendMiddleware(&cfg)

	dynamoClient := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		if endpoint := os.Getenv("AWS_ENDPOINT"); endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
	})

	// 3. Wiring
	repo := dynamoAdapter.NewDynamoRepository(dynamoClient, "single-table-account")
	service := services.NewFeedService(repo)
	consumerHandler := handler.NewConsumerHandler(service)

	// 4. Configuração Kafka
	kafkaConfig := &kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"group.id":          "worker-feed-group",
		"auto.offset.reset": "earliest",
	}

	c, err := ddkafka.NewConsumer(kafkaConfig)
	if err != nil {
		panic(err)
	}
	defer c.Close()

	topic := "account-created"
	err = c.SubscribeTopics([]string{topic}, nil)
	if err != nil {
		panic(err)
	}

	logger.Info(ctx, "✅ Worker Connected to Kafka! Waiting for messages...")

	// 5. Loop de Leitura
	run := true
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	for run {
		select {
		case sig := <-sigchan:
			// 👇 APOSTA: O módulo logger deve ter logger.String ou logger.Any
			logger.Info(ctx, "Terminating worker", logger.String("signal", sig.String()))
			run = false
		default:
			ev := c.Poll(100)
			if ev == nil {
				continue
			}

			switch e := ev.(type) {
			case *kafka.Message:
				span := tracer.StartSpan("worker.process_message", tracer.ResourceName("process-feed"))
				msgCtx := tracer.ContextWithSpan(context.Background(), span)

				// 👇 Usando o wrapper do logger para gerar os campos
				logger.Info(msgCtx, "📩 Message received",
					logger.String("key", string(e.Key)),
					logger.String("offset", e.TopicPartition.Offset.String()),
				)

				consumerHandler.HandleMessage(msgCtx, e.Value)
				span.Finish()

			case kafka.Error:
				if e.Code() != kafka.ErrAllBrokersDown {
					// 👇 Usando logger.Error
					logger.Error(ctx, "Kafka Error", logger.ErrorField(e))
					// Obs: As vezes o wrapper chama logger.Err(e) ou apenas passa o erro.
					// Se logger.ErrorField nao existir, tente passar o erro direto se a assinatura permitir.
				}
			}
		}
	}
}
