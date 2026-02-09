# Build Stage
FROM golang:1.22-alpine AS builder
WORKDIR /app

# Copia os módulos (go.mod e go.sum)
COPY go.mod go.sum ./
# Ajuste: Copia o módulo compartilhado (se estiver usando replace local,
# isso complica o Docker build. Vamos assumir build simples por enquanto)
# Para simplificar agora, vamos desconsiderar o modulo compartilhado local no Dockerfile
# ou precisaríamos copiar a pasta pai.

RUN go mod download

COPY . .
RUN go build -o main ./cmd/worker-feed

# Run Stage
FROM alpine:latest
WORKDIR /root/
COPY --from=builder /app/main .
COPY .env .

CMD ["./main"]