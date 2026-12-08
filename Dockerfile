FROM golang:1.22-alpine AS builder

WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/osint-batch ./cmd/batch

FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/osint-batch /app/osint-batch

# 1 GiB RAM 인스턴스 기준 OOM 방지를 위한 Go 소프트 메모리 한도 예시
ENV GOMEMLIMIT=700MiB

ENTRYPOINT ["/app/osint-batch"]
