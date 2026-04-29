FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o driver-service ./cmd

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/driver-service .
COPY config.yaml ./config.yaml
EXPOSE 8083
ENTRYPOINT ["./driver-service"]
