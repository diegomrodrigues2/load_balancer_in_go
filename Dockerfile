# Build stage
FROM golang:1.23-alpine AS builder

WORKDIR /app

# Copy go.mod and go.sum files
COPY go.mod ./
# RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN go build -o balancer ./cmd/balancer/main.go

# Final stage
FROM alpine:latest

WORKDIR /app

# Copy the binary from the builder stage
COPY --from=builder /app/balancer .

EXPOSE 8081

ENTRYPOINT ["./balancer"]
