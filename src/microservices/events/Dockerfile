FROM golang:1.23-alpine AS builder

WORKDIR /app

# Copy go mod and sum files
COPY go.mod ./

# Download all dependencies
RUN go mod download

# Copy the source code
COPY . .

RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o events-service .

FROM alpine:latest

RUN apk --no-cache add ca-certificates

WORKDIR /root

COPY --from=builder /app/events-service .

EXPOSE 8082

CMD ["./events-service"]