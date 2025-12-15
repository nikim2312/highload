# Multi-stage build to keep final image small (< 300MB)
FROM golang:1.22 as builder

WORKDIR /src
COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /bin/go-service main.go

# Use distroless for minimal footprint
FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /bin/go-service /go-service

USER nonroot:nonroot
EXPOSE 8080
ENV LISTEN_ADDR=":8080"
ENV WINDOW_SIZE="50"
ENV ANOMALY_THRESHOLD="2.0"
ENV WORKERS="4"
# For local Redis (helm bitnami/redis with auth disabled):
ENV REDIS_ADDR="redis-master:6379"

ENTRYPOINT ["/go-service"]