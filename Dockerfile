FROM golang:1.24-alpine AS builder
WORKDIR /app
COPY . .
WORKDIR /app/benchmark
RUN go mod tidy && go build -o /app/bench .

FROM alpine
WORKDIR /app
COPY --from=builder /app/bench .
EXPOSE 2112
CMD ["./bench"]