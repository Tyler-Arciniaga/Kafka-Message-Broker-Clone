FROM golang:1.24.3 AS build

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY broker ./broker
COPY models ./models

RUN CGO_ENABLED=0 GOOS=linux go build -o broker ./broker

FROM alpine:latest

WORKDIR /app
COPY --from=build /app/broker .

EXPOSE 8080
CMD ["./broker"]