# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS build
WORKDIR /src
ENV GOWORK=off \
    CGO_ENABLED=0 \
    GOPROXY=https://goproxy.cn,direct
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/reminder ./cmd/reminder

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=build /out/reminder /app/reminder
EXPOSE 8081 9090
CMD ["/app/reminder"]
