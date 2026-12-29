# ==========================================
# Build Stage
# ==========================================
FROM golang:1.26.12-alpine@sha256:d34389256c71ba781b9caf896befc399bc5327885fe91de8d3edf449a6c04b2c AS builder

WORKDIR /app

ENV GOTOOLCHAIN=local
ARG ALPINE_MIRROR=https://mirrors.tuna.tsinghua.edu.cn/alpine
ARG GOPROXY=https://goproxy.io,direct
ENV GOPROXY=${GOPROXY}
RUN sed -i -e "s#https://dl-cdn.alpinelinux.org/alpine#${ALPINE_MIRROR}#g" -e "s#https://cdn.alpinelinux.org#${ALPINE_MIRROR}#g" /etc/apk/repositories && \
    apk update && apk upgrade --no-cache && apk add --no-cache git ca-certificates tzdata && \
    rm -rf /var/cache/apk/*

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build statically linked binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/bin/perso ./cmd/perso

# ==========================================
# Runtime Stage
# ==========================================
FROM alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

# Refresh the runtime layer's Alpine packages before installing application dependencies.
ARG ALPINE_MIRROR=https://mirrors.tuna.tsinghua.edu.cn/alpine
RUN sed -i -e "s#https://dl-cdn.alpinelinux.org/alpine#${ALPINE_MIRROR}#g" -e "s#https://cdn.alpinelinux.org#${ALPINE_MIRROR}#g" /etc/apk/repositories && \
    apk update && apk upgrade --no-cache && apk add --no-cache ca-certificates tzdata && \
    rm -rf /var/cache/apk/*

# Create non-root user
RUN addgroup -g 10001 -S perso && \
    adduser -u 10001 -S perso -G perso

# Persistent directories
RUN mkdir -p /data/sessions /data/proxy && \
    chown -R perso:perso /data/sessions /data/proxy

WORKDIR /app

COPY --from=builder /app/bin/perso /app/perso
COPY --from=builder /app/scripts/seed.sql /app/scripts/seed.sql

# API and worker also construct the collector; use the owned runtime directory.
ENV TELEGRAM_SESSION_DIR=/data/sessions

USER perso:perso

EXPOSE 8080

ENTRYPOINT ["/app/perso"]
CMD ["all"]
