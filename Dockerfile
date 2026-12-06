FROM golang:1.27-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/othello ./cmd/othello

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/othello /usr/local/bin/othello

EXPOSE 4317 4318 4319 8080
ENTRYPOINT ["/usr/local/bin/othello"]
# In Railway/Render/Cloud Run ($PORT is set), `serve` auto-runs in single-port HTTP mode
# and reads OTHELLO_CONFIG_YAML (or falls back to a safe default). Locally/K8s, mount
# othello.yaml or pass `serve -c /etc/othello/othello.yaml`.
CMD ["serve"]
