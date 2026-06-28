FROM golang:1.26-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux \
    go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/worker /worker

ENV SCHEDULER_URL=http://localhost:8080 \
    WORKER_ID=worker-1 \
    SUPPORTED_TASK_TYPES=echo,sleep,hash \
    MAX_CONCURRENT_JOBS=4

USER nonroot:nonroot

ENTRYPOINT ["/worker"]