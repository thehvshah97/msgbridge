# syntax=docker/dockerfile:1

FROM golang:1.26 AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG TARGETOS=linux
ARG TARGETARCH=arm64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/msgbridge ./cmd/bridge \
 && CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/msgbridge-replay ./cmd/replay

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/msgbridge /msgbridge
COPY --from=builder /out/msgbridge-replay /msgbridge-replay
ENTRYPOINT ["/msgbridge"]
