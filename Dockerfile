FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api api
COPY internal internal
COPY cmd cmd
ARG VERSION=1.1.5
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$VERSION" -o /agentcd ./cmd/agentcd

FROM scratch
COPY --from=build --chmod=0555 /agentcd /agentcd
USER 65532:65532
EXPOSE 8443
ENTRYPOINT ["/agentcd"]
