# Builds the example chat server. Run from the repo root:
#   docker build -f examples/chat/Dockerfile .
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY sdk/go/ sdk/go/
COPY examples/chat/go.mod examples/chat/go.sum examples/chat/
RUN cd examples/chat && go mod download
COPY examples/chat/ examples/chat/
RUN cd examples/chat && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /chat .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /chat /chat
USER 65532:65532
EXPOSE 8080 9901
ENTRYPOINT ["/chat"]
