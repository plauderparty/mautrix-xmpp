# syntax=docker/dockerfile:1
FROM golang:1.27-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_TIME=unknown
RUN CGO_ENABLED=1 go build -trimpath \
    -ldflags "-s -w -X main.Tag=${VERSION} -X main.Commit=${COMMIT} -X main.BuildTime=${BUILD_TIME}" \
    -o /out/mautrix-xmpp ./src/cmd/mautrix-xmpp

FROM gcr.io/distroless/base-debian12:nonroot
COPY --from=build /out/mautrix-xmpp /usr/bin/mautrix-xmpp
VOLUME ["/data"]
WORKDIR /data
ENTRYPOINT ["/usr/bin/mautrix-xmpp"]
CMD ["-c", "/data/config.yaml", "-r", "/data/registration.yaml"]
