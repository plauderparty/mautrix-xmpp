# syntax=docker/dockerfile:1
# Release images copy binaries built by the release workflow so the binary
# attached to a GitHub Release and the binary inside the image are identical.
FROM gcr.io/distroless/base-debian12:nonroot
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=unknown
LABEL org.opencontainers.image.title="mautrix-xmpp" \
      org.opencontainers.image.description="A Matrix-XMPP double-puppeting bridge" \
      org.opencontainers.image.source="https://github.com/plauderparty/mautrix-xmpp" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}"
COPY --chmod=0755 bin/${TARGETARCH}/mautrix-xmpp /usr/bin/mautrix-xmpp
VOLUME ["/data"]
WORKDIR /data
ENTRYPOINT ["/usr/bin/mautrix-xmpp"]
CMD ["-c", "/data/config.yaml", "-r", "/data/registration.yaml"]
