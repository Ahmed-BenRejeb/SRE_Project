# ingest: build a static binary in a Go image, ship only the binary in a distroless image.

FROM golang:1.26 AS build
WORKDIR /src
# Dependencies first: this layer is cached until go.mod/go.sum change, so editing main.go
# doesn't re-download franz-go.
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
# CGO_ENABLED=0 -> no libc dependency, so the binary runs in an image with no libc at all.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingest .

# distroless/static: CA certs, /etc/passwd, tzdata. No shell, no package manager.
# :nonroot runs as uid 65532.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ingest /ingest
EXPOSE 8090
# Exec form: ingest is PID 1 and receives SIGTERM from `docker stop` directly (no shell in between).
ENTRYPOINT ["/ingest"]
CMD ["-addr", ":8090"]
