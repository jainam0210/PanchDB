FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg
COPY deployments/health ./deployments/health
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/panchd ./cmd/panchctl ./deployments/health && mkdir /data && chown 65532:65532 /data

FROM scratch
COPY --from=build /out/ /
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
ENTRYPOINT ["/panchd"]
