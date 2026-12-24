FROM golang:1.25.7-alpine AS deps

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

FROM deps AS build-migrate
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" \
    -tags="no_clickhouse no_libsql no_mssql no_mysql no_spanner no_sqlite3 no_vertica no_ydb" \
    -o /goose github.com/pressly/goose/v3/cmd/goose

FROM deps AS build
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot AS migrate
COPY --from=build-migrate /goose /goose
COPY migrations /migrations
ENV GOOSE_DRIVER=postgres GOOSE_MIGRATION_DIR=/migrations
USER 65532:65532
ENTRYPOINT ["/goose"]
CMD ["up"]

FROM gcr.io/distroless/static-debian12:nonroot AS push-stub
COPY --from=build /out/push-stub /push-stub
USER 65532:65532
EXPOSE 9095
ENTRYPOINT ["/push-stub"]

FROM gcr.io/distroless/static-debian12:nonroot AS trip-service
COPY --from=build /out/trip-service /trip-service
USER 65532:65532
EXPOSE 8080 9091
ENTRYPOINT ["/trip-service"]
