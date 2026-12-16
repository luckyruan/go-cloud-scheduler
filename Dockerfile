ARG GO_BUILD_IMAGE=golang:1.23-alpine
ARG GO_RUNTIME_IMAGE=gcr.io/distroless/static-debian12:nonroot
FROM ${GO_BUILD_IMAGE} AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags="-s -w" -o /scheduler ./cmd/server
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags="-s -w" -o /worker ./cmd/worker
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags="-s -w" -o /report ./cmd/report

FROM ${GO_RUNTIME_IMAGE}
COPY --from=build /scheduler /scheduler
COPY --from=build /worker /worker
COPY --from=build /report /report
EXPOSE 8090
USER 65532:65532
ENTRYPOINT ["/scheduler"]
