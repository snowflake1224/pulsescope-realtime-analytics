FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY cmd ./cmd
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /analytics ./cmd/analytics

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /analytics /analytics
USER nonroot:nonroot
ENTRYPOINT ["/analytics"]
