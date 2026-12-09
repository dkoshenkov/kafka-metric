FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY internal ./internal
COPY pkg ./pkg
RUN CGO_ENABLED=0 go build -trimpath -o /kafka-metric .

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /kafka-metric /kafka-metric
EXPOSE 9090
ENTRYPOINT ["/kafka-metric"]
