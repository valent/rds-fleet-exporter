FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /rds-fleet-exporter .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /rds-fleet-exporter /rds-fleet-exporter
EXPOSE 9187
USER nonroot
ENTRYPOINT ["/rds-fleet-exporter"]
CMD ["serve", "-config", "/etc/rds-fleet/fleet.yml"]
