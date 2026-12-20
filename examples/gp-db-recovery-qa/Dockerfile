FROM golang:1.26.6-alpine3.23@sha256:e57c41c1d5864341031181b0db34b9a537bb5773eb6428e4e5bdaea0f9135406 AS build
WORKDIR /src
COPY . ./
RUN CGO_ENABLED=0 go build -trimpath -buildvcs=false -o /gp-db-recovery-qa ./examples/gp-db-recovery-qa

FROM scratch
COPY --from=build /gp-db-recovery-qa /gp-db-recovery-qa
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/gp-db-recovery-qa"]
