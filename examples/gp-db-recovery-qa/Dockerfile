FROM golang:1.27.5-alpine3.24@sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868 AS build
WORKDIR /src
COPY . ./
RUN CGO_ENABLED=0 go build -trimpath -buildvcs=false -o /gp-db-recovery-qa ./examples/gp-db-recovery-qa

FROM scratch
COPY --from=build /gp-db-recovery-qa /gp-db-recovery-qa
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/gp-db-recovery-qa"]
