FROM golang:1.23 AS build
ARG MINIO_TAG=RELEASE.2024-12-18T13-15-44Z
WORKDIR /src
RUN git clone --depth 1 --branch ${MINIO_TAG} https://github.com/minio/minio.git .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/minio .

FROM alpine:3.20
COPY --from=build /out/minio /usr/local/bin/minio
EXPOSE 9000 9001
ENTRYPOINT ["/usr/local/bin/minio"]av