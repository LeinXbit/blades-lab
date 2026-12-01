# 构建上下文必须是 blades-lab 的上一级目录：blades-lab 通过 replace 引用 ../blades。
#
#   docker build -f blades-lab/Dockerfile -t blades-gateway:dev .
#   docker run --rm -p 8080:8080 -e BLADES_MOCK=1 -v gwdata:/data blades-gateway:dev
FROM golang:1.25-alpine AS build

WORKDIR /src
COPY blades/ /src/blades/
COPY blades-lab/ /src/blades-lab/

WORKDIR /src/blades-lab
ENV CGO_ENABLED=0 GOOS=linux
RUN go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

FROM gcr.io/distroless/static:nonroot

COPY --from=build /out/gateway /gateway

ENV BLADES_ADDR=:8080 \
    BLADES_SESSION_DIR=/data

USER nonroot:nonroot
EXPOSE 8080
VOLUME ["/data"]
ENTRYPOINT ["/gateway"]
