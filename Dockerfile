FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ringstore ./cmd/ringstore \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ringctl ./cmd/ringctl

FROM alpine:3.20
COPY --from=build /out/ /usr/local/bin/
WORKDIR /data
EXPOSE 7001
ENTRYPOINT ["ringstore"]
