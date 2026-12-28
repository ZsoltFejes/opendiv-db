# The folder with go.mod is the build context: docker build -f test/docker/Dockerfile .
FROM golang:1.27.5 AS build
WORKDIR /source
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /program ./test/docker

FROM alpine:3
# A new volume takes over the owner of the folder that it is mounted on.
RUN adduser -D -u 1000 opendivdb && mkdir /data && chown opendivdb /data
COPY --from=build /program /program
USER opendivdb
ENTRYPOINT ["/program"]
