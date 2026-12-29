# The folder with go.mod is the build context: docker build -f cmd/opendivdb/Dockerfile --build-arg VERSION=1.2.3 .
# The compiler runs on the system of this computer, also if the image is for another one (--platform).
FROM --platform=$BUILDPLATFORM golang:1.27.5 AS build
WORKDIR /source
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=development
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-X 'main.version=$VERSION'" -o /opendivdb ./cmd/opendivdb
RUN mkdir /data

FROM scratch
COPY --from=build /opendivdb /opendivdb
COPY cmd/opendivdb/LICENSES.txt /LICENSES.txt
# A new volume takes over the owner of the folder that it is mounted on.
COPY --from=build --chown=1000:1000 /data /data
# Without a volume, the database and the certificate would be lost with the container, for example in an update, and nothing would
# say so. Because of this line, Docker creates a volume if none is given. It has no name, so one with a name is easier to find.
VOLUME /data
# There are no names of users in this image. Kubernetes also needs a number to see that it is not root.
USER 1000:1000
ENTRYPOINT ["/opendivdb"]
