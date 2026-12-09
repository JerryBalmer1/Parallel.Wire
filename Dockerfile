# Build/test image for Parallel.Wire. Source is bind-mounted at /src at run time.
FROM golang:1.26
ENV CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
CMD ["go", "test", "./..."]
