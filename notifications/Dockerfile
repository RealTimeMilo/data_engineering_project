# syntax=docker/dockerfile:1
# Build context is this folder:  docker build --platform linux/arm64 -t notifications:local .

FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
    go build -trimpath -ldflags="-s -w" -o /out/bootstrap .

FROM public.ecr.aws/lambda/provided:al2023
COPY --from=build /out/bootstrap ${LAMBDA_TASK_ROOT}/bootstrap
ENTRYPOINT [ "/lambda-entrypoint.sh" ]
CMD [ "bootstrap" ]
