FROM golang:1.26 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /out/go-workflow-service .

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/go-workflow-service /go-workflow-service
VOLUME /data
ENV WORKFLOW_DB=/data/workflow.db PORT=4880
# Listens on loopback only unless WORKFLOW_LISTEN is set: see "Listening and Docker" in the README.
EXPOSE 4880
ENTRYPOINT ["/go-workflow-service"]
