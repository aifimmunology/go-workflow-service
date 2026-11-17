FROM golang:1.26 AS build
WORKDIR /src
COPY . .
# go-interlocutor is referenced by a local replace until it is tagged:
# build with the sibling checkout as context (see README).
RUN CGO_ENABLED=0 go build -o /out/go-workflow-service .

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/go-workflow-service /go-workflow-service
VOLUME /data
ENV WORKFLOW_DB=/data/workflow.db PORT=4880
EXPOSE 4880
ENTRYPOINT ["/go-workflow-service"]
