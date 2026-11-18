# Releasing

This repository holds three Go modules:

| Module | Path | Tag prefix |
|---|---|---|
| root (engine, API, server) | `/` | `v0.0.1` |
| Argo executor | `contrib/argo` | `contrib/argo/v0.0.1` |
| MongoDB store | `contrib/mongo` | `contrib/mongo/v0.0.1` |

The contrib modules depend on the root module, so release in this order. The
`replace ... => ../..` lines in `contrib/*/go.mod` are for local development only
and must be removed before a contrib tag is cut. (CI builds the contribs against the
checkout with a `go.work` file, so they are tested against unreleased engine changes
either way.)

1. Make sure CI is green on `main`, and that the root `go.mod` has no `replace` lines.
2. Tag and push the root module:
   ```
   git tag v0.0.1 && git push origin v0.0.1
   ```
3. Wait until it resolves: `GOFLAGS=-mod=mod go list -m github.com/aifimmunology/go-workflow-service@v0.0.1`
   (the module proxy can take a few minutes).
4. In each of `contrib/argo` and `contrib/mongo`:
   ```
   go mod edit -dropreplace=github.com/aifimmunology/go-workflow-service \
               -require=github.com/aifimmunology/go-workflow-service@v0.0.1
   go mod tidy && go build ./... && go test ./...
   ```
   and commit the result.
5. Tag and push each contrib module, with its path as the tag prefix:
   ```
   git tag contrib/argo/v0.0.1 && git tag contrib/mongo/v0.0.1
   git push origin contrib/argo/v0.0.1 contrib/mongo/v0.0.1
   ```
6. After the release, put the `replace` lines back for local development if you want them
   (or use a local, uncommitted `go.work`).

Never edit a tag after pushing it: the Go module proxy caches it forever. Publish a new
version instead.
