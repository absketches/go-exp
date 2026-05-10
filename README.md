# Go HTTP and Goroutines Example

This is a tiny Go app with:

- a basic HTTP server
- JSON endpoints
- a goroutine worker-pool example using channels and `sync.WaitGroup`

## Run

```sh
go run .
```

Open:

```sh
curl http://localhost:8080/
curl http://localhost:8080/health
curl "http://localhost:8080/work?jobs=8&workers=3"
```

The `/work` endpoint creates jobs, processes them concurrently with worker goroutines, and returns the results as JSON.
