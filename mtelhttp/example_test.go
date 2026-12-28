package mtelhttp_test

import (
	"context"
	"log"
	"net/http"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelhttp"
)

func ExampleHandler() {
	handler := mtelhttp.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mtel.Event(r.Context(), "file.requested", nil)
	}))
	http.NewServeMux().Handle("/files", handler)
}

func ExampleTransport() {
	client := &http.Client{Transport: mtelhttp.Transport(nil)}
	ctx := mtel.With(context.Background(), "file_id", "F42")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://index.internal/files", nil)
	if err != nil {
		log.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		log.Fatal(err)
	}
	defer resp.Body.Close()
}
