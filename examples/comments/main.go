package main

import (
	"context"
	"log"
	"net/http"
	"net/http/httptest"
	"os"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/mtelhttp"
	"github.com/monotelemetry/monotelemetry-go/otlp"
)

func main() {
	sink := mtel.JSON(os.Stdout)
	if endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"); endpoint != "" {
		var err error
		sink, err = otlp.HTTP(endpoint)
		if err != nil {
			log.Fatal(err)
		}
	}

	comments := mtel.New(map[string]string{"service": "comments"}, sink)
	notifications := mtel.New(map[string]string{"service": "notifications"}, sink)
	p := mtel.Baggage("user_id", "post_id", "comment_id")
	send := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := notifications.Event(r.Context(), "notification.sent", mtel.Fields{"recipient_id": "U2"}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
	server := httptest.NewServer(mtelhttp.Handler(send, p))
	defer server.Close()

	ctx := mtel.With(context.Background(), "user_id", "U7")
	ctx = mtel.With(ctx, "post_id", "P42")
	ctx = mtel.With(ctx, "comment_id", "C9")
	if err := comments.Event(ctx, "comment.posted", mtel.Fields{"characters": 128, "mentions": 2}); err != nil {
		log.Fatal(err)
	}
	client := http.Client{Transport: mtelhttp.Transport(nil, p)}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, nil)
	if err != nil {
		log.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		log.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Fatal(resp.Status)
	}
}
