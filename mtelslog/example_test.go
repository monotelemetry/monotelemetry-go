package mtelslog_test

import (
	"context"
	"log/slog"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelslog"
)

func ExampleNew() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	ctx := mtel.With(context.Background(), "file_id", "F42")
	slog.New(mtelslog.New(app)).InfoContext(ctx, "upload complete")
}

func ExampleWrap() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	handler := mtelslog.Wrap(slog.Default().Handler(), app)
	slog.New(handler).Info("upload complete")
}
