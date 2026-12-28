package mtelzap_test

import (
	"context"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelzap"
	"go.uber.org/zap"
)

func ExampleContext() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	ctx := mtel.With(context.Background(), "file_id", "F42")
	logger := zap.New(mtelzap.New(context.Background(), app))
	logger.Info("upload complete", mtelzap.Context(ctx))
}

func ExampleNew() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	ctx := mtel.With(context.Background(), "file_id", "F42")
	logger := zap.New(mtelzap.New(ctx, app))
	logger.Info("upload complete", zap.Int("size_bytes", 4096))
}

func ExampleWrap() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	logger := zap.NewExample(mtelzap.Wrap(context.Background(), app))
	logger.Info("upload complete")
}
