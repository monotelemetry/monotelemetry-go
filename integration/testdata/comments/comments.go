package comments

import (
	"context"

	"github.com/monotelemetry/monotelemetry-go"
)

func Post(ctx context.Context, id string) error {
	return mtel.Event(mtel.With(ctx, "comment_id", id), "comment.posted", nil)
}
