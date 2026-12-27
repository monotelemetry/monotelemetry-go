package comments

import (
	"context"

	"go.monotelemetry.io/mtel"
)

func Post(ctx context.Context, id string) {
	mtel.Event(mtel.With(ctx, "comment_id", id), "comment.posted", nil)
}
