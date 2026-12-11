package s3

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"go.sia.tech/gofakes3"
	"go.sia.tech/renterd/v2/api"
)

type mockDeleteBus struct {
	Bus
	deleteErr error
}

func (m *mockDeleteBus) DeleteObject(_ context.Context, _, _ string) error {
	return m.deleteErr
}

func TestDeleteObject(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		backend := &s3{b: &mockDeleteBus{}}
		if _, err := backend.DeleteObject(context.Background(), "bucket", "key"); err != nil {
			t.Fatalf("expected nil error, got %v", err)
		}
	})

	t.Run("object not found returns nil", func(t *testing.T) {
		backend := &s3{b: &mockDeleteBus{deleteErr: fmt.Errorf("%w: key: missing", api.ErrObjectNotFound)}}
		if _, err := backend.DeleteObject(context.Background(), "bucket", "missing"); err != nil {
			t.Fatalf("expected nil error for missing object, got %v", err)
		}
	})

	t.Run("bucket not found", func(t *testing.T) {
		backend := &s3{b: &mockDeleteBus{deleteErr: api.ErrBucketNotFound}}
		_, err := backend.DeleteObject(context.Background(), "missing-bucket", "key")
		if !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchBucket) {
			t.Fatalf("expected ErrNoSuchBucket, got %v", err)
		}
	})

	t.Run("internal error is propagated", func(t *testing.T) {
		backend := &s3{b: &mockDeleteBus{deleteErr: errors.New("database unavailable")}}
		_, err := backend.DeleteObject(context.Background(), "bucket", "key")
		if !gofakes3.HasErrorCode(err, gofakes3.ErrInternal) {
			t.Fatalf("expected ErrInternal, got %v", err)
		}
	})
}
