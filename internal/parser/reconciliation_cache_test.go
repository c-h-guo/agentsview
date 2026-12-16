package parser

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReconciliationCacheAddIntIncrementsEachKeyIndependently(t *testing.T) {
	ctx, cleanup, err := WithReconciliationCache(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cleanup()) })

	first, err := reconciliationCacheAddInt(ctx, "first")
	require.NoError(t, err)
	second, err := reconciliationCacheAddInt(ctx, "first")
	require.NoError(t, err)
	other, err := reconciliationCacheAddInt(ctx, "other")
	require.NoError(t, err)

	assert.Equal(t, 0, first)
	assert.Equal(t, 1, second)
	assert.Equal(t, 0, other)
}

func TestReconciliationCacheErrorsAreTagged(t *testing.T) {
	ctx, cleanup, err := WithReconciliationCache(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cleanup()) })
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, getErr := reconciliationCacheGet(canceled, "key")
	putErr := reconciliationCachePut(canceled, "key", "value")
	appendErr := reconciliationCacheAppend(canceled, "key", "value")
	_, addErr := reconciliationCacheAddInt(canceled, "key")
	for _, err := range []error{getErr, putErr, appendErr, addErr} {
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, IsScratchCacheError(err))
	}
	sourceErr := errors.New("source parse failed")
	err = reconciliationCacheOnce(ctx, "source", func() error { return sourceErr })
	require.ErrorIs(t, err, sourceErr)
	require.False(t, IsScratchCacheError(err))
	ResetReconciliationCache(canceled)
	_, _, err = reconciliationCacheGet(ctx, "key")
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, IsScratchCacheError(err))
}
