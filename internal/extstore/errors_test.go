package extstore

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPayloadNotFoundError_Error(t *testing.T) {
	t.Run("with reference", func(t *testing.T) {
		err := &PayloadNotFoundError{DriverName: "d", Reference: "bucket/key"}
		require.Equal(t, `storage driver "d": stored payload not found at "bucket/key"`, err.Error())
	})
	t.Run("without reference", func(t *testing.T) {
		err := &PayloadNotFoundError{DriverName: "d"}
		require.Equal(t, `storage driver "d": stored payload not found`, err.Error())
	})
}

func TestPayloadNotFoundError_Unwrap(t *testing.T) {
	cause := errors.New("NoSuchKey")
	err := &PayloadNotFoundError{DriverName: "d", Reference: "k", Cause: cause}
	require.ErrorIs(t, err, cause)
}

func TestPayloadIntegrityError_Error(t *testing.T) {
	t.Run("mismatch", func(t *testing.T) {
		err := &PayloadIntegrityError{
			DriverName: "d",
			Reference:  "bucket/key",
			Algorithm:  "sha256",
			Expected:   "aaa",
			Actual:     "bbb",
		}
		require.Equal(t,
			`storage driver "d": integrity check failed for "bucket/key": expected sha256 digest aaa, got bbb`,
			err.Error())
	})
	t.Run("unsupported algorithm", func(t *testing.T) {
		err := &PayloadIntegrityError{
			DriverName: "d",
			Reference:  "bucket/key",
			Algorithm:  "md5",
			Expected:   "aaa",
		}
		require.Equal(t,
			`storage driver "d": integrity check failed for "bucket/key": unsupported or missing digest algorithm "md5"`,
			err.Error())
	})
}

func TestPayloadIntegrityError_Unwrap(t *testing.T) {
	cause := fmt.Errorf("unsupported hash algorithm %q", "md5")
	err := &PayloadIntegrityError{DriverName: "d", Algorithm: "md5", Cause: cause}
	require.ErrorIs(t, err, cause)
}

// The two failure kinds must be distinguishable from each other and from a
// generic error via errors.As.
func TestStorageErrors_DistinctClassification(t *testing.T) {
	var notFound *PayloadNotFoundError
	var integrity *PayloadIntegrityError

	require.False(t, errors.As(errors.New("transient"), &notFound))
	require.False(t, errors.As(errors.New("transient"), &integrity))

	nf := &PayloadNotFoundError{DriverName: "d", Reference: "k"}
	require.True(t, errors.As(nf, &notFound))
	require.False(t, errors.As(nf, &integrity))

	ie := &PayloadIntegrityError{DriverName: "d", Algorithm: "sha256", Expected: "a", Actual: "b"}
	require.True(t, errors.As(ie, &integrity))
	require.False(t, errors.As(ie, &notFound))
}
