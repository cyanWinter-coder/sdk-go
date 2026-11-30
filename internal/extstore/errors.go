package extstore

import "fmt"

// PayloadNotFoundError indicates that a stored payload could not be located at
// the address recorded in its storage claim. This is a permanent failure:
// retrying the same retrieval without restoring the object cannot succeed, so
// callers should surface it rather than spin on a retry loop.
//
// Storage drivers return this error (or an error wrapping it) from Retrieve
// when the backend reports the object is missing, e.g. an S3 NoSuchKey or a GCS
// ErrObjectNotExist. Drivers keep the original backend error available via
// Unwrap so callers can still inspect it.
//
// NOTE: Experimental
type PayloadNotFoundError struct {
	// DriverName is the name of the driver that could not find the payload.
	DriverName string
	// Reference identifies the missing object within the backend, such as an
	// object key. It is intended for diagnostics and must not contain secrets.
	Reference string
	// Cause is the original backend error, if one was provided.
	Cause error
}

// Error implements error.
func (e *PayloadNotFoundError) Error() string {
	if e.Reference == "" {
		return fmt.Sprintf("storage driver %q: stored payload not found", e.DriverName)
	}
	return fmt.Sprintf("storage driver %q: stored payload not found at %q", e.DriverName, e.Reference)
}

// Unwrap returns the original backend error.
func (e *PayloadNotFoundError) Unwrap() error { return e.Cause }

// PayloadIntegrityError indicates that a retrieved payload failed verification
// against the digest recorded in its storage claim. The data at the referenced
// address is corrupt or has been replaced since it was stored. This is a
// permanent failure: retrying against the same object cannot produce a valid
// payload.
//
// Storage drivers return this error (or an error wrapping it) from Retrieve
// when the recomputed digest does not match the claim, or when the claim names
// an unsupported digest algorithm.
//
// NOTE: Experimental
type PayloadIntegrityError struct {
	// DriverName is the name of the driver that detected the mismatch.
	DriverName string
	// Reference identifies the object whose content failed verification, such
	// as an object key. It is intended for diagnostics and must not contain
	// secrets.
	Reference string
	// Algorithm is the digest algorithm named by the claim, e.g. "sha256".
	Algorithm string
	// Expected is the digest recorded in the claim.
	Expected string
	// Actual is the digest computed from the retrieved data. It may be empty
	// when the failure is an unsupported algorithm rather than a mismatch.
	Actual string
	// Cause is an optional underlying error.
	Cause error
}

// Error implements error.
func (e *PayloadIntegrityError) Error() string {
	if e.Actual == "" {
		return fmt.Sprintf(
			"storage driver %q: integrity check failed for %q: unsupported or missing digest algorithm %q",
			e.DriverName, e.Reference, e.Algorithm,
		)
	}
	return fmt.Sprintf(
		"storage driver %q: integrity check failed for %q: expected %s digest %s, got %s",
		e.DriverName, e.Reference, e.Algorithm, e.Expected, e.Actual,
	)
}

// Unwrap returns the optional underlying error.
func (e *PayloadIntegrityError) Unwrap() error { return e.Cause }
