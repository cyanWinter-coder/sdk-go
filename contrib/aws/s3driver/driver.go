package s3driver

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
)

const (
	defaultMaxPayloadSize = 50 * 1024 * 1024 // 50 MiB
	driverType            = "aws.s3driver"
	defaultDriverName     = "aws.s3driver"
	hashAlgorithm         = "sha256"
	keyVersion            = "v0"
	s3SafeChars           = "!-_.*'()"

	claimKeyBucket = "bucket"
	claimKeyKey    = "key"
)

// BucketFunc resolves the target S3 bucket for a given payload. Use
// StaticBucket for a fixed bucket name.
//
// NOTE: Experimental
type BucketFunc func(ctx converter.StorageDriverStoreContext, payload *commonpb.Payload) string

// StaticBucket returns a BucketFunc that always returns the given bucket name.
//
// NOTE: Experimental
func StaticBucket(name string) BucketFunc {
	return func(_ converter.StorageDriverStoreContext, _ *commonpb.Payload) string { return name }
}

// Options configures the S3 storage driver.
//
// NOTE: Experimental
type Options struct {
	// Client is the S3 client used for storage operations. Required.
	Client Client

	// Bucket resolves the target bucket for each payload. Required.
	// Use StaticBucket("my-bucket") for a fixed bucket.
	Bucket BucketFunc

	// DriverName is a stable, unique identifier for this driver instance.
	// Defaults to "aws.s3driver".
	DriverName string

	// MaxPayloadSize is the maximum serialized payload size in bytes that
	// the driver will accept. Defaults to 50 MiB.
	MaxPayloadSize int
}

// s3StorageDriver implements converter.StorageDriver by storing payloads in
// Amazon S3 using content-addressable keys based on SHA-256 hashes.
type s3StorageDriver struct {
	client         Client
	bucketFunc     BucketFunc
	driverName     string
	maxPayloadSize int
}

// Compile-time check that s3StorageDriver implements converter.StorageDriver.
var _ converter.StorageDriver = (*s3StorageDriver)(nil)

// NewDriver creates a new S3 StorageDriver with the given options.
//
// NOTE: Experimental
func NewDriver(opts Options) (converter.StorageDriver, error) {
	if opts.Client == nil {
		return nil, errors.New("client is required")
	}
	if opts.Bucket == nil {
		return nil, errors.New("bucket is required")
	}
	name := opts.DriverName
	if name == "" {
		name = defaultDriverName
	}
	maxSize := opts.MaxPayloadSize
	if maxSize == 0 {
		maxSize = defaultMaxPayloadSize
	}
	if maxSize < 0 {
		return nil, fmt.Errorf("MaxPayloadSize must be positive, got %d", maxSize)
	}
	return &s3StorageDriver{
		client:         opts.Client,
		bucketFunc:     opts.Bucket,
		driverName:     name,
		maxPayloadSize: maxSize,
	}, nil
}

// Name returns the unique identifier for this driver instance.
func (d *s3StorageDriver) Name() string { return d.driverName }

// Type returns the driver implementation type.
func (d *s3StorageDriver) Type() string { return driverType }

// Store validates each payload size, then serializes, hashes and uploads
// concurrently to S3 if not already present, and returns a claim per payload.
func (d *s3StorageDriver) Store(
	ctx converter.StorageDriverStoreContext,
	payloads []*commonpb.Payload,
) ([]converter.StorageDriverClaim, error) {
	for _, p := range payloads {
		if size := proto.Size(p); size > d.maxPayloadSize {
			return nil, fmt.Errorf(
				"payload size %d exceeds maximum %d",
				size, d.maxPayloadSize,
			)
		}
	}

	claims := make([]converter.StorageDriverClaim, len(payloads))
	g, gctx := errgroup.WithContext(ctx.Context)
	for i, p := range payloads {
		g.Go(func() error {
			return ctx.GetLimiter().Permit(gctx, p, func() error {
				data, err := proto.Marshal(p)
				if err != nil {
					return fmt.Errorf("failed to marshal payload: %w", err)
				}
				hexDigest := sha256Hex(data)
				bucket := d.bucketFunc(ctx, p)
				key := objectKey(ctx.Target, ctx.Namespace, hexDigest)
				exists, err := d.client.ObjectExists(gctx, bucket, key)
				if err != nil {
					return fmt.Errorf("existence check failed [bucket=%s, key=%s%s]: %w", bucket, key, describeClient(d.client), err)
				}
				if !exists {
					if err := d.client.PutObject(gctx, bucket, key, data); err != nil {
						return fmt.Errorf("upload failed [bucket=%s, key=%s%s]: %w", bucket, key, describeClient(d.client), err)
					}
				}
				claims[i] = converter.StorageDriverClaim{
					ClaimData: map[string]string{
						claimKeyBucket:                  bucket,
						claimKeyKey:                     key,
						converter.ClaimKeyHashAlgorithm: hashAlgorithm,
						converter.ClaimKeyHashValue:     hexDigest,
					},
				}
				return nil
			})
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return claims, nil
}

// Retrieve downloads payloads from S3 using the given claims, verifies their
// integrity via SHA-256, and returns the deserialized payloads. Claims are
// processed concurrently.
func (d *s3StorageDriver) Retrieve(
	ctx converter.StorageDriverRetrieveContext,
	claims []converter.StorageDriverClaim,
) ([]*commonpb.Payload, error) {
	payloads := make([]*commonpb.Payload, len(claims))
	g, gctx := errgroup.WithContext(ctx.Context)

	for i, c := range claims {
		g.Go(func() error {
			return ctx.GetLimiter().Permit(gctx, c, func() error {
				bucket, ok := c.ClaimData[claimKeyBucket]
				if !ok {
					return fmt.Errorf("claim missing field %q", claimKeyBucket)
				}
				key, ok := c.ClaimData[claimKeyKey]
				if !ok {
					return fmt.Errorf("claim missing field %q", claimKeyKey)
				}

				data, err := d.client.GetObject(gctx, bucket, key)
				if err != nil {
					if isNotFound(err) {
						return &converter.PayloadNotFoundError{
							DriverName: d.driverName,
							Reference:  bucket + "/" + key,
							Cause:      err,
						}
					}
					return fmt.Errorf("download failed [bucket=%s, key=%s%s]: %w", bucket, key, describeClient(d.client), err)
				}

				algo, ok := c.ClaimData[converter.ClaimKeyHashAlgorithm]
				if !ok {
					return fmt.Errorf("claim missing field %q", converter.ClaimKeyHashAlgorithm)
				}
				if algo != hashAlgorithm {
					return &converter.PayloadIntegrityError{
						DriverName: d.driverName,
						Reference:  bucket + "/" + key,
						Algorithm:  algo,
						Cause:      fmt.Errorf("unsupported hash algorithm %q", algo),
					}
				}

				expectedHash, ok := c.ClaimData[converter.ClaimKeyHashValue]
				if !ok {
					return fmt.Errorf("claim missing field %q", converter.ClaimKeyHashValue)
				}
				if actualHash := sha256Hex(data); actualHash != expectedHash {
					return &converter.PayloadIntegrityError{
						DriverName: d.driverName,
						Reference:  bucket + "/" + key,
						Algorithm:  algo,
						Expected:   expectedHash,
						Actual:     actualHash,
					}
				}

				var payload commonpb.Payload
				if err := proto.Unmarshal(data, &payload); err != nil {
					return fmt.Errorf("failed to unmarshal payload [bucket=%s, key=%s]: %w", bucket, key, err)
				}
				payloads[i] = &payload
				return nil
			})
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}
	return payloads, nil
}

// objectKey uses namespace only when target carries no namespace of its own.
func objectKey(target converter.StorageDriverTargetInfo, namespace, hexDigest string) string {
	digestSegment := "/d/" + hashAlgorithm + "/" + hexDigest
	switch t := target.(type) {
	case converter.StorageDriverWorkflowInfo:
		return keyVersion +
			"/ns/" + percentEncode(t.Namespace) +
			"/wt/" + percentEncode(t.WorkflowType) +
			"/wi/" + percentEncode(t.WorkflowID) +
			"/ri/" + percentEncode(t.RunID) +
			digestSegment
	case converter.StorageDriverActivityInfo:
		return keyVersion +
			"/ns/" + percentEncode(t.Namespace) +
			"/at/" + percentEncode(t.ActivityType) +
			"/ai/" + percentEncode(t.ActivityID) +
			"/ri/" + percentEncode(t.RunID) +
			digestSegment
	default:
		return keyVersion + "/ns/" + percentEncode(namespace) + digestSegment
	}
}

// describeClient returns ", k=v, k=v" diagnostic info from the client's
// Describe method, or "" if Describe returns nil/empty.
func describeClient(c Client) string {
	var s strings.Builder
	for k, v := range c.Describe() {
		s.WriteString(", " + k + "=" + v)
	}
	return s.String()
}

func percentEncode(s string) string {
	if s == "" {
		return "null"
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isS3SafeByte(c) {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(upperHexDigit(c >> 4))
			b.WriteByte(upperHexDigit(c & 0xf))
		}
	}
	return b.String()
}

func isS3SafeByte(c byte) bool {
	switch {
	case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		return true
	default:
		return strings.IndexByte(s3SafeChars, c) >= 0
	}
}

func upperHexDigit(n byte) byte {
	return "0123456789ABCDEF"[n]
}

func sha256Hex(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

// ErrObjectNotFound is the canonical not-found error for the S3 driver.
// Adapters wrap backend not-found errors with it (so errors.Is works across SDK
// versions), and Retrieve maps it to converter.PayloadNotFoundError. Custom
// Client implementations may return it directly; otherwise Retrieve falls back
// to recognizing not-found wording in the error message.
//
// NOTE: Experimental
var ErrObjectNotFound = errors.New("s3 object not found")

// isNotFound reports whether err signals a missing object. It first checks for
// the canonical [ErrObjectNotFound] sentinel (returned by the awssdkv2 adapter
// and custom Clients) and then falls back to documented S3 error wording, since
// the driver package deliberately does not depend on the AWS SDK itself.
func isNotFound(err error) bool {
	if errors.Is(err, ErrObjectNotFound) {
		return true
	}
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "notfound") ||
		strings.Contains(msg, "nosuchkey") ||
		strings.Contains(msg, "not found")
}
