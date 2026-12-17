package offload

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPartSize    = 8 << 20 // 8 MiB
	minPartSize        = 5 << 20 // 5 MiB (S3 minimum part size, last part excepted)
	defaultMaxRetries  = 3
	defaultListPageLen = 1000
)

// S3Config configures an S3-compatible backend. The same implementation
// speaks to AWS S3, Cloudflare R2, MinIO, Tigris, Garage, Ceph RGW,
// LocalStack, and the GCS XML Interoperability API (HMAC) — pick the
// Endpoint / ForcePathStyle combination the service expects.
type S3Config struct {
	Bucket          string
	Prefix          string // optional key prefix prepended to every object key
	Region          string // defaults to us-east-1
	Endpoint        string // defaults to https://s3.<region>.amazonaws.com
	BaseURL         string // alias for Endpoint (used only when Endpoint is empty)
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string // optional STS session token (x-amz-security-token)
	ForcePathStyle  bool   // path-style addressing (endpoint/bucket/key); required by most non-AWS stores
	// PartSize is the multipart chunk size. Zero defaults to 8 MiB.
	// Requests below PartSize use a single PUT. For the default AWS
	// endpoint the part size is clamped to the 5 MiB S3 minimum;
	// custom endpoints honour any positive value (LocalStack, test fakes).
	PartSize int64
	// MaxRetries is the number of retries on 429/5xx responses with
	// exponential backoff. Zero defaults to 3; a negative value disables retries.
	MaxRetries      int
	HTTPClient      *http.Client
	UnsignedPayload bool // sign with UNSIGNED-PAYLOAD instead of the exact body hash

	// Timeout bounds a single HTTP round-trip when HTTPClient is nil.
	// Zero defaults to 2 minutes.
	Timeout time.Duration

	// ServerSideEncryption is sent as x-amz-server-side-encryption
	// ("AES256" or "aws:kms"). Empty sends no SSE header.
	ServerSideEncryption string
	// SSEKMSKeyID is sent as x-amz-server-side-encryption-aws-kms-key-id.
	SSEKMSKeyID string
	// SSEKMSEncryptionContext is sent as x-amz-server-side-encryption-context
	// (base64-encoded JSON per the S3 API).
	SSEKMSEncryptionContext string
	// StorageClass is sent as x-amz-storage-class (e.g. STANDARD_IA).
	StorageClass string
}

// S3Backend implements Backend, ContextBackend and RangeBackend over the
// S3 XML API using only the standard library.
type S3Backend struct {
	cfg   S3Config
	store *xmlObjectStore
}

// xmlObjectStore is the shared XML-API engine behind S3Backend and
// GCSBackend. listV2 selects ListObjectsV2 pagination (S3) versus the
// GCS XML v1 marker pagination.
type xmlObjectStore struct {
	kind            string // "s3" or "gcs", used in error messages
	bucket          string
	prefix          string
	endpoint        string
	scheme          string // pre-parsed once in the constructor
	host            string // pre-parsed once in the constructor
	forcePathStyle  bool
	partSize        int64
	maxRetries      int
	client          *http.Client
	signer          requestSigner
	listV2          bool
	unsignedPayload bool
	backoffBase     time.Duration
	opTimeout       time.Duration
	// metaPrefix is the user-metadata header prefix ("x-amz-meta-" or
	// "x-goog-meta-").
	metaPrefix string
	// writeHeaders are sent and signed on PUT and multipart initiation
	// (SSE / KMS / storage class).
	writeHeaders map[string]string
}

const defaultHTTPTimeout = 2 * time.Minute
const defaultOpTimeout = 10 * time.Minute

// parseEndpoint splits a base endpoint into scheme and host. Both are
// empty when the endpoint is not an absolute URL.
func parseEndpoint(endpoint string) (scheme, host string) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return "", ""
	}
	return u.Scheme, u.Host
}

// defaultClient returns cfg-provided client or one with a bounded timeout.
func defaultClient(c *http.Client, timeout time.Duration) *http.Client {
	if c != nil {
		return c
	}
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	return &http.Client{Timeout: timeout}
}

// withOpTimeout derives a context bounded by the store's per-operation
// timeout; the returned cancel must be called.
func (s *xmlObjectStore) withOpTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	t := s.opTimeout
	if t <= 0 {
		t = defaultOpTimeout
	}
	return context.WithTimeout(ctx, t)
}

// s3WriteHeaders builds the SSE / KMS / storage-class headers.
func s3WriteHeaders(cfg S3Config) map[string]string {
	h := map[string]string{}
	if cfg.ServerSideEncryption != "" {
		h["x-amz-server-side-encryption"] = cfg.ServerSideEncryption
	}
	if cfg.SSEKMSKeyID != "" {
		h["x-amz-server-side-encryption-aws-kms-key-id"] = cfg.SSEKMSKeyID
	}
	if cfg.SSEKMSEncryptionContext != "" {
		h["x-amz-server-side-encryption-context"] = cfg.SSEKMSEncryptionContext
	}
	if cfg.StorageClass != "" {
		h["x-amz-storage-class"] = cfg.StorageClass
	}
	return h
}

// mergeHeaders returns the store's write headers merged with extra.
func (s *xmlObjectStore) mergeHeaders(extra map[string]string) map[string]string {
	if len(s.writeHeaders) == 0 {
		return extra
	}
	out := make(map[string]string, len(s.writeHeaders)+len(extra))
	for k, v := range s.writeHeaders {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func normalizePartSize(got int64, customEndpoint bool) int64 {
	if got <= 0 {
		return defaultPartSize
	}
	if got < minPartSize && !customEndpoint {
		return minPartSize
	}
	return got
}

func normalizeMaxRetries(got int) int {
	if got == 0 {
		return defaultMaxRetries
	}
	if got < 0 {
		return 0
	}
	return got
}

// NewS3Backend creates an S3-compatible backend from cfg.
func NewS3Backend(cfg S3Config) (*S3Backend, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("offload: s3 bucket is required")
	}
	if (cfg.AccessKeyID == "") != (cfg.SecretAccessKey == "") {
		return nil, errors.New("offload: s3 access key id and secret access key must be set together")
	}
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	endpoint := strings.TrimRight(cfg.Endpoint, "/")
	if endpoint == "" {
		endpoint = strings.TrimRight(cfg.BaseURL, "/")
	}
	customEndpoint := cfg.Endpoint != "" || cfg.BaseURL != ""
	if endpoint == "" {
		endpoint = "https://" + "s3." + region + ".amazonaws.com"
	}
	client := defaultClient(cfg.HTTPClient, cfg.Timeout)
	var signer requestSigner = noopSigner{}
	if cfg.AccessKeyID != "" {
		signer = sigv4Signer{
			creds: awsCredentials{
				accessKeyID:     cfg.AccessKeyID,
				secretAccessKey: cfg.SecretAccessKey,
				sessionToken:    cfg.SessionToken,
			},
			region:  region,
			service: "s3",
		}
	}
	scheme, host := parseEndpoint(endpoint)
	b := &S3Backend{cfg: cfg}
	b.store = &xmlObjectStore{
		kind:            "s3",
		bucket:          cfg.Bucket,
		prefix:          strings.Trim(cfg.Prefix, "/"),
		endpoint:        endpoint,
		scheme:          scheme,
		host:            host,
		forcePathStyle:  cfg.ForcePathStyle,
		partSize:        normalizePartSize(cfg.PartSize, customEndpoint),
		maxRetries:      normalizeMaxRetries(cfg.MaxRetries),
		client:          client,
		signer:          signer,
		listV2:          true,
		unsignedPayload: cfg.UnsignedPayload,
		backoffBase:     100 * time.Millisecond,
		opTimeout:       defaultOpTimeout,
		writeHeaders:    s3WriteHeaders(cfg),
		metaPrefix:      "x-amz-meta-",
	}
	return b, nil
}

func (b *S3Backend) Push(key string, reader io.Reader) error {
	return b.PushContext(context.Background(), key, reader)
}

func (b *S3Backend) PushContext(ctx context.Context, key string, reader io.Reader) error {
	return b.store.push(ctx, key, reader, pushOptions{})
}

// PushWithMetadata uploads reader and attaches the given user metadata
// (sent as x-amz-meta-*). Keys are lower-cased by S3.
func (b *S3Backend) PushWithMetadata(ctx context.Context, key string, reader io.Reader, meta map[string]string) error {
	return b.store.push(ctx, key, reader, pushOptions{meta: meta})
}

// Head returns the user metadata of an object (lower-cased keys, without
// the x-amz-meta- prefix) and its size, without downloading the body.
func (b *S3Backend) Head(ctx context.Context, key string) (ObjectInfo, error) {
	return b.store.head(ctx, key)
}

func (b *S3Backend) List(prefix string) ([]string, error) {
	return b.ListContext(context.Background(), prefix)
}

func (b *S3Backend) ListContext(ctx context.Context, prefix string) ([]string, error) {
	return b.store.list(ctx, prefix)
}

func (b *S3Backend) Pull(key string, writer io.Writer) error {
	return b.PullContext(context.Background(), key, writer)
}

func (b *S3Backend) PullContext(ctx context.Context, key string, writer io.Writer) error {
	return b.store.pull(ctx, key, writer)
}

func (b *S3Backend) PullRange(ctx context.Context, key string, offset, length int64, w io.Writer) error {
	return b.store.pullRange(ctx, key, offset, length, w)
}

func (b *S3Backend) Delete(key string) error {
	return b.DeleteContext(context.Background(), key)
}

func (b *S3Backend) DeleteContext(ctx context.Context, key string) error {
	return b.store.delete(ctx, key)
}

var (
	_ Backend        = (*S3Backend)(nil)
	_ ContextBackend = (*S3Backend)(nil)
	_ RangeBackend   = (*S3Backend)(nil)
)

// ---- URL construction ----

func (s *xmlObjectStore) objectKey(key string) string {
	key = strings.TrimPrefix(key, "/")
	if s.prefix == "" {
		return key
	}
	if key == "" {
		return s.prefix
	}
	return s.prefix + "/" + key
}

func (s *xmlObjectStore) stripPrefix(full string) string {
	if s.prefix == "" {
		return full
	}
	if full == s.prefix {
		return ""
	}
	return strings.TrimPrefix(full, s.prefix+"/")
}

func escapePathSegments(p string) string {
	parts := strings.Split(p, "/")
	for i, part := range parts {
		parts[i] = uriEncodeRFC3986(part, true)
	}
	return strings.Join(parts, "/")
}

func withQuery(raw string, q url.Values) string {
	if len(q) == 0 {
		return raw
	}
	return raw + "?" + q.Encode()
}

// bucketURL is the URL of the bucket itself (list operations).
func (s *xmlObjectStore) bucketURL(q url.Values) string {
	base := strings.TrimRight(s.endpoint, "/")
	if s.forcePathStyle {
		return withQuery(base+"/"+uriEncodeRFC3986(s.bucket, true), q)
	}
	if s.host != "" {
		return withQuery(s.scheme+"://"+s.bucket+"."+s.host, q)
	}
	return withQuery(base+"/"+uriEncodeRFC3986(s.bucket, true), q)
}

// objectURL is the URL of one object (relative key).
func (s *xmlObjectStore) objectURL(key string, q url.Values) string {
	base := strings.TrimRight(s.endpoint, "/")
	obj := escapePathSegments(s.objectKey(key))
	if s.forcePathStyle {
		return withQuery(base+"/"+uriEncodeRFC3986(s.bucket, true)+"/"+obj, q)
	}
	if s.host != "" {
		return withQuery(s.scheme+"://"+s.bucket+"."+s.host+"/"+obj, q)
	}
	return withQuery(base+"/"+uriEncodeRFC3986(s.bucket, true)+"/"+obj, q)
}

func (s *xmlObjectStore) payloadHashFor(body []byte) string {
	if s.unsignedPayload {
		return unsignedPayload
	}
	if len(body) == 0 {
		return emptyPayloadHash
	}
	return sha256Hex(body)
}

// ---- HTTP core with retries ----

func isRetryableStatus(code int) bool {
	return code == http.StatusTooManyRequests || code >= 500
}

// do performs one logical request with exponential-backoff retries on
// 429/5xx (and transport errors). On success the caller owns the
// returned body and must close it.
func (s *xmlObjectStore) do(ctx context.Context, method, urlStr string, body []byte, headers map[string]string, payloadHash string) (int, http.Header, io.ReadCloser, error) {
	attempts := s.maxRetries + 1
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			if err := s.sleepBackoff(ctx, attempt); err != nil {
				return 0, nil, nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return 0, nil, nil, err
		}
		var bodyReader io.Reader
		if body != nil {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, urlStr, bodyReader)
		if err != nil {
			return 0, nil, nil, err
		}
		if body != nil {
			req.ContentLength = int64(len(body))
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		if err := s.signer.sign(ctx, req, payloadHash); err != nil {
			return 0, nil, nil, fmt.Errorf("offload: %s: sign %s %s: %w", s.kind, method, urlStr, err)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return 0, nil, nil, ctx.Err()
			}
			lastErr = fmt.Errorf("offload: %s: %s %s: %w", s.kind, method, urlStr, err)
			continue
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return resp.StatusCode, resp.Header, resp.Body, nil
		}
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		_ = resp.Body.Close()
		lastErr = fmt.Errorf("offload: %s: %s %s: status %d: %s", s.kind, method, urlStr, resp.StatusCode, strings.TrimSpace(string(snippet)))
		if !isRetryableStatus(resp.StatusCode) || attempt == attempts-1 {
			return resp.StatusCode, resp.Header, nil, lastErr
		}
	}
	return 0, nil, nil, lastErr
}

func (s *xmlObjectStore) sleepBackoff(ctx context.Context, attempt int) error {
	base := s.backoffBase
	if base <= 0 {
		base = 100 * time.Millisecond
	}
	delay := base << (attempt - 1)
	if delay > 2*time.Second || delay < base {
		delay = 2 * time.Second
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// doBytes runs a request expected to have a small (or no) response body.
func (s *xmlObjectStore) doBytes(ctx context.Context, method, urlStr string, body []byte, headers map[string]string) (int, http.Header, []byte, error) {
	status, hdr, rc, err := s.do(ctx, method, urlStr, body, headers, s.payloadHashFor(body))
	if err != nil {
		return status, hdr, nil, err
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		return status, hdr, nil, fmt.Errorf("offload: %s: read response: %w", s.kind, err)
	}
	return status, hdr, data, nil
}

// ---- object operations ----

// putObject uploads body in a single PUT. The SHA-256 of body is sent as
// user metadata (x-<prov>-meta-sha256) so restart dedup can use HEAD
// instead of downloading the object.
func (s *xmlObjectStore) putObject(ctx context.Context, key string, body []byte, meta map[string]string) error {
	h := map[string]string{"Content-Type": "application/octet-stream"}
	for k, v := range meta {
		h[k] = v
	}
	_, _, _, err := s.doBytes(ctx, http.MethodPut, s.objectURL(key, nil), body, s.mergeHeaders(h))
	return err
}

// ObjectInfo describes a remote object as reported by HEAD.
type ObjectInfo struct {
	Size int64
	// Meta holds user metadata with lower-cased keys and the provider
	// prefix stripped (e.g. "sha256").
	Meta map[string]string
}

// head issues a HEAD request for key and extracts size + user metadata.
func (s *xmlObjectStore) head(ctx context.Context, key string) (ObjectInfo, error) {
	ctx, cancel := s.withOpTimeout(ctx)
	defer cancel()
	status, hdr, rc, err := s.do(ctx, http.MethodHead, s.objectURL(key, nil), nil, nil, emptyPayloadHash)
	if err != nil {
		if status == http.StatusNotFound {
			return ObjectInfo{}, fmt.Errorf("offload: %s: head %q: %w", s.kind, key, errNotFound)
		}
		return ObjectInfo{}, err
	}
	if rc != nil {
		_ = rc.Close()
	}
	info := ObjectInfo{Meta: map[string]string{}}
	if cl := hdr.Get("Content-Length"); cl != "" {
		info.Size, _ = strconv.ParseInt(cl, 10, 64)
	}
	for name, vals := range hdr {
		lname := strings.ToLower(name)
		if len(vals) == 0 {
			continue
		}
		if strings.HasPrefix(lname, s.metaPrefix) {
			info.Meta[strings.TrimPrefix(lname, s.metaPrefix)] = vals[0]
		}
	}
	return info, nil
}

// errNotFound marks a missing remote object.
var errNotFound = errors.New("not found")

type initiateResult struct {
	UploadID string `xml:"UploadId"`
}

type completePart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeRequest struct {
	XMLName xml.Name       `xml:"CompleteMultipartUpload"`
	Parts   []completePart `xml:"Part"`
}

type xmlErrorBody struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
	Message string   `xml:"Message"`
}

// pushOptions carries per-object metadata for an upload.
type pushOptions struct {
	// meta is sent as user metadata (x-amz-meta-* / x-goog-meta-*).
	meta map[string]string
}

// push streams reader to the object key. Data up to partSize is sent in a
// single PUT; larger payloads use multipart upload with a single reusable
// part buffer (no per-part double-buffering).
func (s *xmlObjectStore) push(ctx context.Context, key string, reader io.Reader, opts pushOptions) error {
	initial := int64(64 << 10)
	if initial > s.partSize {
		initial = s.partSize
	}
	if statter, ok := reader.(interface{ Stat() (os.FileInfo, error) }); ok {
		if info, err := statter.Stat(); err == nil && info.Size() >= 0 && info.Size() < s.partSize {
			initial = info.Size() + 1
			if initial < 512 {
				initial = 512
			}
		}
	}
	buf := make([]byte, int(initial))
	n, err := io.ReadFull(reader, buf)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return s.putObject(ctx, key, buf[:n], s.metaHeaders(opts))
	}
	if err != nil {
		return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, err)
	}
	if int64(len(buf)) < s.partSize {
		full := make([]byte, int(s.partSize))
		copy(full, buf)
		more, rerr := io.ReadFull(reader, full[len(buf):])
		if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
			return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, rerr)
		}
		buf = full[:len(buf)+more]
		if len(buf) < int(s.partSize) {
			return s.putObject(ctx, key, buf, s.metaHeaders(opts))
		}
	}
	var probe [1]byte
	pn, perr := io.ReadFull(reader, probe[:])
	if pn == 0 {
		if perr != nil && perr != io.EOF && perr != io.ErrUnexpectedEOF {
			return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, perr)
		}
		return s.putObject(ctx, key, buf, s.metaHeaders(opts))
	}
	if perr != nil && perr != io.EOF && perr != io.ErrUnexpectedEOF {
		return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, perr)
	}
	return s.pushMultipart(ctx, key, io.MultiReader(bytes.NewReader(probe[:pn]), reader), buf, opts)
}

// metaHeaders turns opts into request headers, including the user metadata.
func (s *xmlObjectStore) metaHeaders(opts pushOptions) map[string]string {
	if len(opts.meta) == 0 {
		return nil
	}
	h := make(map[string]string, len(opts.meta))
	for k, v := range opts.meta {
		h[s.metaPrefix+k] = v
	}
	return h
}

// pushMultipart uploads the stream in partSize chunks. first is the
// already-filled first part; buf-sized reads reuse a single part buffer.
func (s *xmlObjectStore) pushMultipart(ctx context.Context, key string, reader io.Reader, first []byte, opts pushOptions) error {
	q := url.Values{}
	q.Set("uploads", "")
	initHeaders := s.mergeHeaders(s.metaHeaders(opts))
	_, _, data, err := s.doBytes(ctx, http.MethodPost, s.objectURL(key, q), nil, initHeaders)
	if err != nil {
		return fmt.Errorf("offload: %s: initiate multipart %q: %w", s.kind, key, err)
	}
	var init initiateResult
	if err := xml.Unmarshal(data, &init); err != nil || init.UploadID == "" {
		return fmt.Errorf("offload: %s: parse initiate multipart response for %q: %v (body %q)", s.kind, key, err, strings.TrimSpace(string(data)))
	}
	uploadID := init.UploadID

	abort := func() {
		aq := url.Values{}
		aq.Set("uploadId", uploadID)
		// Use a fresh context: the caller's may already be cancelled.
		actx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _, _, _ = s.doBytes(actx, http.MethodDelete, s.objectURL(key, aq), nil, nil)
	}

	var parts []completePart
	upload := func(partNumber int, chunk []byte) error {
		pq := url.Values{}
		pq.Set("partNumber", strconv.Itoa(partNumber))
		pq.Set("uploadId", uploadID)
		_, hdr, _, err := s.doBytes(ctx, http.MethodPut, s.objectURL(key, pq), chunk, map[string]string{
			"Content-Type": "application/octet-stream",
		})
		if err != nil {
			return err
		}
		etag := hdr.Get("ETag")
		if etag == "" {
			etag = strconv.Quote(strconv.Itoa(partNumber))
		}
		parts = append(parts, completePart{PartNumber: partNumber, ETag: etag})
		return nil
	}

	// Single reusable part buffer for every chunk after the first.
	buf := make([]byte, s.partSize)
	partNumber := 1
	if err := upload(partNumber, first); err != nil {
		abort()
		return fmt.Errorf("offload: %s: upload part 1 of %q: %w", s.kind, key, err)
	}
	for {
		n, rerr := io.ReadFull(reader, buf)
		if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
			abort()
			return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, rerr)
		}
		if n == 0 {
			break
		}
		partNumber++
		if err := upload(partNumber, buf[:n]); err != nil {
			abort()
			return fmt.Errorf("offload: %s: upload part %d of %q: %w", s.kind, partNumber, key, err)
		}
		if rerr != nil { // short read: stream exhausted
			break
		}
	}

	sort.Slice(parts, func(i, j int) bool { return parts[i].PartNumber < parts[j].PartNumber })
	comp, err := xml.Marshal(completeRequest{Parts: parts})
	if err != nil {
		abort()
		return fmt.Errorf("offload: %s: encode complete %q: %w", s.kind, key, err)
	}
	cq := url.Values{}
	cq.Set("uploadId", uploadID)
	_, _, data, err = s.doBytes(ctx, http.MethodPost, s.objectURL(key, cq), comp, map[string]string{
		"Content-Type": "application/xml",
	})
	if err != nil {
		abort()
		return fmt.Errorf("offload: %s: complete multipart %q: %w", s.kind, key, err)
	}
	if bytes.Contains(data, []byte("<Error>")) {
		var xe xmlErrorBody
		_ = xml.Unmarshal(data, &xe)
		abort()
		return fmt.Errorf("offload: %s: complete multipart %q: %s: %s", s.kind, key, xe.Code, xe.Message)
	}
	return nil
}

type listContents struct {
	Key string `xml:"Key"`
}

type listResult struct {
	Contents              []listContents `xml:"Contents"`
	IsTruncated           bool           `xml:"IsTruncated"`
	NextContinuationToken string         `xml:"NextContinuationToken"`
	NextMarker            string         `xml:"NextMarker"`
}

func (s *xmlObjectStore) list(ctx context.Context, prefix string) ([]string, error) {
	objPrefix := s.objectKey(prefix)
	var keys []string
	var token, marker string
	for {
		q := url.Values{}
		q.Set("prefix", objPrefix)
		q.Set("max-keys", strconv.Itoa(defaultListPageLen))
		if s.listV2 {
			q.Set("list-type", "2")
			if token != "" {
				q.Set("continuation-token", token)
			}
		} else if marker != "" {
			q.Set("marker", marker)
		}
		_, _, data, err := s.doBytes(ctx, http.MethodGet, s.bucketURL(q), nil, nil)
		if err != nil {
			return nil, err
		}
		var res listResult
		if err := xml.Unmarshal(data, &res); err != nil {
			return nil, fmt.Errorf("offload: %s: parse list response: %w (body %q)", s.kind, err, strings.TrimSpace(string(data)))
		}
		var lastFull string
		for _, c := range res.Contents {
			lastFull = c.Key
			keys = append(keys, s.stripPrefix(c.Key))
		}
		if !res.IsTruncated || len(res.Contents) == 0 {
			break
		}
		next := res.NextContinuationToken
		if s.listV2 {
			if next == "" {
				next = lastFull
			}
			if next == "" || next == token {
				break
			}
			token = next
		} else {
			next = res.NextMarker
			if next == "" {
				next = lastFull
			}
			if next == "" || next == marker {
				break
			}
			marker = next
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (s *xmlObjectStore) pull(ctx context.Context, key string, w io.Writer) error {
	ctx, cancel := s.withOpTimeout(ctx)
	defer cancel()
	_, _, rc, err := s.do(ctx, http.MethodGet, s.objectURL(key, nil), nil, nil, emptyPayloadHash)
	if err != nil {
		return err
	}
	defer rc.Close()
	_, err = io.Copy(w, rc)
	return err
}

func (s *xmlObjectStore) pullRange(ctx context.Context, key string, offset, length int64, w io.Writer) error {
	if offset < 0 {
		return errors.New("offload: pull range offset must be >= 0")
	}
	if length == 0 {
		return nil
	}
	rangeVal := "bytes=" + strconv.FormatInt(offset, 10) + "-"
	if length > 0 {
		rangeVal += strconv.FormatInt(offset+length-1, 10)
	}
	status, _, rc, err := s.do(ctx, http.MethodGet, s.objectURL(key, nil), nil, map[string]string{
		"Range": rangeVal,
	}, emptyPayloadHash)
	if err != nil {
		return err
	}
	defer rc.Close()
	var src io.Reader = rc
	if status == http.StatusOK {
		// Server ignored the Range header: skip offset ourselves.
		if offset > 0 {
			if _, err := io.CopyN(io.Discard, src, offset); err != nil && err != io.EOF {
				return err
			}
		}
	}
	if length > 0 {
		_, err = io.CopyN(w, src, length)
		if err == io.EOF {
			err = nil
		}
		return err
	}
	_, err = io.Copy(w, src)
	return err
}

func (s *xmlObjectStore) delete(ctx context.Context, key string) error {
	_, _, _, err := s.doBytes(ctx, http.MethodDelete, s.objectURL(key, nil), nil, nil)
	return err
}
