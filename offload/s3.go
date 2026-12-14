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
	forcePathStyle  bool
	partSize        int64
	maxRetries      int
	client          *http.Client
	signer          requestSigner
	listV2          bool
	unsignedPayload bool
	backoffBase     time.Duration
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
	client := cfg.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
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
	b := &S3Backend{cfg: cfg}
	b.store = &xmlObjectStore{
		kind:            "s3",
		bucket:          cfg.Bucket,
		prefix:          strings.Trim(cfg.Prefix, "/"),
		endpoint:        endpoint,
		forcePathStyle:  cfg.ForcePathStyle,
		partSize:        normalizePartSize(cfg.PartSize, customEndpoint),
		maxRetries:      normalizeMaxRetries(cfg.MaxRetries),
		client:          client,
		signer:          signer,
		listV2:          true,
		unsignedPayload: cfg.UnsignedPayload,
		backoffBase:     100 * time.Millisecond,
	}
	return b, nil
}

func (b *S3Backend) Push(key string, reader io.Reader) error {
	return b.PushContext(context.Background(), key, reader)
}

func (b *S3Backend) PushContext(ctx context.Context, key string, reader io.Reader) error {
	return b.store.push(ctx, key, reader)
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
	_ Backend         = (*S3Backend)(nil)
	_ ContextBackend  = (*S3Backend)(nil)
	_ RangeBackend    = (*S3Backend)(nil)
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
	if u, err := url.Parse(base); err == nil && u.Host != "" {
		return withQuery(u.Scheme+"://"+s.bucket+"."+u.Host, q)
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
	if u, err := url.Parse(base); err == nil && u.Host != "" {
		return withQuery(u.Scheme+"://"+s.bucket+"."+u.Host+"/"+obj, q)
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

func (s *xmlObjectStore) putObject(ctx context.Context, key string, body []byte) error {
	_, _, _, err := s.doBytes(ctx, http.MethodPut, s.objectURL(key, nil), body, map[string]string{
		"Content-Type": "application/octet-stream",
	})
	return err
}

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

// readChunk reads up to size bytes. full reports whether exactly size
// bytes were read (i.e. there may be more data).
func readChunk(r io.Reader, size int64) (buf []byte, full bool, err error) {
	buf = make([]byte, size)
	n, err := io.ReadFull(r, buf)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return buf[:n], false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return buf, true, nil
}

func (s *xmlObjectStore) push(ctx context.Context, key string, reader io.Reader) error {
	first, full, err := readChunk(reader, s.partSize)
	if err != nil {
		return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, err)
	}
	if !full {
		return s.putObject(ctx, key, first)
	}
	// Peek one byte: exactly PartSize bytes total still fits a single PUT.
	one := make([]byte, 1)
	n, err := io.ReadFull(reader, one)
	if n == 0 {
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, err)
		}
		return s.putObject(ctx, key, first)
	}
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, err)
	}
	leftover := one[:n]
	return s.pushMultipart(ctx, key, reader, first, leftover)
}

func (s *xmlObjectStore) pushMultipart(ctx context.Context, key string, reader io.Reader, first, leftover []byte) error {
	q := url.Values{}
	q.Set("uploads", "")
	_, _, data, err := s.doBytes(ctx, http.MethodPost, s.objectURL(key, q), nil, nil)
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
		_, _, _, _ = s.doBytes(context.Background(), http.MethodDelete, s.objectURL(key, aq), nil, nil)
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

	if err := upload(1, first); err != nil {
		abort()
		return fmt.Errorf("offload: %s: upload part 1 of %q: %w", s.kind, key, err)
	}
	pending := leftover
	partNumber := 1
	for pending != nil {
		chunk := append([]byte(nil), pending...)
		pending = nil
		need := s.partSize - int64(len(chunk))
		if need > 0 {
			rest := make([]byte, need)
			n, rerr := io.ReadFull(reader, rest)
			chunk = append(chunk, rest[:n]...)
			if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
				abort()
				return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, rerr)
			}
		}
		partNumber++
		if err := upload(partNumber, chunk); err != nil {
			abort()
			return fmt.Errorf("offload: %s: upload part %d of %q: %w", s.kind, partNumber, key, err)
		}
		if int64(len(chunk)) < s.partSize {
			break
		}
		one := make([]byte, 1)
		n, perr := io.ReadFull(reader, one)
		if n == 0 {
			break
		}
		if perr != nil && perr != io.EOF && perr != io.ErrUnexpectedEOF {
			abort()
			return fmt.Errorf("offload: %s: read %q: %w", s.kind, key, perr)
		}
		pending = one[:n]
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
