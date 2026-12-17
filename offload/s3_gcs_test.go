package offload

import (
	"bytes"
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------- fake S3/GCS XML server ----------

type fakeStore struct {
	mu        sync.Mutex
	objects   map[string][]byte
	uploads   map[string]map[int][]byte
	uploadSeq int

	verify    bool
	secret    string
	accessKey string
	pageSize  int

	flaky503   int
	failPart   int
	puts       int
	putTries   int
	partPuts   int
	initiated  int
	completed  int
	aborted    int
	verifyErr  string
	lastRange  string
	lastAuth   string
	lastToken  string
	lastBearer string
	lastAmzSha string
	expectAuth string // if set, Authorization must equal this exactly
}

func newFakeStore(pageSize int, verify bool, accessKey, secret string) *fakeStore {
	return &fakeStore{
		objects:   make(map[string][]byte),
		uploads:   make(map[string]map[int][]byte),
		pageSize:  pageSize,
		verify:    verify,
		accessKey: accessKey,
		secret:    secret,
	}
}

func newFakeServer(t *testing.T, f *fakeStore) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return srv
}

func (f *fakeStore) setObject(key string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = append([]byte(nil), data...)
}

func (f *fakeStore) getObject(key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.objects[key]
	return append([]byte(nil), v...), ok
}

func (f *fakeStore) stats() (puts, putTries, partPuts, initiated, completed, aborted int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.puts, f.putTries, f.partPuts, f.initiated, f.completed, f.aborted
}

func (f *fakeStore) lastValues() (rangeH, auth, token, bearer, amzSha, verifyErr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastRange, f.lastAuth, f.lastToken, f.lastBearer, f.lastAmzSha, f.verifyErr
}

type fakeListContents struct {
	Key string `xml:"Key"`
}
type fakeListResult struct {
	XMLName               xml.Name           `xml:"ListBucketResult"`
	Contents              []fakeListContents `xml:"Contents"`
	IsTruncated           bool               `xml:"IsTruncated"`
	NextContinuationToken string             `xml:"NextContinuationToken,omitempty"`
	NextMarker            string             `xml:"NextMarker,omitempty"`
}
type fakeInitResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	UploadID string   `xml:"UploadId"`
}
type fakeCompleteResult struct {
	XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
	Bucket  string   `xml:"Bucket"`
	Key     string   `xml:"Key"`
}
type fakeCompleteReq struct {
	Parts []struct {
		PartNumber int    `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
	} `xml:"Part"`
}

func (f *fakeStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.lastAuth = r.Header.Get("Authorization")
	f.lastToken = r.Header.Get("X-Amz-Security-Token")
	f.lastBearer = r.Header.Get("Authorization")
	f.lastAmzSha = r.Header.Get("X-Amz-Content-Sha256")
	f.lastRange = r.Header.Get("Range")
	expectAuth := f.expectAuth
	verify := f.verify
	f.mu.Unlock()

	if expectAuth != "" && r.Header.Get("Authorization") != expectAuth {
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprintf(w, "unexpected Authorization %q want %q", r.Header.Get("Authorization"), expectAuth)
		return
	}
	if verify {
		if err := f.verifySigV4(r); err != nil {
			f.mu.Lock()
			f.verifyErr = err.Error()
			f.mu.Unlock()
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprintf(w, "sigv4 verify: %v", err)
			return
		}
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key := trimmed, ""
	if i := strings.Index(trimmed, "/"); i >= 0 {
		bucket, key = trimmed[:i], trimmed[i+1:]
	}
	_ = bucket
	q := r.URL.Query()

	switch {
	case r.Method == http.MethodGet && key == "":
		f.handleList(w, r, q)
	case r.Method == http.MethodGet:
		f.handleGet(w, r, q, key)
	case r.Method == http.MethodPut && q.Get("partNumber") != "":
		f.handlePart(w, r, q, key)
	case r.Method == http.MethodPut:
		f.mu.Lock()
		f.putTries++
		flaky := f.flaky503
		if flaky > 0 {
			f.flaky503--
		}
		f.mu.Unlock()
		body, _ := io.ReadAll(r.Body)
		if flaky > 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, "<Error><Code>SlowDown</Code><Message>try again</Message></Error>")
			return
		}
		f.mu.Lock()
		f.objects[key] = body
		f.puts++
		f.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && hasQueryKey(q, "uploads"):
		f.mu.Lock()
		f.uploadSeq++
		id := fmt.Sprintf("upload-%d+special/id=", f.uploadSeq)
		f.uploads[id] = make(map[int][]byte)
		f.initiated++
		f.mu.Unlock()
		data, _ := xml.Marshal(fakeInitResult{UploadID: id})
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write(data)
	case r.Method == http.MethodPost && q.Get("uploadId") != "":
		body, _ := io.ReadAll(r.Body)
		var comp fakeCompleteReq
		if err := xml.Unmarshal(body, &comp); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, err)
			return
		}
		f.mu.Lock()
		parts := f.uploads[q.Get("uploadId")]
		var buf bytes.Buffer
		sorted := append([]fakeCompleteReqPart(nil), compParts(comp)...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].n < sorted[j].n })
		for _, p := range sorted {
			buf.Write(parts[p.n])
		}
		f.objects[key] = buf.Bytes()
		delete(f.uploads, q.Get("uploadId"))
		f.completed++
		f.mu.Unlock()
		data, _ := xml.Marshal(fakeCompleteResult{Bucket: bucket, Key: key})
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write(data)
	case r.Method == http.MethodDelete && q.Get("uploadId") != "":
		f.mu.Lock()
		delete(f.uploads, q.Get("uploadId"))
		f.aborted++
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodDelete:
		f.mu.Lock()
		delete(f.objects, key)
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintf(w, "unhandled %s %s", r.Method, r.URL)
	}
}

type fakeCompleteReqPart struct{ n int }

func compParts(c fakeCompleteReq) []fakeCompleteReqPart {
	out := make([]fakeCompleteReqPart, len(c.Parts))
	for i, p := range c.Parts {
		out[i] = fakeCompleteReqPart{n: p.PartNumber}
	}
	return out
}

func hasQueryKey(q map[string][]string, key string) bool {
	_, ok := q[key]
	return ok
}

func (f *fakeStore) handleList(w http.ResponseWriter, r *http.Request, q map[string][]string) {
	prefix := qGet(q, "prefix")
	after := qGet(q, "continuation-token")
	if after == "" {
		after = qGet(q, "marker")
	}
	f.mu.Lock()
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) && (after == "" || k > after) {
			keys = append(keys, k)
		}
	}
	pageSize := f.pageSize
	f.mu.Unlock()
	sort.Strings(keys)
	truncated := false
	if pageSize > 0 && len(keys) > pageSize {
		truncated = true
		keys = keys[:pageSize]
	}
	res := fakeListResult{IsTruncated: truncated}
	for _, k := range keys {
		res.Contents = append(res.Contents, fakeListContents{Key: k})
	}
	if truncated && len(keys) > 0 {
		res.NextContinuationToken = keys[len(keys)-1]
		res.NextMarker = keys[len(keys)-1]
	}
	data, _ := xml.Marshal(res)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write(data)
}

func qGet(q map[string][]string, k string) string {
	if v, ok := q[k]; ok && len(v) > 0 {
		return v[0]
	}
	return ""
}

func (f *fakeStore) handleGet(w http.ResponseWriter, r *http.Request, q url.Values, key string) {
	f.mu.Lock()
	data, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, "<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>")
		return
	}
	if rh := r.Header.Get("Range"); rh != "" {
		var start, end int64 = 0, int64(len(data)) - 1
		_, _ = fmt.Sscanf(strings.TrimPrefix(rh, "bytes="), "%d-%d", &start, &end)
		// Sscanf with trailing "-" yields end untouched.
		if strings.HasSuffix(rh, "-") {
			end = int64(len(data)) - 1
		}
		if start > end || start >= int64(len(data)) {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if end >= int64(len(data)) {
			end = int64(len(data)) - 1
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[start : end+1])
		return
	}
	_, _ = w.Write(data)
}

func (f *fakeStore) handlePart(w http.ResponseWriter, r *http.Request, q url.Values, key string) {
	pn, _ := strconv.Atoi(q.Get("partNumber"))
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	fail := pn == f.failPart && f.failPart != 0
	if fail {
		f.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, "<Error><Code>InvalidPart</Code><Message>bad part</Message></Error>")
		return
	}
	up := f.uploads[q.Get("uploadId")]
	if up == nil {
		up = make(map[int][]byte)
		f.uploads[q.Get("uploadId")] = up
	}
	up[pn] = body
	f.partPuts++
	f.mu.Unlock()
	w.Header().Set("ETag", fmt.Sprintf("\"part-%d\"", pn))
	w.WriteHeader(http.StatusOK)
}

// verifySigV4 independently recomputes the signature from the wire
// request (test-local canonicalization, no shared signer code).
func (f *fakeStore) verifySigV4(r *http.Request) error {
	auth := r.Header.Get("Authorization")
	const prefix = "AWS4-HMAC-SHA256 "
	if !strings.HasPrefix(auth, prefix) {
		return fmt.Errorf("missing AWS4 Authorization header %q", auth)
	}
	fields := map[string]string{}
	for _, part := range strings.Split(strings.TrimPrefix(auth, prefix), ", ") {
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 {
			fields[kv[0]] = kv[1]
		}
	}
	cred := fields["Credential"]
	sig := fields["Signature"]
	signed := strings.Split(fields["SignedHeaders"], ";")
	cparts := strings.Split(cred, "/")
	if len(cparts) != 5 {
		return fmt.Errorf("bad credential %q", cred)
	}
	if f.accessKey != "" && cparts[0] != f.accessKey {
		return fmt.Errorf("access key %q want %q", cparts[0], f.accessKey)
	}
	scope := strings.Join(cparts[1:], "/")

	// Canonical headers from the signed list.
	var canonHeaders strings.Builder
	for _, name := range signed {
		var val string
		if name == "host" {
			val = r.Host
		} else {
			vals := r.Header[textproto.CanonicalMIMEHeaderKey(name)]
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = strings.Join(strings.Fields(v), " ")
			}
			val = strings.Join(parts, ",")
		}
		fmt.Fprintf(&canonHeaders, "%s:%s\n", name, val)
	}
	// Canonical query (test-local RFC3986 encoding).
	type kv struct{ k, v string }
	var pairs []kv
	for k, vals := range r.URL.Query() {
		for _, v := range vals {
			pairs = append(pairs, kv{testEncode(k), testEncode(v)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	var canonQuery strings.Builder
	for i, p := range pairs {
		if i > 0 {
			canonQuery.WriteString("&")
		}
		canonQuery.WriteString(p.k + "=" + p.v)
	}
	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		sum := sha256.Sum256(nil)
		payloadHash = hex.EncodeToString(sum[:])
	}
	canonReq := strings.Join([]string{
		r.Method, r.URL.EscapedPath(), canonQuery.String(),
		canonHeaders.String(), fields["SignedHeaders"], payloadHash,
	}, "\n")
	canonHash := sha256.Sum256([]byte(canonReq))
	amzDate := r.Header.Get("X-Amz-Date")
	sts := strings.Join([]string{
		"AWS4-HMAC-SHA256", amzDate, scope, hex.EncodeToString(canonHash[:]),
	}, "\n")
	hmacKey := func(key []byte, data string) []byte {
		m := hmac.New(sha256.New, key)
		m.Write([]byte(data))
		return m.Sum(nil)
	}
	kDate := hmacKey([]byte("AWS4"+f.secret), cparts[1])
	kRegion := hmacKey(kDate, cparts[2])
	kService := hmacKey(kRegion, cparts[3])
	kSigning := hmacKey(kService, "aws4_request")
	expected := hex.EncodeToString(hmacKey(kSigning, sts))
	if !hmac.Equal([]byte(expected), []byte(sig)) {
		return fmt.Errorf("signature mismatch\n got %s\nwant %s\ncanonical:\n%s", sig, expected, canonReq)
	}
	return nil
}

func testEncode(s string) string {
	const hexd = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexd[c>>4])
			b.WriteByte(hexd[c&0x0f])
		}
	}
	return b.String()
}

// ---------- SigV4 unit tests ----------

func TestSigV4Canonicalization(t *testing.T) {
	if got, want := uriEncodeRFC3986("a b+c/d~e_f.g-h", true), "a%20b%2Bc%2Fd~e_f.g-h"; got != want {
		t.Fatalf("uriEncode = %q want %q", got, want)
	}
	if got, want := uriEncodeRFC3986("a/b", false), "a/b"; got != want {
		t.Fatalf("uriEncode keep slash = %q want %q", got, want)
	}
	if got, want := canonicalURI("/bucket/a b/c+d"), "/bucket/a%20b/c%2Bd"; got != want {
		t.Fatalf("canonicalURI = %q want %q", got, want)
	}
	if got, want := canonicalURI(""), "/"; got != want {
		t.Fatalf("canonicalURI empty = %q want %q", got, want)
	}
	q := canonicalQueryString([]queryPair{{"b", "x y"}, {"a", "2"}, {"a", "1"}, {"uploads", ""}})
	if want := "a=1&a=2&b=x%20y&uploads="; q != want {
		t.Fatalf("canonicalQuery = %q want %q", q, want)
	}
	hdr := http.Header{}
	hdr.Set("X-Test", "  spaced   out  value ")
	hdr.Set("Content-Type", "text/plain")
	block, signed := canonicalHeaders(hdr, "example.com")
	wantBlock := "content-type:text/plain\nhost:example.com\nx-test:spaced out value\n"
	if block != wantBlock {
		t.Fatalf("canonicalHeaders = %q want %q", block, wantBlock)
	}
	if want := "content-type;host;x-test"; signed != want {
		t.Fatalf("signed = %q want %q", signed, want)
	}
	sum := sha256.Sum256(nil)
	if emptyPayloadHash != hex.EncodeToString(sum[:]) {
		t.Fatalf("emptyPayloadHash mismatch")
	}
}

func TestS3DefaultsAndPartSizeClamp(t *testing.T) {
	b, err := NewS3Backend(S3Config{Bucket: "bkt", PartSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	if b.store.partSize != minPartSize {
		t.Fatalf("aws endpoint partSize = %d want clamp %d", b.store.partSize, minPartSize)
	}
	if b.store.endpoint != "https://s3.us-east-1.amazonaws.com" {
		t.Fatalf("endpoint = %q", b.store.endpoint)
	}
	b2, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: "http://127.0.0.1:9000", PartSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	if b2.store.partSize != 1024 {
		t.Fatalf("custom endpoint partSize = %d want 1024", b2.store.partSize)
	}
	// Virtual-host style URL shape.
	b3, err := NewS3Backend(S3Config{Bucket: "bkt", Region: "eu-west-1"})
	if err != nil {
		t.Fatal(err)
	}
	if got := b3.store.objectURL("a/b.txt", nil); got != "https://bkt.s3.eu-west-1.amazonaws.com/a/b.txt" {
		t.Fatalf("virtual URL = %q", got)
	}
	if _, err := NewS3Backend(S3Config{}); err == nil {
		t.Fatal("expected error for missing bucket")
	}
	if _, err := NewS3Backend(S3Config{Bucket: "b", AccessKeyID: "only"}); err == nil {
		t.Fatal("expected error for half credentials")
	}
}

// ---------- S3 tests ----------

func TestXMLObjectStorePushSmallObject(t *testing.T) {
	payload := []byte("small xml object payload")
	var puts int
	var gotBody []byte
	var gotSHA string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("method = %s, want PUT", r.Method)
		}
		puts++
		gotBody, _ = io.ReadAll(r.Body)
		gotSHA = r.Header.Get("x-amz-meta-sha256")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	b, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true, PartSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.store.push(context.Background(), "small", bytes.NewReader(payload), pushOptions{meta: map[string]string{"sha256": sha256Hex(payload)}}); err != nil {
		t.Fatal(err)
	}
	if puts != 1 || !bytes.Equal(gotBody, payload) {
		t.Fatalf("PUTs=%d body=%q", puts, gotBody)
	}
	want := sha256.Sum256(payload)
	if gotSHA != hex.EncodeToString(want[:]) {
		t.Fatalf("sha256 metadata = %q want %x", gotSHA, want)
	}
}

func TestS3SigV4SessionTokenAndRange(t *testing.T) {
	f := newFakeStore(1000, true, "AKIDEXAMPLE", "secret-example")
	srv := newFakeServer(t, f)
	b, err := NewS3Backend(S3Config{
		Bucket: "test-bucket", Endpoint: srv.URL, ForcePathStyle: true,
		AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "secret-example",
		SessionToken: "sts-token-123",
	})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("hello sigv4 world, this is a range payload")
	key := "dir/a b+c.txt"
	if err := b.Push(key, bytes.NewReader(data)); err != nil {
		t.Fatalf("push: %v", err)
	}
	var buf bytes.Buffer
	if err := b.Pull(key, &buf); err != nil {
		t.Fatalf("pull: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("pull = %q want %q", buf.Bytes(), data)
	}
	buf.Reset()
	if err := b.PullRange(context.Background(), key, 6, 5, &buf); err != nil {
		t.Fatalf("pullrange: %v", err)
	}
	if buf.String() != "sigv4" {
		t.Fatalf("range = %q want %q", buf.String(), "sigv4")
	}
	buf.Reset()
	if err := b.PullRange(context.Background(), key, 7, -1, &buf); err != nil {
		t.Fatalf("pullrange open: %v", err)
	}
	if buf.String() != string(data[7:]) {
		t.Fatalf("open range = %q", buf.String())
	}
	_, auth, token, _, _, verr := f.lastValues()
	if verr != "" {
		t.Fatalf("server sigv4 verify error: %s (auth %s)", verr, auth)
	}
	if token != "sts-token-123" {
		t.Fatalf("session token header = %q", token)
	}
	if !strings.Contains(auth, "SignedHeaders=") || !strings.Contains(auth, "x-amz-security-token") {
		t.Fatalf("auth does not sign session token: %q", auth)
	}
	if !strings.Contains(auth, "Credential=AKIDEXAMPLE/") || !strings.Contains(auth, "/us-east-1/s3/aws4_request") {
		t.Fatalf("auth scope unexpected: %q", auth)
	}
	if r := f.lastValuesRange(); r != "bytes=7-" {
		t.Fatalf("last range = %q", r)
	}
}

func (f *fakeStore) lastValuesRange() string {
	r, _, _, _, _, _ := f.lastValues()
	return r
}

func TestS3UnsignedPayload(t *testing.T) {
	f := newFakeStore(1000, false, "", "")
	srv := newFakeServer(t, f)
	b, err := NewS3Backend(S3Config{
		Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true,
		AccessKeyID: "AK", SecretAccessKey: "SK", UnsignedPayload: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Push("k.txt", bytes.NewReader([]byte("unsigned body"))); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, sha, _ := f.lastValues(); sha != unsignedPayload {
		t.Fatalf("x-amz-content-sha256 = %q want UNSIGNED-PAYLOAD", sha)
	}
}

func TestS3MultipartUpload(t *testing.T) {
	f := newFakeStore(1000, true, "AK", "SK")
	srv := newFakeServer(t, f)
	b, err := NewS3Backend(S3Config{
		Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true,
		AccessKeyID: "AK", SecretAccessKey: "SK", PartSize: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 100)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	if err := b.Push("mp/object.bin", bytes.NewReader(payload)); err != nil {
		t.Fatalf("multipart push: %v", err)
	}
	got, ok := f.getObject("mp/object.bin")
	if !ok || !bytes.Equal(got, payload) {
		t.Fatalf("assembled object mismatch ok=%v len=%d", ok, len(got))
	}
	_, _, partPuts, initiated, completed, aborted := f.stats()
	if initiated != 1 || completed != 1 || aborted != 0 {
		t.Fatalf("initiated=%d completed=%d aborted=%d", initiated, completed, aborted)
	}
	if want := (len(payload) + 15) / 16; partPuts != want {
		t.Fatalf("partPuts=%d want %d", partPuts, want)
	}
	if _, _, _, _, _, verr := f.lastValues(); verr != "" {
		t.Fatalf("sigv4 verify (multipart query signing): %s", verr)
	}
	// Exact PartSize payload still uses a single PUT.
	f2 := newFakeStore(1000, false, "", "")
	srv2 := newFakeServer(t, f2)
	b2, _ := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv2.URL, ForcePathStyle: true, PartSize: 16})
	exact := bytes.Repeat([]byte("x"), 16)
	if err := b2.Push("exact.bin", bytes.NewReader(exact)); err != nil {
		t.Fatal(err)
	}
	puts, _, _, initiated2, _, _ := f2.stats()
	if puts != 1 || initiated2 != 0 {
		t.Fatalf("exact-size: puts=%d initiated=%d want single PUT", puts, initiated2)
	}
}

func TestS3MultipartAbortOnPartFailure(t *testing.T) {
	f := newFakeStore(1000, false, "", "")
	f.failPart = 2
	srv := newFakeServer(t, f)
	b, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true, PartSize: 16, MaxRetries: 0})
	// MaxRetries 0 -> default 3, but 400 is not retryable.
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("abcd"), 25)
	err = b.Push("mp/fail.bin", bytes.NewReader(payload))
	if err == nil {
		t.Fatal("expected multipart failure")
	}
	_, _, _, initiated, completed, aborted := f.stats()
	if initiated != 1 || completed != 0 || aborted != 1 {
		t.Fatalf("initiated=%d completed=%d aborted=%d want abort=1", initiated, completed, aborted)
	}
	if _, ok := f.getObject("mp/fail.bin"); ok {
		t.Fatal("object should not exist after abort")
	}
}

func TestS3ListPaginationAndPrefix(t *testing.T) {
	f := newFakeStore(2, false, "", "")
	srv := newFakeServer(t, f)
	for i := 0; i < 5; i++ {
		f.setObject(fmt.Sprintf("a/%d.txt", i), []byte("x"))
	}
	f.setObject("b/0.txt", []byte("x"))
	b, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	keys, err := b.List("")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 6 {
		t.Fatalf("list all = %v want 6 keys (pagination)", keys)
	}
	keys, err = b.List("a/")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 5 || keys[0] != "a/0.txt" || keys[4] != "a/4.txt" {
		t.Fatalf("list prefix = %v", keys)
	}
	// Configured Prefix is stripped from returned keys.
	pb, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true, Prefix: "a"})
	if err != nil {
		t.Fatal(err)
	}
	keys, err = pb.List("")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 5 || keys[0] != "0.txt" {
		t.Fatalf("prefixed list = %v", keys)
	}
}

func TestS3RetriesOn503(t *testing.T) {
	f := newFakeStore(1000, false, "", "")
	f.flaky503 = 2
	srv := newFakeServer(t, f)
	b, err := NewS3Backend(S3Config{
		Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true, MaxRetries: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	b.store.backoffBase = time.Millisecond
	if err := b.Push("retry.txt", bytes.NewReader([]byte("eventually"))); err != nil {
		t.Fatalf("push with retries: %v", err)
	}
	_, tries, _, _, _, _ := f.stats()
	if tries != 3 {
		t.Fatalf("put attempts = %d want 3 (2x503 + success)", tries)
	}
}

// ---------- GCS tests ----------

func TestGCSHMACInterop(t *testing.T) {
	f := newFakeStore(1000, true, "GOOGKEY", "googsecret")
	srv := newFakeServer(t, f)
	b, err := NewGCSBackend(GCSConfig{
		Bucket: "gcs-bucket", Endpoint: srv.URL,
		AccessKeyID: "GOOGKEY", SecretAccessKey: "googsecret",
	})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("gcs hmac interop payload")
	if err := b.Push("hello.txt", bytes.NewReader(data)); err != nil {
		t.Fatalf("gcs hmac push: %v", err)
	}
	var buf bytes.Buffer
	if err := b.Pull("hello.txt", &buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("pull = %q", buf.String())
	}
	_, auth, _, _, _, verr := f.lastValues()
	if verr != "" {
		t.Fatalf("sigv4 verify: %s auth=%q", verr, auth)
	}
	if !strings.Contains(auth, "/auto/s3/aws4_request") {
		t.Fatalf("GCS HMAC scope should use region auto: %q", auth)
	}
}

type fakeTokenSource struct{ tok string }

func (s fakeTokenSource) Token() (string, error) { return s.tok, nil }

func TestGCSBearerTokenSource(t *testing.T) {
	f := newFakeStore(1000, false, "", "")
	f.expectAuth = "Bearer source-token"
	srv := newFakeServer(t, f)
	b, err := NewGCSBackend(GCSConfig{
		Bucket: "bkt", Endpoint: srv.URL, TokenSource: fakeTokenSource{tok: "source-token"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Push("bearer.txt", bytes.NewReader([]byte("bearer-data"))); err != nil {
		t.Fatalf("push bearer: %v", err)
	}
	var buf bytes.Buffer
	if err := b.PullRange(context.Background(), "bearer.txt", 7, 4, &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "data" {
		t.Fatalf("range pull = %q", buf.String())
	}
	// Static AccessToken mode as well.
	f2 := newFakeStore(1000, false, "", "")
	f2.expectAuth = "Bearer static-token"
	srv2 := newFakeServer(t, f2)
	b2, err := NewGCSBackend(GCSConfig{Bucket: "bkt", Endpoint: srv2.URL, AccessToken: "static-token"})
	if err != nil {
		t.Fatal(err)
	}
	if err := b2.Push("s.txt", bytes.NewReader([]byte("static"))); err != nil {
		t.Fatalf("push static bearer: %v", err)
	}
	// TokenFunc mode.
	f3 := newFakeStore(1000, false, "", "")
	f3.expectAuth = "Bearer func-token"
	srv3 := newFakeServer(t, f3)
	b3, err := NewGCSBackend(GCSConfig{
		Bucket: "bkt", Endpoint: srv3.URL,
		TokenFunc: func() (string, error) { return "func-token", nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b3.Push("f.txt", bytes.NewReader([]byte("func"))); err != nil {
		t.Fatalf("push TokenFunc bearer: %v", err)
	}
}

func TestGCSMultipartAndMarkerList(t *testing.T) {
	f := newFakeStore(2, false, "", "")
	srv := newFakeServer(t, f)
	b, err := NewGCSBackend(GCSConfig{
		Bucket: "bkt", Endpoint: srv.URL, AccessToken: "tok", PartSize: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("GCS!"), 20) // 80 bytes, 10 parts
	if err := b.Push("mp.bin", bytes.NewReader(payload)); err != nil {
		t.Fatalf("gcs multipart: %v", err)
	}
	got, ok := f.getObject("mp.bin")
	if !ok || !bytes.Equal(got, payload) {
		t.Fatalf("gcs assembled mismatch ok=%v", ok)
	}
	f.setObject("x/1.txt", []byte("1"))
	f.setObject("x/2.txt", []byte("2"))
	keys, err := b.List("")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 {
		t.Fatalf("gcs marker-paginated list = %v want 3", keys)
	}
}

func TestGCSServerAccountJWTAndCaching(t *testing.T) {
	// Real ephemeral RSA keypair + service-account JSON.
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pemStr := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))

	var exchanges int64
	var claimsMu sync.Mutex
	var gotClaims map[string]any
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(400)
			return
		}
		assertion := r.Form.Get("assertion")
		parts := strings.Split(assertion, ".")
		if len(parts) != 3 {
			w.WriteHeader(400)
			fmt.Fprint(w, "bad jwt parts")
			return
		}
		sig, _ := base64.RawURLEncoding.DecodeString(parts[2])
		digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
		if err := rsa.VerifyPKCS1v15(&priv.PublicKey, crypto.SHA256, digest[:], sig); err != nil {
			w.WriteHeader(401)
			fmt.Fprintf(w, "bad signature: %v", err)
			return
		}
		claimsJSON, _ := base64.RawURLEncoding.DecodeString(parts[1])
		var claims map[string]any
		if err := json.Unmarshal(claimsJSON, &claims); err != nil {
			w.WriteHeader(400)
			return
		}
		claimsMu.Lock()
		gotClaims = claims
		claimsMu.Unlock()
		atomic.AddInt64(&exchanges, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"sa-access-token","expires_in":3600,"token_type":"Bearer"}`)
	}))
	t.Cleanup(tokenSrv.Close)

	f := newFakeStore(1000, false, "", "")
	f.expectAuth = "Bearer sa-access-token"
	srv := newFakeServer(t, f)

	creds, _ := json.Marshal(map[string]string{
		"type":         "service_account",
		"client_email": "offload@proj.iam.gserviceaccount.com",
		"private_key":  pemStr,
		"token_uri":    tokenSrv.URL + "/token",
	})
	b, err := NewGCSBackend(GCSConfig{Bucket: "bkt", Endpoint: srv.URL, CredentialsJSON: creds})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Push("sa1.txt", bytes.NewReader([]byte("one"))); err != nil {
		t.Fatalf("sa push 1: %v", err)
	}
	if err := b.Push("sa2.txt", bytes.NewReader([]byte("two"))); err != nil {
		t.Fatalf("sa push 2: %v", err)
	}
	var buf bytes.Buffer
	if err := b.Pull("sa1.txt", &buf); err != nil {
		t.Fatalf("sa pull: %v", err)
	}
	if n := atomic.LoadInt64(&exchanges); n != 1 {
		t.Fatalf("token exchanges = %d want 1 (cached)", n)
	}
	// CredentialsFile mode: a fresh backend has its own token cache.
	credPath := filepath.Join(t.TempDir(), "sa.json")
	if err := os.WriteFile(credPath, creds, 0o600); err != nil {
		t.Fatal(err)
	}
	fb, err := NewGCSBackend(GCSConfig{Bucket: "bkt", Endpoint: srv.URL, CredentialsFile: credPath})
	if err != nil {
		t.Fatal(err)
	}
	if err := fb.Push("sa-file.txt", bytes.NewReader([]byte("file"))); err != nil {
		t.Fatalf("sa file push: %v", err)
	}
	if n := atomic.LoadInt64(&exchanges); n != 2 {
		t.Fatalf("token exchanges after CredentialsFile backend = %d want 2", n)
	}
	claimsMu.Lock()
	defer claimsMu.Unlock()
	if gotClaims["iss"] != "offload@proj.iam.gserviceaccount.com" {
		t.Fatalf("jwt iss = %v", gotClaims["iss"])
	}
	if gotClaims["aud"] != tokenSrv.URL+"/token" {
		t.Fatalf("jwt aud = %v", gotClaims["aud"])
	}
	scope, _ := gotClaims["scope"].(string)
	if !strings.Contains(scope, "devstorage.read_write") {
		t.Fatalf("jwt scope = %q", scope)
	}
	exp, _ := gotClaims["exp"].(float64)
	iat, _ := gotClaims["iat"].(float64)
	if exp-iat != 3600 {
		t.Fatalf("jwt lifetime = %v want 3600", exp-iat)
	}
}

func TestGCSMetadataServerAuth(t *testing.T) {
	var hits int64
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			w.WriteHeader(403)
			fmt.Fprint(w, "missing Metadata-Flavor")
			return
		}
		if !strings.Contains(r.URL.Path, "/instance/service-accounts/default/token") {
			w.WriteHeader(404)
			fmt.Fprintf(w, "bad path %s", r.URL.Path)
			return
		}
		atomic.AddInt64(&hits, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"meta-token","expires_in":3600,"token_type":"Bearer"}`)
	}))
	t.Cleanup(metaSrv.Close)

	f := newFakeStore(1000, false, "", "")
	f.expectAuth = "Bearer meta-token"
	srv := newFakeServer(t, f)
	b, err := NewGCSBackend(GCSConfig{
		Bucket: "bkt", Endpoint: srv.URL, UseMetadataServer: true, MetadataURL: metaSrv.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Push("m1.txt", bytes.NewReader([]byte("meta-one"))); err != nil {
		t.Fatalf("metadata push: %v", err)
	}
	if err := b.Push("m2.txt", bytes.NewReader([]byte("meta-two"))); err != nil {
		t.Fatalf("metadata push 2: %v", err)
	}
	if n := atomic.LoadInt64(&hits); n != 1 {
		t.Fatalf("metadata token hits = %d want 1 (cached)", n)
	}
}

func TestGCSBadServiceAccountKey(t *testing.T) {
	creds, _ := json.Marshal(map[string]string{
		"client_email": "x@y.z", "private_key": "not-a-pem",
	})
	if _, err := NewGCSBackend(GCSConfig{Bucket: "bkt", CredentialsJSON: creds}); err == nil {
		t.Fatal("expected error for malformed private key")
	}
}

// ---------- FS backend / Manager / Restore tests ----------

func TestFSBackendAtomicPushAndPullRange(t *testing.T) {
	root := t.TempDir()
	b := NewFSBackend(root)
	data := []byte("0123456789abcdef")
	if err := b.Push("a/b.bin", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := b.PullRange(context.Background(), "a/b.bin", 4, 6, &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "456789" {
		t.Fatalf("fs range = %q", buf.String())
	}
	buf.Reset()
	if err := b.PullRange(context.Background(), "a/b.bin", 10, -1, &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "abcdef" {
		t.Fatalf("fs open range = %q", buf.String())
	}
	// Overwrite via atomic rename.
	if err := b.Push("a/b.bin", bytes.NewReader([]byte("new"))); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := b.Pull("a/b.bin", &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "new" {
		t.Fatalf("after overwrite = %q", buf.String())
	}
	// No temp files left behind, recursive List.
	var leftovers []string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasPrefix(d.Name(), ".offload-") {
			leftovers = append(leftovers, path)
		}
		return nil
	})
	if len(leftovers) != 0 {
		t.Fatalf("temp leftovers: %v", leftovers)
	}
	keys, err := b.List("")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0] != "a/b.bin" {
		t.Fatalf("recursive list = %v", keys)
	}
}

type countingBackend struct {
	inner  *FSBackend
	mu     sync.Mutex
	lists  int
	pushes int
}

func (c *countingBackend) Push(key string, r io.Reader) error {
	c.mu.Lock()
	c.pushes++
	c.mu.Unlock()
	return c.inner.Push(key, r)
}
func (c *countingBackend) PushContext(ctx context.Context, key string, r io.Reader) error {
	c.mu.Lock()
	c.pushes++
	c.mu.Unlock()
	return c.inner.PushContext(ctx, key, r)
}
func (c *countingBackend) List(prefix string) ([]string, error) {
	c.mu.Lock()
	c.lists++
	c.mu.Unlock()
	return c.inner.List(prefix)
}
func (c *countingBackend) ListContext(ctx context.Context, prefix string) ([]string, error) {
	c.mu.Lock()
	c.lists++
	c.mu.Unlock()
	return c.inner.ListContext(ctx, prefix)
}
func (c *countingBackend) Pull(key string, w io.Writer) error { return c.inner.Pull(key, w) }
func (c *countingBackend) PullContext(ctx context.Context, key string, w io.Writer) error {
	return c.inner.PullContext(ctx, key, w)
}
func (c *countingBackend) PullRange(ctx context.Context, key string, off, ln int64, w io.Writer) error {
	return c.inner.PullRange(ctx, key, off, ln, w)
}
func (c *countingBackend) Delete(key string) error { return c.inner.Delete(key) }
func (c *countingBackend) DeleteContext(ctx context.Context, key string) error {
	return c.inner.DeleteContext(ctx, key)
}
func (c *countingBackend) counts() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lists, c.pushes
}

func writeTestDB(t *testing.T) string {
	t.Helper()
	dbDir := t.TempDir()
	write := func(rel, content string) {
		p := filepath.Join(dbDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("manifest.json", `{"version":1}`)
	write("collections/docs/wal/000001.wal", "sealed-wal")
	write("collections/docs/wal/000002.wal", "active-wal")
	write("collections/docs/snapshot-00042.csdb", "snap-data")
	write("collections/docs/raw/raw-000001.rvs", "raw-sealed")
	write("collections/docs/raw/raw-000002.rvs", "raw-active-v1")
	write("collections/docs/index/quantized.tqi", "cache-data")
	return dbDir
}

func TestManagerSingleListManifestAndRaw(t *testing.T) {
	dbDir := writeTestDB(t)
	coldDir := t.TempDir()
	cb := &countingBackend{inner: NewFSBackend(coldDir)}
	mgr, err := NewManager(Config{Backend: cb, DBPath: dbDir, Concurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	lists, pushes := cb.counts()
	if lists != 1 {
		t.Fatalf("List calls = %d want exactly 1 per sweep", lists)
	}
	// manifest(1) + sealed wal(1) + snapshot(1) + raw(2) = 5 objects,
	// plus the verified offload-manifest.json committed last = 6 pushes.
	if pushes != 6 {
		t.Fatalf("pushes = %d want 6", pushes)
	}
	for _, rel := range []string{
		"manifest.json",
		"collections/docs/wal/000001.wal",
		"collections/docs/snapshot-00042.csdb",
		"collections/docs/raw/raw-000001.rvs",
		"collections/docs/raw/raw-000002.rvs",
	} {
		if _, err := os.Stat(filepath.Join(coldDir, filepath.FromSlash(rel))); err != nil {
			t.Fatalf("missing offloaded %s: %v", rel, err)
		}
	}
	if _, err := os.Stat(filepath.Join(coldDir, "collections/docs/wal/000002.wal")); !os.IsNotExist(err) {
		t.Fatal("active WAL must not be offloaded")
	}
	if _, err := os.Stat(filepath.Join(coldDir, "collections/docs/index/quantized.tqi")); !os.IsNotExist(err) {
		t.Fatal("cache must not be offloaded without IncludeCaches")
	}

	// Second sweep: still one List, zero pushes (hash cache).
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	lists, pushes = cb.counts()
	// Sweep 2: the 5 data objects are skipped; only the manifest is rewritten.
	if lists != 2 || pushes != 7 {
		t.Fatalf("after sweep2 lists=%d pushes=%d want 2/7", lists, pushes)
	}

	// Manifest content change => exactly one re-push.
	if err := os.WriteFile(filepath.Join(dbDir, "manifest.json"), []byte(`{"version":2}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	lists, pushes = cb.counts()
	if lists != 3 || pushes != 9 {
		t.Fatalf("after manifest change lists=%d pushes=%d want 3/9", lists, pushes)
	}
	data, err := os.ReadFile(filepath.Join(coldDir, "manifest.json"))
	if err != nil || string(data) != `{"version":2}` {
		t.Fatalf("remote manifest = %q err=%v", data, err)
	}

	// Active raw segment growth => re-push that segment only.
	if err := os.WriteFile(filepath.Join(dbDir, "collections/docs/raw/raw-000002.rvs"), []byte("raw-active-v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	_, pushes = cb.counts()
	if pushes != 11 {
		t.Fatalf("after raw change pushes=%d want 11", pushes)
	}
}

func TestManagerPreexistingMutableHashCompare(t *testing.T) {
	dbDir := writeTestDB(t)
	coldDir := t.TempDir()
	cold := NewFSBackend(coldDir)
	// Pre-seed an identical manifest: a fresh Manager must not re-push it.
	if err := cold.Push("manifest.json", bytes.NewReader([]byte(`{"version":1}`))); err != nil {
		t.Fatal(err)
	}
	cb := &countingBackend{inner: cold}
	mgr, err := NewManager(Config{Backend: cb, DBPath: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	// 4 data objects + offload-manifest.json; the pre-seeded manifest.json
	// is identical and must be skipped.
	if _, pushes := cb.counts(); pushes != 5 {
		t.Fatalf("pushes=%d want 5 (identical pre-existing manifest skipped)", pushes)
	}
	// A fresh manager over a changed manifest must re-push it.
	if err := os.WriteFile(filepath.Join(dbDir, "manifest.json"), []byte(`{"version":99}`), 0o644); err != nil {
		t.Fatal(err)
	}
	mgr2, err := NewManager(Config{Backend: cb, DBPath: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	_, before := cb.counts()
	if err := mgr2.PushNow(); err != nil {
		t.Fatal(err)
	}
	// Changed manifest.json (1) + offload-manifest.json commit (1).
	if _, pushes := cb.counts(); pushes-before != 2 {
		t.Fatalf("changed manifest re-pushes=%d want 2", pushes-before)
	}
}

func TestManagerIncludeCaches(t *testing.T) {
	dbDir := writeTestDB(t)
	coldDir := t.TempDir()
	mgr, err := NewManager(Config{Backend: NewFSBackend(coldDir), DBPath: dbDir, IncludeCaches: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(coldDir, "collections/docs/index/quantized.tqi")); err != nil {
		t.Fatalf("cache not offloaded with IncludeCaches: %v", err)
	}
}

func TestRestoreRoundTripFSAndS3(t *testing.T) {
	dbDir := writeTestDB(t)
	coldDir := t.TempDir()
	mgr, err := NewManager(Config{Backend: NewFSBackend(coldDir), DBPath: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.PushNow(); err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	if err := Restore(context.Background(), NewFSBackend(coldDir), target); err != nil {
		t.Fatalf("restore fs: %v", err)
	}
	for _, rel := range []string{
		"manifest.json",
		"collections/docs/wal/000001.wal",
		"collections/docs/snapshot-00042.csdb",
		"collections/docs/raw/raw-000001.rvs",
		"collections/docs/raw/raw-000002.rvs",
	} {
		want, err := os.ReadFile(filepath.Join(dbDir, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("restored %s: %v", rel, err)
		}
		if !bytes.Equal(want, got) {
			t.Fatalf("restored %s = %q want %q", rel, got, want)
		}
	}

	// Restore through the S3 backend (fake server).
	f := newFakeStore(2, false, "", "")
	srv := newFakeServer(t, f)
	sb, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := sb.Push("manifest.json", bytes.NewReader([]byte("s3-manifest"))); err != nil {
		t.Fatal(err)
	}
	if err := sb.Push("collections/docs/raw/raw-000001.rvs", bytes.NewReader([]byte("s3-raw"))); err != nil {
		t.Fatal(err)
	}
	target2 := t.TempDir()
	if err := Restore(context.Background(), sb, target2); err != nil {
		t.Fatalf("restore s3: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(target2, "manifest.json"))
	if err != nil || string(got) != "s3-manifest" {
		t.Fatalf("s3 restored manifest = %q err=%v", got, err)
	}
}

func TestRestoreRejectsTraversal(t *testing.T) {
	target := t.TempDir()
	if _, err := restoreDestPath(target, "../evil.txt"); err == nil {
		t.Fatal("expected traversal rejection")
	}
	f := newFakeStore(1000, false, "", "")
	f.setObject("../evil.txt", []byte("evil"))
	srv := newFakeServer(t, f)
	sb, err := NewS3Backend(S3Config{Bucket: "bkt", Endpoint: srv.URL, ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	restoreDir := filepath.Join(t.TempDir(), "sub")
	if err := Restore(context.Background(), sb, restoreDir); err == nil {
		t.Fatal("expected restore traversal error")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(restoreDir), "evil.txt")); !os.IsNotExist(err) {
		t.Fatal("evil file escaped restore target")
	}
}
