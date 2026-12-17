package offload

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// unsignedPayload is the SigV4 payload marker that skips hashing the body
// (the signer asserts UNSIGNED-PAYLOAD instead of the exact SHA-256).
const unsignedPayload = "UNSIGNED-PAYLOAD"

// emptyPayloadHash is the SHA-256 of the empty string.
const emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// uriEncodeRFC3986 percent-encodes s per RFC 3986: unreserved characters
// (A-Z a-z 0-9 - _ . ~) pass through, everything else becomes %XX with
// uppercase hex. When encodeSlash is false, '/' is also preserved.
func uriEncodeRFC3986(s string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == '~':
			b.WriteByte(c)
		case c == '/' && !encodeSlash:
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		}
	}
	return b.String()
}

// canonicalURI builds the SigV4 canonical URI: each path segment is
// RFC 3986 encoded (slashes preserved as separators). S3 does not
// normalize "." / ".." segments, and neither do we.
func canonicalURI(path string) string {
	if path == "" {
		return "/"
	}
	parts := strings.Split(path, "/")
	for i, p := range parts {
		parts[i] = uriEncodeRFC3986(p, true)
	}
	out := strings.Join(parts, "/")
	if out == "" {
		return "/"
	}
	return out
}

type queryPair struct{ key, val string }

// canonicalQueryString builds the SigV4 canonical query string from
// decoded pairs: encode key and value, sort by encoded key then encoded
// value, join with '&'. A key with an empty value renders as "key=".
func canonicalQueryString(pairs []queryPair) string {
	enc := make([]queryPair, len(pairs))
	for i, p := range pairs {
		enc[i] = queryPair{uriEncodeRFC3986(p.key, true), uriEncodeRFC3986(p.val, true)}
	}
	sort.Slice(enc, func(i, j int) bool {
		if enc[i].key != enc[j].key {
			return enc[i].key < enc[j].key
		}
		return enc[i].val < enc[j].val
	})
	parts := make([]string, len(enc))
	for i, p := range enc {
		parts[i] = p.key + "=" + p.val
	}
	return strings.Join(parts, "&")
}

func canonicalQueryFromValues(v url.Values) string {
	pairs := make([]queryPair, 0, len(v))
	for k, vals := range v {
		if len(vals) == 0 {
			pairs = append(pairs, queryPair{k, ""})
			continue
		}
		for _, val := range vals {
			pairs = append(pairs, queryPair{k, val})
		}
	}
	return canonicalQueryString(pairs)
}

// canonicalHeaders renders the SigV4 canonical headers block and the
// signed-headers list. Header names are lowercased and sorted; values are
// trimmed with sequential whitespace collapsed to a single space. The
// Host header (from hostArg) is always included.
func canonicalHeaders(headers http.Header, hostArg string) (string, string) {
	names := make([]string, 0, len(headers)+1)
	byName := make(map[string][]string, len(headers)+1)
	set := func(name string, vals []string) {
		lname := strings.ToLower(name)
		if _, ok := byName[lname]; !ok {
			names = append(names, lname)
		}
		byName[lname] = vals
	}
	if hostArg != "" {
		set("host", []string{hostArg})
	}
	for name, vals := range headers {
		if strings.EqualFold(name, "Authorization") {
			continue
		}
		set(name, vals)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		vals := make([]string, len(byName[name]))
		for i, v := range byName[name] {
			vals[i] = strings.Join(strings.Fields(v), " ")
		}
		b.WriteString(name)
		b.WriteString(":")
		b.WriteString(strings.Join(vals, ","))
		b.WriteString("\n")
	}
	return b.String(), strings.Join(names, ";")
}

func signingKey(secret, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	return hmacSHA256(kService, "aws4_request")
}

type awsCredentials struct {
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
}

// requestSigner applies authentication headers to a request. payloadHash
// is either the exact hex SHA-256 of the request body (use
// emptyPayloadHash for bodyless requests) or unsignedPayload.
type requestSigner interface {
	sign(ctx context.Context, req *http.Request, payloadHash string) error
}

type noopSigner struct{}

func (noopSigner) sign(context.Context, *http.Request, string) error { return nil }

// sigv4Signer implements AWS Signature Version 4 (AWS4-HMAC-SHA256).
type sigv4Signer struct {
	creds   awsCredentials
	region  string
	service string
	now     func() time.Time
}

func (s sigv4Signer) sign(_ context.Context, req *http.Request, payloadHash string) error {
	if s.creds.accessKeyID == "" {
		return fmt.Errorf("offload: sigv4: access key id is required")
	}
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().UTC()
	dateStamp := now.Format("20060102")
	amzDate := now.Format("20060102T150405Z")
	region := s.region
	if region == "" {
		region = "us-east-1"
	}
	service := s.service
	if service == "" {
		service = "s3"
	}
	if payloadHash == "" {
		payloadHash = emptyPayloadHash
	}

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if s.creds.sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", s.creds.sessionToken)
	}

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	canHeaders, signedHeaders := canonicalHeaders(req.Header, host)
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI(req.URL.Path),
		canonicalQueryFromValues(req.URL.Query()),
		canHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, region, service)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")
	signature := hex.EncodeToString(hmacSHA256(signingKey(s.creds.secretAccessKey, dateStamp, region, service), stringToSign))
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.creds.accessKeyID, scope, signedHeaders, signature))
	return nil
}
