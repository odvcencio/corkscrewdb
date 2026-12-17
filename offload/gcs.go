package offload

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	defaultGCSEndpoint      = "https://storage.googleapis.com"
	defaultGCSTokenURI      = "https://oauth2.googleapis.com/token"
	defaultGCSMetadataURL   = "http://169.254.169.254/computeMetadata/v1"
	defaultGCSMetadataToken = "/instance/service-accounts/default/token"
	gcsScope                = "https://www.googleapis.com/auth/devstorage.read_write https://www.googleapis.com/auth/cloud-platform"
)

// TokenSource supplies OAuth2 access tokens to GCSBackend. It is the
// minimal shape also satisfied by adapters around golang.org/x/oauth2.
type TokenSource interface {
	Token() (string, error)
}

// GCSConfig configures a Google Cloud Storage backend speaking the GCS
// XML API with path-style addressing and zero external dependencies.
//
// Exactly one auth mode applies, in this precedence order:
//  1. OAuth2 bearer: AccessToken, TokenSource, or TokenFunc.
//  2. Service account JSON (CredentialsFile / CredentialsJSON): a pure-Go
//     RS256 JWT assertion exchanged at the credentials' token_uri, with
//     the resulting access token cached until shortly before expiry.
//  3. GCE/GKE metadata server (UseMetadataServer).
//  4. GCS HMAC keys (AccessKeyID + SecretAccessKey) via SigV4, region "auto".
//
// With no credentials at all, requests are sent unsigned (useful against
// emulators and fake-gcs servers configured with a custom Endpoint).
type GCSConfig struct {
	Bucket string
	Prefix string
	// Region is accepted for symmetry with S3Config; GCS HMAC signing
	// always uses region "auto" per the Interoperability API.
	Region          string
	Endpoint        string // defaults to https://storage.googleapis.com
	BaseURL         string // alias for Endpoint (used only when Endpoint is empty)
	AccessKeyID     string // GCS HMAC access key
	SecretAccessKey string // GCS HMAC secret
	SessionToken    string // optional, sent as x-amz-security-token in HMAC mode

	AccessToken string
	TokenSource TokenSource
	TokenFunc   func() (string, error)

	CredentialsFile string
	CredentialsJSON []byte
	// TokenURI / TokenURL override the service-account token endpoint
	// (the credentials' token_uri wins over the built-in default).
	TokenURI string
	TokenURL string
	Scopes   []string // OAuth scopes for the service-account JWT (instead of the default)

	UseMetadataServer bool
	// MetadataURL is the metadata server base URL (or full token URL).
	// Defaults to http://169.254.169.254/computeMetadata/v1.
	MetadataURL string

	PartSize        int64 // zero defaults to 8 MiB; see S3Config.PartSize
	MaxRetries      int   // zero defaults to 3; negative disables retries
	HTTPClient      *http.Client
	UnsignedPayload bool

	// Timeout bounds a single HTTP round-trip when HTTPClient is nil.
	// Zero defaults to 2 minutes.
	Timeout time.Duration

	// KMSKeyName is sent as x-goog-encryption-kms-key-name (customer-managed
	// encryption keys, CMEK). Empty uses the bucket default.
	KMSKeyName string
	// StorageClass is sent as x-goog-storage-class (e.g. NEARLINE, COLDLINE).
	StorageClass string
}

type serviceAccount struct {
	clientEmail string
	privateKey  *rsa.PrivateKey
	keyID       string
	tokenURI    string
}

type oauthTokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int    `json:"expires_in"`
	TokenType   string `json:"token_type"`
}

// GCSBackend implements Backend, ContextBackend and RangeBackend over
// the GCS XML API.
type GCSBackend struct {
	cfg   GCSConfig
	store *xmlObjectStore
	sa    *serviceAccount

	mu          sync.Mutex
	cachedToken string
	cachedUntil time.Time
	now         func() time.Time
	metadataURL string
	tokenURI    string
	hmacSigner  sigv4Signer
	hasHMAC     bool
}

// NewGCSBackend creates a GCS backend from cfg.
func NewGCSBackend(cfg GCSConfig) (*GCSBackend, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("offload: gcs bucket is required")
	}
	if (cfg.AccessKeyID == "") != (cfg.SecretAccessKey == "") {
		return nil, errors.New("offload: gcs access key id and secret access key must be set together")
	}
	endpoint := strings.TrimRight(cfg.Endpoint, "/")
	if endpoint == "" {
		endpoint = strings.TrimRight(cfg.BaseURL, "/")
	}
	customEndpoint := cfg.Endpoint != "" || cfg.BaseURL != ""
	if endpoint == "" {
		endpoint = defaultGCSEndpoint
	}
	client := defaultClient(cfg.HTTPClient, cfg.Timeout)
	scheme, host := parseEndpoint(endpoint)

	b := &GCSBackend{cfg: cfg, now: time.Now}
	b.metadataURL = cfg.MetadataURL
	if b.metadataURL == "" {
		b.metadataURL = defaultGCSMetadataURL
	}

	// Service-account credentials (if any) are parsed eagerly so a
	// malformed key fails at construction, not mid-push.
	credJSON := cfg.CredentialsJSON
	if len(credJSON) == 0 && cfg.CredentialsFile != "" {
		data, err := os.ReadFile(cfg.CredentialsFile)
		if err != nil {
			return nil, fmt.Errorf("offload: gcs: read credentials file: %w", err)
		}
		credJSON = data
	}
	if len(credJSON) > 0 {
		sa, err := parseServiceAccount(credJSON)
		if err != nil {
			return nil, err
		}
		b.sa = sa
	}
	b.tokenURI = cfg.TokenURI
	if b.tokenURI == "" {
		b.tokenURI = cfg.TokenURL
	}
	if b.tokenURI == "" && b.sa != nil {
		b.tokenURI = b.sa.tokenURI
	}
	if b.tokenURI == "" {
		b.tokenURI = defaultGCSTokenURI
	}

	if cfg.AccessKeyID != "" {
		b.hasHMAC = true
		b.hmacSigner = sigv4Signer{
			creds: awsCredentials{
				accessKeyID:     cfg.AccessKeyID,
				secretAccessKey: cfg.SecretAccessKey,
				sessionToken:    cfg.SessionToken,
			},
			region:  "auto",
			service: "s3",
			now:     b.nowFunc,
		}
	}

	b.store = &xmlObjectStore{
		kind:            "gcs",
		bucket:          cfg.Bucket,
		prefix:          strings.Trim(cfg.Prefix, "/"),
		endpoint:        endpoint,
		forcePathStyle:  true, // GCS XML API is addressed path-style
		partSize:        normalizePartSize(cfg.PartSize, customEndpoint),
		maxRetries:      normalizeMaxRetries(cfg.MaxRetries),
		client:          client,
		signer:          gcsSigner{b: b},
		listV2:          false, // GCS XML uses v1 marker pagination
		unsignedPayload: cfg.UnsignedPayload,
		backoffBase:     100 * time.Millisecond,
		opTimeout:       defaultOpTimeout,
		metaPrefix:      "x-goog-meta-",
		writeHeaders:    gcsWriteHeaders(cfg),
	}
	b.store.scheme = scheme
	b.store.host = host
	return b, nil
}

func (b *GCSBackend) nowFunc() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

func (b *GCSBackend) Push(key string, reader io.Reader) error {
	return b.PushContext(context.Background(), key, reader)
}

func (b *GCSBackend) PushContext(ctx context.Context, key string, reader io.Reader) error {
	return b.store.push(ctx, key, reader, pushOptions{})
}

// PushWithMetadata uploads reader and attaches user metadata
// (sent as x-goog-meta-*).
func (b *GCSBackend) PushWithMetadata(ctx context.Context, key string, reader io.Reader, meta map[string]string) error {
	return b.store.push(ctx, key, reader, pushOptions{meta: meta})
}

// Head returns size and user metadata for key without downloading it.
func (b *GCSBackend) Head(ctx context.Context, key string) (ObjectInfo, error) {
	return b.store.head(ctx, key)
}

// gcsWriteHeaders builds the CMEK / storage-class headers.
func gcsWriteHeaders(cfg GCSConfig) map[string]string {
	h := map[string]string{}
	if cfg.KMSKeyName != "" {
		h["x-goog-encryption-kms-key-name"] = cfg.KMSKeyName
	}
	if cfg.StorageClass != "" {
		h["x-goog-storage-class"] = cfg.StorageClass
	}
	return h
}

func (b *GCSBackend) List(prefix string) ([]string, error) {
	return b.ListContext(context.Background(), prefix)
}

func (b *GCSBackend) ListContext(ctx context.Context, prefix string) ([]string, error) {
	return b.store.list(ctx, prefix)
}

func (b *GCSBackend) Pull(key string, writer io.Writer) error {
	return b.PullContext(context.Background(), key, writer)
}

func (b *GCSBackend) PullContext(ctx context.Context, key string, writer io.Writer) error {
	return b.store.pull(ctx, key, writer)
}

func (b *GCSBackend) PullRange(ctx context.Context, key string, offset, length int64, w io.Writer) error {
	return b.store.pullRange(ctx, key, offset, length, w)
}

func (b *GCSBackend) Delete(key string) error {
	return b.DeleteContext(context.Background(), key)
}

func (b *GCSBackend) DeleteContext(ctx context.Context, key string) error {
	return b.store.delete(ctx, key)
}

var (
	_ Backend        = (*GCSBackend)(nil)
	_ ContextBackend = (*GCSBackend)(nil)
	_ RangeBackend   = (*GCSBackend)(nil)
)

// ---- auth ----

type gcsSigner struct{ b *GCSBackend }

func (s gcsSigner) sign(ctx context.Context, req *http.Request, payloadHash string) error {
	b := s.b
	if b.hasBearerSource() {
		tok, err := b.bearerToken(ctx)
		if err != nil {
			return err
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
			return nil
		}
	}
	if b.hasHMAC {
		return b.hmacSigner.sign(ctx, req, payloadHash)
	}
	return nil
}

func (b *GCSBackend) hasBearerSource() bool {
	return b.cfg.AccessToken != "" || b.cfg.TokenSource != nil || b.cfg.TokenFunc != nil ||
		b.sa != nil || b.cfg.UseMetadataServer
}

// bearerToken resolves an OAuth2 access token according to the
// configured mode, using a cached token for the service-account and
// metadata-server modes.
func (b *GCSBackend) bearerToken(ctx context.Context) (string, error) {
	if b.cfg.AccessToken != "" {
		return b.cfg.AccessToken, nil
	}
	if b.cfg.TokenSource != nil {
		return b.cfg.TokenSource.Token()
	}
	if b.cfg.TokenFunc != nil {
		return b.cfg.TokenFunc()
	}
	if b.sa != nil {
		return b.cachedTokenFetch(ctx, func(ctx context.Context) (string, int, error) {
			return b.exchangeServiceAccount(ctx)
		})
	}
	if b.cfg.UseMetadataServer {
		return b.cachedTokenFetch(ctx, func(ctx context.Context) (string, int, error) {
			return b.fetchMetadataToken(ctx)
		})
	}
	return "", nil
}

func (b *GCSBackend) cachedTokenFetch(ctx context.Context, fetch func(context.Context) (string, int, error)) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cachedToken != "" && b.nowFunc().Before(b.cachedUntil) {
		return b.cachedToken, nil
	}
	tok, expiresIn, err := fetch(ctx)
	if err != nil {
		return "", err
	}
	if tok == "" {
		return "", errors.New("offload: gcs: empty access token")
	}
	dur := time.Duration(expiresIn) * time.Second
	if dur <= 0 {
		dur = time.Hour
	}
	// Refresh slightly before expiry, but never sooner than half the
	// token lifetime (keeps short-lived test tokens cacheable).
	margin := dur / 10
	if margin > 30*time.Second {
		margin = 30 * time.Second
	}
	b.cachedToken = tok
	b.cachedUntil = b.nowFunc().Add(dur - margin)
	return tok, nil
}

func (b *GCSBackend) httpClient() *http.Client {
	if b.cfg.HTTPClient != nil {
		return b.cfg.HTTPClient
	}
	return http.DefaultClient
}

// exchangeServiceAccount builds an RS256 JWT assertion and exchanges it
// at the token endpoint for an access token.
func (b *GCSBackend) exchangeServiceAccount(ctx context.Context) (string, int, error) {
	assertion, err := b.jwtAssertion()
	if err != nil {
		return "", 0, err
	}
	form := url.Values{}
	form.Set("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
	form.Set("assertion", assertion)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.tokenURI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("offload: gcs: token exchange: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("offload: gcs: token exchange status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var tr oauthTokenResponse
	if err := json.Unmarshal(body, &tr); err != nil {
		return "", 0, fmt.Errorf("offload: gcs: parse token response: %w", err)
	}
	return tr.AccessToken, tr.ExpiresIn, nil
}

func (b *GCSBackend) jwtAssertion() (string, error) {
	sa := b.sa
	if sa == nil {
		return "", errors.New("offload: gcs: no service account configured")
	}
	now := b.nowFunc().Unix()
	scope := gcsScope
	if len(b.cfg.Scopes) > 0 {
		scope = strings.Join(b.cfg.Scopes, " ")
	}
	header := map[string]any{"alg": "RS256", "typ": "JWT"}
	if sa.keyID != "" {
		header["kid"] = sa.keyID
	}
	claims := map[string]any{
		"iss":   sa.clientEmail,
		"scope": scope,
		"aud":   b.tokenURI,
		"exp":   now + 3600,
		"iat":   now,
	}
	enc := base64.RawURLEncoding
	hb, err := json.Marshal(header)
	if err != nil {
		return "", err
	}
	cb, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	unsigned := enc.EncodeToString(hb) + "." + enc.EncodeToString(cb)
	digest := sha256.Sum256([]byte(unsigned))
	sig, err := rsa.SignPKCS1v15(rand.Reader, sa.privateKey, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("offload: gcs: sign jwt assertion: %w", err)
	}
	return unsigned + "." + enc.EncodeToString(sig), nil
}

func (b *GCSBackend) fetchMetadataToken(ctx context.Context) (string, int, error) {
	tokenURL := metadataTokenURL(b.metadataURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tokenURL, nil)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("offload: gcs: metadata server token: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("offload: gcs: metadata server token status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var tr oauthTokenResponse
	if err := json.Unmarshal(body, &tr); err != nil {
		return "", 0, fmt.Errorf("offload: gcs: parse metadata token response: %w", err)
	}
	return tr.AccessToken, tr.ExpiresIn, nil
}

func metadataTokenURL(base string) string {
	base = strings.TrimRight(base, "/")
	if strings.HasSuffix(base, "/token") {
		return base
	}
	return base + defaultGCSMetadataToken
}

func parseServiceAccount(data []byte) (*serviceAccount, error) {
	var raw struct {
		Type         string `json:"type"`
		ClientEmail  string `json:"client_email"`
		PrivateKey   string `json:"private_key"`
		PrivateKeyID string `json:"private_key_id"`
		TokenURI     string `json:"token_uri"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("offload: gcs: parse credentials json: %w", err)
	}
	if raw.ClientEmail == "" {
		return nil, errors.New("offload: gcs: credentials missing client_email")
	}
	if raw.PrivateKey == "" {
		return nil, errors.New("offload: gcs: credentials missing private_key")
	}
	key, err := parseRSAPrivateKeyPEM(raw.PrivateKey)
	if err != nil {
		return nil, err
	}
	return &serviceAccount{
		clientEmail: raw.ClientEmail,
		privateKey:  key,
		keyID:       raw.PrivateKeyID,
		tokenURI:    raw.TokenURI,
	}, nil
}

func parseRSAPrivateKeyPEM(pemStr string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemStr))
	if block == nil {
		return nil, errors.New("offload: gcs: credentials private_key is not valid PEM")
	}
	if parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := parsed.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("offload: gcs: credentials private_key is not an RSA key")
		}
		return rsaKey, nil
	}
	rsaKey, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("offload: gcs: parse private_key: %w", err)
	}
	return rsaKey, nil
}
