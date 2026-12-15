package clusterbench

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// S3SimConfig configures a local S3-compatible conditional CAS HTTP server.
type S3SimConfig struct {
	PutLatency time.Duration
	GetLatency time.Duration
}

// S3FaultConfig configures transient fault injection in S3Sim (used by Jepsen
// s3-fault nemesis scenarios).
type S3FaultConfig struct {
	ExtraPutLatency time.Duration `json:"extra_put_latency,omitempty"`
	ExtraGetLatency time.Duration `json:"extra_get_latency,omitempty"`
	Error503Rate    float64       `json:"error_503_rate,omitempty"`
	Error412Rate    float64       `json:"error_412_rate,omitempty"`
	FailAll503      bool          `json:"fail_all_503,omitempty"`
	Seed            int64         `json:"seed,omitempty"`
}

// S3SimStats reports atomic object-store counters for telemetry and scorecards.
type S3SimStats struct {
	PutCount         int64 `json:"put_count"`
	GetCount         int64 `json:"get_count"`
	RangeCount       int64 `json:"range_count"`
	ListCount        int64 `json:"list_count"`
	DeleteCount      int64 `json:"delete_count"`
	Conflict412Count int64 `json:"conflict_412_count"`
	Fault503Count    int64 `json:"fault_503_count"`
	BytesWritten     int64 `json:"bytes_written"`
	BytesRead        int64 `json:"bytes_read"`
}

type s3Object struct {
	data         []byte
	etag         string
	contentType  string
	lastModified time.Time
}

// S3Sim is a real TCP HTTP/1.1 S3-compatible conditional CAS object server.
// It supports:
//   - PUT with If-None-Match: * (atomic create-if-absent -> HTTP 412)
//   - PUT with If-Match: <etag> (atomic CAS -> HTTP 412 on mismatch/missing)
//   - GET, HEAD, DELETE
//   - HTTP 206 Range reads (bytes=start-end, bytes=start-, bytes=-suffix)
//   - ListObjectsV2 (?list-type=2&prefix=...&continuation-token=...&max-keys=...)
//   - Configurable PutLatency / GetLatency + Jepsen s3-fault injection
//   - Full compatibility with treedb.dev/objstore.NewHTTPBackend
type S3Sim struct {
	ln     net.Listener
	srv    *http.Server
	urlStr string

	putLatNS atomic.Int64
	getLatNS atomic.Int64

	putCount         atomic.Int64
	getCount         atomic.Int64
	rangeCount       atomic.Int64
	listCount        atomic.Int64
	deleteCount      atomic.Int64
	conflict412Count atomic.Int64
	fault503Count    atomic.Int64
	bytesWritten     atomic.Int64
	bytesRead        atomic.Int64

	faultMu sync.Mutex
	fault   S3FaultConfig
	rng     *rand.Rand

	mu      sync.RWMutex
	objects map[string]s3Object
}

// NewS3Sim starts a local TCP S3Sim HTTP server on 127.0.0.1:0.
func NewS3Sim(cfg S3SimConfig) (*S3Sim, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("s3sim: listen: %w", err)
	}
	s := &S3Sim{
		ln:      ln,
		urlStr:  "http://" + ln.Addr().String(),
		objects: make(map[string]s3Object),
		rng:     rand.New(rand.NewSource(1)),
	}
	s.SetLatency(cfg.PutLatency, cfg.GetLatency)
	s.srv = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = s.srv.Serve(ln)
	}()
	return s, nil
}

// URL returns the base HTTP URL (e.g. "http://127.0.0.1:12345").
func (s *S3Sim) URL() string { return s.urlStr }

// SetLatency dynamically updates simulated PUT/DELETE and GET/HEAD/Range latencies.
func (s *S3Sim) SetLatency(putLatency, getLatency time.Duration) {
	if putLatency < 0 {
		putLatency = 0
	}
	if getLatency < 0 {
		getLatency = 0
	}
	s.putLatNS.Store(putLatency.Nanoseconds())
	s.getLatNS.Store(getLatency.Nanoseconds())
}

// SetFaultInjection enables transient HTTP 503/412 or extra-latency faults.
func (s *S3Sim) SetFaultInjection(cfg S3FaultConfig) {
	s.faultMu.Lock()
	s.fault = cfg
	seed := cfg.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	s.rng = rand.New(rand.NewSource(seed))
	s.faultMu.Unlock()
}

// ClearFaults disables all active fault injection.
func (s *S3Sim) ClearFaults() {
	s.faultMu.Lock()
	s.fault = S3FaultConfig{}
	s.faultMu.Unlock()
}

// Stats returns a point-in-time snapshot of all S3Sim atomic counters.
func (s *S3Sim) Stats() S3SimStats {
	return S3SimStats{
		PutCount:         s.putCount.Load(),
		GetCount:         s.getCount.Load(),
		RangeCount:       s.rangeCount.Load(),
		ListCount:        s.listCount.Load(),
		DeleteCount:      s.deleteCount.Load(),
		Conflict412Count: s.conflict412Count.Load(),
		Fault503Count:    s.fault503Count.Load(),
		BytesWritten:     s.bytesWritten.Load(),
		BytesRead:        s.bytesRead.Load(),
	}
}

// Close shuts down the HTTP server and closes its listener.
func (s *S3Sim) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return s.srv.Shutdown(ctx)
}

func (s *S3Sim) checkFault(isWrite bool) (extraLat time.Duration, inject503 bool, inject412 bool) {
	s.faultMu.Lock()
	defer s.faultMu.Unlock()
	if isWrite {
		extraLat = s.fault.ExtraPutLatency
	} else {
		extraLat = s.fault.ExtraGetLatency
	}
	if s.fault.FailAll503 {
		return extraLat, true, false
	}
	if s.fault.Error503Rate > 0 && s.rng.Float64() < s.fault.Error503Rate {
		return extraLat, true, false
	}
	if isWrite && s.fault.Error412Rate > 0 && s.rng.Float64() < s.fault.Error412Rate {
		return extraLat, false, true
	}
	return extraLat, false, false
}

func (s *S3Sim) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/")

	switch r.Method {
	case http.MethodPut:
		s.handlePut(w, r, key)
	case http.MethodGet:
		if r.URL.Query().Get("list-type") == "2" {
			s.handleListV2(w, r, key)
			return
		}
		s.handleGet(w, r, key, false)
	case http.MethodHead:
		s.handleGet(w, r, key, true)
	case http.MethodDelete:
		s.handleDelete(w, r, key)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *S3Sim) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	extraLat, inject503, inject412 := s.checkFault(true)
	lat := time.Duration(s.putLatNS.Load()) + extraLat
	if err := SleepContext(r.Context(), lat); err != nil {
		return
	}
	if inject503 {
		s.fault503Count.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `<Error><Code>ServiceUnavailable</Code></Error>`)
		return
	}
	if inject412 {
		s.conflict412Count.Add(1)
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code></Error>`)
		return
	}

	ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))

	sum := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(sum[:16]) + `"`
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/octet-stream"
	}

	s.mu.Lock()
	existing, exists := s.objects[key]
	if ifNoneMatch == "*" && exists {
		s.mu.Unlock()
		s.conflict412Count.Add(1)
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code></Error>`)
		return
	}
	if ifMatch != "" {
		if !exists || normalizeETag(existing.etag) != normalizeETag(ifMatch) {
			s.mu.Unlock()
			s.conflict412Count.Add(1)
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code></Error>`)
			return
		}
	}
	cp := make([]byte, len(body))
	copy(cp, body)
	s.objects[key] = s3Object{
		data:         cp,
		etag:         etag,
		contentType:  ct,
		lastModified: time.Now().UTC(),
	}
	s.mu.Unlock()

	s.putCount.Add(1)
	s.bytesWritten.Add(int64(len(body)))

	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
}

func (s *S3Sim) handleGet(w http.ResponseWriter, r *http.Request, key string, headOnly bool) {
	extraLat, inject503, _ := s.checkFault(false)
	lat := time.Duration(s.getLatNS.Load()) + extraLat
	if err := SleepContext(r.Context(), lat); err != nil {
		return
	}
	if inject503 {
		s.fault503Count.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		if !headOnly {
			_, _ = io.WriteString(w, `<Error><Code>ServiceUnavailable</Code></Error>`)
		}
		return
	}

	s.mu.RLock()
	obj, exists := s.objects[key]
	s.mu.RUnlock()
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		if !headOnly {
			_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
		}
		return
	}

	w.Header().Set("ETag", obj.etag)
	w.Header().Set("Content-Type", obj.contentType)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Last-Modified", obj.lastModified.Format(http.TimeFormat))

	if headOnly {
		s.getCount.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		return
	}

	rangeHdr := strings.TrimSpace(r.Header.Get("Range"))
	if rangeHdr != "" {
		start, end, ok := parseByteRange(rangeHdr, int64(len(obj.data)))
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(obj.data)))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		slice := obj.data[start : end+1]
		s.rangeCount.Add(1)
		s.bytesRead.Add(int64(len(slice)))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
		return
	}

	s.getCount.Add(1)
	s.bytesRead.Add(int64(len(obj.data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(obj.data)
}

func (s *S3Sim) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	extraLat, inject503, _ := s.checkFault(true)
	lat := time.Duration(s.putLatNS.Load()) + extraLat
	if err := SleepContext(r.Context(), lat); err != nil {
		return
	}
	if inject503 {
		s.fault503Count.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	s.mu.Lock()
	delete(s.objects, key)
	s.mu.Unlock()
	s.deleteCount.Add(1)
	w.WriteHeader(http.StatusNoContent)
}

type listBucketResultXML struct {
	XMLName               xml.Name          `xml:"ListBucketResult"`
	Name                  string            `xml:"Name"`
	Prefix                string            `xml:"Prefix"`
	KeyCount              int               `xml:"KeyCount"`
	MaxKeys               int               `xml:"MaxKeys"`
	IsTruncated           bool              `xml:"IsTruncated"`
	NextContinuationToken string            `xml:"NextContinuationToken,omitempty"`
	Contents              []listContentsXML `xml:"Contents"`
}

type listContentsXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

func (s *S3Sim) handleListV2(w http.ResponseWriter, r *http.Request, bucketPath string) {
	extraLat, inject503, _ := s.checkFault(false)
	lat := time.Duration(s.getLatNS.Load()) + extraLat
	if err := SleepContext(r.Context(), lat); err != nil {
		return
	}
	if inject503 {
		s.fault503Count.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	q := r.URL.Query()
	prefix := q.Get("prefix")
	contToken := q.Get("continuation-token")
	maxKeys := 1000
	if mk := q.Get("max-keys"); mk != "" {
		if parsed, err := strconv.Atoi(mk); err == nil && parsed > 0 {
			maxKeys = parsed
		}
	}

	bucketPrefix := strings.TrimSuffix(bucketPath, "/")
	fullPrefix := prefix
	if bucketPrefix != "" {
		fullPrefix = bucketPrefix + "/" + prefix
	}

	s.mu.RLock()
	matched := make([]listContentsXML, 0)
	for k, obj := range s.objects {
		if !strings.HasPrefix(k, fullPrefix) {
			continue
		}
		relKey := k
		if bucketPrefix != "" {
			relKey = strings.TrimPrefix(k, bucketPrefix+"/")
		}
		if contToken != "" && relKey <= contToken {
			continue
		}
		matched = append(matched, listContentsXML{
			Key:          relKey,
			LastModified: obj.lastModified.Format(time.RFC3339),
			ETag:         obj.etag,
			Size:         int64(len(obj.data)),
		})
	}
	s.mu.RUnlock()

	sort.Slice(matched, func(i, j int) bool {
		return matched[i].Key < matched[j].Key
	})

	isTruncated := false
	nextToken := ""
	if len(matched) > maxKeys {
		isTruncated = true
		matched = matched[:maxKeys]
		nextToken = matched[len(matched)-1].Key
	}

	s.listCount.Add(1)
	res := listBucketResultXML{
		Name:                  bucketPrefix,
		Prefix:                prefix,
		KeyCount:              len(matched),
		MaxKeys:               maxKeys,
		IsTruncated:           isTruncated,
		NextContinuationToken: nextToken,
		Contents:              matched,
	}
	raw, err := xml.Marshal(res)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func normalizeETag(etag string) string {
	return strings.Trim(strings.TrimSpace(etag), `"`)
}

func parseByteRange(hdr string, total int64) (int64, int64, bool) {
	if total <= 0 || !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimPrefix(hdr, "bytes=")
	if strings.Contains(spec, ",") {
		// Multi-range not needed; reject cleanly.
		return 0, 0, false
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	if parts[0] == "" {
		// Suffix byte range: bytes=-N
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= total {
			return 0, total - 1, true
		}
		return total - suffix, total - 1, true
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || start < 0 || start >= total {
		return 0, 0, false
	}
	if parts[1] == "" {
		return start, total - 1, true
	}
	end, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || end < start {
		return 0, 0, false
	}
	if end >= total {
		end = total - 1
	}
	return start, end, true
}

// S3ObjectInfo describes an entry returned by S3Client.List.
type S3ObjectInfo struct {
	Key  string
	Size int64
	ETag string
}

// S3ClientStats captures client-side S3 API call and payload byte counters so
// drivers targeting an external ObjStoreURL still report accurate wire-byte and
// object-store request telemetry.
type S3ClientStats struct {
	PutCount         int64 `json:"put_count"`
	GetCount         int64 `json:"get_count"`
	RangeCount       int64 `json:"range_count"`
	HeadCount        int64 `json:"head_count"`
	ListCount        int64 `json:"list_count"`
	DeleteCount      int64 `json:"delete_count"`
	Conflict412Count int64 `json:"conflict_412_count"`
	BytesSent        int64 `json:"bytes_sent"`
	BytesRecv        int64 `json:"bytes_recv"`
}

// S3Client is a lightweight zero-dependency HTTP client for S3Sim (and any
// standard S3-compatible conditional PUT endpoint).
type S3Client struct {
	BaseURL string
	HTTP    *http.Client

	putCount         atomic.Int64
	getCount         atomic.Int64
	rangeCount       atomic.Int64
	headCount        atomic.Int64
	listCount        atomic.Int64
	deleteCount      atomic.Int64
	conflict412Count atomic.Int64
	bytesSent        atomic.Int64
	bytesRecv        atomic.Int64
}

// Stats returns a point-in-time snapshot of client-side S3 counters.
func (c *S3Client) Stats() S3ClientStats {
	return S3ClientStats{
		PutCount:         c.putCount.Load(),
		GetCount:         c.getCount.Load(),
		RangeCount:       c.rangeCount.Load(),
		HeadCount:        c.headCount.Load(),
		ListCount:        c.listCount.Load(),
		DeleteCount:      c.deleteCount.Load(),
		Conflict412Count: c.conflict412Count.Load(),
		BytesSent:        c.bytesSent.Load(),
		BytesRecv:        c.bytesRecv.Load(),
	}
}

type countingReadCloser struct {
	rc      io.ReadCloser
	counter *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		c.counter.Add(int64(n))
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}

type s3CountingTransport struct {
	base             http.RoundTripper
	putCount         *atomic.Int64
	getCount         *atomic.Int64
	rangeCount       *atomic.Int64
	headCount        *atomic.Int64
	listCount        *atomic.Int64
	deleteCount      *atomic.Int64
	conflict412Count *atomic.Int64
	bytesSent        *atomic.Int64
	bytesRecv        *atomic.Int64
}

func (t *s3CountingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	switch req.Method {
	case http.MethodPut:
		t.putCount.Add(1)
		if req.ContentLength >= 0 {
			t.bytesSent.Add(req.ContentLength)
		} else if req.Body != nil {
			reqCopy := req.Clone(req.Context())
			reqCopy.Body = &countingReadCloser{rc: req.Body, counter: t.bytesSent}
			req = reqCopy
		}
	case http.MethodGet:
		if req.URL != nil && req.URL.Query().Get("list-type") == "2" {
			t.listCount.Add(1)
		} else {
			t.getCount.Add(1)
			if req.Header.Get("Range") != "" {
				t.rangeCount.Add(1)
			}
		}
	case http.MethodHead:
		t.headCount.Add(1)
	case http.MethodDelete:
		t.deleteCount.Add(1)
	}

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if req.Method == http.MethodPut && resp.StatusCode == http.StatusPreconditionFailed {
		t.conflict412Count.Add(1)
	}
	if resp.Body != nil && req.Method != http.MethodHead {
		resp.Body = &countingReadCloser{rc: resp.Body, counter: t.bytesRecv}
	}
	return resp, nil
}

// NewS3Client creates a pooled, instrumented HTTP client targeting baseURL.
// Passing c.HTTP to external HTTP object-store clients (such as
// treedb.dev/objstore.NewHTTPBackend) automatically records all PUT/GET/Range/
// HEAD/List/Delete counts and payload bytes in c.Stats().
func NewS3Client(baseURL string) *S3Client {
	c := &S3Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
	}
	baseTr := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     60 * time.Second,
	}
	c.HTTP = &http.Client{
		Transport: &s3CountingTransport{
			base:             baseTr,
			putCount:         &c.putCount,
			getCount:         &c.getCount,
			rangeCount:       &c.rangeCount,
			headCount:        &c.headCount,
			listCount:        &c.listCount,
			deleteCount:      &c.deleteCount,
			conflict412Count: &c.conflict412Count,
			bytesSent:        &c.bytesSent,
			bytesRecv:        &c.bytesRecv,
		},
	}
	return c
}

func (c *S3Client) keyURL(key string) string {
	key = strings.TrimPrefix(key, "/")
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return c.BaseURL + "/" + strings.Join(parts, "/")
}

// Put unconditionally stores data at key.
func (c *S3Client) Put(ctx context.Context, key string, data []byte) (string, error) {
	return c.putCond(ctx, key, data, "", "")
}

// PutIfNoneMatch atomically creates key only if it does not already exist.
// Returns ErrPreconditionFail on HTTP 412.
func (c *S3Client) PutIfNoneMatch(ctx context.Context, key string, data []byte) (string, error) {
	return c.putCond(ctx, key, data, "*", "")
}

// PutIfMatch atomically replaces key only if its current ETag matches etag.
// Returns ErrPreconditionFail on HTTP 412.
func (c *S3Client) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	return c.putCond(ctx, key, data, "", etag)
}

func (c *S3Client) putCond(ctx context.Context, key string, data []byte, ifNoneMatch, ifMatch string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.keyURL(key), bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	req.ContentLength = int64(len(data))
	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}
	if ifMatch != "" {
		req.Header.Set("If-Match", ifMatch)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusPreconditionFailed {
		return "", ErrPreconditionFail
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("s3client: PUT %q status %d", key, resp.StatusCode)
	}
	return resp.Header.Get("ETag"), nil
}

// Get retrieves the full object at key and its ETag.
func (c *S3Client) Get(ctx context.Context, key string) ([]byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.keyURL(key), nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, "", ErrObjectNotFound
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, "", fmt.Errorf("s3client: GET %q status %d", key, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	return body, resp.Header.Get("ETag"), nil
}

// GetRange retrieves [offset, offset+length-1] via HTTP 206 Partial Content.
func (c *S3Client) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, string, error) {
	if length <= 0 {
		return nil, "", errors.New("s3client: GetRange length must be > 0")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.keyURL(key), nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, "", ErrObjectNotFound
	}
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, "", fmt.Errorf("s3client: Range GET %q status %d", key, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	return body, resp.Header.Get("ETag"), nil
}

// Head queries object size and ETag without transferring the payload.
func (c *S3Client) Head(ctx context.Context, key string) (int64, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, c.keyURL(key), nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound {
		return 0, "", ErrObjectNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return 0, "", fmt.Errorf("s3client: HEAD %q status %d", key, resp.StatusCode)
	}
	return resp.ContentLength, resp.Header.Get("ETag"), nil
}

// Delete removes key from the object store.
func (c *S3Client) Delete(ctx context.Context, key string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.keyURL(key), nil)
	if err != nil {
		return err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	return fmt.Errorf("s3client: DELETE %q status %d", key, resp.StatusCode)
}

// List enumerates all objects with prefix using paginated S3 ListObjectsV2.
func (c *S3Client) List(ctx context.Context, prefix string) ([]S3ObjectInfo, error) {
	var out []S3ObjectInfo
	cont := ""
	for {
		q := url.Values{}
		q.Set("list-type", "2")
		if prefix != "" {
			q.Set("prefix", prefix)
		}
		if cont != "" {
			q.Set("continuation-token", cont)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/?"+q.Encode(), nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.HTTP.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("s3client: ListObjectsV2 status %d", resp.StatusCode)
		}
		var parsed listBucketResultXML
		if err := xml.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("s3client: decode ListObjectsV2: %w", err)
		}
		for _, item := range parsed.Contents {
			out = append(out, S3ObjectInfo{
				Key:  item.Key,
				Size: item.Size,
				ETag: item.ETag,
			})
		}
		if !parsed.IsTruncated || parsed.NextContinuationToken == "" {
			break
		}
		cont = parsed.NextContinuationToken
	}
	return out, nil
}
