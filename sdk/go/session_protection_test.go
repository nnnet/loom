package loom

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
)

// protectionStore is a SessionProtectionStore whose failures a test sets and whose
// calls it counts.
type protectionStore struct {
	mu      sync.Mutex
	state   SessionProtectionState
	readErr error
	markErr error
	// dropMark makes Mark answer nil and store nothing.
	dropMark     bool
	reads, marks int
}

func cleanStore() *protectionStore { return &protectionStore{state: SessionClean} }

func (s *protectionStore) Read() (SessionProtectionState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	if s.readErr != nil {
		return "", s.readErr
	}
	return s.state, nil
}

func (s *protectionStore) Mark() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marks++
	if s.markErr != nil {
		return s.markErr
	}
	if !s.dropMark {
		s.state = SessionProtected
	}
	return nil
}

func (s *protectionStore) snapshot() (state SessionProtectionState, reads, marks int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state, s.reads, s.marks
}

// protectionRequest is one request a protection test server received.
type protectionRequest struct {
	path   string
	query  url.Values
	header http.Header
	body   []byte
}

type protectionServer struct {
	*httptest.Server
	mu   sync.Mutex
	seen []protectionRequest
}

func (s *protectionServer) requests() []protectionRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.seen)
}

// serveProtection records each request and answers it with answer; n counts the
// requests from 1.
func serveProtection(
	t *testing.T, answer func(n int, w http.ResponseWriter, r protectionRequest),
) *protectionServer {
	t.Helper()
	s := &protectionServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		request := protectionRequest{path: r.URL.Path, query: r.URL.Query(), header: r.Header.Clone(), body: body}
		s.mu.Lock()
		s.seen = append(s.seen, request)
		n := len(s.seen)
		s.mu.Unlock()
		answer(n, w, request)
	}))
	t.Cleanup(s.Close)
	return s
}

// answerRoute answers each route with a clean answer of the shape its method decodes.
func answerRoute(w http.ResponseWriter, r protectionRequest) {
	switch r.path {
	case "/v1/knowledge.upload":
		digest := sha256.Sum256(r.body)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"upload_id": "upload-1", "namespace": "support", "filename": r.query.Get("filename"),
			"format": "text", "expires_at": "later", "size": len(r.body), "sha256": hex.EncodeToString(digest[:]),
		})
	case "/v1/knowledge.download":
		_, _ = io.WriteString(w, "document bytes")
	case "/v1/memory.set":
		_, _ = io.WriteString(w, `{"memory_id":"m-1","version":1,"content_sha256":"abc","status":"active","noop":false}`)
	case "/v1/memory.search":
		_, _ = io.WriteString(w, `{"results":[]}`)
	default:
		_, _ = io.WriteString(w, `{"found":false}`)
	}
}

func cleanRoutes(_ int, w http.ResponseWriter, r protectionRequest) { answerRoute(w, r) }

// protectionClient is a client of srv with a short backoff; a nil store sets no store.
func protectionClient(srv *protectionServer, store *protectionStore, declare bool) *Client {
	cfg := Config{
		BaseURL: srv.URL, APIKey: "tok", Org: "acme", Namespace: "support", Agent: "assistant",
		Retry: fastRetry(), DeclareSessionProtection: declare,
	}
	if store != nil {
		cfg.SessionProtection = store
	}
	return New(cfg)
}

const busyAnswer = `{"detail":{"code":"BACKEND_UNAVAILABLE","message":"busy","retryable":true}}`

// callEveryRoute makes one call on each route a request can take: two JSON operations,
// both file routes, a run-bound client, and a call answered 503 and then 200.
func callEveryRoute(t *testing.T, c *Client) {
	t.Helper()
	ctx := context.Background()
	if _, err := c.Get(ctx, "key"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Context.Pack(ctx, "what changed"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Knowledge.UploadBytes(ctx, []byte("notes"), "notes.txt"); err != nil {
		t.Fatal(err)
	}
	if raw, err := c.Knowledge.DownloadBytes(ctx, "repo://notes"); err != nil || string(raw) != "document bytes" {
		t.Fatalf("download: %q %v", raw, err)
	}
	if _, err := c.WithRun("run-1").Get(ctx, "key"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Search(ctx, "deploy window", nil); err != nil {
		t.Fatal(err)
	}
}

// everyRoute answers memory.search 503 once, and every other request cleanly.
func everyRoute() func(int, http.ResponseWriter, protectionRequest) {
	var busy sync.Once
	return func(_ int, w http.ResponseWriter, r protectionRequest) {
		refused := false
		if r.path == "/v1/memory.search" {
			busy.Do(func() { refused = true })
		}
		if refused {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, busyAnswer)
			return
		}
		answerRoute(w, r)
	}
}

const everyRouteRequests = 7

func TestDeclaredClientSendsOneHeaderOnEveryRoute(t *testing.T) {
	srv := serveProtection(t, everyRoute())
	callEveryRoute(t, protectionClient(srv, cleanStore(), true))

	seen := srv.requests()
	if len(seen) != everyRouteRequests {
		t.Fatalf("requests = %d, want %d", len(seen), everyRouteRequests)
	}
	for _, r := range seen {
		if got := r.header.Values("X-Loom-Session-Protection"); !slices.Equal(got, []string{"v1"}) {
			t.Errorf("%s (retry count %s): declaration = %q, want one v1",
				r.path, r.header.Get("X-Loom-Retry-Count"), got)
		}
	}
	if last := seen[len(seen)-1]; last.path != "/v1/memory.search" || last.header.Get("X-Loom-Retry-Count") != "1" {
		t.Errorf("last request = %s with retry count %s, want the resent search",
			last.path, last.header.Get("X-Loom-Retry-Count"))
	}
}

func TestStoreWithoutDeclarationSendsNoHeader(t *testing.T) {
	for name, store := range map[string]*protectionStore{"store alone": cleanStore(), "neither field": nil} {
		t.Run(name, func(t *testing.T) {
			srv := serveProtection(t, everyRoute())
			callEveryRoute(t, protectionClient(srv, store, false))

			seen := srv.requests()
			if len(seen) != everyRouteRequests {
				t.Fatalf("requests = %d, want %d", len(seen), everyRouteRequests)
			}
			for _, r := range seen {
				if got := r.header.Values("X-Loom-Session-Protection"); len(got) != 0 {
					t.Errorf("%s: declaration = %q, want none", r.path, got)
				}
			}
		})
	}
}

func TestDeclarationWithoutStoreIsRefusedBeforeAnyRequest(t *testing.T) {
	srv := serveProtection(t, cleanRoutes)
	c := protectionClient(srv, nil, true)
	ctx := context.Background()

	_, getErr := c.Get(ctx, "key")
	raw, downloadErr := c.Knowledge.DownloadBytes(ctx, "repo://notes")
	_, boundErr := c.WithRun("run-1").Get(ctx, "key")

	for name, err := range map[string]error{"get": getErr, "download": downloadErr, "run-bound get": boundErr} {
		if !errors.Is(err, errDeclareNeedsStore) {
			t.Errorf("%s: err = %v, want the declaration refused", name, err)
		}
	}
	if raw != nil {
		t.Errorf("download returned %q", raw)
	}
	if getErr.Error() != "memory.get: loom: Config.DeclareSessionProtection needs Config.SessionProtection" {
		t.Errorf("message = %q", getErr)
	}
	if seen := srv.requests(); len(seen) != 0 {
		t.Errorf("the server saw %d requests, want none", len(seen))
	}
}

const mirroredAnswer = `{"found":true,"value":"text of a private source","mirrored":true}`

func TestMirroredAnswerMarksBeforeReturn(t *testing.T) {
	srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
		_, _ = io.WriteString(w, mirroredAnswer)
	})
	store := cleanStore()

	out, err := protectionClient(srv, store, true).Get(context.Background(), "key")
	if err != nil {
		t.Fatal(err)
	}

	if !out.Found || string(out.Value) != `"text of a private source"` {
		t.Errorf("answer = %+v", out)
	}
	if state, _, marks := store.snapshot(); state != SessionProtected || marks != 1 {
		t.Errorf("store = %s after %d marks, want protected after one", state, marks)
	}
}

// requireWithheld fails unless err is the unavailable sentinel alone: no *Error and no
// byte of the answer.
func requireWithheld(t *testing.T, op string, err error) {
	t.Helper()
	if !errors.Is(err, ErrSessionProtectionUnavailable) {
		t.Fatalf("err = %v, want the answer withheld", err)
	}
	var failure *Error
	if errors.As(err, &failure) {
		t.Errorf("the withheld answer is an *Error: %+v", failure)
	}
	if want := op + ": session protection state could not be confirmed"; err.Error() != want {
		t.Errorf("message = %q, want %q", err, want)
	}
}

func TestMirroredAnswerIsWithheldWhenMarkFails(t *testing.T) {
	srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
		_, _ = io.WriteString(w, mirroredAnswer)
	})
	store := cleanStore()
	store.markErr = errors.New("disk full at /var/lib/app")

	out, err := protectionClient(srv, store, true).Get(context.Background(), "key")

	requireWithheld(t, "memory.get", err)
	if out != nil {
		t.Errorf("answer = %+v, want none", out)
	}
}

func TestMirroredAnswerIsWithheldWhenTheStoreStillReadsClean(t *testing.T) {
	srv := serveProtection(t, func(_ int, w http.ResponseWriter, r protectionRequest) {
		if r.path == "/v1/memory.get" {
			_, _ = io.WriteString(w, mirroredAnswer)
			return
		}
		answerRoute(w, r)
	})
	store := cleanStore()
	store.dropMark = true
	c := protectionClient(srv, store, true)

	out, err := c.Get(context.Background(), "key")

	requireWithheld(t, "memory.get", err)
	if out != nil {
		t.Errorf("answer = %+v, want none", out)
	}
	// The latch holds although the store reads clean: the unconfirmed mark still stops
	// what the application sends on its own.
	_, err = c.Set(WithAutomaticCapture(context.Background()), "key", "value", nil)
	if !errors.Is(err, ErrAutomaticCaptureSuppressed) {
		t.Errorf("automatic set after the unconfirmed mark: %v", err)
	}
	if seen := srv.requests(); len(seen) != 1 {
		t.Errorf("the server saw %d requests, want the one get", len(seen))
	}
}

func TestMirroredRefusalMarksBeforeTheRetry(t *testing.T) {
	store := cleanStore()
	var atRetry SessionProtectionState
	srv := serveProtection(t, func(n int, w http.ResponseWriter, _ protectionRequest) {
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"mirrored":true,"detail":{"code":"BACKEND_UNAVAILABLE","message":"busy"}}`)
			return
		}
		atRetry, _, _ = store.snapshot()
		_, _ = io.WriteString(w, `{"found":true,"value":"second answer"}`)
	})

	out, err := protectionClient(srv, store, true).Get(context.Background(), "key")
	if err != nil {
		t.Fatal(err)
	}

	if atRetry != SessionProtected {
		t.Errorf("the store read %q when the retry arrived, want protected", atRetry)
	}
	if string(out.Value) != `"second answer"` || len(srv.requests()) != 2 {
		t.Errorf("answer = %+v after %d requests", out, len(srv.requests()))
	}
}

func TestUnobservableAnswersAreWithheldAndProtect(t *testing.T) {
	for _, test := range []struct {
		name   string
		answer func(w http.ResponseWriter)
		secret string
	}{
		{"a proxy page with 502", func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, "<html>upstream text</html>")
		}, "upstream"},
		{"an array", func(w http.ResponseWriter) { _, _ = io.WriteString(w, `["listed words"]`) }, "listed"},
		{"a string", func(w http.ResponseWriter) { _, _ = io.WriteString(w, `"quoted words"`) }, "quoted"},
		{"an empty body with 200", func(http.ResponseWriter) {}, ""},
		{"a body cut short", func(w http.ResponseWriter) {
			truncatedRefusal(w, http.StatusOK, `{"found":true,"value":"cut text"`)
		}, "cut text"},
		{"a mark that is not a Boolean", func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, `{"mirrored":"true","value":"marked text"}`)
		}, "marked text"},
		{"two values", func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, `{"value":"first words"} {"mirrored":true}`)
		}, "first words"},
	} {
		t.Run(test.name, func(t *testing.T) {
			srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) { test.answer(w) })
			store := cleanStore()

			out, err := protectionClient(srv, store, true).Get(context.Background(), "key")

			requireWithheld(t, "memory.get", err)
			if out != nil {
				t.Errorf("answer = %+v, want none", out)
			}
			if test.secret != "" && strings.Contains(err.Error(), test.secret) {
				t.Errorf("the error carries the body: %q", err)
			}
			if state, _, marks := store.snapshot(); state != SessionProtected || marks != 1 {
				t.Errorf("store = %s after %d marks, want protected after one", state, marks)
			}
			if seen := srv.requests(); len(seen) != 1 {
				t.Errorf("the server saw %d requests, want one", len(seen))
			}
		})
	}
	t.Run("an empty body with 204 marks nothing", func(t *testing.T) {
		srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
			w.WriteHeader(http.StatusNoContent)
		})
		store := cleanStore()

		_, err := protectionClient(srv, store, true).Get(context.Background(), "key")

		var failure *Error
		if !errors.As(err, &failure) || failure.Code != CodeInvalidResponse {
			t.Errorf("err = %v, want the invalid-response error of a client without a store", err)
		}
		if state, reads, marks := store.snapshot(); state != SessionClean || reads != 0 || marks != 0 {
			t.Errorf("store = %s after %d reads and %d marks, want untouched", state, reads, marks)
		}
	})
}

func TestCleanAnswersNeverCallTheStore(t *testing.T) {
	srv := serveProtection(t, cleanRoutes)
	store := cleanStore()
	c := protectionClient(srv, store, true)
	ctx := context.Background()

	if _, err := c.Set(ctx, "key", "value", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(ctx, "key"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Search(ctx, "deploy window", nil); err != nil {
		t.Fatal(err)
	}

	if state, reads, marks := store.snapshot(); state != SessionClean || reads != 0 || marks != 0 {
		t.Errorf("store = %s after %d reads and %d marks, want untouched", state, reads, marks)
	}
}

func TestANumberOfAnySizeIsNotARefusal(t *testing.T) {
	srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
		_, _ = io.WriteString(w, `{"found": true, "value": 1e999}`)
	})
	store := cleanStore()

	out, err := protectionClient(srv, store, true).Get(context.Background(), "key")
	if err != nil {
		t.Fatal(err)
	}

	if !out.Found || string(out.Value) != "1e999" {
		t.Errorf("answer = %+v", out)
	}
	if state, reads, marks := store.snapshot(); state != SessionClean || reads != 0 || marks != 0 {
		t.Errorf("store = %s after %d reads and %d marks, want untouched", state, reads, marks)
	}
}

// The depth is counted in the decoded answer, where a key written twice holds its last
// value: a first value nested past the bound does not withhold the answer.
func TestAKeyWrittenTwiceIsReadByItsLastValue(t *testing.T) {
	raw := []byte(`{"a":` + strings.Repeat("[", 512) + strings.Repeat("]", 512) + `,"a":0}`)
	if got := observedOutcome(t, raw); got != "clean" {
		t.Errorf("a first value nested past the bound: %s, want clean", got)
	}
}

func protectedStore() *protectionStore { return &protectionStore{state: SessionProtected} }

func TestAutomaticSessionContentCallIsRefusedWhileProtected(t *testing.T) {
	srv := serveProtection(t, cleanRoutes)
	c := protectionClient(srv, protectedStore(), true)
	automatic := WithAutomaticCapture(context.Background())

	out, err := c.Set(automatic, "key", "value", nil)
	if !errors.Is(err, ErrAutomaticCaptureSuppressed) || out != nil {
		t.Fatalf("automatic set = %+v, %v; want it suppressed", out, err)
	}
	if err.Error() != "memory.set: automatic session capture is suppressed" {
		t.Errorf("message = %q", err)
	}
	var failure *Error
	if errors.As(err, &failure) {
		t.Errorf("the suppressed call is an *Error: %+v", failure)
	}
	if seen := srv.requests(); len(seen) != 0 {
		t.Fatalf("the suppressed call sent %d requests", len(seen))
	}

	// What an agent chose goes on after protection.
	if _, err := c.Set(context.Background(), "key", "value", nil); err != nil {
		t.Errorf("explicit set: %v", err)
	}
	// memory.get is not session content: an automatic read of it is sent.
	if _, err := c.Get(automatic, "key"); err != nil {
		t.Errorf("automatic get: %v", err)
	}
	// A context derived from the marked one keeps the mark.
	derived, cancel := context.WithCancel(automatic)
	defer cancel()
	if _, err := c.Search(derived, "deploy window", nil); !errors.Is(err, ErrAutomaticCaptureSuppressed) {
		t.Errorf("automatic search on a derived context: %v", err)
	}
	var paths []string
	for _, r := range srv.requests() {
		paths = append(paths, r.path)
	}
	if !slices.Equal(paths, []string{"/v1/memory.set", "/v1/memory.get"}) {
		t.Errorf("requests = %v", paths)
	}
}

func TestAutomaticCallIsRefusedWhenTheStoreCannotBeRead(t *testing.T) {
	for name, store := range map[string]*protectionStore{
		"the read fails":                {state: SessionClean, readErr: errors.New("no such row")},
		"the state is neither constant": {state: ""},
	} {
		t.Run(name, func(t *testing.T) {
			srv := serveProtection(t, cleanRoutes)
			c := protectionClient(srv, store, true)
			automatic := WithAutomaticCapture(context.Background())

			for range 2 {
				_, err := c.Set(automatic, "key", "value", nil)
				if !errors.Is(err, ErrAutomaticCaptureSuppressed) {
					t.Fatalf("automatic set: %v", err)
				}
				if strings.Contains(err.Error(), "no such row") {
					t.Errorf("the error carries the store's: %q", err)
				}
			}

			if _, reads, marks := store.snapshot(); reads != 1 || marks != 0 {
				t.Errorf("the store was read %d times and marked %d, want one read", reads, marks)
			}
			if seen := srv.requests(); len(seen) != 0 {
				t.Errorf("the server saw %d requests, want none", len(seen))
			}
		})
	}
}

func TestAutomaticCallOnAClientWithoutAStoreIsRefused(t *testing.T) {
	srv := serveProtection(t, cleanRoutes)
	c := protectionClient(srv, nil, false)

	out, err := c.Set(WithAutomaticCapture(context.Background()), "key", "value", nil)

	requireWithheld(t, "memory.set", err)
	if out != nil {
		t.Errorf("answer = %+v, want none", out)
	}
	if seen := srv.requests(); len(seen) != 0 {
		t.Errorf("the server saw %d requests, want none", len(seen))
	}
}

func TestAutomaticFileRoutesAreRefusedWhileProtected(t *testing.T) {
	srv := serveProtection(t, cleanRoutes)
	c := protectionClient(srv, protectedStore(), true)
	automatic := WithAutomaticCapture(context.Background())

	receipt, uploadErr := c.Knowledge.UploadBytes(automatic, []byte("notes"), "notes.txt")
	raw, downloadErr := c.Knowledge.DownloadBytes(automatic, "repo://notes")

	if !errors.Is(uploadErr, ErrAutomaticCaptureSuppressed) || receipt != nil {
		t.Errorf("automatic upload = %+v, %v", receipt, uploadErr)
	}
	if !errors.Is(downloadErr, ErrAutomaticCaptureSuppressed) || raw != nil {
		t.Errorf("automatic download = %q, %v", raw, downloadErr)
	}
	if seen := srv.requests(); len(seen) != 0 {
		t.Errorf("the server saw %d requests, want none", len(seen))
	}
}

func TestAMarkBetweenAttemptsStopsTheResend(t *testing.T) {
	srv := serveProtection(t, func(n int, w http.ResponseWriter, r protectionRequest) {
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"mirrored":true,"detail":{"code":"BACKEND_UNAVAILABLE","message":"busy"}}`)
			return
		}
		answerRoute(w, r)
	})
	store := cleanStore()

	out, err := protectionClient(srv, store, true).Set(WithAutomaticCapture(context.Background()), "key", "value", nil)

	if !errors.Is(err, ErrAutomaticCaptureSuppressed) || out != nil {
		t.Errorf("automatic set = %+v, %v; want the resend suppressed", out, err)
	}
	if seen := srv.requests(); len(seen) != 1 {
		t.Errorf("the server saw %d requests, want one", len(seen))
	}
	if state, _, marks := store.snapshot(); state != SessionProtected || marks != 1 {
		t.Errorf("store = %s after %d marks, want protected after one", state, marks)
	}
}

func TestRunBoundClientSharesTheLatch(t *testing.T) {
	srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
		_, _ = io.WriteString(w, mirroredAnswer)
	})
	store := cleanStore()
	c := protectionClient(srv, store, true)
	bound := c.WithRun("r")

	if _, err := c.Get(context.Background(), "key"); err != nil {
		t.Fatal(err)
	}
	_, readsAfterMark, _ := store.snapshot()
	_, err := bound.Set(WithAutomaticCapture(context.Background()), "key", "value", nil)

	if !errors.Is(err, ErrAutomaticCaptureSuppressed) {
		t.Errorf("automatic set on the run-bound client: %v", err)
	}
	if _, reads, _ := store.snapshot(); reads != readsAfterMark {
		t.Errorf("the run-bound client read the store %d more times, want none", reads-readsAfterMark)
	}
	if seen := srv.requests(); len(seen) != 1 {
		t.Errorf("the server saw %d requests, want the one get", len(seen))
	}
}

func TestConcurrentCallsOneMirroredStopEveryLaterCapture(t *testing.T) {
	const calls, marked = 100, "key-37"
	srv := serveProtection(t, func(_ int, w http.ResponseWriter, r protectionRequest) {
		var in struct {
			MemoryKey string `json:"memory_key"`
		}
		if r.path == "/v1/memory.get" && json.Unmarshal(r.body, &in) == nil && in.MemoryKey == marked {
			_, _ = io.WriteString(w, mirroredAnswer)
			return
		}
		answerRoute(w, r)
	})
	store := cleanStore()
	c := protectionClient(srv, store, true)

	var wg sync.WaitGroup
	failures := make(chan error, calls)
	for i := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.Get(context.Background(), fmt.Sprintf("key-%d", i)); err != nil {
				failures <- err
			}
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Errorf("get: %v", err)
	}

	_, err := c.Set(WithAutomaticCapture(context.Background()), "key", "value", nil)
	if !errors.Is(err, ErrAutomaticCaptureSuppressed) {
		t.Errorf("automatic set after the marked answer: %v", err)
	}
	if state, _, marks := store.snapshot(); state != SessionProtected || marks < 1 {
		t.Errorf("store = %s after %d marks, want protected", state, marks)
	}
	if seen := srv.requests(); len(seen) != calls {
		t.Errorf("the server saw %d requests, want %d", len(seen), calls)
	}
}

func TestFileRouteBodiesAreObserved(t *testing.T) {
	t.Run("a refused upload with a marked body marks the store", func(t *testing.T) {
		srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"mirrored":true,"detail":{"code":"FORBIDDEN","message":"no grant"}}`)
		})
		store := cleanStore()

		_, err := protectionClient(srv, store, true).Knowledge.UploadBytes(context.Background(), []byte("notes"), "notes.txt")

		var failure *Error
		if !errors.As(err, &failure) || failure.Code != "FORBIDDEN" {
			t.Errorf("err = %v, want the server's refusal", err)
		}
		if state, _, marks := store.snapshot(); state != SessionProtected || marks != 1 {
			t.Errorf("store = %s after %d marks, want protected after one", state, marks)
		}
	})
	t.Run("an upload receipt that is not an object is withheld", func(t *testing.T) {
		srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, "<html>receipt text</html>")
		})
		store := cleanStore()

		out, err := protectionClient(srv, store, true).Knowledge.UploadBytes(context.Background(), []byte("notes"), "notes.txt")

		requireWithheld(t, "knowledge.upload", err)
		if out != nil {
			t.Errorf("receipt = %+v, want none", out)
		}
		if state, _, marks := store.snapshot(); state != SessionProtected || marks != 1 {
			t.Errorf("store = %s after %d marks, want protected after one", state, marks)
		}
	})
	t.Run("downloaded bytes are returned and the store is untouched", func(t *testing.T) {
		srv := serveProtection(t, cleanRoutes)
		store := cleanStore()

		raw, err := protectionClient(srv, store, true).Knowledge.DownloadBytes(context.Background(), "repo://notes")

		if err != nil || string(raw) != "document bytes" {
			t.Errorf("download = %q, %v", raw, err)
		}
		if state, reads, marks := store.snapshot(); state != SessionClean || reads != 0 || marks != 0 {
			t.Errorf("store = %s after %d reads and %d marks, want untouched", state, reads, marks)
		}
	})
	t.Run("a refused download whose body is not JSON is withheld", func(t *testing.T) {
		srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "<html>missing text</html>")
		})
		store := cleanStore()

		raw, err := protectionClient(srv, store, true).Knowledge.DownloadBytes(context.Background(), "repo://notes")

		requireWithheld(t, "knowledge.download", err)
		if raw != nil {
			t.Errorf("download = %q, want none", raw)
		}
		if state, _, marks := store.snapshot(); state != SessionProtected || marks != 1 {
			t.Errorf("store = %s after %d marks, want protected after one", state, marks)
		}
	})
	t.Run("a download answered with another 2xx status is withheld", func(t *testing.T) {
		srv := serveProtection(t, func(_ int, w http.ResponseWriter, _ protectionRequest) {
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, "document bytes")
		})
		store := cleanStore()

		raw, err := protectionClient(srv, store, true).Knowledge.DownloadBytes(context.Background(), "repo://notes")

		requireWithheld(t, "knowledge.download", err)
		if raw != nil {
			t.Errorf("download = %q, want none", raw)
		}
	})
}

func TestTerminalUnauthorizedBodyIsObserved(t *testing.T) {
	for _, test := range []struct {
		name, body string
		withheld   bool
	}{
		{"a body that is not JSON", "<html>sign-in text</html>", true},
		{"a JSON refusal", `{"detail":{"code":"AUTH_INVALID","message":"expired"}}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := credentialHome(t)
			var mu sync.Mutex
			var declared, refreshDeclared [][]string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				values := r.Header.Values("X-Loom-Session-Protection")
				switch r.URL.Path {
				case "/.well-known/oauth-authorization-server":
					serveDiscovery(w, r)
				case "/oauth/token":
					mu.Lock()
					refreshDeclared = append(refreshDeclared, values)
					mu.Unlock()
					serveRefresh(t, w, r)
				default:
					mu.Lock()
					declared = append(declared, values)
					mu.Unlock()
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = io.WriteString(w, test.body)
				}
			}))
			defer server.Close()
			saveTestSession(t, path, server.URL, 3600)
			store := cleanStore()

			_, err := New(Config{Profile: "work", SessionProtection: store, DeclareSessionProtection: true}).
				Get(context.Background(), "key")

			_, _, marks := store.snapshot()
			if test.withheld {
				requireWithheld(t, "memory.get", err)
				if marks != 1 {
					t.Errorf("the store was marked %d times, want once", marks)
				}
			} else {
				var failure *Error
				if !errors.As(err, &failure) || failure.Status != http.StatusUnauthorized || failure.Code != "AUTH_INVALID" {
					t.Errorf("err = %v, want the server's 401", err)
				}
				if marks != 0 {
					t.Errorf("the store was marked %d times, want none", marks)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if len(declared) != 2 || !slices.Equal(declared[0], []string{"v1"}) || !slices.Equal(declared[1], []string{"v1"}) {
				t.Errorf("declarations of the request and its resend = %q, want one v1 each", declared)
			}
			// The sign-in refresh is not a Loom operation.
			if len(refreshDeclared) != 1 || len(refreshDeclared[0]) != 0 {
				t.Errorf("declarations of the refresh = %q, want one request with none", refreshDeclared)
			}
		})
	}
}

func TestTheWalkFollowsErrorData(t *testing.T) {
	value, err := decodeJSON([]byte(`{"error": {"data": {"mirrored": true}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if marked, err := markedEnvelope(value); err != nil || !marked {
		t.Errorf("walk = %v, %v; want mirrored", marked, err)
	}
}

func TestSessionContentTableNamesServedOps(t *testing.T) {
	for op := range sessionContentOperations {
		if _, served := operationPolicies[op]; !served {
			t.Errorf("%s is session content and not a served operation", op)
		}
	}
	if !sessionContentOperations["memory.set"] || !sessionContentOperations["memory.search"] {
		t.Error("memory.set and memory.search are session content")
	}
	if sessionContentOperations["memory.get"] {
		t.Error("memory.get is not session content")
	}
}
