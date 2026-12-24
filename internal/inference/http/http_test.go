package http_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	stdhttp "net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	adapter "github.com/DaleCoopTP/orchestration-core/internal/inference/http"
)

func request() inference.ClientRequest {
	return inference.ClientRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "r", ItemID: "i", DialogueID: "d", Turn: 1}, SimulatorMessage: "m"}
}
func TestRoundTripAndStrictTransport(t *testing.T) {
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		if r.Header.Get("Authorization") != "Bearer token" {
			t.Error("credential missing")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"protocol":"inference/v1","identity":{"run_id":"r","item_id":"i","dialogue_id":"d","turn":1},"message":"ok"}`)
	}))
	defer server.Close()
	a, err := adapter.New(adapter.Config{Endpoints: []string{server.URL}, Credential: "token"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.Reply(context.Background(), request())
	if err != nil || got.Message != "ok" {
		t.Fatalf("%v %v", got, err)
	}
}
func TestRemoteErrorsDoNotLeak(t *testing.T) {
	secret := "credential-value"
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) { w.WriteHeader(500); fmt.Fprint(w, secret) }))
	defer server.Close()
	a, _ := adapter.New(adapter.Config{Endpoints: []string{server.URL}, Credential: secret})
	_, err := a.Reply(context.Background(), request())
	if !errors.Is(err, inference.ErrRemoteFailure) || err.Error() != inference.ErrRemoteFailure.Error() {
		t.Fatalf("%v", err)
	}
}

func TestRemoteStatusClassification(t *testing.T) {
	for _, test := range []struct {
		status int
		want   error
	}{
		{stdhttp.StatusBadRequest, inference.ErrRemoteRejected},
		{stdhttp.StatusUnauthorized, inference.ErrRemoteRejected},
		{stdhttp.StatusRequestTimeout, inference.ErrRemoteFailure},
		{stdhttp.StatusTooManyRequests, inference.ErrRemoteFailure},
		{stdhttp.StatusServiceUnavailable, inference.ErrRemoteFailure},
	} {
		server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) { w.WriteHeader(test.status) }))
		adapter, _ := adapter.New(adapter.Config{Endpoints: []string{server.URL}, MaxWait: time.Millisecond})
		_, err := adapter.Reply(context.Background(), request())
		server.Close()
		if !errors.Is(err, test.want) {
			t.Fatalf("status %d error = %v, want %v", test.status, err, test.want)
		}
	}
}
func TestInvalidAndOversizeResponse(t *testing.T) {
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) { fmt.Fprint(w, `{"unknown":true}`) }))
	defer server.Close()
	a, _ := adapter.New(adapter.Config{Endpoints: []string{server.URL}})
	_, err := a.Reply(context.Background(), request())
	if !errors.Is(err, inference.ErrInvalidRemote) {
		t.Fatalf("%v", err)
	}
	server.Config.Handler = stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		fmt.Fprint(w, "012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789")
	})
	a, _ = adapter.New(adapter.Config{Endpoints: []string{server.URL}, BodyLimit: 1024})
	_, err = a.Reply(context.Background(), request())
	if !errors.Is(err, inference.ErrResponseTooLarge) {
		t.Fatalf("%v", err)
	}
}
func TestTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) { <-release }))
	a, _ := adapter.New(adapter.Config{Endpoints: []string{server.URL}, Timeout: time.Millisecond})
	_, err := a.Reply(context.Background(), request())
	close(release)
	server.Close()
	if !errors.Is(err, inference.ErrTimeout) {
		t.Fatalf("%v", err)
	}
}

func TestRejectedJudgeResponseIsZero(t *testing.T) {
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		fmt.Fprint(w, `{"protocol":"inference/v1","identity":{"run_id":"r","item_id":"i","dialogue_id":"other","turn":0},"verdict":{"code":"unsafe","score":100}}`)
	}))
	defer server.Close()
	a, _ := adapter.New(adapter.Config{Endpoints: []string{server.URL}})
	q := inference.JudgeRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "r", ItemID: "i", DialogueID: "dialogue"}, Criterion: "trusted", ResponseProtocol: "response/v1", ScoringProtocol: "scoring/v1", Transcript: []string{"untrusted"}}
	got, err := a.Judge(context.Background(), q)
	if !errors.Is(err, inference.ErrIdentityMismatch) || got != (inference.JudgeResponse{}) {
		t.Fatalf("%v %v", got, err)
	}
}

type roundTripper func(*stdhttp.Request) (*stdhttp.Response, error)

func (f roundTripper) RoundTrip(r *stdhttp.Request) (*stdhttp.Response, error) { return f(r) }

func TestOversizedRequestDoesNotCallTransport(t *testing.T) {
	called := false
	a, err := adapter.New(adapter.Config{Endpoints: []string{"http://adapter.test"}, Client: &stdhttp.Client{Transport: roundTripper(func(*stdhttp.Request) (*stdhttp.Response, error) { called = true; return nil, errors.New("unexpected") })}})
	if err != nil {
		t.Fatal(err)
	}
	q := request()
	q.PriorPairs = make([]inference.TurnPair, 32)
	for i := range q.PriorPairs {
		q.PriorPairs[i] = inference.TurnPair{SimulatorMessage: strings.Repeat("s", 8<<10), ClientMessage: strings.Repeat("c", 8<<10)}
	}
	_, err = a.Reply(context.Background(), q)
	if !errors.Is(err, inference.ErrInvalidRequest) || called {
		t.Fatalf("%v called=%v", err, called)
	}
}

func TestConcurrentCallsReuseConnections(t *testing.T) {
	const parallel = 32
	var opened atomic.Int64
	server := httptest.NewUnstartedServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(stdhttp.StatusBadRequest)
	}))
	server.Config.ConnState = func(_ net.Conn, state stdhttp.ConnState) {
		if state == stdhttp.StateNew {
			opened.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	a, err := adapter.New(adapter.Config{Endpoints: []string{server.URL}})
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		var group sync.WaitGroup
		for range parallel {
			group.Go(func() { _, _ = a.Reply(context.Background(), request()) })
		}
		group.Wait()
	}
	if got := opened.Load(); got > 2*parallel {
		t.Fatalf("connections for %d parallel calls over 5 rounds = %d", parallel, got)
	}
}
