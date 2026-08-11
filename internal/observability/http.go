package observability

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

func InstrumentHTTP(next http.Handler, metrics *Metrics, logger Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		writer, recorder := newResponseRecorder(w)
		next.ServeHTTP(writer, r)
		route := routeName(r.URL.Path)
		method := r.Method
		if !validMethod(method) {
			method = "OTHER"
		}
		class := strconv.Itoa(recorder.status/100) + "xx"
		metrics.ObserveHTTP(route, method, class, time.Since(started).Seconds())
		logger.Operation(r.Context(), 0, "http_request", class, recorder.Header().Get("X-Request-ID"), "", "")
	})
}

type responseRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *responseRecorder) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
func (w *responseRecorder) Write(body []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}
func (w *responseRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *responseRecorder) readFrom(reader io.Reader) (int64, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if readerFrom, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		return readerFrom.ReadFrom(reader)
	}
	return io.Copy(w.ResponseWriter, reader)
}

type flushRecorder struct {
	*responseRecorder
	flusher http.Flusher
}

func (w flushRecorder) Flush() { w.WriteHeader(http.StatusOK); w.flusher.Flush() }

type hijackRecorder struct {
	*responseRecorder
	hijacker http.Hijacker
}

func (w hijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) { return w.hijacker.Hijack() }

type pushRecorder struct {
	*responseRecorder
	pusher http.Pusher
}

func (w pushRecorder) Push(target string, options *http.PushOptions) error {
	return w.pusher.Push(target, options)
}

type readFromRecorder struct {
	*responseRecorder
	readerFrom io.ReaderFrom
}

func (w readFromRecorder) ReadFrom(reader io.Reader) (int64, error) { return w.readFrom(reader) }

type flushHijackRecorder struct {
	flushRecorder
	hijacker http.Hijacker
}

func (w flushHijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.hijacker.Hijack()
}

type flushPushRecorder struct {
	flushRecorder
	pusher http.Pusher
}

func (w flushPushRecorder) Push(target string, options *http.PushOptions) error {
	return w.pusher.Push(target, options)
}

type flushReadFromRecorder struct {
	flushRecorder
	readerFrom io.ReaderFrom
}

func (w flushReadFromRecorder) ReadFrom(reader io.Reader) (int64, error) { return w.readFrom(reader) }

type hijackPushRecorder struct {
	hijackRecorder
	pusher http.Pusher
}

func (w hijackPushRecorder) Push(target string, options *http.PushOptions) error {
	return w.pusher.Push(target, options)
}

type hijackReadFromRecorder struct {
	hijackRecorder
	readerFrom io.ReaderFrom
}

func (w hijackReadFromRecorder) ReadFrom(reader io.Reader) (int64, error) { return w.readFrom(reader) }

type pushReadFromRecorder struct {
	pushRecorder
	readerFrom io.ReaderFrom
}

func (w pushReadFromRecorder) ReadFrom(reader io.Reader) (int64, error) { return w.readFrom(reader) }

type flushHijackPushRecorder struct {
	flushHijackRecorder
	pusher http.Pusher
}

func (w flushHijackPushRecorder) Push(target string, options *http.PushOptions) error {
	return w.pusher.Push(target, options)
}

type flushHijackReadFromRecorder struct {
	flushHijackRecorder
	readerFrom io.ReaderFrom
}

func (w flushHijackReadFromRecorder) ReadFrom(reader io.Reader) (int64, error) {
	return w.readFrom(reader)
}

type flushPushReadFromRecorder struct {
	flushPushRecorder
	readerFrom io.ReaderFrom
}

func (w flushPushReadFromRecorder) ReadFrom(reader io.Reader) (int64, error) {
	return w.readFrom(reader)
}

type hijackPushReadFromRecorder struct {
	hijackPushRecorder
	readerFrom io.ReaderFrom
}

func (w hijackPushReadFromRecorder) ReadFrom(reader io.Reader) (int64, error) {
	return w.readFrom(reader)
}

type flushHijackPushReadFromRecorder struct {
	flushHijackPushRecorder
	readerFrom io.ReaderFrom
}

func (w flushHijackPushReadFromRecorder) ReadFrom(reader io.Reader) (int64, error) {
	return w.readFrom(reader)
}

func newResponseRecorder(response http.ResponseWriter) (http.ResponseWriter, *responseRecorder) {
	recorder := &responseRecorder{ResponseWriter: response, status: http.StatusOK}
	flusher, flushes := response.(http.Flusher)
	hijacker, hijacks := response.(http.Hijacker)
	pusher, pushes := response.(http.Pusher)
	readerFrom, readsFrom := response.(io.ReaderFrom)
	switch {
	case flushes && hijacks && pushes && readsFrom:
		return flushHijackPushReadFromRecorder{flushHijackPushRecorder{flushHijackRecorder{flushRecorder{recorder, flusher}, hijacker}, pusher}, readerFrom}, recorder
	case flushes && hijacks && pushes:
		return flushHijackPushRecorder{flushHijackRecorder{flushRecorder{recorder, flusher}, hijacker}, pusher}, recorder
	case flushes && hijacks && readsFrom:
		return flushHijackReadFromRecorder{flushHijackRecorder{flushRecorder{recorder, flusher}, hijacker}, readerFrom}, recorder
	case flushes && pushes && readsFrom:
		return flushPushReadFromRecorder{flushPushRecorder{flushRecorder{recorder, flusher}, pusher}, readerFrom}, recorder
	case hijacks && pushes && readsFrom:
		return hijackPushReadFromRecorder{hijackPushRecorder{hijackRecorder{recorder, hijacker}, pusher}, readerFrom}, recorder
	case flushes && hijacks:
		return flushHijackRecorder{flushRecorder{recorder, flusher}, hijacker}, recorder
	case flushes && pushes:
		return flushPushRecorder{flushRecorder{recorder, flusher}, pusher}, recorder
	case flushes && readsFrom:
		return flushReadFromRecorder{flushRecorder{recorder, flusher}, readerFrom}, recorder
	case hijacks && pushes:
		return hijackPushRecorder{hijackRecorder{recorder, hijacker}, pusher}, recorder
	case hijacks && readsFrom:
		return hijackReadFromRecorder{hijackRecorder{recorder, hijacker}, readerFrom}, recorder
	case pushes && readsFrom:
		return pushReadFromRecorder{pushRecorder{recorder, pusher}, readerFrom}, recorder
	case flushes:
		return flushRecorder{recorder, flusher}, recorder
	case hijacks:
		return hijackRecorder{recorder, hijacker}, recorder
	case pushes:
		return pushRecorder{recorder, pusher}, recorder
	case readsFrom:
		return readFromRecorder{recorder, readerFrom}, recorder
	default:
		return recorder, recorder
	}
}

func routeName(path string) string {
	switch {
	case path == "/v1/runs":
		return "create_run"
	case path == "/healthz":
		return "health"
	case path == "/readyz":
		return "ready"
	case path == "/metrics":
		return "metrics"
	case len(path) > len("/v1/runs/") && path[:len("/v1/runs/")] == "/v1/runs/":
		if len(path) > len("/result") && path[len(path)-len("/result"):] == "/result" {
			return "get_result"
		}
		return "get_run"
	default:
		return "unknown"
	}
}
