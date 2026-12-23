package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/google/uuid"
)

const maxCreateBodyBytes = 64 * 1024

// overloadRetryAfter is the pause in seconds suggested to a rejected client.
const overloadRetryAfter = "5"

type CreateService interface {
	Create(context.Context, runapp.CreateCommand) (runapp.CreateResult, error)
}

type RequestIDSource interface {
	NewRequestID() string
}

type UUIDRequestIDs struct{}

func (UUIDRequestIDs) NewRequestID() string { return uuid.NewString() }

type API struct {
	keyDigest [sha256.Size]byte
	creator   CreateService
	reader    runapp.Reader
	requestID RequestIDSource
}

func New(apiKey string, creator CreateService, reader runapp.Reader, requestIDs RequestIDSource) *API {
	return &API{keyDigest: sha256.Sum256([]byte(apiKey)), creator: creator, reader: reader, requestID: requestIDs}
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	requestID := a.requestID.NewRequestID()
	w.Header().Set("X-Request-ID", requestID)
	w.Header().Set("Cache-Control", "no-store")
	if !strings.HasPrefix(r.URL.Path, "/v1/") {
		a.writeError(w, http.StatusNotFound, "invalid_request", requestID)
		return
	}
	if !a.authorized(r) {
		a.writeError(w, http.StatusUnauthorized, "unauthorized", requestID)
		return
	}

	switch {
	case r.URL.Path == "/v1/runs":
		a.create(w, r, requestID)
	case strings.HasPrefix(r.URL.Path, "/v1/runs/"):
		a.read(w, r, requestID)
	default:
		a.writeError(w, http.StatusNotFound, "invalid_request", requestID)
	}
}

func (a *API) authorized(r *http.Request) bool {
	values := r.Header.Values("X-API-Key")
	if len(values) != 1 {
		return false
	}
	supplied := sha256.Sum256([]byte(values[0]))
	return subtle.ConstantTimeCompare(a.keyDigest[:], supplied[:]) == 1
}

func (a *API) create(w http.ResponseWriter, r *http.Request, requestID string) {
	if r.Method != http.MethodPost {
		a.writeError(w, http.StatusMethodNotAllowed, "invalid_request", requestID)
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		a.writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", requestID)
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 {
		a.writeError(w, http.StatusBadRequest, "invalid_request", requestID)
		return
	}
	command, code := decodeCreate(r.Body, keys[0])
	if code != "" {
		status := http.StatusBadRequest
		if code == "payload_too_large" {
			status = http.StatusRequestEntityTooLarge
		}
		a.writeError(w, status, code, requestID)
		return
	}
	result, err := a.creator.Create(r.Context(), command)
	if err != nil {
		switch {
		case errors.Is(err, runapp.ErrInvalidCommand), errors.Is(err, runapp.ErrProfileNotFound), errors.Is(err, runapp.ErrInvalidProfile):
			a.writeError(w, http.StatusUnprocessableEntity, "validation_failed", requestID)
		case errors.Is(err, runapp.ErrOverloaded):
			w.Header().Set("Retry-After", overloadRetryAfter)
			a.writeError(w, http.StatusTooManyRequests, "queue_full", requestID)
		case errors.Is(err, runapp.ErrIdempotencyConflict):
			a.writeError(w, http.StatusConflict, "idempotency_conflict", requestID)
		default:
			a.writeError(w, http.StatusInternalServerError, "internal_error", requestID)
		}
		return
	}
	w.Header().Set("Location", "/v1/runs/"+result.RunID.String())
	if result.Replayed {
		w.Header().Set("Idempotency-Replayed", "true")
		a.writeJSON(w, http.StatusOK, map[string]string{"id": result.RunID.String()})
		return
	}
	a.writeJSON(w, http.StatusAccepted, map[string]string{"id": result.RunID.String()})
}

func (a *API) read(w http.ResponseWriter, r *http.Request, requestID string) {
	if r.Method != http.MethodGet {
		a.writeError(w, http.StatusMethodNotAllowed, "invalid_request", requestID)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/v1/runs/")
	parts := strings.Split(path, "/")
	if len(parts) > 2 || parts[0] == "" || (len(parts) == 2 && parts[1] != "result") {
		a.writeError(w, http.StatusNotFound, "invalid_request", requestID)
		return
	}
	runID, err := uuid.Parse(parts[0])
	if err != nil || runID.String() != parts[0] {
		a.writeError(w, http.StatusBadRequest, "invalid_request", requestID)
		return
	}
	if len(parts) == 1 {
		status, readErr := a.reader.ReadStatus(r.Context(), runID)
		if errors.Is(readErr, runapp.ErrRunNotFound) {
			a.writeError(w, http.StatusNotFound, "run_not_found", requestID)
			return
		}
		if readErr != nil {
			a.writeError(w, http.StatusInternalServerError, "internal_error", requestID)
			return
		}
		a.writeJSON(w, http.StatusOK, status)
		return
	}
	result, readErr := a.reader.ReadResult(r.Context(), runID)
	switch {
	case errors.Is(readErr, runapp.ErrRunNotFound):
		a.writeError(w, http.StatusNotFound, "run_not_found", requestID)
	case errors.Is(readErr, runapp.ErrResultNotReady):
		a.writeError(w, http.StatusConflict, "result_not_ready", requestID)
	case readErr != nil:
		a.writeError(w, http.StatusInternalServerError, "internal_error", requestID)
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(result)
	}
}

type createRequest struct {
	Profile     profileRequest `json:"profile"`
	SampleCount int            `json:"sample_count"`
	Seed        *string        `json:"seed"`
}

type profileRequest struct {
	Key     string `json:"key"`
	Version string `json:"version"`
}

func decodeCreate(body io.Reader, idempotencyKey string) (runapp.CreateCommand, string) {
	payload, err := io.ReadAll(io.LimitReader(body, maxCreateBodyBytes+1))
	if err != nil {
		return runapp.CreateCommand{}, "invalid_request"
	}
	if len(payload) > maxCreateBodyBytes {
		return runapp.CreateCommand{}, "payload_too_large"
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var request createRequest
	if err := decoder.Decode(&request); err != nil {
		return runapp.CreateCommand{}, "invalid_request"
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return runapp.CreateCommand{}, "invalid_request"
	}
	command := runapp.CreateCommand{
		IdempotencyKey: idempotencyKey,
		Profile:        domain.ProfileIdentity{Key: domain.ProfileKey(request.Profile.Key), Version: domain.ProfileVersion(request.Profile.Version)},
		SampleCount:    request.SampleCount,
	}
	if request.Seed != nil {
		seed, err := base64.RawURLEncoding.DecodeString(*request.Seed)
		if err != nil {
			return runapp.CreateCommand{}, "invalid_request"
		}
		value, err := runapp.SuppliedSeed(seed)
		if err != nil {
			return runapp.CreateCommand{}, "invalid_request"
		}
		command.Seed = value
	}
	return command, ""
}

func (a *API) writeError(w http.ResponseWriter, status int, code, requestID string) {
	messages := map[string]string{
		"invalid_request":        "request is invalid",
		"validation_failed":      "request validation failed",
		"unauthorized":           "authentication failed",
		"run_not_found":          "run was not found",
		"result_not_ready":       "result is not ready",
		"idempotency_conflict":   "idempotency key conflicts",
		"payload_too_large":      "payload is too large",
		"unsupported_media_type": "unsupported media type",
		"internal_error":         "internal server error",
	}
	a.writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": messages[code]}, "request_id": requestID})
}

func (a *API) writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
