package domain

import (
	"errors"
	"strings"
	"testing"
)

func TestTypedErrorsSupportIsAndAs(t *testing.T) {
	t.Parallel()

	_, err := RunCompleted.TransitionTo(RunFailed)
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("errors.Is transition = false for %v", err)
	}
	var domainErr *Error
	if !errors.As(err, &domainErr) || domainErr.Kind() != ErrorInvalidTransition || domainErr.Error() != string(ErrorInvalidTransition) {
		t.Fatalf("errors.As transition = %#v", domainErr)
	}
	_, err = RunStatus("caller\ncontrolled").TransitionTo(RunStatus("other\tstate"))
	if !errors.As(err, &domainErr) || domainErr.Error() != string(ErrorInvalidTransition) {
		t.Fatalf("transition error exposed caller input: %#v", domainErr)
	}

	_, err = NewSafeFailure(FailureStage("provider"), "raw error text")
	if !errors.Is(err, ErrInvalidSafeFailure) {
		t.Fatalf("errors.Is safe failure = false for %v", err)
	}
	if !errors.As(err, &domainErr) || domainErr.Kind() != ErrorInvalidFailure {
		t.Fatalf("errors.As safe failure = %#v", domainErr)
	}
}

func TestSafeFailureValues(t *testing.T) {
	t.Parallel()
	failure, err := NewSafeFailure(FailureStageJudge, "invalid_response")
	if err != nil {
		t.Fatalf("NewSafeFailure: %v", err)
	}
	if failure.Stage() != FailureStageJudge || failure.Code() != "invalid_response" || failure.Validate() != nil {
		t.Fatalf("failure = %#v", failure)
	}
}

func TestSafeFailureRejectsInvalidAndZeroValues(t *testing.T) {
	t.Parallel()
	tooLong := FailureCode(strings.Repeat("a", 65))
	tests := []struct {
		name  string
		value SafeFailure
	}{
		{"zero", SafeFailure{}},
		{"invalid stage", SafeFailure{stage: "provider", code: "safe_code"}},
		{"empty code", SafeFailure{stage: FailureStageJudge}},
		{"uppercase code", SafeFailure{stage: FailureStageJudge, code: "Bad"}},
		{"punctuation code", SafeFailure{stage: FailureStageJudge, code: "bad-code"}},
		{"oversize code", SafeFailure{stage: FailureStageJudge, code: tooLong}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.value.Validate(); !errors.Is(err, ErrInvalidSafeFailure) {
				t.Fatalf("Validate error = %v, want invalid safe failure", err)
			}
		})
	}
}

func TestNewSafeFailureRejectsInvalidValues(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		stage FailureStage
		code  FailureCode
	}{
		{"invalid stage", "provider", "safe_code"},
		{"empty code", FailureStageJudge, ""},
		{"uppercase code", FailureStageJudge, "Bad"},
		{"punctuation code", FailureStageJudge, "bad-code"},
		{"oversize code", FailureStageJudge, FailureCode(strings.Repeat("a", 65))},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewSafeFailure(test.stage, test.code); !errors.Is(err, ErrInvalidSafeFailure) {
				t.Fatalf("NewSafeFailure error = %v, want invalid safe failure", err)
			}
		})
	}
}
