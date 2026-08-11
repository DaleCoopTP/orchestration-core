package finalization

import (
	"testing"
	"time"
)

func TestRetryDelayIsBounded(t *testing.T) {
	policy := DefaultPolicy()
	wants := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second}
	for index, want := range wants {
		got, err := policy.RetryDelay(index + 1)
		if err != nil || got != want {
			t.Fatalf("attempt %d = %s, %v", index+1, got, err)
		}
	}
	policy.MaxAttempts = 8
	if got, err := policy.RetryDelay(8); err != nil || got != time.Minute {
		t.Fatalf("capped delay = %s, %v", got, err)
	}
}

func TestPolicyRejectsLeaseNotLongerThanOperation(t *testing.T) {
	policy := DefaultPolicy()
	policy.LeaseDuration = policy.OperationDeadline
	if policy.Validate() == nil {
		t.Fatal("invalid policy accepted")
	}
}

func TestDefaultPolicyV01Parameters(t *testing.T) {
	policy := DefaultPolicy()
	if policy.OperationDeadline != 30*time.Second || policy.LeaseDuration != 120*time.Second || policy.ScannerInterval != 5*time.Second || policy.RetryBase != 5*time.Second || policy.RetryCap != time.Minute || policy.MaxAttempts != 3 || policy.Validate() != nil {
		t.Fatalf("policy = %+v", policy)
	}
}
