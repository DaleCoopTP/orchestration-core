package domain

import (
	"errors"
	"testing"
)

func TestRunStatusTransitions(t *testing.T) {
	t.Parallel()

	allowed := []struct {
		from RunStatus
		to   RunStatus
	}{
		{RunRunning, RunAggregating},
		{RunAggregating, RunCompleted},
		{RunAggregating, RunFailed},
	}
	for _, test := range allowed {
		t.Run(string(test.from)+"_to_"+string(test.to), func(t *testing.T) {
			got, err := test.from.TransitionTo(test.to)
			if err != nil || got != test.to || !test.from.CanTransitionTo(test.to) {
				t.Fatalf("transition = (%q, %v), want (%q, nil)", got, err, test.to)
			}
		})
	}

	assertAllRunTransitions(t, allowed)
	if !RunCompleted.IsTerminal() || !RunFailed.IsTerminal() || RunRunning.IsTerminal() {
		t.Fatal("run terminal states are incorrect")
	}
}

func assertAllRunTransitions(t *testing.T, allowed []struct{ from, to RunStatus }) {
	t.Helper()
	states := []RunStatus{"", RunRunning, RunAggregating, RunCompleted, RunFailed, "created", "unknown"}
	for _, from := range states {
		for _, to := range states {
			isAllowed := false
			for _, transition := range allowed {
				isAllowed = isAllowed || (from == transition.from && to == transition.to)
			}
			if isAllowed {
				continue
			}
			got, err := from.TransitionTo(to)
			if got != from || !errors.Is(err, ErrInvalidTransition) {
				t.Errorf("%q to %q = (%q, %v), want original state and invalid transition", from, to, got, err)
			}
		}
	}
}

func TestItemStatusTransitions(t *testing.T) {
	t.Parallel()

	allowed := []struct {
		from ItemStatus
		to   ItemStatus
	}{
		{ItemPending, ItemDialogueDone},
		{ItemPending, ItemFailed},
		{ItemDialogueDone, ItemScored},
		{ItemDialogueDone, ItemFailed},
	}
	for _, test := range allowed {
		t.Run(string(test.from)+"_to_"+string(test.to), func(t *testing.T) {
			got, err := test.from.TransitionTo(test.to)
			if err != nil || got != test.to || !test.from.CanTransitionTo(test.to) {
				t.Fatalf("transition = (%q, %v), want (%q, nil)", got, err, test.to)
			}
		})
	}

	assertAllItemTransitions(t, allowed)
	if !ItemScored.IsTerminal() || !ItemFailed.IsTerminal() || ItemPending.IsTerminal() {
		t.Fatal("item terminal states are incorrect")
	}
}

func assertAllItemTransitions(t *testing.T, allowed []struct{ from, to ItemStatus }) {
	t.Helper()
	states := []ItemStatus{"", ItemPending, ItemDialogueDone, ItemScored, ItemFailed, "unknown"}
	for _, from := range states {
		for _, to := range states {
			isAllowed := false
			for _, transition := range allowed {
				isAllowed = isAllowed || (from == transition.from && to == transition.to)
			}
			if isAllowed {
				continue
			}
			got, err := from.TransitionTo(to)
			if got != from || !errors.Is(err, ErrInvalidTransition) {
				t.Errorf("%q to %q = (%q, %v), want original state and invalid transition", from, to, got, err)
			}
		}
	}
}

func TestTaskStatusTransitionsAndVerdicts(t *testing.T) {
	t.Parallel()

	allowed := []struct {
		from TaskStatus
		to   TaskStatus
	}{
		{TaskPending, TaskLeased},
		{TaskLeased, TaskPending},
		{TaskLeased, TaskDone},
		{TaskLeased, TaskFailed},
		{TaskLeased, TaskDeadLetter},
	}
	for _, test := range allowed {
		t.Run(string(test.from)+"_to_"+string(test.to), func(t *testing.T) {
			got, err := test.from.TransitionTo(test.to)
			if err != nil || got != test.to || !test.from.CanTransitionTo(test.to) {
				t.Fatalf("transition = (%q, %v), want (%q, nil)", got, err, test.to)
			}
		})
	}

	states := []TaskStatus{"", TaskPending, TaskLeased, TaskDone, TaskFailed, TaskDeadLetter, "unknown"}
	for _, from := range states {
		for _, to := range states {
			isAllowed := false
			for _, transition := range allowed {
				isAllowed = isAllowed || (from == transition.from && to == transition.to)
			}
			if isAllowed {
				continue
			}
			got, err := from.TransitionTo(to)
			if got != from || !errors.Is(err, ErrInvalidTransition) {
				t.Errorf("%q to %q = (%q, %v), want original state and invalid transition", from, to, got, err)
			}
		}
	}

	if !TaskDone.IsTerminal() || !TaskFailed.IsTerminal() || !TaskDeadLetter.IsTerminal() || TaskLeased.IsTerminal() {
		t.Fatal("task terminal states are incorrect")
	}
	if !VerdictPass.Valid() || !VerdictFail.Valid() || Verdict("unknown").Valid() {
		t.Fatal("verdict validation is incorrect")
	}
	if TaskDone == TaskFailed || TaskFailed == TaskDeadLetter {
		t.Fatal("task terminal outcomes must remain distinct")
	}
}
