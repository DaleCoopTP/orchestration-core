package domain

type RunStatus string

const (
	RunRunning     RunStatus = "running"
	RunAggregating RunStatus = "aggregating"
	RunCompleted   RunStatus = "completed"
	RunFailed      RunStatus = "failed"
)

func (s RunStatus) CanTransitionTo(next RunStatus) bool {
	return (s == RunRunning && next == RunAggregating) ||
		(s == RunAggregating && (next == RunCompleted || next == RunFailed))
}

func (s RunStatus) TransitionTo(next RunStatus) (RunStatus, error) {
	if !s.CanTransitionTo(next) {
		return s, invalidTransition(string(s), string(next))
	}
	return next, nil
}

func (s RunStatus) IsTerminal() bool { return s == RunCompleted || s == RunFailed }

type ItemStatus string

const (
	ItemPending      ItemStatus = "pending"
	ItemDialogueDone ItemStatus = "dialogue_done"
	ItemScored       ItemStatus = "scored"
	ItemFailed       ItemStatus = "failed"
)

func (s ItemStatus) CanTransitionTo(next ItemStatus) bool {
	return (s == ItemPending && (next == ItemDialogueDone || next == ItemFailed)) ||
		(s == ItemDialogueDone && (next == ItemScored || next == ItemFailed))
}

func (s ItemStatus) TransitionTo(next ItemStatus) (ItemStatus, error) {
	if !s.CanTransitionTo(next) {
		return s, invalidTransition(string(s), string(next))
	}
	return next, nil
}

func (s ItemStatus) IsTerminal() bool { return s == ItemScored || s == ItemFailed }

type TaskStatus string

const (
	TaskPending    TaskStatus = "pending"
	TaskLeased     TaskStatus = "leased"
	TaskDone       TaskStatus = "done"
	TaskFailed     TaskStatus = "failed"
	TaskDeadLetter TaskStatus = "dead_letter"
)

func (s TaskStatus) CanTransitionTo(next TaskStatus) bool {
	return (s == TaskPending && next == TaskLeased) ||
		(s == TaskLeased && (next == TaskPending || next == TaskDone || next == TaskFailed || next == TaskDeadLetter))
}

func (s TaskStatus) TransitionTo(next TaskStatus) (TaskStatus, error) {
	if !s.CanTransitionTo(next) {
		return s, invalidTransition(string(s), string(next))
	}
	return next, nil
}

func (s TaskStatus) IsTerminal() bool {
	return s == TaskDone || s == TaskFailed || s == TaskDeadLetter
}

type Verdict string

const (
	VerdictPass Verdict = "pass"
	VerdictFail Verdict = "fail"
)

func (v Verdict) Valid() bool { return v == VerdictPass || v == VerdictFail }
