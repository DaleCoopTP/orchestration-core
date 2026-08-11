package domain

type FailureStage string

const (
	FailureStageValidation   FailureStage = "validation"
	FailureStageDialogue     FailureStage = "dialogue"
	FailureStageJudge        FailureStage = "judge"
	FailureStageQueue        FailureStage = "queue"
	FailureStageFinalization FailureStage = "finalization"
)

type FailureCode string

type SafeFailure struct {
	stage FailureStage
	code  FailureCode
}

func NewSafeFailure(stage FailureStage, code FailureCode) (SafeFailure, error) {
	if !stage.Valid() {
		return SafeFailure{}, &Error{kind: ErrorInvalidFailure}
	}
	if !validFailureCode(string(code)) {
		return SafeFailure{}, &Error{kind: ErrorInvalidFailure}
	}
	return SafeFailure{stage: stage, code: code}, nil
}

func (f SafeFailure) Validate() error {
	_, err := NewSafeFailure(f.stage, f.code)
	return err
}

func (f SafeFailure) Stage() FailureStage { return f.stage }

func (f SafeFailure) Code() FailureCode { return f.code }

func (stage FailureStage) Valid() bool {
	switch stage {
	case FailureStageValidation, FailureStageDialogue, FailureStageJudge, FailureStageQueue, FailureStageFinalization:
		return true
	default:
		return false
	}
}

func validFailureCode(code string) bool {
	if len(code) == 0 || len(code) > 64 {
		return false
	}
	for _, char := range code {
		if !(char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || char == '_') {
			return false
		}
	}
	return true
}
