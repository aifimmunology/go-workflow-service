package model

type Status string

const (
	StatusCanceled   Status = "Canceled"
	StatusHardFailed Status = "Failed"
	StatusPaused     Status = "Paused"
	StatusReady      Status = "Ready"
	StatusRunning    Status = "Running"
	StatusSkipped    Status = "Skipped"
	StatusSoftFailed Status = "FailedCanRetry"
	StatusSucceeded  Status = "Succeeded"
)

var allStatuses = []Status{
	StatusCanceled, StatusHardFailed, StatusPaused, StatusReady,
	StatusRunning, StatusSkipped, StatusSoftFailed, StatusSucceeded,
}

func (s Status) IsValid() bool {
	for _, v := range allStatuses {
		if v == s {
			return true
		}
	}
	return false
}

func (s Status) String() string { return string(s) }

func GetAllStatuses() []Status { return append([]Status(nil), allStatuses...) }
