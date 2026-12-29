package transport

const MainConversationPath = "/api/v1/sessions/main"

type MainConversationResponse struct {
	SessionID string `json:"session_id"`
}

type ConversationReadRequest struct {
	Through int64 `json:"through"`
}

type ConversationCancelRequest struct {
	TaskID string `json:"task_id"`
}

type ConversationReturnRequest struct {
	DeviceID     string `json:"device_id"`
	Mode         string `json:"mode"`
	LowFrequency bool   `json:"low_frequency"`
}

type ConversationReturnAck struct {
	DeviceID string `json:"device_id"`
	Ticket   string `json:"ticket"`
	Show     bool   `json:"show"`
}

type ConversationReturnFeedback struct {
	Ticket    string `json:"ticket"`
	Helpful   *bool  `json:"helpful,omitempty"`
	Intrusive *bool  `json:"intrusive,omitempty"`
}
