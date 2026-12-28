package v1alpha1

import "time"

// The dead letter retains the original event and routing fingerprint. Replays
// never allocate another event ID or move a pull subscriber's cursor.
type DeadLetter struct {
	Event    DeliveryEvent `json:"event"`
	Attempts int           `json:"attempts"`
	Error    string        `json:"error"`
	FailedAt time.Time     `json:"failedAt"`
}

type DeadPage struct {
	Name string `json:"name"`
	End  int64  `json:"end"`
}

// Only the original events up to Through may use this administrator-approved
// destination. Future routing is controlled solely by the mounted Secret.
type RouteTransfer struct {
	From       string `json:"fromRoute"`
	To         string `json:"toRoute"`
	Through    int64  `json:"through"`
	AuditRunID string `json:"auditRunId"`
}

type Redrive struct {
	RouteTransfer
	EventID   string `json:"eventId,omitempty"`
	After     int64  `json:"after,omitempty"`
	Delivered int    `json:"delivered"`
	Failed    int    `json:"failed"`
	LastError string `json:"lastError,omitempty"`
	Done      bool   `json:"done"`
}

type WebhookState struct {
	Delivery   EventDelivery  `json:"delivery,omitzero"`
	Pending    int64          `json:"pending,omitempty"`
	Oldest     time.Time      `json:"oldest,omitzero"`
	DeadCount  int64          `json:"deadCount,omitempty"`
	Pages      []DeadPage     `json:"pages,omitempty"`
	Tail       []DeadLetter   `json:"tail,omitempty"`
	Transfer   *RouteTransfer `json:"transfer,omitempty"`
	Replay     *Redrive       `json:"replay,omitempty"`
	PreferLive bool           `json:"preferLive,omitempty"`
}
