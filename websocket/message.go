package websocket

import (
	"encoding/json"
	"fmt"
	"strings"
	gateway "github.com/yurika0211/luckyagent-gateway"
	"sync"
	"time"

	"github.com/yurika0211/luckyagent-gateway/turn"
)

// MessageType WebSocket 消息类型
type MessageType string

const (
	// 客户端 → 服务端
	TypeChat             MessageType = "chat"              // 聊天消息
	TypeLucky            MessageType = "lucky"             // 多段消息收集：on/off/status/cancel
	TypeCancel           MessageType = "cancel"            // 取消进行中的 agent run
	TypeApprovalResponse MessageType = "approval_response" // 批准/拒绝/补充输入
	TypeStreamAck        MessageType = "stream_ack"        // 流式确认
	TypePing             MessageType = "ping"              // 心跳 ping
	TypeReconnect        MessageType = "reconnect"         // 断线重连

	// 服务端 → 客户端
	TypeStreamChunk MessageType = "stream_chunk" // 流式输出块
	TypeStreamEnd   MessageType = "stream_end"   // 流式输出结束
	TypeReasoning   MessageType = "reasoning"    // 推理/思考摘要
	TypeToolCall    MessageType = "tool_call"    // 工具调用通知
	TypeToolResult  MessageType = "tool_result"  // 工具调用结果
	TypeCompact     MessageType = "compact"      // 会话上下文压缩进度
	TypeApproval    MessageType = "approval"     // 需要用户批准或补充输入
	TypeStatus      MessageType = "status"       // 状态更新
	TypeTaskEvent   MessageType = "task_event"   // 子代理和后台任务进度
	TypeError       MessageType = "error"        // 错误消息
	TypePong        MessageType = "pong"         // 心跳 pong
	TypeUIDelta     MessageType = "ui_delta"     // OpenUI tree patch
	TypeUIAction    MessageType = "ui_action"    // client widget intent
)

// Message WebSocket 消息协议。
// Sequence 作用域为单个 SessionID 内严格单调递增（>= 1）；0 表示未持久化或旧版服务端消息。
type Message struct {
	Type      MessageType     `json:"type"`
	SessionID string          `json:"session_id,omitempty"`
	ID        string          `json:"id,omitempty"`        // 消息唯一 ID
	EventID   string          `json:"event_id,omitempty"`  // 可持久化重放 cursor
	Sequence  uint64          `json:"sequence,omitempty"`  // 会话内单调序号
	ParentID  string          `json:"parent_id,omitempty"` // 回复的消息 ID
	RunID     string          `json:"run_id,omitempty"`    // 所属持久化运行 ID
	Timestamp time.Time       `json:"timestamp"`
	Data      json.RawMessage `json:"data"`
}

// ChatData 聊天消息数据
type ChatData struct {
	Message     string               `json:"message"`
	Stream      bool                 `json:"stream,omitempty"`
	MaxIter     int                  `json:"max_iterations,omitempty"`
	ProfileID   string               `json:"profile_id,omitempty"`
	Attachments []gateway.Attachment `json:"attachments,omitempty"`
}

// LuckyData 控制当前 session 的多段消息收集。
type LuckyData struct {
	Action string `json:"action"`
}

// CancelData 取消进行中的 agent run。
// SessionID 为空表示当前连接绑定的 session。
// RunID 非空时精确寻址该 run_id（禁止隐式扩大取消范围）；
// 旧客户端未携带 RunID 时仅在兼容路径下作用于当前绑定会话的活动 run。
type CancelData struct {
	SessionID string `json:"session_id,omitempty"`
	RunID     string `json:"run_id,omitempty"`
}

// NormalizedRunID returns the trimmed RunID when exact run addressing is used.
func (c CancelData) NormalizedRunID() string {
	return strings.TrimSpace(c.RunID)
}

// HasExactRunTarget reports whether CancelData explicitly addresses a single RunID.
func (c CancelData) HasExactRunTarget() bool {
	return c.NormalizedRunID() != ""
}

// ApprovalResponseData is the client's decision for a pending HITL request.
type ApprovalResponseData struct {
	RequestID string `json:"request_id"`
	Provider  string `json:"provider,omitempty"` // runtime | codex | grok
	Decision  string `json:"decision"`           // allow | deny | cancel | submit
	Input     string `json:"input,omitempty"`
}

// ApprovalRequestData is pushed when the agent is waiting on the user.
type ApprovalRequestData struct {
	RequestID string            `json:"request_id"`
	Provider  string            `json:"provider,omitempty"`
	Kind      string            `json:"kind,omitempty"` // approval | input | credential
	Tool      string            `json:"tool,omitempty"`
	Action    string            `json:"action,omitempty"`
	Reason    string            `json:"reason,omitempty"`
	Prompt    string            `json:"prompt,omitempty"`
	Summary   string            `json:"summary,omitempty"`
	Secure    bool              `json:"secure,omitempty"`
	Fields    map[string]string `json:"fields,omitempty"`
}

// StreamChunkData 流式输出块数据
// UIDeltaData is a catalog-validated OpenUI patch. It does not replace
// StreamChunkData; both may appear on the same assistant turn.
type UIDeltaData struct {
	TreeID string       `json:"tree_id"`
	State  string       `json:"state"`
	Nodes  []UINodeData `json:"nodes,omitempty"`
	Patch  bool         `json:"patch,omitempty"`
}

type UINodeData struct {
	ID       string         `json:"id"`
	Type     string         `json:"type"`
	Policy   string         `json:"policy,omitempty"`
	Props    map[string]any `json:"props,omitempty"`
	Children []string       `json:"children,omitempty"`
}

// UIActionData is a client intent against one widget. It is not tool execution.
type UIActionData struct {
	TreeID        string         `json:"tree_id"`
	WidgetID      string         `json:"widget_id"`
	Values        map[string]any `json:"values,omitempty"`
	ActionID      string         `json:"action_id,omitempty"`
	ChartID       string         `json:"chart_id,omitempty"`
	SchemaVersion int            `json:"schema_version,omitempty"`
	DataVersion   int64          `json:"data_version,omitempty"`
	Operation     string         `json:"operation,omitempty"` // apply | observe
}

type StreamChunkData struct {
	Content string `json:"content"`
	Done    bool   `json:"done"`
}

// StreamEndData 流式输出结束数据
type StreamEndData struct {
	FullResponse string               `json:"full_response"`
	Iterations   int                  `json:"iterations"`
	CreatedAt    *time.Time           `json:"created_at,omitempty"`
	Usage        *turn.TokenUsage     `json:"usage,omitempty"`
	Attachments  []gateway.Attachment `json:"attachments,omitempty"`
}

// ReasoningData 推理摘要数据
type ReasoningData struct {
	Summary string `json:"summary"`
	Content string `json:"content,omitempty"` // 真实推理文本（Stage=="content" 时有值）
	Round   int    `json:"round,omitempty"`
	Stage   string `json:"stage,omitempty"` // "start" | "continue" | "update" | "content"
}

// ToolCallData 工具调用通知数据
type ToolCallData struct {
	Name       string                 `json:"name"`
	Params     map[string]interface{} `json:"params,omitempty"`
	Args       string                 `json:"args,omitempty"`
	Display    string                 `json:"display,omitempty"`
	Phase      string                 `json:"phase"` // "start" | "progress" | "end"
	Round      int                    `json:"round,omitempty"`
	GroupID    string                 `json:"group_id,omitempty"`
	StepID     string                 `json:"step_id,omitempty"`
	Visibility string                 `json:"visibility,omitempty"` // "visible" | "compact" | "hidden"
}

// ToolResultData 工具调用结果数据
type ToolResultData struct {
	Name        string               `json:"name"`
	Success     bool                 `json:"success"`
	Output      string               `json:"output"`
	Display     string               `json:"display,omitempty"`
	Round       int                  `json:"round,omitempty"`
	GroupID     string               `json:"group_id,omitempty"`
	StepID      string               `json:"step_id,omitempty"`
	Visibility  string               `json:"visibility,omitempty"` // "visible" | "compact" | "hidden"
	Attachments []gateway.Attachment `json:"attachments,omitempty"`
	// DurationMS is the finished tool call's wall-clock time. Zero means the
	// producer did not measure it; older events omit the field.
	DurationMS int64 `json:"duration_ms,omitempty"`
}

// CompactData is session context compaction progress for client UI.
// phase: start | progress | done | failed | degraded
type CompactData struct {
	Phase               string `json:"phase"`
	Trigger             string `json:"trigger,omitempty"`
	Message             string `json:"message,omitempty"`
	BoundaryID          string `json:"boundary_id,omitempty"`
	SummarySource       string `json:"summary_source,omitempty"`
	Chunk               int    `json:"chunk,omitempty"`
	Chunks              int    `json:"chunks,omitempty"`
	PreTokenEstimate    int    `json:"pre_token_estimate,omitempty"`
	PostTokenEstimate   int    `json:"post_token_estimate,omitempty"`
	DroppedMessages     int    `json:"dropped_messages,omitempty"`
	RetainedMessages    int    `json:"retained_messages,omitempty"`
	RestoredAttachments int    `json:"restored_attachments,omitempty"`
	Model               string `json:"model,omitempty"`
	Error               string `json:"error,omitempty"`
}

// StatusData 状态更新数据
type StatusData struct {
	State            string `json:"state"` // "thinking" | "executing" | "idle" | "error"
	Message          string `json:"message,omitempty"`
	RunState         string `json:"run_state,omitempty"`
	Code             string `json:"code,omitempty"`
	GapFromSeq       uint64 `json:"gap_from_seq,omitempty"`
	GapToSeq         uint64 `json:"gap_to_seq,omitempty"`
	ByteOffset       int64  `json:"byte_offset,omitempty"`
	SnapshotSeq      uint64 `json:"snapshot_seq,omitempty"`
	ContinuousEndSeq uint64 `json:"continuous_end_seq,omitempty"`
}

// TaskEventData is a stored task event pushed to connected clients.
type TaskEventData struct {
	Type               string            `json:"type"`
	TaskID             string            `json:"task_id"`
	ParentID           string            `json:"parent_id,omitempty"`
	ExecutionSessionID string            `json:"execution_session_id,omitempty"`
	ParentSessionID    string            `json:"parent_session_id,omitempty"`
	Role               string            `json:"role,omitempty"`
	Status             string            `json:"status,omitempty"`
	Mode               string            `json:"mode,omitempty"`
	Message            string            `json:"message,omitempty"`
	Progress           float64           `json:"progress,omitempty"`
	ChildID            string            `json:"child_id,omitempty"`
	Error              string            `json:"error,omitempty"`
	SessionID          string            `json:"session_id,omitempty"`
	Description        string            `json:"description,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
}

// ErrorData 错误消息数据
type ErrorData struct {
	Code             string `json:"code"`
	Message          string `json:"message"`
	Retryable        bool   `json:"retryable,omitempty"`
	GapFromSeq       uint64 `json:"gap_from_seq,omitempty"`
	GapToSeq         uint64 `json:"gap_to_seq,omitempty"`
	ByteOffset       int64  `json:"byte_offset,omitempty"`
	ContinuousEndSeq uint64 `json:"continuous_end_seq,omitempty"`
	SnapshotSeq      uint64 `json:"snapshot_seq,omitempty"`
}

// ReconnectData 断线重连数据。
// LastSequence 为可选单调游标，兼容仅传递 LastMessageID 的旧客户端。
type ReconnectData struct {
	LastMessageID string `json:"last_message_id"`
	LastSequence  uint64 `json:"last_sequence,omitempty"`
}

// NewMessage 创建新消息
func NewMessage(msgType MessageType, sessionID string, data interface{}) (*Message, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	id := generateID()
	return &Message{
		Type:      msgType,
		SessionID: sessionID,
		ID:        id,
		EventID:   id,
		Timestamp: time.Now().UTC(),
		Data:      raw,
	}, nil
}

// ParseMessage 解析 WebSocket 消息
func ParseMessage(raw []byte) (*Message, error) {
	var msg Message
	if err := json.Unmarshal(raw, &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}

// ParseData 解析消息中的 Data 字段
func (m *Message) ParseData(v interface{}) error {
	return json.Unmarshal(m.Data, v)
}

// ID 生成器
var idCounter int64
var idMu sync.Mutex

func generateID() string {
	idMu.Lock()
	defer idMu.Unlock()
	idCounter++
	return fmt.Sprintf("ws-%d-%d", time.Now().UnixNano(), idCounter)
}
