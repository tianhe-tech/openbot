package opencode

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/sst/opencode-sdk-go"
	"github.com/sst/opencode-sdk-go/option"

	"github.com/user/opencode-gateway/internal/asyncwork"
)

// ErrEmptyPayload indicates the caller attempted to send an empty message.
var ErrEmptyPayload = errors.New("opencode: empty payload")

// ErrDuplicateRequest indicates a duplicate request was detected.
var ErrDuplicateRequest = errors.New("opencode: duplicate request detected")

// ErrMaxRetriesExceeded indicates all retry attempts failed.
var ErrMaxRetriesExceeded = errors.New("opencode: max retries exceeded")

const (
	// ContextUsageThreshold 上下文使用率达到此阈值时创建新session (默认80%)
	ContextUsageThreshold = 0.8
	// SummaryThreshold 上下文使用率达到此阈值时开始总结 (默认60%)
	SummaryThreshold = 0.6
	// DefaultMaxTokens 默认最大token数（capabilityCache 未初始化时的保守备用值）
	// 设置为 200k，避免 fallback 过小导致启动早期就虚触发压缩、然后 gate 封闭、真正充满时反而不压缩
	DefaultMaxTokens = 200000
	// EstimatedTokensPerMessage 估算每条消息的平均token数
	EstimatedTokensPerMessage = 200
	// FallbackMaxMessages 降级方案：按消息数判断（当token估算不可用时）
	FallbackMaxMessages = 50

	// MaxRetries 最大重试次数
	MaxRetries = 3
	// InitialRetryDelay 初始重试延迟
	InitialRetryDelay = 2 * time.Second
	// MaxRetryDelay 最大重试延迟
	MaxRetryDelay = 30 * time.Second
	// RequestDeduplicationWindow 请求去重时间窗口（只防止快速重复点击）
	RequestDeduplicationWindow = 30 * time.Second
	// ProviderCatalogCacheTTL provider/model 目录缓存时长
	ProviderCatalogCacheTTL = 30 * time.Second
)

// Streaming idle-timeout tunables. These control how long SendMessageStreaming
// waits for further SSE events before treating an async session as completed
// (and, in the no-content case, potentially triggering a session handoff).
//
// Long tool chains with big prefill (100k+ token inputs) and modern reasoning
// models (o1, Claude extended-thinking, DeepSeek-R1, etc.) routinely produce
// several minutes of SSE silence while the model thinks/prefills. The default
// for the no-content branch is therefore intentionally generous. Override via
// env:
//   - OPENCODE_STREAM_IDLE_TIMEOUT_SECONDS        : no-content timeout (default 600)
//   - OPENCODE_STREAM_IDLE_TIMEOUT_HASSENT_SECONDS: has-content timeout (default 120)
//   - OPENCODE_STREAM_BUSY_PROBE_EXTEND           : set to "0"/"false" to disable
//     the "still busy" probe that extends the no-content timeout when the
//     session still shows activity.
var (
	streamIdleTimeoutNoContent  = parseDurationEnvSeconds("OPENCODE_STREAM_IDLE_TIMEOUT_SECONDS", 600*time.Second)
	streamIdleTimeoutHasContent = parseDurationEnvSeconds("OPENCODE_STREAM_IDLE_TIMEOUT_HASSENT_SECONDS", 120*time.Second)
	streamBusyProbeEnabled      = parseBoolEnv("OPENCODE_STREAM_BUSY_PROBE_EXTEND", true)

	// questionReminderFirst / questionReminderSecond bound how long the session
	// waits for a user answer to a question/permission before nudging the user.
	// Previously the only reminder fired at streamIdleTimeoutNoContent (10 min),
	// which felt like the bot had gone silent. Two-level escalation gives a
	// gentle nudge early and a stronger one (with /abort hint) later.
	questionReminderFirst  = parseDurationEnvSeconds("OPENCODE_QUESTION_REMINDER_SECONDS", 120*time.Second)
	questionReminderSecond = parseDurationEnvSeconds("OPENCODE_QUESTION_REMINDER2_SECONDS", 600*time.Second)

	// maxRetryAttempts bounds how many times opencode's upstream provider may
	// retry a single turn (surfaced as message parts of type "retry", e.g.
	// {"type":"retry","attempt":12,"message":"No available channel for model ..."})
	// before the gateway gives up waiting and surfaces the error to the user.
	// Without this, a provider stuck in an endless retry loop (no available
	// channel, rate-limited, etc.) never emits session.idle, so the adapter
	// hangs in "正在处理中" indefinitely. Override via OPENCODE_MAX_RETRY_ATTEMPTS.
	maxRetryAttempts = parseIntEnv("OPENCODE_MAX_RETRY_ATTEMPTS", 5)

	// waitHintDelay is how long a turn may run without producing any content
	// before the adapter sends one "⏳ 正在处理中，无需操作，请稍候…" hint. It was
	// hard-coded to 8s, which fired on essentially every message (first-token
	// latency is usually longer than that, and chat adapters only "send" content
	// when the turn flushes), so the hint became noise. Override via
	// OPENCODE_WAIT_HINT_SECONDS.
	waitHintDelay = parseDurationEnvSeconds("OPENCODE_WAIT_HINT_SECONDS", 30*time.Second)

	// fallbackNoticeMode controls the user-visible "上游模型 X 暂时不可用，已自动
	// 切换到 Y" notice. The default ("auto") only tells the user when the model
	// THEY selected failed; when an auto-selected/default model is swapped out
	// behind the scenes the switch is logged but not pushed into the chat. It
	// used to be sent on the first message after every /new, because /new clears
	// the session and the next turn therefore falls back to the server default
	// model again. Override via OPENCODE_FALLBACK_NOTICE=auto|always|never.
	fallbackNoticeMode = parseFallbackNoticeMode(os.Getenv("OPENCODE_FALLBACK_NOTICE"))

	// defaultModelUnhealthyTTL is how long an auto-selected default model that
	// just failed a whole turn is skipped in favour of a healthy alternate.
	// Without it every fresh session (i.e. every /new) repeats the same doomed
	// first attempt and the same notice.
	defaultModelUnhealthyTTL = 10 * time.Minute
)

// Fallback-notice modes understood by OPENCODE_FALLBACK_NOTICE.
const (
	fallbackNoticeAuto   = "auto"
	fallbackNoticeAlways = "always"
	fallbackNoticeNever  = "never"
)

// parseFallbackNoticeMode normalizes the OPENCODE_FALLBACK_NOTICE value.
// Anything unrecognized (including an empty value) means "auto".
func parseFallbackNoticeMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case fallbackNoticeAlways:
		return fallbackNoticeAlways
	case fallbackNoticeNever:
		return fallbackNoticeNever
	default:
		return fallbackNoticeAuto
	}
}

// shouldNotifyFallbackUser reports whether an automatic model switch should be
// announced in the chat. explicit is true when the failing model is the one the
// user selected for this session (or the one an adapter pinned for the turn)
// rather than an automatically chosen default.
func shouldNotifyFallbackUser(explicit bool) bool {
	switch fallbackNoticeMode {
	case fallbackNoticeNever:
		return false
	case fallbackNoticeAlways:
		return true
	default:
		return explicit
	}
}

func parseDurationEnvSeconds(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return time.Duration(n) * time.Second
}

func parseBoolEnv(key string, def bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch v {
	case "":
		return def
	case "0", "false", "no", "off":
		return false
	case "1", "true", "yes", "on":
		return true
	}
	return def
}

// parseIntEnv reads a positive integer from the environment, returning def when
// unset, non-numeric, or <= 0.
func parseIntEnv(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

// Response represents the minimal data we expect back from OpenCode.
type Response struct {
	Deferred  bool                   `json:"deferred,omitempty"`
	Reply     string                 `json:"reply"`
	Trace     string                 `json:"trace_id"`
	SessionID string                 `json:"session_id"`
	MessageID string                 `json:"message_id"`
	Raw       map[string]interface{} `json:"raw,omitempty"`
}

// Attachment represents a media attachment encoded as data URI.
type Attachment struct {
	Mime     string `json:"mime"`
	URL      string `json:"url"`
	Filename string `json:"filename,omitempty"`
}

// MessagePayload collects the metadata adapters send to OpenCode.
type MessagePayload struct {
	OnSessionResolved       func(context.Context, string) error `json:"-"`
	OnCaptureCommitted      func()                              `json:"-"`
	DeliveryID              string                              `json:"delivery_id,omitempty"`
	OriginalContent         *string                             `json:"original_content,omitempty"`
	capture                 *TurnRef
	captureState            *captureTurnState
	Internal                bool              `json:"internal,omitempty"`
	RetryOfDelivery         bool              `json:"retry_of_delivery,omitempty"`
	Channel                 string            `json:"channel"`
	UserID                  string            `json:"user_id"`
	ThreadID                string            `json:"thread_id,omitempty"`
	SessionID               string            `json:"session_id,omitempty"`
	Content                 string            `json:"content"`
	Agent                   string            `json:"agent,omitempty"`     // 可选：指定使用的agent/skill名称
	Streaming               bool              `json:"streaming,omitempty"` // 是否使用流式返回
	ForegroundOnly          bool              `json:"-"`
	ResultOnly              bool              `json:"-"`
	Attachments             []Attachment      `json:"attachments,omitempty"`
	Metadata                map[string]string `json:"metadata,omitempty"`
	Model                   string            `json:"model,omitempty"` // 可选：指定模型 (格式 provider/model，如 tianhe-ai/GLM-5.2)，留空则由 selectModelOverride 决定
	fallbackAttemptedModels map[string]struct{}
	fallbackReady           <-chan struct{}
	resolvedSessionID       string
}

// StreamCallback defines a callback for streaming responses.
type StreamCallback func(chunk string) error

// EventHandler defines a callback for incoming OpenCode events.
type EventHandler func(ctx context.Context, event *opencode.EventListResponse) error

// ModelConfig 存储模型配置信息
type ModelConfig struct {
	ProviderID    string // 提供商ID (如 "anthropic", "openai")
	ModelID       string // 模型ID (如 "claude-3-opus", "gpt-4")
	ContextLength int    // 模型上下文长度
	LastUpdated   time.Time
}

// RequestRecord 记录已处理的请求用于去重
type RequestRecord struct {
	Hash      string
	Response  Response
	Timestamp time.Time
	InFlight  bool // 是否正在处理中
}

// RetryConfig 重试配置
type RetryConfig struct {
	MaxRetries      int
	InitialDelay    time.Duration
	MaxDelay        time.Duration
	RetryableErrors []string // 可重试的错误类型关键字
}

// QuestionOption 表示问题选项
type QuestionOption struct {
	Label       string `json:"label"`
	Description string `json:"description"`
}

// QuestionItem 表示单个子问题
type QuestionItem struct {
	Header   string           `json:"header"`
	Question string           `json:"question"`
	Multiple bool             `json:"multiple"`
	Options  []QuestionOption `json:"options"`
}

// TodoItem mirrors the todo.updated payload.
type TodoItem struct {
	ID       string `json:"id"`
	Task     string `json:"task"`
	Content  string `json:"content"`
	Status   string `json:"status"`
	Priority string `json:"priority"`
}

func (t TodoItem) Text() string {
	if strings.TrimSpace(t.Content) != "" {
		return t.Content
	}
	return t.Task
}

func (t TodoItem) PriorityLabel() string {
	switch strings.ToLower(strings.TrimSpace(t.Priority)) {
	case "high":
		return "高"
	case "medium":
		return "中"
	case "low":
		return "低"
	default:
		if strings.TrimSpace(t.Priority) == "" {
			return "未设置"
		}
		return t.Priority
	}
}

// FileDiff mirrors the session.diff payload.
type FileDiff struct {
	Path    string `json:"path"`
	Added   int    `json:"added"`
	Removed int    `json:"removed"`
}

// Question represents a pending question that needs user confirmation
type Question struct {
	ID           string         `json:"id"`
	SessionID    string         `json:"session_id"`
	MessageID    string         `json:"message_id"`
	Text         string         `json:"text"`          // 简化的问题文本（向后兼容）
	Options      []string       `json:"options"`       // 简化的选项列表（向后兼容）
	Questions    []QuestionItem `json:"questions"`     // 详细的子问题列表（新版）
	IsPermission bool           `json:"is_permission"` // 是否是权限请求
	Directory    string         `json:"directory"`     // 权限请求的工作目录
	CreatedAt    time.Time      `json:"created_at"`
}

// IsValidAnswer checks whether the user input is a valid answer for this question.
// Returns true if:
//   - The question has no options (free-form, any text is valid)
//   - Input is a number within 1..len(options)
//   - Input matches an option label (case-insensitive prefix)
//   - Input is a semicolon-separated list of valid per-question indices ("1;2" etc.)
//
// Returns false if the question has options and the input doesn't match any of them,
// which means the user likely sent an unrelated message rather than answering.
func (q *Question) IsValidAnswer(input string) bool {
	raw := strings.TrimSpace(input)
	if raw == "" {
		return false
	}

	// Collect all available option labels.
	var optionLabels []string
	if len(q.Questions) > 0 {
		// Multi-question format: validate as semicolon-separated per-question
		// indices or a single index across the first question's options.
	} else if len(q.Options) > 0 {
		optionLabels = q.Options
	}

	// No options → free-form question, any non-empty input is valid.
	if len(optionLabels) == 0 && len(q.Questions) == 0 {
		return true
	}

	// Multi-question format: validate each ";" part is a valid 1-based index
	// for its corresponding sub-question's options.
	if len(q.Questions) > 0 && strings.Contains(raw, ";") {
		parts := strings.Split(raw, ";")
		allValid := true
		for i, part := range parts {
			part = strings.TrimSpace(part)
			if part == "" {
				allValid = false
				break
			}
			idx, err := strconv.Atoi(part)
			if err != nil {
				allValid = false
				break
			}
			qi := 0
			if i < len(q.Questions) {
				qi = i
			}
			if len(q.Questions[qi].Options) == 0 {
				continue // no options for this sub-question, accept any
			}
			if idx < 1 || idx > len(q.Questions[qi].Options) {
				allValid = false
				break
			}
		}
		return allValid
	}

	// Single numeric index: must be within range.
	if idx, err := strconv.Atoi(raw); err == nil {
		if len(q.Questions) > 0 && len(q.Questions[0].Options) > 0 {
			return idx >= 1 && idx <= len(q.Questions[0].Options)
		}
		if len(optionLabels) > 0 {
			return idx >= 1 && idx <= len(optionLabels)
		}
		return true // no options, accept any number
	}

	// Text input: must match an option label (case-insensitive substring).
	if len(optionLabels) > 0 {
		lower := strings.ToLower(raw)
		for _, label := range optionLabels {
			if strings.Contains(strings.ToLower(label), lower) ||
				strings.Contains(lower, strings.ToLower(label)) {
				return true
			}
		}
		return false
	}

	// If only Questions array with no semicolon, validate against first
	// question's options.
	if len(q.Questions) > 0 && len(q.Questions[0].Options) > 0 {
		lower := strings.ToLower(raw)
		for _, opt := range q.Questions[0].Options {
			if strings.Contains(strings.ToLower(opt.Label), lower) ||
				strings.Contains(lower, strings.ToLower(opt.Label)) {
				return true
			}
		}
		return false
	}

	return true
}

// Client knows how to talk to the remote OpenCode service using the official SDK.
type Client struct {
	sdk                      *opencode.Client
	endpoint                 string
	apiKey                   string
	httpClient               *http.Client
	sseClient                *http.Client // 专用于 SSE 长连接，不设超时（http.Client.Timeout 对流式响应是总时长限制）
	eventHandlers            []EventHandler
	eventListenerMu          sync.RWMutex
	sessionHandlers          sync.Map // map[sessionID]EventHandler for fast lookup
	sessionHandlersMu        sync.Mutex
	sessionHandlerSerial     uint64
	sessionHandlerTokens     map[string]uint64
	messageToSession         sync.Map     // map[messageID]sessionID for events with only messageID
	messageRoles             sync.Map     // map[messageID]role("user"/"assistant")
	sessionMu                sync.RWMutex // 用于保护 session 相关操作
	sessions                 sync.Map     // map[threadID]sessionID
	sessionLocks             sync.Map     // map[threadID]*sync.Mutex for preventing concurrent session operations
	sessionsMu               sync.RWMutex // 保护 sessions 的读写
	messageCount             sync.Map     // map[sessionID]int tracks messages per session
	toolCallCount            sync.Map     // map[sessionID]int tracks completed tool calls per session
	tokenCount               sync.Map     // map[sessionID]int tracks estimated tokens per session
	sessionSummary           sync.Map     // map[sessionID]string stores session summaries
	sessionPreviews          sync.Map     // map[sessionID]string caches the derived /sessions preview
	modelConfig              sync.Map     // map[sessionID]*ModelConfig caches model config per session
	requestCache             sync.Map     // map[requestHash]*RequestRecord 请求去重缓存
	runningSessions          sync.Map     // map[sessionID]bool 跟踪正在运行的session
	pendingQuestions         sync.Map     // map[questionID]*Question 待回答的问题
	pendingQuestionsMu       sync.Mutex
	pendingQuestionsRevision uint64
	todoCache                sync.Map // map[sessionID][]TodoItem
	diffCache                sync.Map // map[sessionID][]FileDiff
	directory                string
	timeout                  time.Duration // 默认超时时间
	retryConfig              RetryConfig   // 重试配置
	devCoreEnabled           bool          // 是否启用开发助手内核提示词注入
	devCorePrompt            string        // 开发助手内核提示词
	enableSkillHint          bool          // 是否在消息中添加skill提示
	skillHintCache           []string      // 缓存的可用skill列表
	skillCacheMu             sync.RWMutex
	showThinking             bool
	finalOnly                bool
	showSteps                bool
	modeMu                   sync.RWMutex
	lastHealthCheck          time.Time    // 最后一次健康检查时间
	isHealthy                bool         // OpenCode server是否健康
	healthCheckMu            sync.RWMutex // 保护健康状态
	modelOverride            sync.Map     // map[sessionID]opencode.SessionPromptParamsModel
	// pendingOverride carries a user's /model override across a fallback
	// session handoff. When attemptFallbackRetry keeps the override (because
	// the failed model differs from the user's choice), it stores it here
	// keyed by threadID; the next streaming turn that creates a fresh session
	// applies it to the new sessionID so the user's model choice survives.
	pendingOverride  sync.Map // map[threadID]opencode.SessionPromptParamsModel
	providerCacheMu  sync.RWMutex
	providerCacheAt  time.Time
	providerCache    []Provider
	capabilityCache  map[string]modelCapability // key: lower(provider/model)
	defaultModelHint *opencode.SessionPromptParamsModel
	// unhealthyDefaults remembers models (normally the auto-selected default)
	// that just failed a turn, so a fresh session — e.g. the first message after
	// /new — does not repeat the same doomed attempt. Entries expire after
	// defaultModelUnhealthyTTL so a provider that comes back is retried
	// automatically. key: normalizeModelKey(provider, model).
	unhealthyDefaults    sync.Map         // map[string]time.Time (expiry)
	breaker              *CircuitBreaker  // per provider/model failure tracking; nil-safe
	memStore             MemStoreRecorder // optional memory store (set via WithMemStore)
	conversationRecorder ConversationRecorder
	captureMu            sync.Mutex
	captureClosing       bool
	captureProducers     sync.WaitGroup

	// asyncQueue runs background work (handoff summarization, skill candidates)
	// off the user-facing request path. nil-safe.
	asyncQueue *asyncwork.Queue
	// pendingHandoffs tracks threads whose async handoff save is in flight.
	// Value is chan struct{} that is closed when the async job finishes.
	// Consulted by maybeInjectHandoff so the next turn waits briefly for the
	// summary to land before deciding there's no handoff to inject.
	pendingHandoffs sync.Map // map[threadID]chan struct{}

	// probeSnapshots stores the last session activity signature observed by
	// probeSessionStillBusy, keyed by sessionID. Used to detect activity across
	// probes (new messages / growing assistant text) even when no tool part is
	// in a pending/running state — e.g. pure-thinking / reasoning models.
	probeSnapshots sync.Map // map[sessionID]sessionProbeSnapshot

	// activeHandlers tracks the live StreamingSessionHandler for an in-flight
	// turn, keyed by sessionID. Populated when a streaming turn starts and
	// removed on completion. Lets /session-status report live state (retry
	// attempts, last event, content-sent) without touching the SSE hot path.
	activeHandlers sync.Map // map[sessionID]*StreamingSessionHandler

	// claimedSessions tracks sessions adopted from the opencode TUI via
	// ClaimSession. key: sessionID, value: claimedSession. A claimed session
	// keeps its forwarding handler registered across turns, so this map is what
	// SendMessageToSession consults to find the delivery target.
	claimedSessions sync.Map // map[sessionID]claimedSession
	claimedSender   ClaimedSessionSender
	claimedSenderMu sync.RWMutex
	claimedHook     ClaimedSessionHook
	claimedHookMu   sync.RWMutex
	// claimedUserResolver resolves a channel-only claim ("[feishu] my work") to
	// the adapter's sole user. Nil means channel-only claims are ignored.
	claimedUserResolver   ClaimUserResolver
	claimedUserResolverMu sync.RWMutex
	// claimedChannelChecker validates a /transfer target channel against the
	// host's adapter registry. Nil means any channel name is accepted.
	claimedChannelChecker   ClaimChannelChecker
	claimedChannelCheckerMu sync.RWMutex
	cronSessionChecker      func(string) bool
	cronSessionCheckerMu    sync.RWMutex
	// sessionSwitchRouting is the adapter-side half of a transactional
	// /switch: it owns the user→session map and the per-session platform
	// delivery metadata. Nil means /switch only moves the client-side thread
	// mapping, which is what a host without adapters (tests) needs.
	sessionSwitchRouting   SessionSwitchRouting
	sessionSwitchRoutingMu sync.RWMutex

	// suspendedClaims holds claimed sessions whose forwarding handler has been
	// detached by /switch. key: sessionID, value: struct{}.
	//
	// A suspended session keeps its claim record and its title prefix — it still
	// belongs to the user and must stay in /sessions — but its output is no
	// longer mirrored into the chat. This is deliberately NOT a release: a
	// release strips the prefix, which would remove the session from the very
	// listing the user is switching with.
	suspendedClaims  sync.Map // map[sessionID]struct{}
	claimTransitions sync.Map

	// syncClaimProbes throttles the GetSession probe that a /global/event sync
	// envelope triggers. key: sessionID, value: time.Time of the last probe.
	// The sync envelope carries no title, so learning whether a rename happened
	// costs an HTTP round-trip; session.updated.1 fires on every session record
	// change, so a busy session can emit dozens per minute.
	syncClaimProbes sync.Map // map[sessionID]time.Time

	// shellSessionID caches a dedicated session used exclusively for /cmd shell
	// execution. When a user's conversation session is busy running an AI task,
	// the shell endpoint returns 409 SessionBusyError; running shell in this
	// separate session (which never runs AI turns) avoids the conflict so /cmd
	// works regardless of task state. Guarded by shellSessionMu.
	shellSessionID string
	shellSessionMu sync.Mutex

	// recentHandoffs tracks per-thread handoff timestamps for circuit-breaking.
	// If a thread triggers ≥2 handoffs within handoffBreakerWindow, further
	// handoff attempts on that thread are skipped and the user is informed that
	// the upstream is persistently unhealthy — preventing an endless
	// clear-session loop when the real fault is outside #21173.
	recentHandoffs sync.Map // map[threadID][]time.Time

	// skillCandidateHook, when non-nil, is invoked after a successful assistant
	// reply or a session handoff so the skill-autogen service can decide whether
	// to mine a skill candidate from the conversation. nil-safe.
	skillCandidateHook SkillCandidateHook

	// commandInterceptors are consulted (in order) before dispatching to
	// opencode. The first interceptor that returns handled=true short-circuits
	// the request with its reply. nil-safe.
	commandInterceptors []CommandInterceptor

	// knowledgeCandidateHook, when non-nil, is invoked at a session boundary so
	// the knowledge service can decide whether to extract durable facts. It is
	// separate from skillCandidateHook because the two mine different things
	// from the same event and either can be enabled without the other. nil-safe.
	knowledgeCandidateHook KnowledgeCandidateHook

	// knowledgeIndex, when non-nil, supplies the bounded knowledge block
	// prepended to the first message of a session. nil-safe.
	knowledgeIndex KnowledgeIndexStore

	// childSessions tracks subagent sessions spawned by "task" tool calls.
	// Key: parent sessionID, Value: []ChildSessionInfo. The mutex protects
	// slice reads and writes performed concurrently by the SSE listener and
	// /status requests.
	childSessions   sync.Map // map[string][]ChildSessionInfo
	childSessionsMu sync.RWMutex

	// stuckSessionHooks are invoked when GetSessionDiagnostics detects a child
	// or main session that appears hung on the opencode server side. Multiple
	// adapters share one Client, so hooks must be additive rather than letting
	// the last initialized adapter overwrite earlier registrations.
	stuckSessionHooks   []StuckSessionHook
	stuckSessionHooksMu sync.RWMutex
	stuckAlerts         sync.Map // map[parentID + "|" + childID]struct{}
}

// Option mutates a client during construction.
type Option func(*Client)

const defaultDevCorePrompt = "你是 Dev Core。请按用户偏好输出，回答清晰、可执行、可验证。"

// WithDirectory sets the working directory for sessions.
func WithDirectory(dir string) Option {
	return func(c *Client) {
		c.directory = dir
	}
}

// WithTimeout sets the default timeout for OpenCode operations.
func WithTimeout(timeout time.Duration) Option {
	return func(c *Client) {
		c.timeout = timeout
	}
}

// WithEventHandler registers a handler for incoming events.
func WithEventHandler(handler EventHandler) Option {
	return func(c *Client) {
		c.eventHandlers = append(c.eventHandlers, handler)
	}
}

// WithRetryConfig sets custom retry configuration.
func WithRetryConfig(cfg RetryConfig) Option {
	return func(c *Client) {
		c.retryConfig = cfg
	}
}

// WithCircuitBreaker installs a per provider/model circuit breaker. When
// nil the breaker is disabled and all requests are allowed. Construct via
// NewCircuitBreaker(config.CircuitBreakerConfig{...}).
func WithCircuitBreaker(b *CircuitBreaker) Option {
	return func(c *Client) {
		c.breaker = b
	}
}

// MemStoreRecorder is the minimal interface the Client calls to record and recall conversations.
// Implemented by *memstore.Store via an adapter wrapper in main.go.
type MemStoreRecorder interface {
	// RecordConversation persists one completed request/response turn.
	// workDir is the opencode working directory (e.g. "/root/openbot"); pass empty string if unknown.
	RecordConversation(adapter, userID, request, response, workDir string)
}

// HandoffStore is an optional extension the memstore adapter may implement to
// support session-handoff recovery when the upstream opencode server becomes
// stuck on a session (see sst/opencode#21173). A Client probes for this via
// type assertion on the MemStoreRecorder; nil support is fine.
type HandoffStore interface {
	SaveSessionHandoff(threadID, adapter, userID, oldSessionID, summary, lastUserMsg string) error
	LoadPendingHandoff(threadID string) (summary, lastUserMsg string, ok bool)
	MarkHandoffConsumed(threadID string)
	// BuildHandoffSummary takes parallel role/content slices (same length) and
	// returns a compressed text recap of the session.
	BuildHandoffSummary(roles []string, contents []string) string
	BuildHandoffPreamble(summary, prevUnanswered, currentUserMsg string) string
	// SanitizeUserContent strips nested handoff preambles, <think> blocks, and
	// memstore recall wrappers from a raw user message so it can safely be
	// saved as lastUserMsg or used as a handoff anchor.
	SanitizeUserContent(content string) string
}

// SkillCandidateTrigger describes what prompted a candidate-mining attempt.
type SkillCandidateTrigger string

const (
	// SkillTriggerHandoff fires after a session is compressed and saved via
	// triggerSessionHandoff; the user's stuck conversation is a useful source
	// of "what problem were we trying to solve" context.
	SkillTriggerHandoff SkillCandidateTrigger = "on_handoff"
	// SkillTriggerLongSession fires after a successful assistant reply on a
	// thread that has accumulated enough turns to plausibly be a reusable
	// procedure.
	SkillTriggerLongSession SkillCandidateTrigger = "on_long_session"
)

// SkillCandidateEvent is the payload the Client hands to the skill-autogen hook.
// Fields are intentionally plain strings so the opencode package does not need
// to import skillgen.
type SkillCandidateEvent struct {
	Trigger   SkillCandidateTrigger
	ThreadID  string
	SessionID string
	Adapter   string
	UserID    string
	// LastUserMsg is the most recent user utterance on the thread (may be empty
	// for long-session triggers where the mining job will refetch history).
	LastUserMsg string
	// TurnCount best-effort count of exchanges for gating.
	TurnCount int
	// ToolCallCount is the number of tool calls completed in this session.
	// More reliable than TurnCount for measuring task complexity: a PDF→Excel
	// conversion completes 5+ tool calls in a single turn.
	ToolCallCount int
}

// SkillCandidateHook is invoked (best-effort, non-blocking from the Client's
// perspective — implementations must return quickly or enqueue their own async
// work) when the Client observes an event that could seed a reusable skill.
type SkillCandidateHook interface {
	OnSkillCandidate(event SkillCandidateEvent)
}

// CommandInterceptor allows gateway-level synthetic slash commands (e.g.,
// /skill-list, /skill-approve) to short-circuit the opencode round-trip.
// HandleCommand returns (reply, true) when it handled the message; the client
// then returns a synthesized Response without forwarding to the opencode
// server. Returns ("", false) when the message is not a recognized command.
type CommandInterceptor interface {
	HandleCommand(adapter, userID, message string) (reply string, handled bool)
}

// KnowledgeCandidateTrigger names the event that made a conversation worth
// extracting durable facts from.
//
// There is deliberately no "every message" trigger. The plan requires that
// extraction is not run for every message, and a trigger that fires per message
// would be exactly that. A handoff is a session boundary — the natural point at
// which a unit of work is finished — and an explicit remember is the user
// asking for it.
type KnowledgeCandidateTrigger string

const (
	// KnowledgeTriggerHandoff fires when a stuck session is handed off.
	KnowledgeTriggerHandoff KnowledgeCandidateTrigger = "on_handoff"
	// KnowledgeTriggerExplicit fires when the user asks to remember something.
	KnowledgeTriggerExplicit KnowledgeCandidateTrigger = "on_explicit"
)

// KnowledgeCandidateEvent is the signal handed to a KnowledgeCandidateHook.
// Fields are plain strings so the opencode package does not need to import the
// knowledge package.
type KnowledgeCandidateEvent struct {
	Trigger   KnowledgeCandidateTrigger
	ThreadID  string
	SessionID string
	Adapter   string
	UserID    string
	// TurnCount and ToolCallCount are advisory: the hook decides whether the
	// conversation is substantial enough to be worth a model call.
	TurnCount     int
	ToolCallCount int
}

// KnowledgeCandidateHook is invoked (best-effort, non-blocking from the
// Client's perspective — implementations must return quickly or enqueue their
// own async work) when the Client observes a conversation worth extracting
// durable facts from.
type KnowledgeCandidateHook interface {
	OnKnowledgeCandidate(event KnowledgeCandidateEvent)
}

// KnowledgeIndexStore supplies the bounded knowledge block injected at session
// start. It is a separate interface from MemStoreRecorder so a store that can
// record but not index simply does not implement it.
type KnowledgeIndexStore interface {
	// LoadKnowledgeIndex returns the rendered block for the scope, or "" when
	// there is nothing to inject. It must be bounded and must not block for
	// long: it runs on the request path.
	LoadKnowledgeIndex(adapter, userID, project string) string
}

// WithMemStore attaches an optional memory store that records every successful
// conversation turn (request → response) for later recall.
func WithMemStore(ms MemStoreRecorder) Option {
	return func(c *Client) {
		c.memStore = ms
	}
}

// WithSkillHint enables automatic skill hint injection.
func WithSkillHint(enable bool) Option {
	return func(c *Client) {
		c.enableSkillHint = enable
	}
}

// WithDevCoreProfile configures the always-on developer profile prompt that is
// injected before each user message.
func WithDevCoreProfile(enabled bool, prompt string) Option {
	return func(c *Client) {
		c.devCoreEnabled = enabled
		c.devCorePrompt = strings.TrimSpace(prompt)
	}
}

// WithServerUnavailableHandler keeps backward compatibility with previous options API.
func WithServerUnavailableHandler(handler func(ctx context.Context, reason string) (string, error)) Option {
	return func(c *Client) {
		if handler == nil {
			return
		}
		c.eventHandlers = append(c.eventHandlers, func(ctx context.Context, event *opencode.EventListResponse) error {
			return nil
		})
	}
}

// NewClient builds a Client instance using the official OpenCode SDK.
func NewClient(endpoint, apiKey string, opts ...Option) *Client {
	client := &Client{
		sdk: opencode.NewClient(
			option.WithBaseURL(endpoint),
			// option.WithAPIKey(apiKey), // If SDK supports API key authentication
		),
		endpoint: strings.TrimRight(endpoint, "/"),
		apiKey:   apiKey,
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
		},
		// sseClient 用于 SSE 长连接（global/event 和 session/event 流）。
		// 不设置 Timeout：http.Client.Timeout 对流式响应是总时长限制，
		// 60s 超时会把正常的 SSE heartbeat 连接定期掐断，导致 attempt #1437 的现象。
		sseClient: &http.Client{
			Timeout: 0, // no timeout for long-lived SSE streams
		},
		eventHandlers: make([]EventHandler, 0),
		directory:     ".",
		timeout:       1200 * time.Second, // 20分钟超时，给复杂任务（如模型微调、大规模代码生成）足够时间
		retryConfig: RetryConfig{
			MaxRetries:   MaxRetries,
			InitialDelay: InitialRetryDelay,
			MaxDelay:     MaxRetryDelay,
			RetryableErrors: []string{
				// 注意：不包括 "context deadline exceeded"，因为超时意味着任务需要更长时间
				// 重试会导致重复发送请求到OpenCode
				"connection refused",
				"connection reset",
				"temporarily unavailable",
				"503",
				"502",
				"500",
			},
		},
		devCoreEnabled:  false,
		enableSkillHint: false,       // 默认禁用skill提示
		isHealthy:       false,       // 初始状态未知
		lastHealthCheck: time.Time{}, // 未检查过
		breaker:         NewCircuitBreaker(DefaultCircuitBreakerConfig()),
	}

	for _, opt := range opts {
		opt(client)
	}

	// 启动后台清理协程
	go client.cleanupRequestCache()

	// 启动后进行首次健康检查
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.CheckHealth(ctx); err != nil {
			log.Printf("opencode: initial health check failed: %v", err)
		} else {
			log.Printf("opencode: initial health check succeeded")
		}
	}()

	return client
}

// Ready reports if the client has enough data to operate.
func (c *Client) Ready() bool {
	return c.sdk != nil
}

// CheckHealth checks if the OpenCode server is running and accessible.
// It caches the result for 10 seconds to avoid excessive health checks.
func (c *Client) CheckHealth(ctx context.Context) error {
	// 检查缓存的健康状态（10秒内）
	c.healthCheckMu.RLock()
	if time.Since(c.lastHealthCheck) < 10*time.Second && c.isHealthy {
		c.healthCheckMu.RUnlock()
		return nil
	}
	c.healthCheckMu.RUnlock()

	// 执行健康检查：尝试列出sessions
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err := c.sdk.Session.List(ctx, opencode.SessionListParams{})

	c.healthCheckMu.Lock()
	c.lastHealthCheck = time.Now()
	if err != nil {
		c.isHealthy = false
		c.healthCheckMu.Unlock()
		return fmt.Errorf("opencode server不可用: %w\n\n💡 请确保：\n1. OpenCode server已启动\n2. 服务地址配置正确 (%s)\n3. 网络连接正常", err, c.endpoint)
	}
	c.isHealthy = true
	c.healthCheckMu.Unlock()

	return nil
}

// IsHealthy returns the cached health status.
func (c *Client) IsHealthy() bool {
	c.healthCheckMu.RLock()
	defer c.healthCheckMu.RUnlock()
	return c.isHealthy
}

func (c *Client) applyAuthHeaders(header http.Header) {
	if header == nil {
		return
	}
	if c.apiKey != "" {
		header.Set("Authorization", "Bearer "+c.apiKey)
	}
}

func (c *Client) maybeHandleServerUnavailable(ctx context.Context, err error, source string) {
	if err == nil {
		return
	}
	log.Printf("opencode: %s unavailable: %v", source, err)

	// Best-effort health refresh for better user-facing diagnostics.
	checkCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if healthErr := c.CheckHealth(checkCtx); healthErr != nil {
		log.Printf("opencode: health check failed after %s error: %v", source, healthErr)
	}
}

// SendMessage forwards an adapter payload to OpenCode and returns its response.
// 注意：OpenCode支持两种模式：
// 1. POST /session/:id/message - 同步模式，等待响应后返回
// 2. POST /session/:id/prompt_async - 异步模式，立即返回204，通过事件流获取结果
// 对于长时间任务，应该使用异步模式+事件监听
func (c *Client) SendMessage(ctx context.Context, payload MessagePayload) (Response, error) {
	if err := c.enterCaptureProducer(); err != nil {
		return Response{}, err
	}
	defer c.leaveCaptureProducer()
	// Intercept synthetic slash commands (e.g., /skill-*) before any opencode
	// dispatch so they never hit the remote server.
	if resp, handled := c.dispatchInterceptors(payload); handled {
		return resp, nil
	}
	log.Printf("opencode: TRACE ENTER_SENDMESSAGE channel=%s user=%s thread=%s streaming=%t attachments=%d",
		payload.Channel,
		payload.UserID,
		payload.ThreadID,
		payload.Streaming,
		len(payload.Attachments),
	)
	log.Printf("opencode: SendMessage called (channel=%s, user=%s, thread=%s, streaming=%t, attachments=%d)",
		payload.Channel,
		payload.UserID,
		payload.ThreadID,
		payload.Streaming,
		len(payload.Attachments),
	)
	if !c.Ready() {
		return Response{}, fmt.Errorf("opencode: client not configured")
	}

	if strings.TrimSpace(payload.Content) == "" {
		return Response{}, ErrEmptyPayload
	}
	if err := c.checkExplicitSessionOwnership(payload); err != nil {
		return Response{}, err
	}
	if err := c.beginCapture(ctx, &payload); err != nil {
		return Response{}, err
	}

	// ========== 会话接续注入（上一会话因 opencode 服务端死锁中断时自动恢复）==========
	c.maybeInjectHandoff(&payload)
	// ========== 会话起始知识注入（有界，仅在新会话首条消息时生效）==========
	c.maybeInjectKnowledge(&payload)

	// ========== 健康检查：确保OpenCode server已启动 ==========
	if err := c.CheckHealth(ctx); err != nil {
		return Response{}, err
	}

	// ========== 请求去重检查（仅防止快速重复点击）==========
	requestHash := generateRequestHash(payload)
	if record, isDuplicate := c.checkAndMarkRequest(requestHash); isDuplicate {
		if !record.InFlight {
			// 已完成的请求，返回缓存的响应（快速响应）
			// 这不是真正的重复，只是缓存命中
			return record.Response, nil
		}
		// 请求正在处理中（30秒内的快速重复点击）
		log.Printf("opencode: duplicate request detected, request is still processing (in-flight)")
		return Response{}, ErrDuplicateRequest
	}

	// 确保请求完成时更新状态
	defer func() {
		// 如果发生panic，清理请求状态
		if r := recover(); r != nil {
			c.failRequest(requestHash)
			panic(r)
		}
	}()

	sessionID := payload.resolvedSessionID
	if sessionID == "" || sessionID != payload.SessionID {
		sessionCtx, sessionCancel := context.WithTimeout(ctx, 30*time.Second)
		resolved, err := c.ResolveOrCreateSession(sessionCtx, payload)
		sessionCancel()
		if err != nil {
			c.failRequest(requestHash)
			return Response{SessionID: resolved}, err
		}
		sessionID = resolved
	}
	{
		count, _ := c.messageCount.LoadOrStore(sessionID, 0)
		tokens, _ := c.tokenCount.LoadOrStore(sessionID, 0)
		estimatedMsgTokens := estimateTokens(payload.Content)
		maxContextTokens := c.getMaxContextLength(sessionID)
		contextUsage := float64(tokens.(int)+estimatedMsgTokens) / float64(maxContextTokens)
		log.Printf("opencode: session %s - messages: %d, tokens: %d/%d (%.1f%%), estimated msg tokens: %d",
			sessionID, count.(int), tokens.(int), maxContextTokens, contextUsage*100, estimatedMsgTokens)
		if contextUsage >= ContextUsageThreshold {
			log.Printf("opencode: session %s context usage %.1f%% >= threshold %.1f%%, server will auto-compact in prompt loop",
				sessionID, contextUsage*100, ContextUsageThreshold*100)
		}
	}

	// ========== 增强消息内容 ==========
	// 添加skill提示（仅在session开始时）
	enhancedContent := c.enhanceContentWithSkillHint(payload.Content, sessionID)

	// Build message parts
	parts := []opencode.SessionPromptParamsPartUnion{}

	// Add agent part if specified
	// Note: OpenCode支持多种模式：
	// - chat: 普通对话模式，无需确认
	// - plan: 规划模式，会生成计划
	// - build: 构建模式，需要用户确认才执行（可能导致等待）
	if payload.Agent != "" {
		parts = append(parts, opencode.AgentPartInputParam{
			Name: opencode.F(payload.Agent),
			Type: opencode.F(opencode.AgentPartInputTypeAgent),
		})
		log.Printf("opencode: using agent '%s' for session %s", payload.Agent, sessionID[:8])
	}

	// Add text content (使用增强后的内容)
	parts = append(parts, opencode.TextPartInputParam{
		Text: opencode.F(enhancedContent),
		Type: opencode.F(opencode.TextPartInputTypeText),
	})

	log.Printf("opencode: payload attachments count=%d", len(payload.Attachments))
	// Add file parts from adapter attachments so OpenCode can perform multimodal understanding.
	for idx, attachment := range payload.Attachments {
		urlValue := strings.TrimSpace(attachment.URL)
		if urlValue == "" {
			continue
		}

		mimeValue := strings.TrimSpace(attachment.Mime)
		if mimeValue == "" {
			if inferredMime := inferMimeFromDataURI(urlValue); inferredMime != "" {
				mimeValue = inferredMime
			}
		}
		if mimeValue == "" {
			mimeValue = "application/octet-stream"
		}

		filePart := opencode.FilePartInputParam{
			Type: opencode.F(opencode.FilePartInputTypeFile),
			Mime: opencode.F(mimeValue),
			URL:  opencode.F(urlValue),
		}
		if name := strings.TrimSpace(attachment.Filename); name != "" {
			filePart.Filename = opencode.F(name)
		}

		parts = append(parts, filePart)
		log.Printf("opencode: attached file part #%d for session %s (mime=%s, url_len=%d)", idx+1, sessionID[:8], mimeValue, len(urlValue))
	}

	// Priority: payload.Model (explicit caller override, e.g. skillgen drafter)
	// > selectModelOverride (session override / multimodal auto-select).
	var modelOverride *opencode.SessionPromptParamsModel
	modelReason := ""
	if pid, mid, ok := parseProviderModelRef(payload.Model); ok {
		modelOverride = modelFromRef(pid, mid)
		modelReason = "payload.Model (caller-specified)"
		log.Printf("opencode: using caller-specified model %s/%s for session %s", pid, mid, sessionID[:8])
	} else if payload.ForegroundOnly {
		if c.defaultModelHint != nil {
			model := *c.defaultModelHint
			modelOverride = &model
			modelReason = "foreground default model"
		}
	} else {
		modelOverride, modelReason = c.selectModelOverride(ctx, sessionID, payload)
	}
	log.Printf("opencode: modelOverride selected=%t reason=%s", modelOverride != nil, modelReason)
	if modelOverride != nil {
		ctxLen := c.getMaxContextLength(sessionID)
		log.Printf("opencode: selected model %s/%s for session %s (%s), contextLength=%d",
			modelOverride.ProviderID.Value, modelOverride.ModelID.Value, sessionID[:8], modelReason, ctxLen)
		if payload.Streaming {
			if active, ok := c.activeHandlers.Load(sessionID); ok {
				if handler, ok := active.(*StreamingSessionHandler); ok {
					handler.SetModelUsed(modelOverride)
				}
			}
		}
	}

	// 流式模式统一使用异步 prompt_async，model override 直接放进 POST body 即可生效
	var captureAttempt AttemptRef
	var sourceMessageID []string
	if payload.capture != nil {
		var captureErr error
		captureAttempt, captureErr = c.bindCapture(ctx, *payload.capture, sessionID, payload.RetryOfDelivery)
		if captureErr != nil {
			c.failRequest(requestHash)
			return Response{}, captureErr
		}
		sourceMessageID = []string{captureAttempt.UserMessageID}
		if payload.captureState != nil {
			payload.captureState.bind(captureAttempt)
		}
		c.captureInputAttachments(payload)
	}
	if payload.Streaming {
		if modelOverride != nil {
			log.Printf("opencode: streaming request for session %s using async prompt with model override %s/%s",
				sessionID[:min(8, len(sessionID))], modelOverride.ProviderID.Value, modelOverride.ModelID.Value)
		}
		c.runningSessions.Store(sessionID, true)
		if payload.ResultOnly {
			if value, ok := c.activeHandlers.Load(sessionID); ok {
				value.(*StreamingSessionHandler).ResetForNewPrompt()
			}
		}
		if err := c.sendPromptAsync(ctx, sessionID, parts, modelOverride, sourceMessageID...); err != nil {
			c.runningSessions.Delete(sessionID)
			c.failRequest(requestHash)
			return Response{}, fmt.Errorf("opencode: prompt_async: %w", err)
		}

		// 仅统计用户消息本身的tokens，回复在事件流中获取
		count, _ := c.messageCount.LoadOrStore(sessionID, 0)
		c.messageCount.Store(sessionID, count.(int)+1)
		estimatedMsgTokens := estimateTokens(payload.Content)
		tokens, _ := c.tokenCount.LoadOrStore(sessionID, 0)
		c.tokenCount.Store(sessionID, tokens.(int)+estimatedMsgTokens)

		response := Response{
			Reply:     "",
			SessionID: sessionID,
			MessageID: "",
			Trace:     sessionID,
		}

		c.completeRequest(requestHash, response)
		return response, nil
	}

	// ========== 使用重试机制发送消息 ==========
	// 标记session为运行状态
	c.runningSessions.Store(sessionID, true)

	// cron 任务由调度器统一重试（带退避 + 重试前 abort 会话），这里禁用内层
	// 重试，避免两层重试叠加把同一会话连续占用数十分钟。
	var result *opencode.SessionPromptResponse
	var err error
	if isCronPayload(payload) {
		result, err = c.sendPromptOnce(ctx, sessionID, parts, modelOverride, sourceMessageID...)
	} else {
		result, err = c.sendPromptWithRetry(ctx, sessionID, parts, modelOverride, sourceMessageID...)
	}

	// 清除运行状态
	c.runningSessions.Delete(sessionID)

	if err != nil {
		c.failRequest(requestHash)
		// Skillgen drafting sessions that fail (e.g. 500 from server due to
		// unavailable model) should not retain their session mapping — the
		// stale session will cause all subsequent retries to hit the same
		// dead session. Clear the mapping so the next attempt creates a fresh
		// session (possibly with a different model via fallback).
		if payload.Channel == "skillgen" || strings.HasPrefix(payload.ThreadID, "skillgen-draft-") {
			c.ClearSkillgenSession(payload.ThreadID, sessionID)
		}
		return Response{}, fmt.Errorf("opencode: send prompt: %w", err)
	}

	// Extract reply from assistant message
	reply := extractReplyFromMessage(result)
	if payload.capture != nil {
		captureCtx, cancelCapture := context.WithTimeout(context.Background(), 10*time.Second)
		captureErr := c.capturePromptResult(captureCtx, captureAttempt, result)
		cancelCapture()
		if captureErr != nil {
			c.failRequest(requestHash)
			return Response{}, fmt.Errorf("%w: response recovery remains pending: %w", ErrCapture, captureErr)
		}
	}

	// Increment message count and token count for this session
	count, _ := c.messageCount.LoadOrStore(sessionID, 0)
	c.messageCount.Store(sessionID, count.(int)+1)

	// 更新token计数（估算用户消息 + AI回复）
	estimatedMsgTokens := estimateTokens(payload.Content)
	estimatedReplyTokens := estimateTokens(reply)
	tokens, _ := c.tokenCount.LoadOrStore(sessionID, 0)
	c.tokenCount.Store(sessionID, tokens.(int)+estimatedMsgTokens+estimatedReplyTokens)

	response := Response{
		Reply:     reply,
		SessionID: sessionID,
		MessageID: result.Info.ID,
		Trace:     sessionID,
	}

	// ========== 缓存成功响应用于去重 ==========
	c.completeRequest(requestHash, response)

	// ========== 记忆存储（异步，不阻塞主流程）==========
	if c.conversationRecorder == nil && c.memStore != nil && strings.TrimSpace(reply) != "" {
		ms := c.memStore
		ch, uid, req, rep, sid := payload.Channel, payload.UserID, payload.Content, reply, sessionID
		go func() { ms.RecordConversation(ch, uid, req, rep, c.sessionDirectory(sid)) }()
	}

	c.maybeFireLongSessionHook(payload, sessionID)

	return response, nil
}

// GetSession retrieves session details.
func (c *Client) GetSession(ctx context.Context, sessionID string) (*opencode.Session, error) {
	return c.sdk.Session.Get(ctx, sessionID, opencode.SessionGetParams{})
}

// SessionStatusEntry represents one session's status from the opencode server's
// /session/status endpoint. The server returns a map of sessionID → {type}.
type SessionStatusEntry struct {
	Type string `json:"type"` // "busy" | "idle"
}

// GetSessionStatus queries the opencode server's /session/status endpoint for
// the real running state of all sessions. This reflects the server-side truth,
// not the gateway's local runningSessions map (which can drift when a context
// deadline fires without aborting the server session).
func (c *Client) GetSessionStatus(ctx context.Context) (map[string]SessionStatusEntry, error) {
	if c.sdk == nil {
		return nil, fmt.Errorf("opencode: get session status: SDK client is not initialized")
	}
	var result map[string]SessionStatusEntry
	err := c.sdk.Execute(ctx, http.MethodGet, "session/status", nil, &result)
	if err != nil {
		return nil, fmt.Errorf("opencode: get session status: %w", err)
	}
	return result, nil
}

// IsServerSideBusy checks if the opencode server considers a specific session
// busy. Returns false on query failure (conservative — does not block the caller).
func (c *Client) IsServerSideBusy(ctx context.Context, sessionID string) bool {
	statuses, err := c.GetSessionStatus(ctx)
	if err != nil {
		return false
	}
	entry, ok := statuses[sessionID]
	return ok && entry.Type == "busy"
}

// ChildSessionInfo tracks a subagent session spawned by a "task" tool call.
// The streaming event listener populates this when it observes a tool event
// whose metadata contains a sessionId (the child) and parentSessionId (the
// parent). GetSessionDiagnostics reads this to report child task status.
type ChildSessionInfo struct {
	SessionID    string    // child session ID
	ParentID     string    // parent session ID
	Description  string    // task description from tool input
	SubagentType string    // "explore", "build", etc.
	StartedAt    time.Time // when the task tool was first seen as running
	CompletedAt  time.Time // when the task tool reached completed/error
	Status       string    // "running", "completed", "error"
}

// ChildSessionStatusInfo is the diagnostic snapshot for a single child session,
// enriched with server-side status and stuck detection. Returned by
// GetChildSessionDiagnostics.
type ChildSessionStatusInfo struct {
	SessionID    string
	Description  string
	SubagentType string
	ServerStatus string // "busy"/"idle" from /session/status
	Stuck        bool   // true if busy but no activity for >= 5 min
	StartedAt    time.Time
	LastEventAt  time.Time
	StuckReason  string // human-readable reason when Stuck is true
}

// StuckSessionHook is called when a stuck child or main session is detected
// during GetSessionDiagnostics. parentID is the main session, childID is the
// stuck subagent session (empty if the main session itself is stuck), reason
// is a human-readable explanation.
type StuckSessionHook func(parentSessionID, childSessionID, reason string)

// SetStuckSessionHook registers a callback invoked when a stuck session is
// detected during diagnostics. Registrations are additive because all enabled
// adapters share the same Client. A nil callback is ignored.
func (c *Client) SetStuckSessionHook(h StuckSessionHook) {
	if h == nil {
		return
	}
	c.stuckSessionHooksMu.Lock()
	c.stuckSessionHooks = append(c.stuckSessionHooks, h)
	c.stuckSessionHooksMu.Unlock()
}

// RegisterChildSession records a subagent session spawned by a task tool call.
// Safe to call from the SSE event listener goroutine. If the child is already
// registered (same parent+child ID), the call is a no-op.
func (c *Client) RegisterChildSession(parentID, childID, description, subagentType string) {
	if parentID == "" || childID == "" {
		return
	}
	c.childSessionsMu.Lock()
	defer c.childSessionsMu.Unlock()
	raw, _ := c.childSessions.LoadOrStore(parentID, []ChildSessionInfo{})
	list := raw.([]ChildSessionInfo)
	// Check if already registered
	for _, ci := range list {
		if ci.SessionID == childID {
			return
		}
	}
	list = append(list, ChildSessionInfo{
		SessionID:    childID,
		ParentID:     parentID,
		Description:  description,
		SubagentType: subagentType,
		StartedAt:    time.Now(),
		Status:       "running",
	})
	c.childSessions.Store(parentID, list)
	log.Printf("opencode: 📎 registered child session %s (parent=%s, type=%s, desc=%q)",
		childID[:min(8, len(childID))], parentID[:min(8, len(parentID))], subagentType,
		truncateString(description, 60))
}

// UpdateChildSessionStatus marks a child session as completed or errored.
func (c *Client) UpdateChildSessionStatus(childID, status string) {
	if childID == "" {
		return
	}
	c.childSessionsMu.Lock()
	defer c.childSessionsMu.Unlock()
	c.childSessions.Range(func(_, v any) bool {
		list := v.([]ChildSessionInfo)
		for i := range list {
			if list[i].SessionID == childID {
				if list[i].Status == status {
					return false
				}
				list[i].Status = status
				list[i].CompletedAt = time.Now()
				c.childSessions.Store(list[i].ParentID, list)
				log.Printf("opencode: 📎 child session %s → %s", childID[:min(8, len(childID))], status)
				return false
			}
		}
		return true
	})
}

// GetChildSessions returns all registered child sessions for a parent session.
func (c *Client) GetChildSessions(parentID string) []ChildSessionInfo {
	if parentID == "" {
		return nil
	}
	c.childSessionsMu.RLock()
	defer c.childSessionsMu.RUnlock()
	raw, ok := c.childSessions.Load(parentID)
	if !ok {
		return nil
	}
	list := raw.([]ChildSessionInfo)
	return append([]ChildSessionInfo(nil), list...)
}

// RemoveChildSessions clears all child session records for a parent. Called
// when the parent session completes to avoid unbounded growth.
func (c *Client) RemoveChildSessions(parentID string) {
	if parentID == "" {
		return
	}
	c.childSessionsMu.Lock()
	defer c.childSessionsMu.Unlock()
	c.childSessions.Delete(parentID)
}

// GetChildSessionDiagnostics returns enriched status for all child sessions of
// a parent, including server-side busy state and stuck detection. It queries
// /session/status once and reuses the result for all children.
func (c *Client) GetChildSessionDiagnostics(parentID string) []ChildSessionStatusInfo {
	children := c.GetChildSessions(parentID)
	if c.sdk == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Session.Children is server-side truth and recovers the relationship after
	// a gateway restart or an SSE delivery gap. Merge it with richer locally
	// captured task descriptions instead of replacing them.
	if serverChildren, err := c.sdk.Session.Children(ctx, parentID, opencode.SessionChildrenParams{}); err == nil && serverChildren != nil {
		known := make(map[string]struct{}, len(children))
		for _, child := range children {
			known[child.SessionID] = struct{}{}
		}
		for _, child := range *serverChildren {
			if _, exists := known[child.ID]; exists {
				continue
			}
			startedAt := time.Now()
			if child.Time.Created > 0 {
				startedAt = time.UnixMilli(int64(child.Time.Created))
			}
			children = append(children, ChildSessionInfo{
				SessionID:   child.ID,
				ParentID:    parentID,
				Description: child.Title,
				StartedAt:   startedAt,
				Status:      "unknown",
			})
		}
	}
	if len(children) == 0 {
		return nil
	}
	statuses, _ := c.GetSessionStatus(ctx)

	result := make([]ChildSessionStatusInfo, 0, len(children))
	for _, ci := range children {
		diag := ChildSessionStatusInfo{
			SessionID:    ci.SessionID,
			Description:  ci.Description,
			SubagentType: ci.SubagentType,
			StartedAt:    ci.StartedAt,
		}
		if entry, ok := statuses[ci.SessionID]; ok {
			diag.ServerStatus = entry.Type
		}
		if diag.ServerStatus == "busy" {
			elapsed := time.Since(ci.StartedAt)
			// Consider stuck if running for >= 5 min with no completion
			if elapsed >= 5*time.Minute {
				diag.Stuck = true
				diag.StuckReason = c.analyzeStuckChildSession(ctx, ci.SessionID)
			}
		}
		result = append(result, diag)
	}
	return result
}

// analyzeStuckChildSession inspects the child session's last message to
// determine why it appears hung. Returns a human-readable reason string.
func (c *Client) analyzeStuckChildSession(ctx context.Context, childID string) string {
	messages, err := c.sdk.Session.Messages(ctx, childID, opencode.SessionMessagesParams{})
	if err != nil || messages == nil || len(*messages) == 0 {
		return "无法获取子任务消息（可能会话已过期或网络错误）"
	}
	msgs := *messages
	// Find the last assistant message
	var lastAssistant *opencode.SessionMessagesResponse
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Info.Role == opencode.MessageRoleAssistant {
			lastAssistant = &msgs[i]
			break
		}
	}
	if lastAssistant == nil {
		return "子任务无assistant消息（可能仍在prefill阶段）"
	}
	hasStepFinish := false
	hasRunningTool := false
	runningToolName := ""
	emptyText := true
	maxRetry := -1
	for _, part := range lastAssistant.Parts {
		switch p := part.AsUnion().(type) {
		case opencode.StepFinishPart:
			hasStepFinish = true
		case opencode.ToolPart:
			status := strings.ToLower(string(p.State.Status))
			if status == "running" || status == "pending" {
				hasRunningTool = true
				runningToolName = p.Tool
			}
		case opencode.TextPart:
			if len(strings.TrimSpace(p.Text)) > 0 {
				emptyText = false
			}
		case opencode.PartRetryPart:
			if a := int(p.Attempt); a > maxRetry {
				maxRetry = a
			}
		}
	}
	switch {
	case maxRetry >= 0:
		return fmt.Sprintf("上游重试中（第%d次），模型可能不可用或限流", maxRetry)
	case !hasStepFinish && emptyText:
		return "LLM生成中断（无step-finish，空text）"
	case !hasStepFinish:
		return "LLM生成未完成（有内容但无step-finish）"
	case hasRunningTool:
		tool := runningToolName
		if tool == "" {
			tool = "未知工具"
		}
		return fmt.Sprintf("工具 %s 执行中（长时间未完成）", tool)
	default:
		return "子任务长时间运行无完成信号"
	}
}

type SkillInfo struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Location    string `json:"location"`
}

// ListSkills returns the skills visible to the OpenCode server in this directory.
func (c *Client) ListSkills(ctx context.Context) ([]SkillInfo, error) {
	var skills []SkillInfo
	err := c.sdk.Execute(ctx, http.MethodGet, "skill", nil, &skills, option.WithQuery("directory", c.directory))
	if err != nil {
		return nil, fmt.Errorf("opencode: list skills: %w", err)
	}
	sort.SliceStable(skills, func(i, j int) bool { return skills[i].Name < skills[j].Name })
	return skills, nil
}

// ListAgents retrieves all available agents.
func (c *Client) ListAgents(ctx context.Context) ([]opencode.Agent, error) {
	result, err := c.sdk.Agent.List(ctx, opencode.AgentListParams{
		Directory: opencode.F(c.directory),
	})
	if err != nil {
		return nil, err
	}
	if result == nil {
		return []opencode.Agent{}, nil
	}
	return *result, nil
}

// FindVideoSkill picks the most likely video-capable skill/agent name.
// Only agents whose name/description explicitly reference video are
// considered; generic tokens like "media"/"analy" alone must not match
// (previously the generic "explore" agent was selected because its
// description contained "media", producing wrong routing).
func (c *Client) FindVideoSkill(ctx context.Context) string {
	agents, err := c.ListAgents(ctx)
	if err != nil || len(agents) == 0 {
		return ""
	}

	bestName := ""
	bestScore := -1
	for _, agent := range agents {
		name := strings.TrimSpace(agent.Name)
		if name == "" {
			continue
		}
		// 名称或描述必须显式包含 video 相关词，否则直接跳过。
		// 只看 name+description，不看 prompt/mode（prompt 常含泛化词导致误匹配）。
		nameDesc := strings.ToLower(strings.TrimSpace(agent.Name + " " + agent.Description))
		if !strings.Contains(nameDesc, "video") && !strings.Contains(nameDesc, "视频") {
			continue
		}
		text := strings.ToLower(strings.TrimSpace(agent.Name + " " + agent.Description + " " + agent.Prompt + " " + string(agent.Mode)))
		score := 0
		switch {
		case strings.Contains(text, "video-analyzer") || strings.Contains(text, "video analyzer"):
			score += 12
		case strings.Contains(text, "video_understanding"):
			score += 11
		}
		for _, token := range []string{"video", "vision", "frame", "clip", "movie"} {
			if strings.Contains(text, token) {
				score += 2
			}
		}
		if score > bestScore {
			bestScore = score
			bestName = name
		}
	}

	if bestScore <= 0 {
		return ""
	}
	return bestName
}

// RevertSession reverts session state to a previous point.
func (c *Client) RevertSession(ctx context.Context, sessionID, messageID string) (*opencode.Session, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("opencode: revert session: empty session id")
	}
	if strings.TrimSpace(c.endpoint) == "" {
		return nil, fmt.Errorf("opencode: revert session unavailable: missing endpoint")
	}

	apiURL, err := url.JoinPath(c.endpoint, "session", sessionID, "revert")
	if err != nil {
		apiURL = fmt.Sprintf("%s/session/%s/revert", strings.TrimRight(c.endpoint, "/"), sessionID)
	}
	if strings.TrimSpace(messageID) != "" {
		u, parseErr := url.Parse(apiURL)
		if parseErr == nil {
			q := u.Query()
			q.Set("messageID", strings.TrimSpace(messageID))
			u.RawQuery = q.Encode()
			apiURL = u.String()
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, nil)
	if err != nil {
		return nil, fmt.Errorf("opencode: revert session request: %w", err)
	}
	c.applyAuthHeaders(req.Header)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("opencode: revert session do: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 65536))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("opencode: revert session status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return c.GetSession(ctx, sessionID)
	}

	var session opencode.Session
	if err := json.Unmarshal(trimmed, &session); err == nil && strings.TrimSpace(session.ID) != "" {
		return &session, nil
	}

	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err == nil && len(bytes.TrimSpace(envelope.Data)) > 0 {
		if decodeErr := json.Unmarshal(envelope.Data, &session); decodeErr == nil {
			return &session, nil
		}
	}

	return c.GetSession(ctx, sessionID)
}

// UnrevertSession restores the latest reverted session state.
func (c *Client) UnrevertSession(ctx context.Context, sessionID string) (*opencode.Session, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("opencode: unrevert session: empty session id")
	}
	if strings.TrimSpace(c.endpoint) == "" {
		return nil, fmt.Errorf("opencode: unrevert session unavailable: missing endpoint")
	}

	apiURL, err := url.JoinPath(c.endpoint, "session", sessionID, "unrevert")
	if err != nil {
		apiURL = fmt.Sprintf("%s/session/%s/unrevert", strings.TrimRight(c.endpoint, "/"), sessionID)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, nil)
	if err != nil {
		return nil, fmt.Errorf("opencode: unrevert session request: %w", err)
	}
	c.applyAuthHeaders(req.Header)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("opencode: unrevert session do: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 65536))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("opencode: unrevert session status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return c.GetSession(ctx, sessionID)
	}

	var session opencode.Session
	if err := json.Unmarshal(trimmed, &session); err == nil && strings.TrimSpace(session.ID) != "" {
		return &session, nil
	}

	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err == nil && len(bytes.TrimSpace(envelope.Data)) > 0 {
		if decodeErr := json.Unmarshal(envelope.Data, &session); decodeErr == nil {
			return &session, nil
		}
	}

	return c.GetSession(ctx, sessionID)
}

// ExecuteCommand executes a command in the session context.
// This can be used to directly invoke skill scripts like websearch.py
func (c *Client) ExecuteCommand(ctx context.Context, sessionID, command string) (*opencode.SessionCommandResponse, error) {
	return c.sdk.Session.Command(ctx, sessionID, opencode.SessionCommandParams{
		Command:   opencode.F(command),
		Directory: opencode.F(c.directory),
	})
}

// ExecuteShell executes a shell command in the session context.
//
// If the target session is busy running an AI task, OpenCode's shell endpoint
// returns 409 SessionBusyError. Shell commands only need the working directory
// (not the conversation history), so on a busy conflict we transparently retry
// on a dedicated shell session that never runs AI turns. This makes /cmd work
// regardless of whether the conversation session is mid-task.
func (c *Client) ExecuteShell(ctx context.Context, sessionID, command string) (*opencode.AssistantMessage, error) {
	result, err := c.runShellOnSession(ctx, sessionID, command)
	if err == nil {
		return result, nil
	}
	if !isSessionBusyError(err) {
		return nil, err
	}

	// Conversation session busy — run on a dedicated shell session instead.
	shellSession, shellErr := c.getOrCreateShellSession(ctx)
	if shellErr != nil {
		return nil, fmt.Errorf("opencode: shell session busy and dedicated shell session unavailable: %w (busy: %v)", shellErr, err)
	}
	if shellSession == sessionID {
		return nil, err
	}
	log.Printf("opencode: session %s busy for shell, retrying on dedicated shell session %s (cmd=%q)",
		sessionID[:min(8, len(sessionID))], shellSession[:min(8, len(shellSession))], command)

	result, err2 := c.runShellOnSession(ctx, shellSession, command)
	if err2 == nil {
		return result, nil
	}
	// The cached dedicated session may be stale (deleted) or itself busy; drop
	// it and try once more with a fresh dedicated session.
	c.shellSessionMu.Lock()
	if c.shellSessionID == shellSession {
		c.shellSessionID = ""
	}
	c.shellSessionMu.Unlock()

	freshSession, freshErr := c.getOrCreateShellSession(ctx)
	if freshErr != nil || freshSession == "" || freshSession == sessionID {
		return nil, fmt.Errorf("opencode: shell retry on dedicated session failed: %w", err2)
	}
	return c.runShellOnSession(ctx, freshSession, command)
}

// runShellOnSession performs the raw shell call against a specific session,
// with the missing-agent HTTP fallback preserved.
func (c *Client) runShellOnSession(ctx context.Context, sessionID, command string) (*opencode.AssistantMessage, error) {
	result, err := c.sdk.Session.Shell(ctx, sessionID, opencode.SessionShellParams{
		Agent:     opencode.F("build"),
		Command:   opencode.F(command),
		Directory: opencode.F(c.directory),
	})
	if err == nil {
		return result, nil
	}

	if !isMissingShellAgentError(err) {
		return nil, err
	}

	log.Printf("opencode: shell SDK call failed with missing-agent validation, retrying via HTTP fallback (session=%s): %v",
		sessionID[:min(8, len(sessionID))], err)

	fallbackResult, fallbackErr := c.executeShellViaHTTP(ctx, sessionID, command, "build")
	if fallbackErr != nil {
		return nil, fmt.Errorf("opencode: shell failed (sdk=%v, fallback=%w)", err, fallbackErr)
	}

	return fallbackResult, nil
}

// getOrCreateShellSession lazily creates and caches a dedicated session used
// only for shell command execution, so /cmd never conflicts with a busy
// conversation session.
func (c *Client) getOrCreateShellSession(ctx context.Context) (string, error) {
	c.shellSessionMu.Lock()
	defer c.shellSessionMu.Unlock()
	if c.shellSessionID != "" {
		return c.shellSessionID, nil
	}
	newCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	session, err := c.sdk.Session.New(newCtx, opencode.SessionNewParams{
		Title: opencode.F("[shell] dedicated command session"),
	})
	if err != nil {
		return "", fmt.Errorf("opencode: create dedicated shell session: %w", err)
	}
	c.shellSessionID = session.ID
	log.Printf("opencode: created dedicated shell session %s", session.ID[:min(8, len(session.ID))])
	return c.shellSessionID, nil
}

// isSessionBusyError reports whether err is OpenCode's 409 SessionBusyError,
// returned by the shell endpoint when the target session is mid-task.
func isSessionBusyError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "SessionBusyError") ||
		(strings.Contains(msg, "409") && strings.Contains(strings.ToLower(msg), "session is busy"))
}

// ExecuteShellOutput executes a shell command and returns human-readable output text.
func (c *Client) ExecuteShellOutput(ctx context.Context, sessionID, command string) (string, error) {
	msg, err := c.ExecuteShell(ctx, sessionID, command)
	if err != nil {
		return "", err
	}

	if text := extractTextFromAssistantMessage(msg); strings.TrimSpace(text) != "" {
		log.Printf("opencode: shell output extracted from assistant message (session=%s, cmd=%q, chars=%d)",
			sessionID[:min(8, len(sessionID))], command, len(text))
		return text, nil
	}

	if strings.TrimSpace(sessionID) != "" {
		fallbackCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if reply, _, fetchErr := c.fetchLatestAssistantReply(fallbackCtx, sessionID); fetchErr == nil {
			if strings.TrimSpace(reply) != "" {
				log.Printf("opencode: shell output extracted from latest session message (session=%s, cmd=%q, chars=%d)",
					sessionID[:min(8, len(sessionID))], command, len(reply))
				return reply, nil
			}
		}
	}

	if msg != nil && strings.TrimSpace(msg.ID) != "" {
		return fmt.Sprintf("(命令已执行，但未返回可解析文本。message_id=%s)", msg.ID), nil
	}

	return "", nil
}

func extractTextFromAssistantMessage(msg *opencode.AssistantMessage) string {
	if msg == nil {
		return ""
	}

	rawJSON := strings.TrimSpace(msg.JSON.RawJSON())
	if rawJSON != "" {
		if text := extractTextFromAssistantMessageJSON([]byte(rawJSON)); strings.TrimSpace(text) != "" {
			return text
		}
	}

	raw, err := json.Marshal(msg)
	if err != nil {
		return ""
	}

	return extractTextFromAssistantMessageJSON(raw)
}

func extractTextFromAssistantMessageJSON(raw []byte) string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ""
	}

	var obj map[string]interface{}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return ""
	}

	collectString := func(v interface{}, keys ...string) string {
		m, ok := v.(map[string]interface{})
		if !ok {
			return ""
		}
		cur := interface{}(m)
		for _, k := range keys {
			next, ok := cur.(map[string]interface{})
			if !ok {
				return ""
			}
			cur, ok = next[k]
			if !ok {
				return ""
			}
		}
		s, _ := cur.(string)
		return strings.TrimSpace(s)
	}

	partsValue, ok := obj["parts"].([]interface{})
	if !ok || len(partsValue) == 0 {
		if content, ok := obj["content"].(string); ok {
			return strings.TrimSpace(content)
		}
		return ""
	}

	textParts := make([]string, 0, len(partsValue))
	seen := make(map[string]struct{}, len(partsValue))
	for _, part := range partsValue {
		partMap, ok := part.(map[string]interface{})
		if !ok {
			continue
		}

		candidates := []string{
			collectString(partMap, "text"),
			collectString(partMap, "content"),
			collectString(partMap, "stdout"),
			collectString(partMap, "output"),
			collectString(partMap, "result"),
			collectString(partMap, "text", "value"),
			collectString(partMap, "content", "text"),
			collectString(partMap, "content", "value"),
		}

		for _, c := range candidates {
			if c != "" {
				if _, exists := seen[c]; !exists {
					seen[c] = struct{}{}
					textParts = append(textParts, c)
				}
				break
			}
		}
	}

	return strings.TrimSpace(strings.Join(textParts, "\n"))
}

func isMissingShellAgentError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "/shell") {
		return false
	}
	if strings.Contains(msg, "\"path\":[\"agent\"]") {
		return true
	}
	return strings.Contains(msg, "expected string") && strings.Contains(msg, "received undefined") && strings.Contains(msg, "agent")
}

func (c *Client) executeShellViaHTTP(ctx context.Context, sessionID, command, agent string) (*opencode.AssistantMessage, error) {
	if strings.TrimSpace(c.endpoint) == "" {
		return nil, fmt.Errorf("opencode: shell HTTP fallback unavailable: missing endpoint")
	}

	shellURL, err := url.JoinPath(c.endpoint, "session", sessionID, "shell")
	if err != nil {
		shellURL = fmt.Sprintf("%s/session/%s/shell", strings.TrimRight(c.endpoint, "/"), sessionID)
	}

	if dir := strings.TrimSpace(c.directory); dir != "" {
		u, parseErr := url.Parse(shellURL)
		if parseErr == nil {
			q := u.Query()
			q.Set("directory", dir)
			u.RawQuery = q.Encode()
			shellURL = u.String()
		}
	}

	payload := map[string]string{
		"agent":   strings.TrimSpace(agent),
		"command": command,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("opencode: shell HTTP fallback marshal: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, shellURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("opencode: shell HTTP fallback request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	c.applyAuthHeaders(req.Header)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("opencode: shell HTTP fallback do: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 65536))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("opencode: shell HTTP fallback unexpected status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	trimmed := bytes.TrimSpace(respBody)
	if len(trimmed) == 0 {
		return nil, nil
	}

	var message opencode.AssistantMessage
	if err := json.Unmarshal(trimmed, &message); err == nil {
		return &message, nil
	}

	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err == nil && len(bytes.TrimSpace(envelope.Data)) > 0 {
		if unmarshalErr := json.Unmarshal(envelope.Data, &message); unmarshalErr == nil {
			return &message, nil
		}
	}

	log.Printf("opencode: shell HTTP fallback succeeded but response format was unexpected, returning empty assistant message")
	return &opencode.AssistantMessage{}, nil
}

// sessionListLimit is the page size requested from GET /session.
//
// The upstream default is 100, and SessionListParams exposes no limit field, so
// without this the gateway only ever sees the 100 most recently updated
// sessions of the project. On a busy deployment that window is filled entirely
// by cron-generated and internal sessions, which makes every user's /sessions
// listing look empty even though their sessions still exist. 5000 covers the
// largest deployment seen so far (3657 sessions) with headroom; the upstream
// clamps to whatever actually exists.
const sessionListLimit = 5000

// listSessions fetches sessions from the upstream, optionally narrowed by a
// title search term.
//
// Two upstream defaults have to be overridden here:
//   - GET /session returns only the 100 most recently updated sessions unless
//     limit is set. SessionListParams has no field for it, so it is injected as
//     a raw query parameter.
//   - GET /session spans the whole project (the serve process's working
//     directory plus its subdirectories) unless directory is set. Passing the
//     configured directory keeps the listing to the workspace the gateway
//     actually writes to.
//
// search is a case-insensitive substring match on the title. It is only a
// pre-filter: a substring match also accepts a title that merely contains the
// term, so callers that need prefix semantics must still verify it. If the
// upstream does not support search the parameter is ignored and this degrades
// to a full scan, which is still correct.
func (c *Client) listSessions(ctx context.Context, search string) ([]opencode.Session, error) {
	params := opencode.SessionListParams{}
	opts := []option.RequestOption{
		option.WithQuery("limit", strconv.Itoa(sessionListLimit)),
	}
	if search != "" {
		opts = append(opts, option.WithQuery("search", search))
	}
	// "." is the unset default. It resolves against the serve process's working
	// directory, which is the same project the unfiltered listing already
	// covers, so sending it would only narrow the result to that exact directory
	// and drop sessions created in subdirectories.
	if dir := strings.TrimSpace(c.directory); dir != "" && dir != "." {
		params.Directory = opencode.F(dir)
	}

	result, err := c.sdk.Session.List(ctx, params, opts...)
	if err != nil {
		return nil, err
	}
	if result == nil {
		return []opencode.Session{}, nil
	}
	return *result, nil
}

// ListSessions retrieves all sessions of the configured project.
func (c *Client) ListSessions(ctx context.Context) ([]opencode.Session, error) {
	return c.listSessions(ctx, "")
}

// UserSession is one row of a /sessions listing: a session owned by a channel
// user, with the ownership prefix stripped from the title.
type UserSession struct {
	ID        string
	Title     string // title with the "[channel:userID] " prefix removed
	Directory string
	Created   time.Time
	Updated   time.Time
	ParentID  string
	// Preview is a one-line excerpt of what the conversation was about, derived
	// from the first real user message. It is empty until FillSessionPreviews
	// runs, and stays empty when the session has no readable history.
	//
	// It exists because Title is not usable for choosing a session: the gateway
	// mints titles as "[channel:userID] <threadID>", so stripping the ownership
	// prefix leaves an opaque chat/room identifier.
	Preview string
}

// sessionTitlePrefix is the ownership marker minted when a session is created
// for a channel user. SendMessage and SendMessageStreamingWithEvents both use
// this exact format, and every ownership check relies on it.
func sessionTitlePrefix(channel, userID string) string {
	return fmt.Sprintf("[%s:%s]", channel, userID)
}

// ListSessionsForUser returns the sessions owned by channel/userID, newest
// first.
//
// Ownership is encoded in the session title, so the authoritative check is a
// client-side prefix filter: SessionListParams carries only Directory, with no
// server-side filter field. A listing that skipped this filter would show one
// user the titles and working directories of every other user's conversations.
//
// The upstream search parameter is used as a pre-filter so the scan is not
// limited to the newest page of sessions, but it is a substring match and
// therefore cannot replace the prefix check below.
func (c *Client) ListSessionsForUser(ctx context.Context, channel, userID string) ([]UserSession, error) {
	if channel == "" || userID == "" {
		return nil, fmt.Errorf("opencode: list sessions for user: channel and userID are required")
	}
	prefix := sessionTitlePrefix(channel, userID)

	sessions, err := c.listSessions(ctx, prefix)
	if err != nil {
		return nil, err
	}

	owned := make([]UserSession, 0, len(sessions))
	for _, s := range sessions {
		title := strings.TrimSpace(s.Title)
		if !strings.HasPrefix(title, prefix) {
			continue
		}
		owned = append(owned, UserSession{
			ID:        s.ID,
			Title:     displaySessionTitle(title, prefix),
			Directory: s.Directory,
			Created:   time.UnixMilli(int64(s.Time.Created)),
			Updated:   time.UnixMilli(int64(s.Time.Updated)),
			ParentID:  s.ParentID,
		})
	}

	sort.SliceStable(owned, func(i, j int) bool {
		return owned[i].Updated.After(owned[j].Updated)
	})
	return owned, nil
}

// displaySessionTitle strips the ownership prefix. A session created with only
// the prefix (an empty thread ID) keeps its raw title rather than rendering as
// a blank row.
func displaySessionTitle(title, prefix string) string {
	rest := strings.TrimSpace(strings.TrimPrefix(title, prefix))
	if rest == "" {
		return title
	}
	return rest
}

// Bounds for the derived /sessions preview.
const (
	// sessionPreviewMaxRunes caps the preview. It has to share one line of a
	// chat message with the row index and the timestamp, and it is only a hint
	// for picking a session — the full text is one /switch away.
	sessionPreviewMaxRunes = 48
	// sessionPreviewWorkers bounds how many histories are fetched at once.
	// SessionMessagesParams carries no limit, so every preview costs one
	// full-history fetch; running ten of them serially makes /sessions feel
	// broken on a slow upstream.
	sessionPreviewWorkers = 4
	// sessionPreviewTimeout bounds a single preview fetch. A session whose
	// history is slow to load degrades to "no preview" instead of stalling the
	// whole listing.
	sessionPreviewTimeout = 5 * time.Second
)

// FillSessionPreviews derives a one-line preview for the first limit entries of
// sessions, in place.
//
// A session title is "[channel:userID] <threadID>", so once the ownership
// prefix is stripped what remains is an opaque chat/room identifier. That is
// enough to prove ownership and nothing else: a user reading /sessions cannot
// tell which conversation is which, which makes the listing useless for
// deciding what to /switch to. The only semantic content the upstream exposes
// is the message history, so the preview is the first real user message.
//
// This costs one full-history fetch per session: SessionMessagesParams carries
// only Directory, with no limit or offset field. Two things keep it affordable —
// only the rows that will actually be rendered are fetched, and results are
// cached per session ID (a session's first message never changes).
//
// Failures are silent by design. A session that cannot be read still appears in
// the listing, just without a preview; losing the excerpt must never cost the
// user the ability to see and resume their sessions.
func (c *Client) FillSessionPreviews(ctx context.Context, sessions []UserSession, limit int) {
	if limit <= 0 || limit > len(sessions) {
		limit = len(sessions)
	}
	if limit == 0 {
		return
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, sessionPreviewWorkers)
	for i := 0; i < limit; i++ {
		if cached, ok := c.sessionPreviews.Load(sessions[i].ID); ok {
			sessions[i].Preview = cached.(string)
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		// Each goroutine writes only its own slice element, so no two goroutines
		// touch the same memory and no lock is needed around the slice.
		go func(index int) {
			defer wg.Done()
			defer func() { <-sem }()
			preview := c.deriveSessionPreview(ctx, sessions[index].ID)
			if preview == "" {
				return
			}
			c.sessionPreviews.Store(sessions[index].ID, preview)
			sessions[index].Preview = preview
		}(i)
	}
	wg.Wait()
}

// deriveSessionPreview returns the first real user message of a session,
// reduced to one line, or "" when the session has no usable text.
func (c *Client) deriveSessionPreview(ctx context.Context, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	fetchCtx, cancel := context.WithTimeout(ctx, sessionPreviewTimeout)
	defer cancel()

	messages, err := c.sdk.Session.Messages(fetchCtx, sessionID, opencode.SessionMessagesParams{})
	if err != nil || messages == nil {
		return ""
	}
	for _, message := range *messages {
		if _, ok := message.Info.AsUnion().(opencode.UserMessage); !ok {
			continue
		}
		for _, part := range message.Parts {
			text, ok := part.AsUnion().(opencode.TextPart)
			// Synthetic parts are upstream-generated scaffolding, not something
			// the user typed, so they describe nothing about the conversation.
			if !ok || text.Synthetic {
				continue
			}
			if preview := sessionPreviewText(text.Text); preview != "" {
				return preview
			}
		}
	}
	// No user text at all: fall back to the compaction summary, which is the
	// only other prose the upstream keeps about a session.
	return sessionPreviewText(extractSummaryFromSession(*messages))
}

// sessionPreviewText reduces one raw message body to a single-line preview.
//
// The gateway prepends its own blocks to the first user message of a session — a
// handoff preamble after a stuck-session recovery, a durable-knowledge index, a
// recall block — so the raw text frequently starts with gateway scaffolding
// rather than anything the user typed. Those blocks are stripped here: a preview
// reading "【会话接续·自动恢复】" tells the user nothing about the session.
func sessionPreviewText(raw string) string {
	text := strings.TrimSpace(raw)
	if text == "" {
		return ""
	}
	// Handoff preamble. BuildHandoffPreamble ends the scaffolding with the
	// "【当前用户消息】" marker and puts the real message after it; the "---"
	// line above the marker is only a visual separator, so it cannot be used as
	// the delimiter. Take the LAST marker: repeated recoveries nest preambles,
	// and only the innermost one holds the text the user actually typed.
	if strings.HasPrefix(text, "【会话接续") {
		const marker = "【当前用户消息】"
		switch index := strings.LastIndex(text, marker); {
		case index >= 0:
			text = strings.TrimSpace(text[index+len(marker):])
		default:
			// Defensive: a preamble truncated before the marker still has the
			// separator, and dropping the scaffolding beats showing it.
			if index := strings.LastIndex(text, "\n---\n"); index >= 0 {
				text = strings.TrimSpace(text[index+len("\n---\n"):])
			} else {
				// Nothing but scaffolding: there is no user text to show.
				return ""
			}
		}
	}
	// Recall block: the real user message follows the last "---" line. The
	// memstore sanitizer accepts a bare "---" too, because the block is
	// truncated at a character budget and can lose its trailing newline.
	if strings.HasPrefix(text, "【历史工作记忆】") {
		if index := strings.LastIndex(text, "\n---\n"); index >= 0 {
			text = strings.TrimSpace(text[index+len("\n---\n"):])
		} else if index := strings.LastIndex(text, "---"); index > 0 && index < len(text)-3 {
			text = strings.TrimSpace(text[index+3:])
		} else {
			// Nothing but the recall block: there is no user text to show.
			return ""
		}
	}
	// Collapse every whitespace run, newlines included, so the preview stays on
	// one line in every chat client.
	text = strings.Join(strings.Fields(text), " ")
	if text == "" {
		return ""
	}
	return truncateString(text, sessionPreviewMaxRunes)
}

// BindSessionToThread points a thread at an existing session so the next
// message continues that conversation instead of creating a new one.
//
// Two maps hold the user→session mapping, and they are consulted in this order:
//
//  1. payload.SessionID, which every adapter fills from its own
//     BidirectionalAdapter.userSessions map;
//  2. this client's sessions map, keyed by threadID, used only when
//     payload.SessionID is empty.
//
// So the adapter's map is the one that normally decides, and this map is the
// fallback. A /switch must update both: updating only this one leaves the
// adapter passing the old session ID, which wins; updating only the adapter
// leaves the fallback pointing at the old session for any caller that omits
// SessionID.
//
// The per-session counters are deliberately NOT cleared: they are keyed by
// session ID, so they already describe the session being resumed. Clearing
// them would only discard what this gateway knows about it.
func (c *Client) BindSessionToThread(threadID, sessionID string) {
	threadID = strings.TrimSpace(threadID)
	sessionID = strings.TrimSpace(sessionID)
	if threadID == "" || sessionID == "" {
		return
	}
	c.sessions.Store(threadID, sessionID)
	log.Printf("opencode: bound thread %s to session %s (/switch)",
		threadID, sessionID[:min(8, len(sessionID))])
}

// ErrSessionNotOwned is returned when a /switch selector names a session that
// does not belong to the requesting user. It is deliberately indistinguishable
// from "no such session": telling a user that someone else's session exists is
// itself a disclosure.
var ErrSessionNotOwned = errors.New("opencode: no such session for this user")

// ResolveUserSession maps a /switch selector to one of the user's own sessions.
//
// selector is either a 1-based index into the list produced by
// ListSessionsForUser (newest first) or an ID prefix. Both forms are resolved
// against a freshly fetched owned list, so a selector can never reach a session
// the caller does not own — the ownership filter runs before the match.
func (c *Client) ResolveUserSession(ctx context.Context, channel, userID, selector string) (UserSession, error) {
	selector = strings.TrimSpace(selector)
	if selector == "" {
		return UserSession{}, fmt.Errorf("opencode: resolve session: empty selector")
	}

	owned, err := c.ListSessionsForUser(ctx, channel, userID)
	if err != nil {
		return UserSession{}, err
	}
	if len(owned) == 0 {
		return UserSession{}, ErrSessionNotOwned
	}

	if index, convErr := strconv.Atoi(selector); convErr == nil {
		if index < 1 || index > len(owned) {
			return UserSession{}, fmt.Errorf("opencode: resolve session: index %d out of range (1-%d)", index, len(owned))
		}
		return c.selectableSession(owned[index-1])
	}

	// ID prefix. Require an exact match or a unique prefix so a short selector
	// cannot silently pick one of several sessions.
	var matches []UserSession
	for _, s := range owned {
		if s.ID == selector {
			return c.selectableSession(s)
		}
		if strings.HasPrefix(s.ID, selector) {
			matches = append(matches, s)
		}
	}
	switch len(matches) {
	case 0:
		return UserSession{}, ErrSessionNotOwned
	case 1:
		return c.selectableSession(matches[0])
	default:
		return UserSession{}, fmt.Errorf("opencode: resolve session: prefix %q matches %d sessions, use more characters", selector, len(matches))
	}
}

// AbortSession aborts a running session.
// 根据OpenCode文档，POST /session/:id/abort 可以中止正在运行的session
func (c *Client) AbortSession(ctx context.Context, sessionID string) error {
	log.Printf("opencode: aborting session %s", sessionID[:min(8, len(sessionID))])
	stopped, err := c.sdk.Session.Abort(ctx, sessionID, opencode.SessionAbortParams{Directory: opencode.F(c.directory)})
	if err != nil {
		return fmt.Errorf("opencode: abort session: %w", err)
	}
	if stopped == nil || !*stopped {
		return fmt.Errorf("opencode: server did not accept session abort")
	}
	c.runningSessions.Delete(sessionID)
	return nil
}

// DeleteSession deletes a session.
func (c *Client) DeleteSession(ctx context.Context, sessionID string) error {
	log.Printf("opencode: deleting session %s", sessionID[:8])
	_, err := c.sdk.Session.Delete(ctx, sessionID, opencode.SessionDeleteParams{})
	if err != nil {
		return fmt.Errorf("opencode: delete session: %w", err)
	}
	// Clean up local caches
	c.messageCount.Delete(sessionID)
	c.toolCallCount.Delete(sessionID)
	c.tokenCount.Delete(sessionID)
	c.sessionSummary.Delete(sessionID)
	c.sessionPreviews.Delete(sessionID)
	c.modelConfig.Delete(sessionID)
	c.modelOverride.Delete(sessionID)
	c.runningSessions.Delete(sessionID)
	return nil
}

// GetProviders retrieves the list of available providers.
func (c *Client) GetProviders(ctx context.Context) ([]Provider, error) {
	if !c.Ready() {
		return nil, fmt.Errorf("opencode: client not configured")
	}

	providers, _, _, err := c.loadProviderCatalog(ctx, false)
	if err != nil {
		return nil, err
	}
	return providers, nil
}

// Provider represents a model provider
type Provider struct {
	ID     string  `json:"id"`
	Name   string  `json:"name"`
	Models []Model `json:"models"`
}

// Model represents an AI model
type Model struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	Attachment       bool     `json:"attachment,omitempty"`
	InputModalities  []string `json:"input_modalities,omitempty"`
	OutputModalities []string `json:"output_modalities,omitempty"`
	ContextLength    int      `json:"context_length,omitempty"` // 模型上下文窗口大小（token数）
}

type modelCapability struct {
	ProviderID       string
	ModelID          string
	Attachment       bool
	InputModalities  map[string]struct{}
	OutputModalities map[string]struct{}
	ContextLength    int // 模型上下文窗口大小（token数），0 表示未知
}

// GetCurrentProvider retrieves the current provider and model for a session.
func (c *Client) GetCurrentProvider(ctx context.Context, sessionID string) (*Provider, string, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, "", fmt.Errorf("opencode: get current provider: empty session id")
	}

	_, err := c.GetSession(ctx, sessionID)
	if err != nil {
		return nil, "", fmt.Errorf("opencode: get session: %w", err)
	}

	providers, _, defaultModel, err := c.loadProviderCatalog(ctx, false)
	if err != nil {
		return nil, "", err
	}

	if override, ok := c.getSessionModelOverride(sessionID); ok {
		overrideProviderID := strings.TrimSpace(override.ProviderID.Value)
		overrideModelID := strings.TrimSpace(override.ModelID.Value)
		if overrideProviderID == "" || overrideModelID == "" {
			return nil, "", nil
		}

		for _, provider := range providers {
			if provider.ID != overrideProviderID {
				continue
			}
			providerCopy := provider
			return &providerCopy, overrideModelID, nil
		}
		return &Provider{ID: overrideProviderID, Name: overrideProviderID}, overrideModelID, nil
	}

	if defaultModel != nil {
		defaultProviderID := strings.TrimSpace(defaultModel.ProviderID.Value)
		defaultModelID := strings.TrimSpace(defaultModel.ModelID.Value)
		if defaultProviderID == "" || defaultModelID == "" {
			return nil, "", nil
		}

		for _, provider := range providers {
			if provider.ID != defaultProviderID {
				continue
			}
			providerCopy := provider
			return &providerCopy, defaultModelID, nil
		}
		return &Provider{ID: defaultProviderID, Name: defaultProviderID}, defaultModelID, nil
	}

	return nil, "", nil
}

// UpdateSessionProvider updates the provider and model for a session.
func (c *Client) UpdateSessionProvider(ctx context.Context, sessionID, providerID, modelID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("opencode: update session provider: empty session id")
	}
	providerID = strings.TrimSpace(providerID)
	modelID = strings.TrimSpace(modelID)
	if providerID == "" || modelID == "" {
		return fmt.Errorf("opencode: update session provider: empty provider/model")
	}

	if _, err := c.GetSession(ctx, sessionID); err != nil {
		return fmt.Errorf("opencode: update session provider: %w", err)
	}

	override := opencode.SessionPromptParamsModel{
		ProviderID: opencode.F(providerID),
		ModelID:    opencode.F(modelID),
	}
	c.modelOverride.Store(sessionID, override)

	// Keep model config cache fresh after model override changes.
	c.modelConfig.Delete(sessionID)
	go c.fetchAndCacheModelConfig(context.Background(), sessionID)

	ctxLen := c.getMaxContextLength(sessionID)
	log.Printf("opencode: session %s model override set to %s/%s, contextLength=%d (applied via prompt model param)",
		sessionID[:min(8, len(sessionID))], providerID, modelID, ctxLen)
	return nil
}

// IsSessionRunning checks if a session is currently running
func (c *Client) IsSessionRunning(sessionID string) bool {
	val, ok := c.runningSessions.Load(sessionID)
	if !ok {
		return false
	}
	return val.(bool)
}

// MarkSessionIdle clears the running flag for a session. This is used by
// callers that use streaming=true (prompt_async) but manage their own
// completion detection (e.g., skillgen drafter polls FetchSessionTurns
// instead of registering a StreamingSessionHandler).
func (c *Client) MarkSessionIdle(sessionID string) {
	c.runningSessions.Delete(sessionID)
}

// ClearSkillgenSession clears all state for a skillgen session so the next
// draft attempt (e.g. model fallback) creates a fresh session instead of
// reusing a stale one that may contain a failed/error response.
func (c *Client) ClearSkillgenSession(threadID, sessionID string) {
	c.runningSessions.Delete(sessionID)
	c.messageCount.Delete(sessionID)
	c.toolCallCount.Delete(sessionID)
	c.tokenCount.Delete(sessionID)
	c.modelConfig.Delete(sessionID)
	c.modelOverride.Delete(sessionID)
	if threadID != "" {
		c.sessions.CompareAndDelete(threadID, sessionID)
	}
	log.Printf("opencode: 🧹 cleared skillgen session state (thread=%s session=%s)",
		threadID, sessionID[:min(8, len(sessionID))])
}

// ActiveSessionCount returns the number of sessions currently marked as running.
// Used by the skill-autogen idle gate so background drafting stays out of the
// way of real user traffic.
func (c *Client) ActiveSessionCount() int {
	count := 0
	c.runningSessions.Range(func(_, v any) bool {
		if b, ok := v.(bool); ok && b {
			count++
		}
		return true
	})
	return count
}

// IsBusy reports whether the client has at least one active (running) session.
func (c *Client) IsBusy() bool {
	busy := false
	c.runningSessions.Range(func(_, v any) bool {
		if b, ok := v.(bool); ok && b {
			busy = true
			return false // stop iteration
		}
		return true
	})
	return busy
}

// SetAsyncQueue attaches an async work queue used for off-path jobs like
// handoff summarization and skill-candidate analysis. Nil detaches.
// Safe to call before or after Start but typically called during bootstrap.
func (c *Client) SetAsyncQueue(q *asyncwork.Queue) {
	c.asyncQueue = q
}

// SetSkillCandidateHook registers the skill-autogen hook. Nil detaches.
func (c *Client) SetSkillCandidateHook(h SkillCandidateHook) {
	c.skillCandidateHook = h
}

// SetKnowledgeCandidateHook registers the durable-knowledge extraction hook.
// Nil detaches.
func (c *Client) SetKnowledgeCandidateHook(h KnowledgeCandidateHook) {
	c.knowledgeCandidateHook = h
}

// SetKnowledgeIndex attaches the store that supplies the session-start
// knowledge block. Nil detaches.
func (c *Client) SetKnowledgeIndex(store KnowledgeIndexStore) {
	c.knowledgeIndex = store
}

// AddCommandInterceptor appends an interceptor for synthetic slash commands.
// Interceptors are consulted in the order they are added.
func (c *Client) AddCommandInterceptor(ci CommandInterceptor) {
	if ci == nil {
		return
	}
	c.commandInterceptors = append(c.commandInterceptors, ci)
}

// dispatchInterceptors consults registered interceptors and returns a synthetic
// Response when one handles the message. Ok=false means "no interceptor claimed
// this message; proceed with normal opencode dispatch".
func (c *Client) dispatchInterceptors(payload MessagePayload) (Response, bool) {
	log.Printf("opencode: dispatchInterceptors: interceptors=%d content=%.50s", len(c.commandInterceptors), payload.Content)
	for _, ci := range c.commandInterceptors {
		if ci == nil {
			continue
		}
		if reply, handled := ci.HandleCommand(payload.Channel, payload.UserID, payload.Content); handled {
			return Response{Reply: reply, Trace: "interceptor"}, true
		}
	}
	return Response{}, false
}

// SessionTurn is a simplified role-tagged utterance used by external callers
// (skillgen, handoff mining) that don't need the full SDK Message type.
type SessionTurn struct {
	Role      string // "user" or "assistant"
	Text      string
	Completed bool
}

// FetchSessionTurns retrieves the session's conversation as a flat list of
// role-tagged text turns. Non-text/empty parts are skipped.
func (c *Client) FetchSessionTurns(ctx context.Context, sessionID string) ([]SessionTurn, error) {
	if sessionID == "" {
		return nil, nil
	}
	messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{})
	if err != nil {
		return nil, err
	}
	if messages == nil {
		return nil, nil
	}
	out := make([]SessionTurn, 0, len(*messages))
	for _, msg := range *messages {
		var role string
		switch msg.Info.Role {
		case opencode.MessageRoleUser:
			role = "user"
		case opencode.MessageRoleAssistant:
			role = "assistant"
		default:
			continue
		}
		text := extractTextFromSessionParts(msg.Parts)
		if strings.TrimSpace(text) == "" {
			continue
		}
		completed := role == "user"
		if info, ok := msg.Info.AsUnion().(opencode.AssistantMessage); ok {
			completed = info.Time.Completed > 0 && info.Error.Name == ""
		}
		out = append(out, SessionTurn{Role: role, Text: text, Completed: completed})
	}
	return out, nil
}

// StartEventListener begins listening for OpenCode events via SSE.
// 支持自动重连：当 OpenCode Server 断开或重启后，会自动重新连接事件流。
func (c *Client) StartEventListener(ctx context.Context) error {
	log.Printf("opencode: starting event listener...")

	go c.eventListenerLoop(ctx)
	go c.globalEventListenerLoop(ctx)

	log.Printf("opencode: event listener started successfully")
	return nil
}

// eventListenerLoop 事件监听主循环，支持自动重连
func (c *Client) eventListenerLoop(ctx context.Context) {
	reconnectDelay := 2 * time.Second
	maxReconnectDelay := 60 * time.Second
	consecutiveFailures := 0

	for {
		select {
		case <-ctx.Done():
			log.Printf("opencode: event listener context cancelled, stopping")
			return
		default:
		}

		if consecutiveFailures > 0 {
			// 指数退避重连
			delay := reconnectDelay * time.Duration(1<<uint(min(consecutiveFailures-1, 5)))
			if delay > maxReconnectDelay {
				delay = maxReconnectDelay
			}
			log.Printf("opencode: 🔄 reconnecting event listener in %v (attempt #%d)...", delay, consecutiveFailures)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
		}

		log.Printf("opencode: creating event stream...")
		stream := c.sdk.Event.ListStreaming(ctx, opencode.EventListParams{})

		// 清除旧的 session 缓存（server 重启后 session 可能失效）
		if consecutiveFailures > 0 {
			log.Printf("opencode: 🔄 server reconnected after %d failures, invalidating stale session cache", consecutiveFailures)
			c.invalidateStaleSessions(ctx)
		}

		eventCount := 0
		connected := false

		for stream.Next() {
			event := stream.Current()
			eventCount++

			eventType := string(event.Type)

			// 首次收到事件，标记连接成功
			if !connected {
				previousFailures := consecutiveFailures
				connected = true
				if previousFailures > 0 {
					log.Printf("opencode: ✅ event listener reconnected successfully after %d failures", previousFailures)
					go c.syncRegisteredSessionSnapshots(ctx)
				}
				consecutiveFailures = 0
			}

			// Log every event for debugging
			if eventCount <= 10 || eventType != "server.heartbeat" {
				log.Printf("opencode: [event #%d] type=%s", eventCount, eventType)
			}

			// Extract session ID using shared helper
			sessionID := extractSessionIDFromEvent(&event)

			if sessionID != "" && len(sessionID) > 8 {
				log.Printf("opencode: processing event type=%s, sessionID=%s", eventType, sessionID[:8])
			} else if eventType != "server.heartbeat" && eventType != "server.connected" {
				log.Printf("opencode: processing event type=%s (no sessionID)", eventType)
			}

			// Pre-dispatch: unconditionally extract messageID→role from message.updated
			// events. The user's message.updated often has NO sessionID in JSON, so the
			// handler dispatch below would skip it and messageRoles would never be stored,
			// causing user text to be echoed back as AI response.
			if eventType == "message.updated" {
				if raw := event.JSON.RawJSON(); raw != "" {
					var mu struct {
						Properties struct {
							Info struct {
								ID   string `json:"id"`
								Role string `json:"role"`
							} `json:"info"`
						} `json:"properties"`
					}
					if err := json.Unmarshal([]byte(raw), &mu); err == nil {
						if mu.Properties.Info.ID != "" && mu.Properties.Info.Role != "" {
							c.messageRoles.Store(mu.Properties.Info.ID, mu.Properties.Info.Role)
							log.Printf("opencode: pre-dispatch messageRoles stored msgID=%s role=%s",
								mu.Properties.Info.ID[:min(8, len(mu.Properties.Info.ID))], mu.Properties.Info.Role)
						}
					}
				}
			}

			// Fast path: if session ID found, call the specific session handler
			if sessionID != "" {
				if handler, ok := c.sessionHandlers.Load(sessionID); ok {
					if err := handler.(EventHandler)(ctx, &event); err != nil {
						log.Printf("opencode: session handler error for %s: %v", sessionID[:8], err)
					}
				} else {
					if isPendingPromptTerminalEvent(eventType) {
						c.cleanupPendingPromptEvent(&event, sessionID)
					}
					if event.Type == "session.error" {
						detail := (&StreamingSessionHandler{}).extractSessionError(&event)
						log.Printf("opencode: no session handler found session=%s event=session.error detail=%.300s", sessionID, detail)
					} else {
						log.Printf("opencode: no session handler found for %s", sessionID)
					}
				}
			}

			// Non-session events (heartbeat, server.connected, etc.) are dispatched
			// exclusively by globalEventListenerLoop to avoid double-firing.
			if c.isSessionScopedEvent(&event) {
				c.dispatchGlobalEventHandlers(ctx, &event)
			}
		}

		stream.Close()

		log.Printf("opencode: event stream ended, total events processed: %d", eventCount)

		if err := stream.Err(); err != nil {
			log.Printf("opencode: event stream error: %v", err)
		}

		// 检查是否是主动退出
		select {
		case <-ctx.Done():
			log.Printf("opencode: event listener stopped (context cancelled)")
			return
		default:
			// 非主动退出，准备重连
			consecutiveFailures++
			log.Printf("opencode: ⚠️ event stream disconnected unexpectedly, will reconnect...")
		}
	}
}

func (c *Client) dispatchGlobalEventHandlers(ctx context.Context, event *opencode.EventListResponse) {
	c.eventListenerMu.RLock()
	handlers := c.eventHandlers
	c.eventListenerMu.RUnlock()

	if len(handlers) > 0 {
		log.Printf("opencode: dispatching to %d global handlers", len(handlers))
	}

	for _, handler := range handlers {
		if err := handler(ctx, event); err != nil {
			log.Printf("opencode: global event handler error: %v", err)
		}
	}
}

// globalEventListenerLoop subscribes to /global/event to align with official OpenCode
// global SSE semantics (server.connected + heartbeat + process-wide events).
func (c *Client) globalEventListenerLoop(ctx context.Context) {
	if c.endpoint == "" {
		log.Printf("opencode: global event listener skipped: empty endpoint")
		return
	}

	baseDelay := 2 * time.Second
	maxDelay := 60 * time.Second
	consecutiveFailures := 0
	lastEventID := ""

	for {
		select {
		case <-ctx.Done():
			log.Printf("opencode: global event listener stopped (context cancelled)")
			return
		default:
		}

		if consecutiveFailures > 0 {
			delay := baseDelay * time.Duration(1<<uint(min(consecutiveFailures-1, 5)))
			if delay > maxDelay {
				delay = maxDelay
			}
			log.Printf("opencode: reconnecting global SSE in %v (attempt #%d)", delay, consecutiveFailures)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
		}

		nextEventID, eventCount, err := c.readGlobalEventStreamOnce(ctx, lastEventID)
		if nextEventID != "" {
			lastEventID = nextEventID
		}

		if err != nil {
			consecutiveFailures++
			log.Printf("opencode: global SSE stream ended with error: %v", err)
			c.maybeHandleServerUnavailable(ctx, err, "global-event-stream")
			continue
		}

		// 正常结束（无错误）：重置失败计数，下次立即重连而不是等待指数退避时长。
		// 这覆盖了 opencode server 重启后 SSE 连接被服务端主动关闭的情况。
		if eventCount > 0 {
			log.Printf("opencode: global SSE stream ended (events=%d), reconnecting", eventCount)
		} else {
			log.Printf("opencode: global SSE stream ended without events, reconnecting")
		}
		consecutiveFailures = 0
	}
}

type sseFrame struct {
	ID    string
	Event string
	Retry int
	Data  string
}

func (c *Client) readGlobalEventStreamOnce(ctx context.Context, lastEventID string) (string, int, error) {
	globalURL, err := url.JoinPath(c.endpoint, "global", "event")
	if err != nil {
		globalURL = strings.TrimRight(c.endpoint, "/") + "/global/event"
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, globalURL, nil)
	if err != nil {
		return lastEventID, 0, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	c.applyAuthHeaders(req.Header)

	resp, err := c.sseClient.Do(req)
	if err != nil {
		return lastEventID, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return lastEventID, 0, fmt.Errorf("global event stream status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	eventCount := 0
	parseErr := parseSSE(resp.Body, func(frame sseFrame) error {
		if frame.ID != "" {
			lastEventID = frame.ID
		}
		raw := strings.TrimSpace(frame.Data)
		if raw == "" {
			return nil
		}

		// The /global/event endpoint wraps events in {"payload":{...}}.
		// Unwrap that envelope before unmarshaling into EventListResponse.
		var envelope struct {
			Payload json.RawMessage `json:"payload"`
		}
		toUnmarshal := raw
		if err := json.Unmarshal([]byte(raw), &envelope); err == nil && len(envelope.Payload) > 0 {
			toUnmarshal = string(envelope.Payload)
		}

		var evt opencode.EventListResponse
		if err := json.Unmarshal([]byte(toUnmarshal), &evt); err != nil {
			// Keep parity with OpenCode parser behavior: ignore non-JSON payloads.
			return nil
		}

		if c.isSessionScopedEvent(&evt) {
			return nil
		}

		eventCount++
		c.dispatchGlobalEventHandlers(ctx, &evt)
		return nil
	})

	return lastEventID, eventCount, parseErr
}

func (c *Client) isSessionScopedEvent(event *opencode.EventListResponse) bool {
	if event == nil {
		return false
	}
	if extractSessionIDFromEvent(event) != "" {
		return true
	}

	eventType := string(event.Type)
	if strings.HasPrefix(eventType, "session.") ||
		strings.HasPrefix(eventType, "message.") ||
		strings.HasPrefix(eventType, "todo.") ||
		strings.HasPrefix(eventType, "permission.") ||
		strings.HasPrefix(eventType, "question.") {
		return true
	}

	raw := event.JSON.RawJSON()
	if raw == "" {
		return false
	}

	var probe struct {
		Properties struct {
			MessageID string `json:"messageID"`
		} `json:"properties"`
	}
	if err := json.Unmarshal([]byte(raw), &probe); err == nil && probe.Properties.MessageID != "" {
		if _, ok := c.messageToSession.Load(probe.Properties.MessageID); ok {
			return true
		}
	}

	return false
}

func parseSSE(reader io.Reader, onFrame func(frame sseFrame) error) error {
	br := bufio.NewReader(reader)
	var id string
	var eventName string
	retry := 0
	dataLines := make([]string, 0, 4)

	flush := func() error {
		if len(dataLines) == 0 && id == "" && eventName == "" && retry == 0 {
			return nil
		}
		frame := sseFrame{
			ID:    id,
			Event: eventName,
			Retry: retry,
			Data:  strings.Join(dataLines, "\n"),
		}
		id = ""
		eventName = ""
		retry = 0
		dataLines = dataLines[:0]
		return onFrame(frame)
	}

	for {
		line, err := br.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}

		line = strings.TrimRight(line, "\r\n")

		if line == "" {
			if flushErr := flush(); flushErr != nil {
				return flushErr
			}
		} else if !strings.HasPrefix(line, ":") {
			field := line
			value := ""
			if idx := strings.IndexByte(line, ':'); idx >= 0 {
				field = line[:idx]
				value = line[idx+1:]
				if strings.HasPrefix(value, " ") {
					value = value[1:]
				}
			}

			switch field {
			case "data":
				dataLines = append(dataLines, value)
			case "id":
				id = value
			case "event":
				eventName = value
			case "retry":
				if n, convErr := strconv.Atoi(value); convErr == nil {
					retry = n
				}
			}
		}

		if errors.Is(err, io.EOF) {
			return flush()
		}
	}
}

func inferMimeFromDataURI(raw string) string {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(raw, "data:") {
		return ""
	}
	semi := strings.Index(raw, ";")
	comma := strings.Index(raw, ",")
	end := semi
	if end < 0 || (comma >= 0 && comma < end) {
		end = comma
	}
	if end <= len("data:") {
		return ""
	}
	return strings.TrimSpace(raw[len("data:"):end])
}

func normalizeModelKey(providerID, modelID string) string {
	return strings.ToLower(strings.TrimSpace(providerID)) + "/" + strings.ToLower(strings.TrimSpace(modelID))
}

func parseProviderModelRef(ref string) (string, string, bool) {
	parts := strings.SplitN(strings.TrimSpace(ref), "/", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	providerID := strings.TrimSpace(parts[0])
	modelID := strings.TrimSpace(parts[1])
	if providerID == "" || modelID == "" {
		return "", "", false
	}
	return providerID, modelID, true
}

func resolveDefaultModelHint(defaultMap map[string]string, capabilityMap map[string]modelCapability) *opencode.SessionPromptParamsModel {
	if len(defaultMap) == 0 {
		return nil
	}

	keys := make([]string, 0, len(defaultMap))
	for k := range defaultMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		value := strings.TrimSpace(defaultMap[key])
		if value == "" {
			continue
		}

		if providerID, modelID, ok := parseProviderModelRef(value); ok {
			if _, exists := capabilityMap[normalizeModelKey(providerID, modelID)]; exists {
				return modelFromRef(providerID, modelID)
			}
		}

		providerID := strings.TrimSpace(key)
		if providerID == "" {
			continue
		}
		if _, exists := capabilityMap[normalizeModelKey(providerID, value)]; exists {
			return modelFromRef(providerID, value)
		}
	}

	return nil
}

func containsAttachmentModalities(attachments []Attachment) map[string]struct{} {
	required := make(map[string]struct{})
	for _, attachment := range attachments {
		mimeValue := strings.ToLower(strings.TrimSpace(attachment.Mime))
		if mimeValue == "" {
			mimeValue = strings.ToLower(inferMimeFromDataURI(attachment.URL))
		}
		if strings.HasPrefix(mimeValue, "image/") {
			required["image"] = struct{}{}
			continue
		}
		if strings.HasPrefix(mimeValue, "video/") {
			required["video"] = struct{}{}
			continue
		}
		if strings.HasPrefix(mimeValue, "audio/") {
			required["audio"] = struct{}{}
			continue
		}
		if mimeValue == "application/pdf" || strings.HasSuffix(mimeValue, "/pdf") {
			required["pdf"] = struct{}{}
		}
	}
	return required
}

func requiredModalitiesFromPayload(payload MessagePayload) map[string]struct{} {
	required := containsAttachmentModalities(payload.Attachments)

	messageType := detectPayloadMessageType(payload)

	switch messageType {
	case "image", "picture":
		required["image"] = struct{}{}
	case "video":
		required["video"] = struct{}{}
	case "audio", "voice":
		required["audio"] = struct{}{}
	case "pdf":
		required["pdf"] = struct{}{}
	}

	return required
}

func detectPayloadMessageType(payload MessagePayload) string {
	messageType := strings.ToLower(strings.TrimSpace(payload.Metadata["message_type"]))
	if messageType != "" {
		return messageType
	}
	return strings.ToLower(strings.TrimSpace(payload.Metadata["media_message_type"]))
}

func payloadNeedsAttachmentModel(payload MessagePayload) bool {
	if len(payload.Attachments) > 0 {
		return true
	}

	messageType := detectPayloadMessageType(payload)
	if messageType == "" {
		return false
	}

	switch messageType {
	case "text":
		return false
	case "image", "picture", "video", "audio", "voice", "file", "pdf", "media", "sticker", "emotion", "image_message", "audio_message", "video_message", "file_message":
		return true
	default:
		// Conservative fallback for common non-text aliases from adapters.
		return strings.Contains(messageType, "image") ||
			strings.Contains(messageType, "video") ||
			strings.Contains(messageType, "audio") ||
			strings.Contains(messageType, "voice") ||
			strings.Contains(messageType, "file") ||
			strings.Contains(messageType, "media") ||
			strings.Contains(messageType, "pdf")
	}
}

func capabilityLikelySupportsNonText(capability modelCapability) bool {
	if capability.Attachment {
		return true
	}

	for modality := range capability.InputModalities {
		normalized := strings.ToLower(strings.TrimSpace(modality))
		switch normalized {
		case "", "text", "input_text", "prompt":
			continue
		default:
			return true
		}
	}

	return false
}

func (c *Client) getSessionModelOverride(sessionID string) (opencode.SessionPromptParamsModel, bool) {
	v, ok := c.modelOverride.Load(sessionID)
	if !ok {
		return opencode.SessionPromptParamsModel{}, false
	}
	model, ok := v.(opencode.SessionPromptParamsModel)
	if !ok {
		return opencode.SessionPromptParamsModel{}, false
	}
	return model, true
}

func modelFromRef(providerID, modelID string) *opencode.SessionPromptParamsModel {
	providerID = strings.TrimSpace(providerID)
	modelID = strings.TrimSpace(modelID)
	if providerID == "" || modelID == "" {
		return nil
	}
	return &opencode.SessionPromptParamsModel{
		ProviderID: opencode.F(providerID),
		ModelID:    opencode.F(modelID),
	}
}

func (c *Client) capabilitySupports(required map[string]struct{}, capability modelCapability) bool {
	if len(required) == 0 {
		return true
	}
	if len(capability.InputModalities) == 0 {
		// For multimodal routing we only trust explicit modality declarations.
		return false
	}
	for modality := range required {
		if _, ok := capability.InputModalities[modality]; !ok {
			return false
		}
	}
	return true
}

func (c *Client) hasCapableModelForModalities(required map[string]struct{}) bool {
	if len(required) == 0 {
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, capabilityMap, defaultModel, err := c.loadProviderCatalog(ctx, false)
	if err != nil {
		log.Printf("opencode: failed to load provider catalog for modality check: %v", err)
	}

	if defaultModel != nil {
		providerID := strings.TrimSpace(defaultModel.ProviderID.Value)
		modelID := strings.TrimSpace(defaultModel.ModelID.Value)
		if providerID != "" && modelID != "" {
			if capability, ok := capabilityMap[normalizeModelKey(providerID, modelID)]; ok {
				if c.capabilitySupports(required, capability) {
					return true
				}
			}
		}
	}

	for _, capability := range capabilityMap {
		if c.capabilitySupports(required, capability) {
			return true
		}
	}

	return false
}

// HasImageCapableModel reports whether any configured model can accept image input.
func (c *Client) HasImageCapableModel() bool {
	return c.hasCapableModelForModalities(map[string]struct{}{"image": {}})
}

// HasVideoCapableModel reports whether any configured model can accept video input.
func (c *Client) HasVideoCapableModel() bool {
	return c.hasCapableModelForModalities(map[string]struct{}{"video": {}})
}

func (c *Client) loadProviderCatalogFromHTTP(ctx context.Context) ([]Provider, map[string]modelCapability, *opencode.SessionPromptParamsModel, error) {
	if strings.TrimSpace(c.endpoint) == "" {
		return nil, nil, nil, fmt.Errorf("opencode: providers HTTP unavailable: missing endpoint")
	}

	providersURL, err := url.JoinPath(c.endpoint, "config", "providers")
	if err != nil {
		providersURL = strings.TrimRight(c.endpoint, "/") + "/config/providers"
	}

	if dir := strings.TrimSpace(c.directory); dir != "" {
		u, parseErr := url.Parse(providersURL)
		if parseErr == nil {
			q := u.Query()
			q.Set("directory", dir)
			u.RawQuery = q.Encode()
			providersURL = u.String()
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, providersURL, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	c.applyAuthHeaders(req.Header)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, nil, nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, nil, nil, fmt.Errorf("providers status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var payload struct {
		Default   map[string]string `json:"default"`
		Providers []struct {
			ID     string `json:"id"`
			Name   string `json:"name"`
			Models map[string]struct {
				ID         string `json:"id"`
				Name       string `json:"name"`
				Attachment bool   `json:"attachment"`
				Modalities struct {
					Input  []string `json:"input"`
					Output []string `json:"output"`
				} `json:"modalities"`
				Capabilities struct {
					Attachment bool            `json:"attachment"`
					Input      map[string]bool `json:"input"`
					Output     map[string]bool `json:"output"`
				} `json:"capabilities"`
				Limit struct {
					Context float64 `json:"context"`
					Output  float64 `json:"output"`
				} `json:"limit"`
			} `json:"models"`
		} `json:"providers"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, nil, nil, err
	}

	providerItems := payload.Providers
	sort.Slice(providerItems, func(i, j int) bool {
		return strings.ToLower(strings.TrimSpace(providerItems[i].ID)) < strings.ToLower(strings.TrimSpace(providerItems[j].ID))
	})

	providers := make([]Provider, 0, len(providerItems))
	capabilityMap := make(map[string]modelCapability)

	for _, providerCfg := range providerItems {
		provider := Provider{
			ID:   strings.TrimSpace(providerCfg.ID),
			Name: strings.TrimSpace(providerCfg.Name),
		}
		if provider.ID == "" {
			continue
		}
		if provider.Name == "" {
			provider.Name = provider.ID
		}

		modelKeys := make([]string, 0, len(providerCfg.Models))
		for modelID := range providerCfg.Models {
			modelKeys = append(modelKeys, modelID)
		}
		sort.Strings(modelKeys)

		provider.Models = make([]Model, 0, len(modelKeys))
		for _, modelKey := range modelKeys {
			modelCfg := providerCfg.Models[modelKey]
			normalizedModelID := strings.TrimSpace(modelCfg.ID)
			if normalizedModelID == "" {
				normalizedModelID = strings.TrimSpace(modelKey)
			}
			if normalizedModelID == "" {
				continue
			}

			inputModalities := make([]string, 0, 4)
			inputSet := make(map[string]struct{}, 4)
			for modality, enabled := range modelCfg.Capabilities.Input {
				if !enabled {
					continue
				}
				value := strings.ToLower(strings.TrimSpace(modality))
				if value == "" {
					continue
				}
				inputModalities = append(inputModalities, value)
				inputSet[value] = struct{}{}
			}
			if len(inputSet) == 0 {
				for _, modality := range modelCfg.Modalities.Input {
					value := strings.ToLower(strings.TrimSpace(modality))
					if value == "" {
						continue
					}
					inputModalities = append(inputModalities, value)
					inputSet[value] = struct{}{}
				}
			}
			sort.Strings(inputModalities)

			outputModalities := make([]string, 0, 4)
			outputSet := make(map[string]struct{}, 4)
			for modality, enabled := range modelCfg.Capabilities.Output {
				if !enabled {
					continue
				}
				value := strings.ToLower(strings.TrimSpace(modality))
				if value == "" {
					continue
				}
				outputModalities = append(outputModalities, value)
				outputSet[value] = struct{}{}
			}
			if len(outputSet) == 0 {
				for _, modality := range modelCfg.Modalities.Output {
					value := strings.ToLower(strings.TrimSpace(modality))
					if value == "" {
						continue
					}
					outputModalities = append(outputModalities, value)
					outputSet[value] = struct{}{}
				}
			}
			sort.Strings(outputModalities)

			attachmentCap := modelCfg.Attachment || modelCfg.Capabilities.Attachment
			contextLen := int(modelCfg.Limit.Context)

			provider.Models = append(provider.Models, Model{
				ID:               normalizedModelID,
				Name:             strings.TrimSpace(modelCfg.Name),
				Attachment:       attachmentCap,
				InputModalities:  inputModalities,
				OutputModalities: outputModalities,
				ContextLength:    contextLen,
			})

			capabilityMap[normalizeModelKey(provider.ID, normalizedModelID)] = modelCapability{
				ProviderID:       provider.ID,
				ModelID:          normalizedModelID,
				Attachment:       attachmentCap,
				InputModalities:  inputSet,
				OutputModalities: outputSet,
				ContextLength:    contextLen,
			}
		}

		providers = append(providers, provider)
	}

	defaultModel := resolveDefaultModelHint(payload.Default, capabilityMap)
	return providers, capabilityMap, defaultModel, nil
}

func (c *Client) loadProviderCatalog(ctx context.Context, forceRefresh bool) ([]Provider, map[string]modelCapability, *opencode.SessionPromptParamsModel, error) {
	c.providerCacheMu.RLock()
	if !forceRefresh && time.Since(c.providerCacheAt) < ProviderCatalogCacheTTL && len(c.providerCache) > 0 {
		providers := append([]Provider(nil), c.providerCache...)
		capabilityCopy := make(map[string]modelCapability, len(c.capabilityCache))
		for k, v := range c.capabilityCache {
			capabilityCopy[k] = v
		}
		var defaultCopy *opencode.SessionPromptParamsModel
		if c.defaultModelHint != nil {
			v := *c.defaultModelHint
			defaultCopy = &v
		}
		c.providerCacheMu.RUnlock()
		return providers, capabilityCopy, defaultCopy, nil
	}
	c.providerCacheMu.RUnlock()

	if providers, capabilityMap, defaultModel, httpErr := c.loadProviderCatalogFromHTTP(ctx); httpErr == nil {
		c.providerCacheMu.Lock()
		c.providerCache = append([]Provider(nil), providers...)
		c.capabilityCache = capabilityMap
		c.providerCacheAt = time.Now()
		if defaultModel != nil {
			copyModel := *defaultModel
			c.defaultModelHint = &copyModel
		} else {
			c.defaultModelHint = nil
		}
		c.providerCacheMu.Unlock()

		// 日志：打印已加载模型的上下文长度配置
		if defaultModel != nil {
			pid := strings.ToLower(strings.TrimSpace(defaultModel.ProviderID.Value))
			mid := strings.ToLower(strings.TrimSpace(defaultModel.ModelID.Value))
			if cap, ok := capabilityMap[pid+"/"+mid]; ok {
				log.Printf("opencode: provider catalog loaded — default model %s/%s, contextLength=%d",
					defaultModel.ProviderID.Value, defaultModel.ModelID.Value, cap.ContextLength)
			} else {
				log.Printf("opencode: provider catalog loaded — default model %s/%s (contextLength unknown)",
					defaultModel.ProviderID.Value, defaultModel.ModelID.Value)
			}
		} else {
			log.Printf("opencode: provider catalog loaded — %d provider(s), no default model configured", len(providers))
		}

		return providers, capabilityMap, defaultModel, nil
	} else {
		log.Printf("opencode: providers HTTP catalog unavailable, falling back to SDK: %v", httpErr)
	}

	appParams := opencode.AppProvidersParams{}
	if strings.TrimSpace(c.directory) != "" {
		appParams.Directory = opencode.F(c.directory)
	}

	if appProviders, appErr := c.sdk.App.Providers(ctx, appParams); appErr == nil && appProviders != nil && len(appProviders.Providers) > 0 {
		providerItems := append([]opencode.Provider(nil), appProviders.Providers...)
		sort.Slice(providerItems, func(i, j int) bool {
			return strings.ToLower(strings.TrimSpace(providerItems[i].ID)) < strings.ToLower(strings.TrimSpace(providerItems[j].ID))
		})

		providers := make([]Provider, 0, len(providerItems))
		capabilityMap := make(map[string]modelCapability)

		for _, providerCfg := range providerItems {
			provider := Provider{
				ID:   strings.TrimSpace(providerCfg.ID),
				Name: strings.TrimSpace(providerCfg.Name),
			}
			if provider.ID == "" {
				continue
			}
			if provider.Name == "" {
				provider.Name = provider.ID
			}

			modelKeys := make([]string, 0, len(providerCfg.Models))
			for modelID := range providerCfg.Models {
				modelKeys = append(modelKeys, modelID)
			}
			sort.Strings(modelKeys)

			provider.Models = make([]Model, 0, len(modelKeys))
			for _, modelKey := range modelKeys {
				modelCfg := providerCfg.Models[modelKey]
				normalizedModelID := strings.TrimSpace(modelCfg.ID)
				if normalizedModelID == "" {
					normalizedModelID = strings.TrimSpace(modelKey)
				}
				if normalizedModelID == "" {
					continue
				}

				inputModalities := make([]string, 0, len(modelCfg.Modalities.Input))
				inputSet := make(map[string]struct{}, len(modelCfg.Modalities.Input))
				for _, modality := range modelCfg.Modalities.Input {
					value := strings.ToLower(strings.TrimSpace(string(modality)))
					if value == "" {
						continue
					}
					inputModalities = append(inputModalities, value)
					inputSet[value] = struct{}{}
				}

				outputModalities := make([]string, 0, len(modelCfg.Modalities.Output))
				outputSet := make(map[string]struct{}, len(modelCfg.Modalities.Output))
				for _, modality := range modelCfg.Modalities.Output {
					value := strings.ToLower(strings.TrimSpace(string(modality)))
					if value == "" {
						continue
					}
					outputModalities = append(outputModalities, value)
					outputSet[value] = struct{}{}
				}

				provider.Models = append(provider.Models, Model{
					ID:               normalizedModelID,
					Name:             strings.TrimSpace(modelCfg.Name),
					Attachment:       modelCfg.Attachment,
					InputModalities:  inputModalities,
					OutputModalities: outputModalities,
				})

				capabilityMap[normalizeModelKey(provider.ID, normalizedModelID)] = modelCapability{
					ProviderID:       provider.ID,
					ModelID:          normalizedModelID,
					Attachment:       modelCfg.Attachment,
					InputModalities:  inputSet,
					OutputModalities: outputSet,
				}
			}

			providers = append(providers, provider)
		}

		defaultModel := resolveDefaultModelHint(appProviders.Default, capabilityMap)

		c.providerCacheMu.Lock()
		c.providerCache = append([]Provider(nil), providers...)
		c.capabilityCache = capabilityMap
		c.providerCacheAt = time.Now()
		if defaultModel != nil {
			copyModel := *defaultModel
			c.defaultModelHint = &copyModel
		} else {
			c.defaultModelHint = nil
		}
		c.providerCacheMu.Unlock()

		return providers, capabilityMap, defaultModel, nil
	}

	params := opencode.ConfigGetParams{}
	if strings.TrimSpace(c.directory) != "" {
		params.Directory = opencode.F(c.directory)
	}

	cfg, err := c.sdk.Config.Get(ctx, params)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("opencode: get providers from config: %w", err)
	}
	if cfg == nil {
		return []Provider{}, map[string]modelCapability{}, nil, nil
	}

	providerKeys := make([]string, 0, len(cfg.Provider))
	for providerID := range cfg.Provider {
		providerKeys = append(providerKeys, providerID)
	}
	sort.Strings(providerKeys)

	providers := make([]Provider, 0, len(providerKeys))
	capabilityMap := make(map[string]modelCapability)

	for _, providerID := range providerKeys {
		providerCfg := cfg.Provider[providerID]
		provider := Provider{
			ID:   providerCfg.ID,
			Name: providerCfg.Name,
		}
		if strings.TrimSpace(provider.ID) == "" {
			provider.ID = providerID
		}
		if strings.TrimSpace(provider.Name) == "" {
			provider.Name = provider.ID
		}

		modelKeys := make([]string, 0, len(providerCfg.Models))
		for modelID := range providerCfg.Models {
			modelKeys = append(modelKeys, modelID)
		}
		sort.Strings(modelKeys)

		provider.Models = make([]Model, 0, len(modelKeys))
		for _, modelID := range modelKeys {
			modelCfg := providerCfg.Models[modelID]
			normalizedModelID := strings.TrimSpace(modelCfg.ID)
			if normalizedModelID == "" {
				normalizedModelID = modelID
			}

			inputModalities := make([]string, 0, len(modelCfg.Modalities.Input))
			inputSet := make(map[string]struct{}, len(modelCfg.Modalities.Input))
			for _, modality := range modelCfg.Modalities.Input {
				value := strings.ToLower(strings.TrimSpace(string(modality)))
				if value == "" {
					continue
				}
				inputModalities = append(inputModalities, value)
				inputSet[value] = struct{}{}
			}

			outputModalities := make([]string, 0, len(modelCfg.Modalities.Output))
			outputSet := make(map[string]struct{}, len(modelCfg.Modalities.Output))
			for _, modality := range modelCfg.Modalities.Output {
				value := strings.ToLower(strings.TrimSpace(string(modality)))
				if value == "" {
					continue
				}
				outputModalities = append(outputModalities, value)
				outputSet[value] = struct{}{}
			}

			provider.Models = append(provider.Models, Model{
				ID:               normalizedModelID,
				Name:             modelCfg.Name,
				Attachment:       modelCfg.Attachment,
				InputModalities:  inputModalities,
				OutputModalities: outputModalities,
			})

			capabilityMap[normalizeModelKey(provider.ID, normalizedModelID)] = modelCapability{
				ProviderID:       provider.ID,
				ModelID:          normalizedModelID,
				Attachment:       modelCfg.Attachment,
				InputModalities:  inputSet,
				OutputModalities: outputSet,
			}
		}

		providers = append(providers, provider)
	}

	var defaultModel *opencode.SessionPromptParamsModel
	if providerID, modelID, ok := parseProviderModelRef(cfg.Model); ok {
		defaultModel = modelFromRef(providerID, modelID)
	}

	c.providerCacheMu.Lock()
	c.providerCache = append([]Provider(nil), providers...)
	c.capabilityCache = capabilityMap
	c.providerCacheAt = time.Now()
	if defaultModel != nil {
		copyModel := *defaultModel
		c.defaultModelHint = &copyModel
	} else {
		c.defaultModelHint = nil
	}
	c.providerCacheMu.Unlock()

	return providers, capabilityMap, defaultModel, nil
}

func (c *Client) selectModelOverride(ctx context.Context, sessionID string, payload MessagePayload) (*opencode.SessionPromptParamsModel, string) {
	requiredModalities := requiredModalitiesFromPayload(payload)
	nonTextHint := payloadNeedsAttachmentModel(payload)
	if len(requiredModalities) > 0 {
		mods := make([]string, 0, len(requiredModalities))
		for modality := range requiredModalities {
			mods = append(mods, modality)
		}
		sort.Strings(mods)
		log.Printf("opencode: multimodal requirements detected for session %s: %s", sessionID[:min(8, len(sessionID))], strings.Join(mods, ","))
	} else if nonTextHint {
		log.Printf("opencode: non-text message detected for session %s by adapter metadata, selecting attachment-capable model", sessionID[:min(8, len(sessionID))])
	}

	if override, ok := c.getSessionModelOverride(sessionID); ok {
		model := override
		// Circuit breaker: if the session override is open, skip it and
		// fall through to auto-selection so a healthy model is picked.
		if c.breaker != nil && c.breaker.IsOpen(model.ProviderID.Value, model.ModelID.Value) {
			log.Printf("opencode: session override %s/%s is circuit-open, skipping",
				model.ProviderID.Value, model.ModelID.Value)
			if fallback, reason := c.selectFallbackModel(ctx, &model, payload); fallback != nil {
				return fallback, "session override circuit-open: " + reason
			}
			return &model, "session override (no healthy alternate)"
		} else if len(requiredModalities) == 0 && !nonTextHint {
			return &model, "session override"
		} else {
			_, capabilityMap, _, err := c.loadProviderCatalog(ctx, false)
			if err != nil {
				log.Printf("opencode: failed to load provider catalog for model override (%v), using session override", err)
				return &model, "session override (catalog unavailable)"
			}

			if cap, ok := capabilityMap[normalizeModelKey(model.ProviderID.Value, model.ModelID.Value)]; ok {
				if len(requiredModalities) > 0 && c.capabilitySupports(requiredModalities, cap) {
					return &model, "session override supports attachments"
				}
				if len(requiredModalities) == 0 && nonTextHint && capabilityLikelySupportsNonText(cap) {
					return &model, "session override supports non-text input"
				}
			}
		}
	}

	if len(requiredModalities) == 0 && !nonTextHint {
		// No multimodal requirement: use the default model unless the
		// circuit breaker has it open, in which case fall through to
		// pick a healthy alternate.
		defaultOpen := c.defaultModelHint != nil &&
			(c.modelIsUnhealthyRef(c.defaultModelHint) ||
				(c.breaker != nil &&
					c.breaker.IsOpen(c.defaultModelHint.ProviderID.Value, c.defaultModelHint.ModelID.Value)))
		if !defaultOpen {
			return nil, ""
		}
		if c.defaultModelHint != nil {
			log.Printf("opencode: default model %s/%s is circuit-open/unhealthy, selecting alternate",
				c.defaultModelHint.ProviderID.Value, c.defaultModelHint.ModelID.Value)
		}
		// Fall through: the provider loop below will pick the first
		// healthy model (no modality filter applies since this branch
		// has no attachment requirement).
	}

	providers, capabilityMap, defaultModel, err := c.loadProviderCatalog(ctx, false)
	if err != nil {
		log.Printf("opencode: failed to load provider catalog for auto model selection: %v", err)
		return nil, ""
	}

	if defaultModel != nil {
		breakerOpen := c.modelIsUnhealthyRef(defaultModel) ||
			(c.breaker != nil && c.breaker.IsOpen(defaultModel.ProviderID.Value, defaultModel.ModelID.Value))
		if !breakerOpen {
			if cap, ok := capabilityMap[normalizeModelKey(defaultModel.ProviderID.Value, defaultModel.ModelID.Value)]; ok {
				if len(requiredModalities) > 0 && c.capabilitySupports(requiredModalities, cap) {
					model := *defaultModel
					return &model, "default model supports attachments"
				}
				if len(requiredModalities) == 0 && nonTextHint && capabilityLikelySupportsNonText(cap) {
					model := *defaultModel
					return &model, "default model supports non-text input"
				}
			}
			log.Printf("opencode: default model %s/%s does not satisfy required modalities", defaultModel.ProviderID.Value, defaultModel.ModelID.Value)
		} else {
			log.Printf("opencode: default model %s/%s is circuit-open, skipping", defaultModel.ProviderID.Value, defaultModel.ModelID.Value)
		}
	}

	for _, provider := range providers {
		for _, model := range provider.Models {
			// Circuit breaker: skip models that are currently open.
			if c.breaker != nil && c.breaker.IsOpen(provider.ID, model.ID) {
				continue
			}
			// Also skip models that just failed a whole turn: repeating them on
			// the very next fresh session is what produced the same "已自动切换
			// 模型" notice after every /new.
			if c.modelIsUnhealthy(provider.ID, model.ID) {
				continue
			}
			cap, ok := capabilityMap[normalizeModelKey(provider.ID, model.ID)]
			if !ok {
				continue
			}
			if len(requiredModalities) > 0 {
				if !c.capabilitySupports(requiredModalities, cap) {
					continue
				}
			} else if nonTextHint {
				if !capabilityLikelySupportsNonText(cap) {
					continue
				}
			}
			override := modelFromRef(provider.ID, model.ID)
			if override != nil {
				if len(requiredModalities) > 0 {
					return override, "auto-selected by attachment modalities"
				}
				if nonTextHint {
					return override, "auto-selected by non-text message type"
				}
				// Plain-text fallback: default model was circuit-open,
				// pick the first healthy model in catalog order.
				return override, "auto-selected (default model circuit-open)"
			}
		}
	}

	// Fallback for providers that only expose coarse attachment capability
	// without explicit per-modality declarations.
	for _, provider := range providers {
		for _, model := range provider.Models {
			// Circuit breaker: skip models that are currently open.
			if c.breaker != nil && c.breaker.IsOpen(provider.ID, model.ID) {
				continue
			}
			cap, ok := capabilityMap[normalizeModelKey(provider.ID, model.ID)]
			if !ok {
				continue
			}
			if !cap.Attachment {
				continue
			}
			override := modelFromRef(provider.ID, model.ID)
			if override != nil {
				return override, "fallback: attachment-capable model (modalities unavailable)"
			}
		}
	}

	log.Printf("opencode: no model matched attachment modalities for session %s (attachments=%d)", sessionID[:min(8, len(sessionID))], len(payload.Attachments))
	return nil, ""
}

// selectFallbackModel picks a healthy model that has not already been tried
// in the current fallback chain. It mirrors selectModelOverride's preference
// order (default model → catalog scan). Returns nil if no healthy alternate
// is available.
//
// Used by attemptFallbackRetry after a session.error to choose the model
// for the automatic retry turn.
func (c *Client) selectFallbackModel(ctx context.Context, failedModel *opencode.SessionPromptParamsModel, payload MessagePayload) (*opencode.SessionPromptParamsModel, string) {
	providers, capabilityMap, defaultModel, err := c.loadProviderCatalog(ctx, false)
	if err != nil {
		log.Printf("opencode: fallback model selection failed to load catalog: %v", err)
		return nil, ""
	}

	failedKey := ""
	if failedModel != nil {
		failedKey = normalizeModelKey(failedModel.ProviderID.Value, failedModel.ModelID.Value)
	}
	wasAttempted := func(modelKey string) bool {
		if modelKey == failedKey {
			return true
		}
		_, ok := payload.fallbackAttemptedModels[modelKey]
		return ok
	}

	// 1. Prefer the default model only when it is healthy, differs from the
	//    failed one, and can handle the original payload's modalities.
	requiredModalities := requiredModalitiesFromPayload(payload)
	nonTextHint := payloadNeedsAttachmentModel(payload)
	if defaultModel != nil {
		dk := normalizeModelKey(defaultModel.ProviderID.Value, defaultModel.ModelID.Value)
		open := c.modelIsUnhealthyRef(defaultModel) ||
			(c.breaker != nil && c.breaker.IsOpen(defaultModel.ProviderID.Value, defaultModel.ModelID.Value))
		capability, known := capabilityMap[dk]
		supportsPayload := len(requiredModalities) == 0 && !nonTextHint
		if known && len(requiredModalities) > 0 {
			supportsPayload = c.capabilitySupports(requiredModalities, capability)
		} else if known && nonTextHint {
			supportsPayload = capabilityLikelySupportsNonText(capability)
		}
		if !wasAttempted(dk) && !open && supportsPayload {
			m := *defaultModel
			return &m, "default model (healthy alternate)"
		}
	}

	// 2. Scan the catalog for the first healthy, non-failed model.
	for _, provider := range providers {
		for _, model := range provider.Models {
			mk := normalizeModelKey(provider.ID, model.ID)
			if wasAttempted(mk) {
				continue
			}
			if c.breaker != nil && c.breaker.IsOpen(provider.ID, model.ID) {
				continue
			}
			if c.modelIsUnhealthy(provider.ID, model.ID) {
				continue
			}
			cap, ok := capabilityMap[mk]
			if !ok {
				continue
			}
			// Honour multimodal requirements if any.
			if len(requiredModalities) > 0 {
				if !c.capabilitySupports(requiredModalities, cap) {
					continue
				}
			} else if nonTextHint {
				if !capabilityLikelySupportsNonText(cap) {
					continue
				}
			}
			if override := modelFromRef(provider.ID, model.ID); override != nil {
				return override, "catalog scan (healthy alternate)"
			}
		}
	}

	log.Printf("opencode: no healthy fallback model available (failed=%s)", failedKey)
	return nil, ""
}

// attemptFallbackRetry is invoked from the session.error handler when a
// provider-level failure is detected. It selects a healthy alternate model
// and re-dispatches the original payload on the same session without changing
// the user's model override.
//
// The original callback and eventCallback are passed through so the retry
// turn's content reaches the user through the same adapter channel.
//
// Returns true if a retry was dispatched (the caller must NOT surface the
// error to the user in that case — the new turn's events will drive the
// response). Returns false if no fallback model is available, in which
// case the caller proceeds with normal error notification.
//
// This method must be called from the SSE event goroutine; it spawns its
// own goroutine for the re-dispatch so it never blocks the event stream.
func (c *Client) attemptFallbackRetry(oldSessionID string, payload MessagePayload, failedModel *opencode.SessionPromptParamsModel, callback StreamCallback, eventCallback StreamEventCallback) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Carry every model already dispatched in this retry lineage forward. A
	// circuit opens only after multiple failures, so checking IsOpen alone
	// permits A -> B -> A loops before either model is tripped.
	attempted := make(map[string]struct{}, len(payload.fallbackAttemptedModels)+2)
	for modelKey := range payload.fallbackAttemptedModels {
		attempted[modelKey] = struct{}{}
	}
	if failedModel != nil {
		attempted[normalizeModelKey(failedModel.ProviderID.Value, failedModel.ModelID.Value)] = struct{}{}
	}
	payload.fallbackAttemptedModels = attempted

	fallback, reason := c.selectFallbackModel(ctx, failedModel, payload)
	if fallback == nil {
		return false
	}

	log.Printf("opencode: 🔁 fallback retry: %s → %s/%s (reason=%s) for old session %s",
		safeModelID(failedModel), fallback.ProviderID.Value, fallback.ModelID.Value, reason, oldSessionID[:min(8, len(oldSessionID))])

	// Force the new turn to use the selected fallback model explicitly.
	payload.SessionID = oldSessionID
	payload.Model = fallback.ProviderID.Value + "/" + fallback.ModelID.Value
	payload.fallbackAttemptedModels[normalizeModelKey(fallback.ProviderID.Value, fallback.ModelID.Value)] = struct{}{}

	// Re-dispatch in a goroutine so the SSE handler returns immediately.
	// The new streaming turn registers its own handler and drives the
	// response via the original callback.
	go func() {
		// Use a fresh context for the retry turn; the original request
		// context may already be cancelled.
		retryCtx, retryCancel := context.WithTimeout(context.Background(), c.timeout)
		defer retryCancel()
		if payload.fallbackReady != nil {
			select {
			case <-payload.fallbackReady:
			case <-retryCtx.Done():
				log.Printf("opencode: fallback retry startup timed out session=%s: %v", oldSessionID, retryCtx.Err())
				if callback != nil {
					if err := callback(QuestionSignalPrefix + "⚠️ 自动切换模型未能开始：等待上一轮清理超时，请稍后重试。"); err != nil {
						log.Printf("opencode: fallback startup failure notification failed session=%s: %v", oldSessionID, err)
					}
				}
				return
			}
		}
		if err := c.prepareFallbackSession(retryCtx, oldSessionID); err != nil {
			log.Printf("opencode: fallback retry could not reuse session %s: %v", oldSessionID, err)
			if callback != nil {
				_ = callback(QuestionSignalPrefix + fmt.Sprintf("自动切换模型未能开始：%v。会话及模型设置已保留。", err))
			}
			return
		}
		c.requestCache.Delete(generateRequestHash(payload))

		// Notify the user only when the model THEY chose failed. When the model
		// was auto-selected (the usual case for the first message after /new,
		// where the session carries no model choice and the server default is
		// used), the swap is transparent: log it and let the answer arrive.
		explicit := c.failedModelWasExplicit(oldSessionID, payload, failedModel)
		if !explicit {
			// Don't send the next fresh session into the same wall.
			c.markModelUnhealthy(failedModel)
		}
		notice := fmt.Sprintf("⏳ 上游模型 %s 暂时不可用，已自动切换到 %s/%s 重试…",
			safeModelID(failedModel), fallback.ProviderID.Value, fallback.ModelID.Value)
		if shouldNotifyFallbackUser(explicit) {
			// Fire-and-forget progress hint: adapters deliver it without the
			// critical/never-drop semantics reserved for real permission and
			// question prompts, which would otherwise let a burst of hints
			// starve the actual replies in a rate-limited queue.
			if callback != nil {
				_ = callback(WaitHintSignalPrefix + notice)
			}
			log.Printf("opencode: fallback retry dispatched: %s", notice)
		} else {
			log.Printf("opencode: fallback retry dispatched silently (auto-selected model failed): %s", notice)
		}

		// Re-dispatch via SendMessageStreaming so a new handler is
		// registered for the fresh session. The original callback is
		// reused so all subsequent chunks reach the user.
		resp, err := c.SendMessageStreamingWithEvents(retryCtx, payload, callback, eventCallback)
		if err != nil {
			log.Printf("opencode: fallback retry failed for thread %s: %v", payload.ThreadID, err)
			if callback != nil {
				errMsg := fmt.Sprintf("⚠️ 自动切换模型重试失败：%v", err)
				_ = callback(QuestionSignalPrefix + errMsg)
			}
			return
		}
		log.Printf("opencode: fallback retry completed for thread %s (reply_len=%d)", payload.ThreadID, len(resp.Reply))
	}()

	return true
}

func (c *Client) prepareFallbackSession(ctx context.Context, sessionID string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	aborted := false
	for {
		statuses, err := c.GetSessionStatus(ctx)
		if err != nil {
			return err
		}
		status := statuses[sessionID].Type
		if status == "" || status == "idle" {
			return nil
		}
		if !aborted {
			if err := c.AbortSession(ctx, sessionID); err != nil {
				return err
			}
			aborted = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// safeModelID returns "provider/model" or "<unknown>" if the model is nil.
func safeModelID(m *opencode.SessionPromptParamsModel) string {
	if m == nil {
		return "<unknown>"
	}
	return m.ProviderID.Value + "/" + m.ModelID.Value
}

// markModelUnhealthy remembers that provider/model just failed a whole turn, so
// a fresh session (the next /new) skips it instead of repeating the same failed
// attempt. Entries expire on their own after defaultModelUnhealthyTTL.
func (c *Client) markModelUnhealthy(model *opencode.SessionPromptParamsModel) {
	if c == nil || model == nil {
		return
	}
	key := normalizeModelKey(model.ProviderID.Value, model.ModelID.Value)
	if key == "" {
		return
	}
	c.unhealthyDefaults.Store(key, time.Now().Add(defaultModelUnhealthyTTL))
}

// modelIsUnhealthy reports whether provider/model is still inside its
// unhealthyDefaults window (expiring lazily on read).
func (c *Client) modelIsUnhealthy(providerID, modelID string) bool {
	if c == nil {
		return false
	}
	key := normalizeModelKey(providerID, modelID)
	if key == "" {
		return false
	}
	v, ok := c.unhealthyDefaults.Load(key)
	if !ok {
		return false
	}
	until, ok := v.(time.Time)
	if !ok {
		return false
	}
	if time.Now().After(until) {
		c.unhealthyDefaults.Delete(key)
		return false
	}
	return true
}

// modelIsUnhealthyRef is the model-pointer convenience form of modelIsUnhealthy.
func (c *Client) modelIsUnhealthyRef(model *opencode.SessionPromptParamsModel) bool {
	if model == nil {
		return false
	}
	return c.modelIsUnhealthy(model.ProviderID.Value, model.ModelID.Value)
}

// failedModelWasExplicit reports whether the model that just failed was picked
// on purpose — the session's /model choice, or a model an adapter pinned for
// this turn — rather than an automatically selected default. Only the former is
// worth telling the user about: a transparent swap of a default model is not
// something they asked for or can act on.
func (c *Client) failedModelWasExplicit(sessionID string, payload MessagePayload, failedModel *opencode.SessionPromptParamsModel) bool {
	if c == nil || failedModel == nil {
		return false
	}
	key := normalizeModelKey(failedModel.ProviderID.Value, failedModel.ModelID.Value)
	if key == "" {
		return false
	}
	if pid, mid, ok := parseProviderModelRef(payload.Model); ok {
		if normalizeModelKey(pid, mid) == key {
			return true
		}
	}
	if override, ok := c.getSessionModelOverride(sessionID); ok {
		if normalizeModelKey(override.ProviderID.Value, override.ModelID.Value) == key {
			return true
		}
	}
	return false
}

// invalidateStaleSessions 清除可能失效的 session 缓存
// 当 OpenCode Server 重启后调用，让下次消息时创建新 session
func (c *Client) invalidateStaleSessions(ctx context.Context) {
	var staleThreads []string

	c.sessions.Range(func(key, value interface{}) bool {
		threadID := key.(string)
		sessionID := value.(string)

		// 尝试验证 session 是否仍然有效
		checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := c.GetSession(checkCtx, sessionID)
		cancel()

		if err != nil {
			log.Printf("opencode: 🗑️ session %s for thread %s is stale (err: %v), removing",
				sessionID[:min(8, len(sessionID))], threadID, err)
			staleThreads = append(staleThreads, threadID)
		} else {
			log.Printf("opencode: ✅ session %s for thread %s is still valid",
				sessionID[:min(8, len(sessionID))], threadID)
		}

		return true
	})

	// 删除失效的映射
	for _, threadID := range staleThreads {
		c.sessions.Delete(threadID)
		log.Printf("opencode: removed stale session mapping for thread %s", threadID)
	}

	if len(staleThreads) > 0 {
		log.Printf("opencode: invalidated %d stale session mappings", len(staleThreads))
	}

	// Clear provider catalog cache so the next request fetches fresh provider/model
	// list from the (possibly restarted) opencode server immediately.
	c.providerCacheMu.Lock()
	c.providerCache = nil
	c.providerCacheAt = time.Time{}
	c.providerCacheMu.Unlock()
	log.Printf("opencode: provider catalog cache invalidated after reconnect")
}

func (c *Client) syncRegisteredSessionSnapshots(ctx context.Context) {
	var sessionIDs []string
	c.sessionHandlers.Range(func(key, value interface{}) bool {
		sessionID, _ := key.(string)
		if strings.TrimSpace(sessionID) != "" {
			sessionIDs = append(sessionIDs, sessionID)
		}
		return true
	})

	if len(sessionIDs) == 0 {
		return
	}

	for _, sessionID := range sessionIDs {
		syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := c.SyncSessionSnapshot(syncCtx, sessionID)
		cancel()
		if err != nil {
			log.Printf("opencode: snapshot sync failed after reconnect (session=%s): %v", sessionID[:min(8, len(sessionID))], err)
			continue
		}
		log.Printf("opencode: snapshot sync completed after reconnect (session=%s)", sessionID[:min(8, len(sessionID))])
	}
}

// RegisterEventHandler adds a new event handler dynamically.
func (c *Client) RegisterEventHandler(handler EventHandler) {
	c.eventListenerMu.Lock()
	defer c.eventListenerMu.Unlock()
	c.eventHandlers = append(c.eventHandlers, handler)
}

// RegisterSessionHandler registers an event handler tied to a specific session.
// This allows fast lookup and prevents unnecessary processing of unrelated events.
func (c *Client) RegisterSessionHandler(sessionID string, handler EventHandler) {
	c.registerSessionHandler(sessionID, handler)
}

func (c *Client) registerSessionHandler(sessionID string, handler EventHandler) uint64 {
	c.sessionHandlersMu.Lock()
	defer c.sessionHandlersMu.Unlock()
	if c.sessionHandlerTokens == nil {
		c.sessionHandlerTokens = make(map[string]uint64)
	}
	c.sessionHandlerSerial++
	c.sessionHandlerTokens[sessionID] = c.sessionHandlerSerial
	c.sessionHandlers.Store(sessionID, handler)
	return c.sessionHandlerSerial
}

// UnregisterSessionHandler removes an event handler for a specific session.
func (c *Client) UnregisterSessionHandler(sessionID string) {
	c.sessionHandlersMu.Lock()
	defer c.sessionHandlersMu.Unlock()
	delete(c.sessionHandlerTokens, sessionID)
	c.sessionHandlers.Delete(sessionID)
}

// HasActiveStreamingSessions reports whether any streaming session handler is
// currently registered. Use this to drain before a graceful restart.
func (c *Client) HasActiveStreamingSessions() bool {
	found := false
	c.sessionHandlers.Range(func(_, _ interface{}) bool {
		found = true
		return false // stop early
	})
	return found
}

var _ MessageSender = (*Client)(nil)

// SendMessageToSession pushes content to the channel user who owns a session.
//
// It is the delivery path for claimed sessions: a session adopted from the TUI
// has no adapter callback of its own, so its output has to be routed by looking
// up the claim record. Sessions created by SendMessage do not go through here —
// their adapter callback is invoked directly by the streaming handler.
//
// When no sender is installed (SetClaimedSessionSender was never called) or the
// session was never claimed, the content is only logged. That keeps the
// MessageSender contract satisfiable in tests and in gateway builds that do not
// wire the adapter registry.
func (c *Client) SendMessageToSession(ctx context.Context, sessionID, content string) error {
	if strings.TrimSpace(content) == "" {
		return nil
	}

	value, ok := c.claimedSessions.Load(sessionID)
	if !ok {
		log.Printf("opencode: SendMessageToSession: session %s is not claimed, dropping %d chars",
			sessionID[:min(8, len(sessionID))], len(content))
		return nil
	}
	// A suspended claim was paused by /switch: the user moved to another
	// session in the same chat, so this one must stay silent until they switch
	// back. The forwarder is normally detached already; this is the belt to that
	// braces, because a flush racing the suspend would otherwise still deliver.
	if _, suspended := c.suspendedClaims.Load(sessionID); suspended {
		log.Printf("opencode: SendMessageToSession: session %s is suspended, dropping %d chars",
			sessionID[:min(8, len(sessionID))], len(content))
		return nil
	}
	claimed, ok := value.(claimedSession)
	if !ok {
		return nil
	}

	sender := c.claimedSessionSender()
	if sender == nil {
		log.Printf("opencode: SendMessageToSession: no claimed-session sender installed, dropping %d chars for %s",
			len(content), sessionID[:min(8, len(sessionID))])
		return nil
	}

	if err := sender(ctx, sessionID, claimed.Channel, claimed.UserID, content); err != nil {
		return fmt.Errorf("opencode: send to claimed session %s: %w", sessionID[:min(8, len(sessionID))], err)
	}
	return nil
}

// extractReplyFromMessage extracts text content from a prompt response.
// OpenCode返回的message包含多个part，每个part可以是：
// - TextPart: 普通文本
// - 其他类型: 工具调用、思考过程等
func extractReplyFromMessage(msg *opencode.SessionPromptResponse) string {
	if msg == nil || len(msg.Parts) == 0 {
		log.Printf("opencode: WARNING - no response parts to extract")
		return "(正在处理中，请稍后查看 OpenCode 界面获取结果）"
	}

	var textParts []string

	for i, part := range msg.Parts {
		switch p := part.AsUnion().(type) {
		case opencode.TextPart:
			textParts = append(textParts, p.Text)
			log.Printf("opencode: extracted text part %d: %d chars", i, len(p.Text))
		default:
			// 其他类型的part，记录但不提取
			log.Printf("opencode: skipped non-text part %d (type: %T)", i, p)
		}
	}

	if len(textParts) == 0 {
		log.Printf("opencode: WARNING - no text parts found in %d parts", len(msg.Parts))
		return "(响应已收到但无文本内容，请查看 OpenCode 界面 - message ID: " + msg.Info.ID + ")"
	}

	fullReply := strings.Join(textParts, "\n")
	log.Printf("opencode: extracted reply: %d chars from %d text parts", len(fullReply), len(textParts))
	return fullReply
}

// getThreadLock gets or creates a lock for a specific thread to prevent concurrent operations.
func (c *Client) getThreadLock(threadID string) *sync.Mutex {
	if threadID == "" {
		return &sync.Mutex{} // Return a new mutex for single-use
	}

	lock, _ := c.sessionLocks.LoadOrStore(threadID, &sync.Mutex{})
	return lock.(*sync.Mutex)
}

// SummarizeSession 总结一个session的对话内容。
// 注意：此方法仅供 /summary 命令和 token overflow 错误恢复使用。
// 正常流程中，压缩由 opencode server 在 prompt loop 中自动处理（compaction.isOverflow），
// gateway 通过 session.compacted SSE 事件感知并重置 tokenCount。
// 调用此方法会同步阻塞（server 端 promptSvc.loop 等待 LLM 完成），调用方应设置合理超时。
func (c *Client) SummarizeSession(ctx context.Context, sessionID string) error {
	if !c.Ready() {
		return fmt.Errorf("opencode: client not configured")
	}

	log.Printf("opencode: summarizing session %s", sessionID)

	// 解析当前session使用的 providerID / modelID（session override 优先，次选默认模型）
	var summarizeProviderID, summarizeModelID string
	if override, ok := c.getSessionModelOverride(sessionID); ok {
		summarizeProviderID = strings.TrimSpace(override.ProviderID.Value)
		summarizeModelID = strings.TrimSpace(override.ModelID.Value)
	}
	if summarizeProviderID == "" || summarizeModelID == "" {
		_, _, defaultModel, _ := c.loadProviderCatalog(ctx, false)
		if defaultModel != nil {
			summarizeProviderID = strings.TrimSpace(defaultModel.ProviderID.Value)
			summarizeModelID = strings.TrimSpace(defaultModel.ModelID.Value)
		}
	}
	if summarizeProviderID == "" || summarizeModelID == "" {
		return fmt.Errorf("opencode: summarize session: no model configured for session %s", sessionID)
	}

	// 调用OpenCode的summarize API
	_, err := c.sdk.Session.Summarize(ctx, sessionID, opencode.SessionSummarizeParams{
		ProviderID: opencode.F(summarizeProviderID),
		ModelID:    opencode.F(summarizeModelID),
	})
	if err != nil {
		return fmt.Errorf("opencode: summarize session: %w", err)
	}

	// 无论能否提取文本，标记该 session 已完成压缩以防止重复调用
	c.sessionSummary.Store(sessionID, "compacted")

	// 提取总结内容。压缩摘要不在 session 对象上——Session.Summary 只有 Diffs，
	// 正文挂在触发压缩的那条 user message 的 Summary.Body 里。
	summary := ""
	if messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{}); err == nil && messages != nil {
		summary = extractSummaryFromSession(*messages)
	} else if err != nil {
		log.Printf("opencode: summarize: fetch messages failed for session %s: %v", sessionID[:min(8, len(sessionID))], err)
	}
	if summary != "" {
		c.sessionSummary.Store(sessionID, summary)
		log.Printf("opencode: session %s summarized successfully", sessionID)
	} else {
		log.Printf("opencode: session %s compacted (no extractable text)", sessionID[:min(8, len(sessionID))])
	}

	return nil
}

// extractSummaryFromSession 从 session 的消息里提取压缩摘要正文。
//
// 旧实现接收 *opencode.Session 并直接 return ""，所以每次调用都打印
// "no extractable text"，即使上游确实产出了摘要。session 对象上只有
// SessionSummary.Diffs，没有正文；正文在触发压缩的那条 user message 上。
// 从后往前找，因为一次会话可能被压缩多次，最后一条才是当前有效的摘要。
func extractSummaryFromSession(messages []opencode.SessionMessagesResponse) string {
	for i := len(messages) - 1; i >= 0; i-- {
		user, ok := messages[i].Info.AsUnion().(opencode.UserMessage)
		if !ok {
			continue
		}
		if body := strings.TrimSpace(user.Summary.Body); body != "" {
			return body
		}
	}
	return ""
}

// ClearSessionSummary 清除会话的已总结标记，允许再次调用 SummarizeSession。
// 当会话再次发生上下文溢出时（用户选择"再次压缩"）需要调用此方法。
func (c *Client) ClearSessionSummary(sessionID string) {
	c.sessionSummary.Delete(sessionID)
}

// ResetSessionTokenCount 重置会话的 token 计数，使网关重新积累真实 token 使用量。
func (c *Client) ResetSessionTokenCount(sessionID string) {
	c.tokenCount.Store(sessionID, 0)
}

// truncateString 截断字符串到指定长度
func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	// 处理UTF-8字符
	runes := []rune(s)
	if len(runes) <= maxLen {
		return s
	}
	return string(runes[:maxLen]) + "..."
}

// GetMessageCount 获取指定session的消息数量
func (c *Client) GetMessageCount(sessionID string) int {
	count, ok := c.messageCount.Load(sessionID)
	if !ok {
		return 0
	}
	return count.(int)
}

// ResetSession 重置thread的session映射，强制创建新session
func (c *Client) ResetSession(threadID string) {
	if threadID != "" {
		c.sessions.Delete(threadID)
		log.Printf("opencode: reset session mapping for thread %s", threadID)
	}
}

// InvalidateSessionCache removes all cached state for a broken session so
// the next message for its thread creates a fresh session. This is required
// after a session.error: the session still EXISTS on the server (so the
// stale check passes), but its history contains a failed request that
// opencode replays on every subsequent turn — reusing it makes every later
// message fail with the same error. Clears:
//   - c.sessions entries whose value == sessionID (threadID → sessionID)
//   - per-session counters and caches (message/tool/token counts, model
//     override/config, summary)
func (c *Client) InvalidateSessionCache(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}

	// 删除所有指向该 session 的 thread 映射
	c.sessions.Range(func(key, value interface{}) bool {
		if sid, ok := value.(string); ok && sid == sessionID {
			if threadID, ok := key.(string); ok {
				c.sessions.Delete(threadID)
				log.Printf("opencode: invalidated session mapping thread %s -> %s (session.error)",
					threadID, sessionID[:min(8, len(sessionID))])
			}
		}
		return true
	})

	// 清除该 session 的计数与缓存，避免新 session 继承旧状态
	c.messageCount.Delete(sessionID)
	c.toolCallCount.Delete(sessionID)
	c.tokenCount.Delete(sessionID)
	c.modelOverride.Delete(sessionID)
	c.modelConfig.Delete(sessionID)
	c.sessionSummary.Delete(sessionID)
	log.Printf("opencode: invalidated session cache for %s (session.error)", sessionID[:min(8, len(sessionID))])
}

// GetSessionForThread retrieves the session ID associated with a thread.
func (c *Client) GetSessionForThread(threadID string) (string, bool) {
	val, ok := c.sessions.Load(threadID)
	if !ok {
		return "", false
	}
	return val.(string), true
}

// SessionStatusInfo is a point-in-time snapshot of a thread's opencode session,
// used by the /status command to explain why a turn might appear stuck.
type SessionStatusInfo struct {
	SessionID    string
	HasSession   bool
	Running      bool // session is currently processing a turn
	MessageCount int  // messages exchanged in this session
	TokenCount   int  // estimated/last-reported context tokens
	HandoffPend  bool // an async handoff save is in flight for this thread

	// Live turn state (only meaningful while Running). Populated from the
	// active StreamingSessionHandler when present.
	HasLiveHandler bool
	ContentSent    bool
	ActiveTools    int
	LastEventType  string
	LastEventAt    time.Time
	RetryAttempt   int
	RetryMessage   string
	RetryMax       int
	// ToolStuck is set when the session has active tools running but no new
	// events have arrived for an extended period (>= 5 minutes), indicating
	// a subagent or tool call may be hung on the opencode server side.
	ToolStuck bool

	// ServerStatus is the real status from the opencode server's
	// /session/status endpoint. This reflects the server-side truth, which
	// may differ from the local Running flag when a context deadline fires
	// without aborting the server session (zombie busy session).
	ServerStatus string // "busy", "idle", or "" if query failed

	// ChildSessions holds diagnostic snapshots of subagent sessions spawned
	// by task tool calls within this session. Populated by
	// GetChildSessionDiagnostics during GetSessionDiagnostics.
	ChildSessions []ChildSessionStatusInfo

	// ZombieSession is set when the server reports busy but the gateway has
	// no live handler for this session — indicating a zombie busy session
	// that will never self-resolve without an explicit abort.
	ZombieSession bool
}

// GetSessionDiagnostics assembles a status snapshot for a session. threadID may
// be empty; when provided it is used to report a pending handoff. It is safe to
// call at any time and never touches the SSE hot path.
func (c *Client) GetSessionDiagnostics(sessionID, threadID string) SessionStatusInfo {
	info := SessionStatusInfo{RetryMax: maxRetryAttempts}
	if sessionID == "" {
		return info
	}
	info.HasSession = true
	info.SessionID = sessionID
	info.Running = c.IsSessionRunning(sessionID)
	info.MessageCount = c.GetMessageCount(sessionID)
	info.TokenCount = c.GetTokenCount(sessionID)
	if threadID != "" {
		if _, pending := c.pendingHandoffs.Load(threadID); pending {
			info.HandoffPend = true
		}
	}
	if v, ok := c.activeHandlers.Load(sessionID); ok {
		if h, ok2 := v.(*StreamingSessionHandler); ok2 && h != nil {
			info.HasLiveHandler = true
			info.Running = true
			info.ContentSent = h.HasSentContent()
			info.ActiveTools = h.ActiveToolCount()
			info.LastEventAt, info.LastEventType = h.GetLastEventInfo()
			rs := h.GetRetryState()
			info.RetryAttempt = rs.Attempt
			info.RetryMessage = rs.Message
			// Detect stuck tools: active tools running but no events for >= 5 min.
			if info.ActiveTools > 0 && !info.LastEventAt.IsZero() && time.Since(info.LastEventAt) >= 5*time.Minute {
				info.ToolStuck = true
			}
		}
	}

	// Query the opencode server for the real session status. This catches
	// zombie busy sessions where the gateway's local runningSessions map was
	// cleared (e.g. by a context deadline) but the server session is still busy.
	// A zero-value Client is valid in focused unit tests, where no SDK exists.
	if c.sdk != nil {
		serverCtx, serverCancel := context.WithTimeout(context.Background(), 3*time.Second)
		statuses, statusErr := c.GetSessionStatus(serverCtx)
		serverCancel()
		if statusErr == nil {
			if entry, ok := statuses[sessionID]; ok {
				info.ServerStatus = entry.Type
				// The server is authoritative. Local tracking is useful for
				// diagnostics, but can be cleared by the gateway's timeout while
				// opencode still executes the session.
				info.Running = entry.Type == "busy"
				// Zombie: server says busy but gateway has no live handler
				if entry.Type == "busy" && !info.HasLiveHandler {
					info.ZombieSession = true
				}
			}
		}
	}

	// Collect child session diagnostics (subagent tasks spawned by task tools).
	info.ChildSessions = c.GetChildSessionDiagnostics(sessionID)

	// Notify adapters once for each newly detected stuck child/main session.
	for _, cs := range info.ChildSessions {
		if cs.Stuck {
			c.notifyStuckSession(sessionID, cs.SessionID, cs.StuckReason)
		}
	}
	if info.ZombieSession {
		c.notifyStuckSession(sessionID, "", "服务器端session处于busy状态但gateway无活跃handler（僵尸会话）")
	}

	return info
}

// notifyStuckSession sends one notification per parent/child pair for the
// lifetime of the Client. Repeated /status commands must not repeatedly push
// the same warning to the user.
func (c *Client) notifyStuckSession(parentSessionID, childSessionID, reason string) {
	alertKey := parentSessionID + "|" + childSessionID
	if _, loaded := c.stuckAlerts.LoadOrStore(alertKey, struct{}{}); loaded {
		return
	}
	c.stuckSessionHooksMu.RLock()
	hooks := append([]StuckSessionHook(nil), c.stuckSessionHooks...)
	c.stuckSessionHooksMu.RUnlock()
	for _, hook := range hooks {
		go hook(parentSessionID, childSessionID, reason)
	}
}

// FormatSessionStatus renders a SessionStatusInfo into a human-readable,
// multi-line summary suitable for sending back to a chat user. It highlights
// the "stuck retrying" condition so users understand why a turn produced no
// reply.
func (info SessionStatusInfo) FormatSessionStatus() string {
	if !info.HasSession {
		return ""
	}
	var b strings.Builder
	state := "空闲"
	if info.Running {
		state = "处理中"
	}
	b.WriteString(fmt.Sprintf("处理状态: %s\n", state))

	// Server-side status (the real truth from opencode server)
	if info.ServerStatus != "" {
		serverLabel := info.ServerStatus
		if info.ServerStatus == "busy" {
			serverLabel = "忙"
			if info.ZombieSession {
				serverLabel = "忙（⚠️僵尸会话）"
			}
		} else if info.ServerStatus == "idle" {
			serverLabel = "空闲"
		}
		b.WriteString(fmt.Sprintf("服务器状态: %s\n", serverLabel))
	}

	if info.HasLiveHandler {
		if info.RetryAttempt > 0 {
			b.WriteString(fmt.Sprintf("⚠️ 上游重试: 第 %d 次（上限 %d）\n", info.RetryAttempt, info.RetryMax))
			if info.RetryMessage != "" {
				msg := info.RetryMessage
				if len(msg) > 160 {
					msg = msg[:160] + "…"
				}
				b.WriteString(fmt.Sprintf("   原因: %s\n", msg))
			}
		}
		if info.ActiveTools > 0 {
			b.WriteString(fmt.Sprintf("活跃工具: %d\n", info.ActiveTools))
			if info.ToolStuck {
				b.WriteString("⚠️ 工具可能已卡住（长时间无事件）\n")
			}
		}
		b.WriteString(fmt.Sprintf("已产出内容: %t\n", info.ContentSent))
		if !info.LastEventAt.IsZero() {
			b.WriteString(fmt.Sprintf("最近事件: %s（%s 前）\n",
				info.LastEventType, time.Since(info.LastEventAt).Truncate(time.Second)))
		}
	}
	if info.HandoffPend {
		b.WriteString("会话切换: 进行中\n")
	}

	// Child session (subagent task) status summary
	if len(info.ChildSessions) > 0 {
		completed := 0
		running := 0
		errored := 0
		stuck := 0
		for _, cs := range info.ChildSessions {
			switch {
			case cs.Stuck:
				stuck++
			case cs.ServerStatus == "busy":
				running++
			default:
				completed++
			}
		}
		b.WriteString(fmt.Sprintf("\n— 子任务 (%d/%d 完成) —\n", completed, len(info.ChildSessions)))
		for _, cs := range info.ChildSessions {
			sid := cs.SessionID
			if len(sid) > 8 {
				sid = sid[:8]
			}
			desc := cs.Description
			if desc == "" {
				desc = "未命名任务"
			}
			if len([]rune(desc)) > 40 {
				desc = string([]rune(desc)[:40]) + "…"
			}
			typeLabel := cs.SubagentType
			if typeLabel == "" {
				typeLabel = "task"
			}
			switch {
			case cs.Stuck:
				elapsed := time.Since(cs.StartedAt).Truncate(time.Minute)
				b.WriteString(fmt.Sprintf("  ⏳ %s (%s) — 执行中(%s) ⚠️ 可能卡住\n", desc, typeLabel, elapsed))
				if cs.StuckReason != "" {
					b.WriteString(fmt.Sprintf("     原因: %s\n", cs.StuckReason))
				}
			case cs.ServerStatus == "busy":
				elapsed := time.Since(cs.StartedAt).Truncate(time.Second)
				b.WriteString(fmt.Sprintf("  ⏳ %s (%s) — 执行中(%s)\n", desc, typeLabel, elapsed))
			default:
				b.WriteString(fmt.Sprintf("  ✅ %s (%s) — 已完成\n", desc, typeLabel))
			}
		}
		_ = errored // errored tasks are reported via completed status in server
		_ = stuck
	}

	return strings.TrimRight(b.String(), "\n")
}

// Directory returns current working directory configured for session actions.
func (c *Client) Directory() string {
	return c.directory
}

// sessionDirectory returns the working directory for a specific session.
// It fetches the session's own Directory field from opencode (which reflects where
// the session was created / the user's actual project dir). Falls back to
// c.directory when the session cannot be fetched (network error, unknown ID, etc.).
func (c *Client) sessionDirectory(sessionID string) string {
	if sessionID == "" {
		return c.directory
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session, err := c.sdk.Session.Get(ctx, sessionID, opencode.SessionGetParams{})
	if err != nil || session == nil {
		return c.directory
	}
	if d := strings.TrimSpace(session.Directory); d != "" && d != "." {
		return d
	}
	return c.directory
}

func (c *Client) IsThinkingEnabled() bool {
	c.modeMu.RLock()
	defer c.modeMu.RUnlock()
	return c.showThinking
}

func (c *Client) SetThinkingEnabled(enabled bool) {
	c.modeMu.Lock()
	c.showThinking = enabled
	c.modeMu.Unlock()
}

func (c *Client) IsFinalOnlyEnabled() bool {
	c.modeMu.RLock()
	defer c.modeMu.RUnlock()
	return c.finalOnly
}

func (c *Client) SetFinalOnlyEnabled(enabled bool) {
	c.modeMu.Lock()
	c.finalOnly = enabled
	c.modeMu.Unlock()
}

func (c *Client) IsStepEnabled() bool {
	c.modeMu.RLock()
	defer c.modeMu.RUnlock()
	return c.showSteps
}

func (c *Client) SetStepEnabled(enabled bool) {
	c.modeMu.Lock()
	c.showSteps = enabled
	c.modeMu.Unlock()
}

func (c *Client) IsDevCoreEnabled() bool {
	c.modeMu.RLock()
	defer c.modeMu.RUnlock()
	return c.devCoreEnabled
}

func (c *Client) SetDevCoreEnabled(enabled bool) {
	c.modeMu.Lock()
	c.devCoreEnabled = enabled
	c.modeMu.Unlock()
}

func (c *Client) GetDevCorePrompt() string {
	c.modeMu.RLock()
	defer c.modeMu.RUnlock()
	return c.devCorePrompt
}

func (c *Client) SetDevCorePrompt(prompt string) {
	c.modeMu.Lock()
	c.devCorePrompt = strings.TrimSpace(prompt)
	c.modeMu.Unlock()
}

func (c *Client) ResetDevCorePrompt() {
	c.modeMu.Lock()
	c.devCorePrompt = ""
	c.modeMu.Unlock()
}

// GetSessionInfo retrieves detailed information about a session.
type SessionInfo struct {
	SessionID     string
	Title         string
	Directory     string
	MessageCount  int
	TokenCount    int
	ContextUsage  float64
	ContextLength int
	Created       string // Use string since SDK doesn't have CreatedAt
}

// SessionSnapshot is a best-effort state snapshot for a session.
type SessionSnapshot struct {
	Session  *opencode.Session                  `json:"session,omitempty"`
	Messages []opencode.SessionMessagesResponse `json:"messages,omitempty"`
	Todos    []TodoItem                         `json:"todos,omitempty"`
	Diff     []FileDiff                         `json:"diff,omitempty"`
	SyncedAt time.Time                          `json:"synced_at"`
}

func (c *Client) GetSessionInfo(ctx context.Context, sessionID string) (*SessionInfo, error) {
	session, err := c.GetSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}

	// time.created is an epoch millisecond value, not a second value: passing it
	// to time.Unix would render every session as 1970.
	createdTime := time.UnixMilli(int64(session.Time.Created)).Format("2006-01-02 15:04:05")

	info := &SessionInfo{
		SessionID:    sessionID,
		Title:        session.Title,
		Directory:    session.Directory,
		MessageCount: c.GetMessageCount(sessionID),
		TokenCount:   c.GetTokenCount(sessionID),
		Created:      createdTime,
	}

	// Get context length
	info.ContextLength = c.getMaxContextLength(sessionID)
	if info.ContextLength > 0 && info.TokenCount > 0 {
		info.ContextUsage = float64(info.TokenCount) / float64(info.ContextLength)
	}

	return info, nil
}

// SyncSessionSnapshot performs a best-effort session state sync used after reconnect
// or when rehydrating adapter-side state.
func (c *Client) SyncSessionSnapshot(ctx context.Context, sessionID string) (*SessionSnapshot, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("opencode: sync session snapshot: empty session id")
	}

	session, err := c.GetSession(ctx, sessionID)
	if err != nil {
		return nil, fmt.Errorf("opencode: sync session snapshot get session: %w", err)
	}

	messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{})
	if err != nil {
		return nil, fmt.Errorf("opencode: sync session snapshot messages: %w", err)
	}

	todos, todoErr := c.fetchSessionTodos(ctx, sessionID)
	if todoErr != nil {
		log.Printf("opencode: sync session snapshot todo fetch failed for %s: %v", sessionID[:min(8, len(sessionID))], todoErr)
	}

	diff, diffErr := c.fetchSessionDiff(ctx, sessionID)
	if diffErr != nil {
		log.Printf("opencode: sync session snapshot diff fetch failed for %s: %v", sessionID[:min(8, len(sessionID))], diffErr)
	}

	snapshot := &SessionSnapshot{
		Session:  session,
		Todos:    todos,
		Diff:     diff,
		SyncedAt: time.Now(),
	}
	c.todoCache.Store(sessionID, append([]TodoItem(nil), todos...))
	c.diffCache.Store(sessionID, append([]FileDiff(nil), diff...))
	if messages != nil {
		snapshot.Messages = append(snapshot.Messages, (*messages)...)
	}

	return snapshot, nil
}

// FindLatestSessionForUser 在 opencode server 上搜索属于指定 channel+user 的最新 session。
// 用于 gateway 重启后本地 userSessions 映射丢失时的恢复。
// 标题格式为 "[channel:userID] threadID"，与 SendMessage/SendMessageStreaming 建 session 时一致。
func (c *Client) FindLatestSessionForUser(ctx context.Context, channel, userID string) (string, bool) {
	if channel == "" || userID == "" {
		return "", false
	}
	prefix := fmt.Sprintf("[%s:%s]", channel, userID)

	sessions, err := c.listSessions(ctx, prefix)
	if err != nil {
		log.Printf("opencode: FindLatestSessionForUser: list sessions failed: %v", err)
		return "", false
	}

	// 找到最新（Updated 最大）的匹配 session
	var bestID string
	var bestUpdated float64
	for _, s := range sessions {
		if !strings.HasPrefix(strings.TrimSpace(s.Title), prefix) {
			continue
		}
		if c.isCronSession(s.ID, s.Title) {
			continue
		}
		if s.Time.Updated > bestUpdated {
			bestUpdated = s.Time.Updated
			bestID = s.ID
		}
	}
	if bestID == "" {
		return "", false
	}
	log.Printf("opencode: FindLatestSessionForUser: recovered session %s for %s/%s", bestID[:min(8, len(bestID))], channel, userID)
	return bestID, true
}

// ForkSession creates a new session using current session title as base.
func (c *Client) ForkSession(ctx context.Context, sessionID string) (string, error) {
	session, err := c.GetSession(ctx, sessionID)
	if err != nil {
		return "", err
	}
	title := strings.TrimSpace(session.Title)
	if title == "" {
		title = "fork"
	}
	newSession, err := c.sdk.Session.New(ctx, opencode.SessionNewParams{Title: opencode.F(title + " (fork)")})
	if err != nil {
		return "", err
	}
	return newSession.ID, nil
}

func (c *Client) GetTodosForSession(sessionID string) []TodoItem {
	if v, ok := c.todoCache.Load(sessionID); ok {
		items := v.([]TodoItem)
		return append([]TodoItem(nil), items...)
	}
	return nil
}

func (c *Client) GetDiffForSession(sessionID string) []FileDiff {
	if v, ok := c.diffCache.Load(sessionID); ok {
		items := v.([]FileDiff)
		return append([]FileDiff(nil), items...)
	}
	return nil
}

func (c *Client) fetchSessionTodos(ctx context.Context, sessionID string) ([]TodoItem, error) {
	var todos []TodoItem
	if err := c.fetchSessionJSON(ctx, sessionID, "todo", &todos); err != nil {
		return nil, err
	}
	return todos, nil
}

func (c *Client) fetchSessionDiff(ctx context.Context, sessionID string) ([]FileDiff, error) {
	var diff []FileDiff
	if err := c.fetchSessionJSON(ctx, sessionID, "diff", &diff); err != nil {
		return nil, err
	}
	return diff, nil
}

func (c *Client) fetchSessionJSON(ctx context.Context, sessionID, suffix string, out interface{}) error {
	if c.endpoint == "" {
		return fmt.Errorf("opencode: fetch session %s unavailable: missing endpoint", suffix)
	}

	endpoint, err := url.JoinPath(c.endpoint, "session", sessionID, suffix)
	if err != nil {
		endpoint = fmt.Sprintf("%s/session/%s/%s", strings.TrimRight(c.endpoint, "/"), sessionID, suffix)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	c.applyAuthHeaders(req.Header)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}

	if err := json.Unmarshal(body, out); err == nil {
		return nil
	}

	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return err
	}
	if len(envelope.Data) == 0 {
		return nil
	}
	return json.Unmarshal(envelope.Data, out)
}

// SendMessageStreaming sends a message and calls the callback for each chunk of the response.
// 真正的流式实现：注册StreamingSessionHandler监听实时事件
func (c *Client) SendMessageStreaming(ctx context.Context, payload MessagePayload, callback StreamCallback) (Response, error) {
	return c.SendMessageStreamingWithEvents(ctx, payload, callback, nil)
}

// SendMessageStreamingWithEvents sends a streaming message with both legacy chunk callback
// and structured event callback.
func (c *Client) SendMessageStreamingWithEvents(ctx context.Context, payload MessagePayload, callback StreamCallback, eventCallback StreamEventCallback) (Response, error) {
	if err := c.enterCaptureProducer(); err != nil {
		return Response{}, err
	}
	defer c.leaveCaptureProducer()
	if payload.ForegroundOnly {
		return c.sendMessageForeground(ctx, payload, callback, eventCallback)
	}
	// Intercept synthetic slash commands before anything else.
	if resp, handled := c.dispatchInterceptors(payload); handled {
		if callback != nil {
			_ = callback(resp.Reply)
		}
		return resp, nil
	}
	if callback == nil {
		if eventCallback == nil {
			// 如果没有回调，直接使用普通模式
			return c.SendMessage(ctx, payload)
		}
		callback = func(string) error { return nil }
	}
	if payload.ResultOnly {
		deliver := callback
		callback = func(chunk string) error {
			if resultOnlySuppressed(chunk) {
				return nil
			}
			return deliver(chunk)
		}
	}

	// Handoff 注入必须在 session 解析之前执行：若存在未消费的 handoff，
	// 需要强制当前 thread 重建 session，并把摘要+上次未回复的消息拼到首条 prompt。
	// SendMessage 内部也会调用一次，但那时 streaming 侧已把 handler 注册在旧 session 上，
	// 导致事件对不上，因此这里必须抢先处理。
	if strings.TrimSpace(payload.Content) == "" {
		return Response{}, ErrEmptyPayload
	}
	if err := c.checkExplicitSessionOwnership(payload); err != nil {
		return Response{}, err
	}
	if err := c.beginCapture(ctx, &payload); err != nil {
		return Response{}, err
	}
	c.maybeInjectHandoff(&payload)
	c.maybeInjectKnowledge(&payload)

	sessionCtx, sessionCancel := context.WithTimeout(ctx, 30*time.Second)
	sessionID, err := c.ResolveOrCreateSession(sessionCtx, payload)
	sessionCancel()
	if err != nil {
		return Response{SessionID: sessionID}, err
	}
	// Keep the handler and the actual prompt on the same resolved session.
	payload.SessionID = sessionID
	payload.resolvedSessionID = sessionID

	// Apply a pending model override carried across a fallback handoff. When
	// attemptFallbackRetry preserved the user's /model choice (because the
	// failed model differed from it), the override is stored under the thread
	// and must be re-bound to the fresh session so the user's model survives.
	// The retry turn itself still uses payload.Model (the fallback model),
	// which takes priority in SendMessage; this only affects subsequent turns.
	if payload.ThreadID != "" {
		if v, ok := c.pendingOverride.Load(payload.ThreadID); ok {
			if ov, ok2 := v.(opencode.SessionPromptParamsModel); ok2 {
				c.modelOverride.Store(sessionID, ov)
				c.pendingOverride.Delete(payload.ThreadID)
				log.Printf("opencode: re-applied preserved session override %s/%s to new session %s",
					ov.ProviderID.Value, ov.ModelID.Value, sessionID[:min(8, len(sessionID))])
			}
		}
	}

	// 2. 立即通过callback通知sessionID（供adapter建立user映射）
	log.Printf("opencode: notifying sessionID %s via callback", sessionID)
	if err := callback(sessionID); err != nil {
		log.Printf("opencode: failed to notify sessionID via callback: %v", err)
	} else {
		log.Printf("opencode: sessionID notification sent successfully")
	}
	if eventCallback != nil {
		if err := eventCallback(StreamEvent{Kind: StreamEventSessionReady, SessionID: sessionID, Content: sessionID, RawType: "session"}); err != nil {
			log.Printf("opencode: stream event callback error (session_ready): %v", err)
		}
	}
	if eventCallback != nil {
		if err := eventCallback(StreamEvent{Kind: StreamEventSessionReady, SessionID: sessionID, Content: sessionID, RawType: "session"}); err != nil {
			log.Printf("opencode: stream event callback error (session_ready): %v", err)
		}
	}

	// 3. 创建StreamingSessionHandler并注册
	// Pre-resolve the model that will be used for this turn so the
	// session.error handler can attribute provider-level failures to the
	// correct provider/model and trigger a circuit-breaker fallback retry.
	// SendMessage re-resolves this internally; the two resolutions are
	// consistent because they read the same session override / catalog.
	var modelForHandler *opencode.SessionPromptParamsModel
	if pid, mid, ok := parseProviderModelRef(payload.Model); ok {
		modelForHandler = modelFromRef(pid, mid)
	} else if override, ok := c.getSessionModelOverride(sessionID); ok {
		ov := override
		modelForHandler = &ov
	} else if c.defaultModelHint != nil {
		// Fall back to the default model hint; selectModelOverride may
		// still pick something different for multimodal payloads, but
		// for the common text-only case this is accurate.
		dm := *c.defaultModelHint
		modelForHandler = &dm
	}
	retryReady := make(chan struct{})
	payload.fallbackReady = retryReady
	handler := NewStreamingSessionHandlerWithModel(sessionID, callback, eventCallback, func() {
		c.runningSessions.Delete(sessionID)
		c.probeSnapshots.Delete(sessionID)
		c.activeHandlers.Delete(sessionID)
		c.UnregisterSessionHandler(sessionID)
		// A claimed session (adopted from the TUI) keeps a long-lived forwarding
		// handler. This per-turn handler has just replaced it and then removed
		// itself, so without restoring the claimed one the mirror would die
		// permanently after the user's first reply from the chat: every later
		// TUI turn would be dropped with "no session handler found".
		c.restoreClaimedHandler(sessionID)
		// Keep child-session tracking after local completion. A context deadline
		// can clear this handler while the opencode server still reports the
		// parent/child session as busy; /status must retain that relationship to
		// diagnose the resulting zombie session.
	}, c, c, true, false, modelForHandler, payload)
	defer func() {
		if handler.FallbackRetryDispatched() {
			<-handler.cleanupDone
		}
		handler.mu.Lock()
		failed := handler.failedTurn
		handler.mu.Unlock()
		if failed {
			c.requestCache.Delete(generateRequestHash(payload))
		}
		close(retryReady)
	}()
	c.RegisterSessionHandler(sessionID, handler.HandleEvent)
	c.activeHandlers.Store(sessionID, handler)
	log.Printf("opencode: registered streaming handler for session %s", sessionID[:8])

	// 4. 使用goroutine异步发送消息
	responseChan := make(chan Response, 1)
	errorChan := make(chan error, 1)
	log.Printf("opencode: TRACE STREAM_WRAPPER dispatch SendMessage session=%s thread=%s channel=%s",
		sessionID,
		payload.ThreadID,
		payload.Channel,
	)

	go func() {
		log.Printf("opencode: TRACE STREAM_WRAPPER goroutine invoking SendMessage session=%s thread=%s channel=%s",
			sessionID,
			payload.ThreadID,
			payload.Channel,
		)
		response, err := c.SendMessage(ctx, payload)
		if err != nil {
			errorChan <- err
			return
		}
		responseChan <- response
	}()

	// 4. 定时检查完成状态（不再发送进度消息）
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	isAsyncMode := false
	var asyncResponse Response
	idleCheckCount := 0             // 空闲检测计数器
	var lastBusyProbeAt time.Time   // 最后一次 busy 探测时间（避免频繁探测）
	var busyProbeExtendAt time.Time // 若探测确认 busy，记录延长的起点
	consecutiveNotBusy := 0         // 连续探测到 not-busy 的次数（满 2 次才宣告超时）
	thinkingNoticeSent := false     // 是否已经向用户推送过一次"仍在处理中"提示
	// Stuck-tool detection: when active tools are running but no events arrive
	// for an extended period, the session is likely blocked by a hung subagent.
	// We track the first detection time and cap extends to avoid infinite wait.
	var toolStuckSince time.Time  // 首次检测到工具可能卡住的时间
	var toolStuckExtendCount int  // 卡住后继续延长的次数（上限后强制收尾）
	const maxToolStuckExtends = 6 // 最多延长 6 次（~3 分钟）后强制收尾

	for {
		select {
		case <-ctx.Done():
			if payload.ResultOnly {
				// The SSE handler still owns delivery. An unfinished assistant
				// message may turn out to be a preamble to a tool call.
				return Response{SessionID: sessionID, Trace: sessionID, Deferred: true}, nil
			}
			log.Printf("opencode: ⚠️ context deadline for session %s, flushing accumulated content (no abort)", sessionID[:8])

			// ★ 不 abort session、也不注销 handler：opencode 服务端会继续在后台
			// 运行该任务，其后续产生的 todo.updated / message.part.delta /
			// session.idle 仍需由本 handler 接收并送达，否则长任务超时后会出现
			// "进度停更 + 最终结果不自动送达"。这里只做两件事：
			//   1) 停掉等待提示定时器，避免超时后仍弹 "处理中" 提示；
			//   2) flush 当前已积累的内容。
			// 不调用 fireOnComplete()：保留 handler 注册，等后台任务的
			// session.idle 到达后由 notifyCompletion 正常收尾并清理。
			if handler != nil {
				handler.mu.Lock()
				handler.stopWaitingTimer()
				handler.mu.Unlock()

				// 发送 FlushSignal，确保 adapter 把当前积累的内容发出去
				if callback != nil {
					_ = callback(FlushSignal)
				}
			}

			// 返回已积累的内容（而非错误），保证最终结果送达
			content := ""
			if handler != nil {
				content = handler.GetLastContent()
			}

			if strings.TrimSpace(content) != "" {
				log.Printf("opencode: 📤 returning accumulated content (%d chars) on context deadline for session %s", len(content), sessionID[:8])
				c.recordMemAsync(payload, content)
				return Response{Reply: content, Trace: sessionID}, nil
			}

			// 没有积累的内容，尝试从 API 获取最新回复
			fallbackCtx, fallbackCancel := context.WithTimeout(context.Background(), 8*time.Second)
			reply, messageID, fresh, fetchErr := c.fetchFreshAssistantReply(fallbackCtx, sessionID)
			fallbackCancel()
			if fetchErr == nil && fresh && strings.TrimSpace(reply) != "" {
				log.Printf("opencode: 📤 fetched fresh reply (%d chars) on context deadline for session %s", len(reply), sessionID[:8])
				if callback != nil {
					_ = callback(reply)
				}
				c.recordMemAsync(payload, reply)
				return Response{Reply: reply, MessageID: messageID, Trace: sessionID}, nil
			}

			// 仍无内容，返回通知（不返回 error，避免 adapter 只发错误信息）
			notice := "⏳ 任务仍在执行中，无需操作，请稍后发送消息查看结果。会话上下文已保留。"
			log.Printf("opencode: ⚠️ no content accumulated on context deadline for session %s, sending notice", sessionID[:8])
			if callback != nil {
				_ = callback(notice)
			}
			return Response{Reply: notice, Trace: sessionID}, nil

		case err := <-errorChan:
			if handler.FallbackRetryDispatched() {
				return Response{SessionID: sessionID, Trace: sessionID, Deferred: true}, nil
			}
			return Response{}, err

		case response := <-responseChan:
			// 如果是Async模式（reply为空），标记并继续等待SSE事件
			if response.Reply == "" {
				// ★ 关键修复：进入 async 模式后必须设置 isAsyncMode=true，
				// 否则下方 ticker 的所有完成/超时检查（均以 isAsyncMode 为前置
				// 条件）都不会触发，循环只能等到 20 分钟的 ctx 超时才退出。
				// 这会导致 adapter 的 dispatching 标志长时间不清除，后续消息
				// 全部进入排队队列（即使前面没有真正在执行的任务）。
				if !isAsyncMode {
					isAsyncMode = true
					log.Printf("opencode: entering async mode for session %s (empty reply, waiting for SSE events)", sessionID[:8])
				}
				asyncResponse = response
				handler.mu.Lock()
				failed := handler.failedTurn
				handler.mu.Unlock()
				if failed {
					continue
				}

				// 压缩操作（SummarizeSession）可能在此前执行过，其产生的
				// message.part.delta / step-finish / session.idle 事件会污染
				// handler 状态（contentSent=true, completed=true, lastContent
				// 含摘要文本）。若不重置，async ticker 会立即观察到
				// IsCompleted()=true 并返回，丢弃所有真实响应事件——包括
				// permission.asked，导致 opencode 服务端 session 死锁在
				// 等待权限回答的状态。
				if !payload.ResultOnly {
					handler.ResetForNewPrompt()
				}

				// 防御性重注册：server 自动压缩（compaction）产生的 session.idle
				// 可能在真实 prompt 发出前到达，触发 fireOnComplete → 注销 handler。
				// 此时真实 prompt 刚发出，需要确保 handler 仍然注册以接收事件。
				if _, ok := c.sessionHandlers.Load(sessionID); !ok {
					c.RegisterSessionHandler(sessionID, handler.HandleEvent)
					c.activeHandlers.Store(sessionID, handler)
					c.runningSessions.Store(sessionID, true)
					log.Printf("opencode: re-registered handler for session %s after server-side compaction (was deregistered by stale session.idle)", sessionID[:8])
				}

				continue
			}

			// 同步模式：检查是否通过streaming handler已经发送了内容
			sentContent := handler.GetLastContent()
			log.Printf("opencode: streaming completed, handler sent: %d chars, final response: %d chars",
				len(sentContent), len(response.Reply))

			if sentContent == "" || sentContent != response.Reply {
				if response.Reply != "" {
					log.Printf("opencode: sending final response via callback")
					if err := callback(response.Reply); err != nil {
						log.Printf("opencode: final callback error: %v", err)
					}
				}
			}
			c.recordMemAsync(payload, response.Reply)
			return response, nil

		case <-ticker.C:
			// 如果在async模式且handler已完成，返回结果
			if isAsyncMode && handler.IsCompleted() {
				log.Printf("opencode: ✅ async streaming completed via SSE for session %s (contentSent=%t, lastContentLen=%d)",
					sessionID[:8], handler.HasSentContent(), len(handler.GetLastContent()))
				c.recordMemAsync(payload, handler.GetLastContent())
				return c.finalizeAsyncStreamingResponse(payload, sessionID, handler, callback, asyncResponse), nil
			}

			// 上游 provider 重试上限安全网：handleRetryPart 在达到上限时会标记
			// completed 并触发 notifyCompletion，正常情况下上面的 IsCompleted 分支
			// 已经返回。这里作为兜底：即便 completion 信号因竞态未能及时传播，只要
			// 观察到重试次数已达上限就立即收尾，避免会话无限"正在处理中"。
			if isAsyncMode {
				if rs := handler.GetRetryState(); rs.Attempt >= maxRetryAttempts {
					log.Printf("opencode: decision=retry_limit session=%s thread=%s attempt=%d threshold=%d msg=%q",
						sessionID[:8], payload.ThreadID, rs.Attempt, maxRetryAttempts, rs.Message)
					c.recordMemAsync(payload, handler.GetLastContent())
					return c.finalizeAsyncStreamingResponse(payload, sessionID, handler, callback, asyncResponse), nil
				}
			}

			// 检查最后一次事件时间
			lastEventTime, lastEventType := handler.GetLastEventInfo()
			timeSinceLastEvent := time.Since(lastEventTime)
			// 若上一次 busy 探测确认还在运行，将延长起点作为"活动时间"基线，
			// 避免在一次长 prefill 中因 SSE 静默误触发超时/handoff。
			if !busyProbeExtendAt.IsZero() {
				if d := time.Since(busyProbeExtendAt); d < timeSinceLastEvent {
					timeSinceLastEvent = d
				}
			}

			// Pending-question guard: when the session is blocked waiting for
			// user input (permission.asked / question.asked), the idle timer
			// must NOT fire — the session is not stuck, it is waiting for the
			// user. However, if the wait exceeds the no-content idle threshold
			// (meaning the permission message likely never reached the user due
			// to outbound queue congestion), send a reminder so the user knows
			// action is needed. This breaks the deadlock where:
			//   1. permission.asked fires → question enqueued to wechat queue
			//   2. wechat queue is congested → permission message stuck
			//   3. user never sees the permission request
			//   4. session waits forever → idle timeout never fires (lastEventTime
			//      was reset by permission.asked event)
			if pqInfo := handler.GetPendingQuestionInfo(); !pqInfo.Since.IsZero() {
				pqWait := time.Since(pqInfo.Since)
				// Two-level escalation so the user is not left in the dark for
				// the full 10-minute idle window: a first gentle reminder after
				// questionReminderFirst, then a stronger one (with an /abort
				// hint) after questionReminderSecond.
				var reminder string
				switch {
				case pqInfo.ReminderCount == 0 && pqWait > questionReminderFirst:
					reminder = "🔔 仍在等待您的确认才能继续\n\n请回复选项编号或文字（如 1、允许、拒绝）。如果已回复，请稍候。"
				case pqInfo.ReminderCount == 1 && pqWait > questionReminderSecond:
					reminder = "⏰ 已等待较长时间仍未收到您的回复\n\n请回复选项编号或文字继续；若不再需要，发送 /abort 结束本次等待。"
				}
				if reminder != "" {
					log.Printf("opencode: 🔔 pending question wait %v (level %d) for session %s, sending reminder",
						pqWait, pqInfo.ReminderCount+1, sessionID[:8])
					if eventCallback != nil {
						_ = eventCallback(StreamEvent{
							Kind:      StreamEventInfo,
							SessionID: sessionID,
							Content:   reminder,
							RawType:   "pending_question_reminder",
						})
					}
					handler.MarkPendingQuestionReminderSent()
				}
				// Skip all idle-timeout checks while waiting for user input.
				idleCheckCount++
				continue
			}

			hasSentContent := handler.HasSentContent()
			hasStepFinish := handler.HasReceivedStepFinish()
			stepFinishTime := handler.GetStepFinishTime()
			isCompleted := handler.IsCompleted()

			log.Printf("opencode: 🔍 ticker check - session=%s, isAsync=%t, isCompleted=%t, hasSent=%t, hasStepFinish=%t, lastEvent=%v ago (type=%s), idleCount=%d",
				sessionID[:8], isAsyncMode, isCompleted, hasSentContent, hasStepFinish, timeSinceLastEvent, lastEventType, idleCheckCount)

			// step-finish 仅用于日志/token 计数，不再作为完成信号。
			// 正常完成由 session.idle 事件驱动（handler.IsCompleted()），
			// ticker 仅作为超时安全网。这与官方 TUI 的行为一致。
			hasActiveTools := handler.HasActiveTools()
			if isAsyncMode && hasStepFinish && !stepFinishTime.IsZero() {
				timeSinceStepFinish := time.Since(stepFinishTime)
				log.Printf("opencode: 📊 step-finish %v ago (activeTools=%d, hasSent=%t) for session %s — waiting for session.idle",
					timeSinceStepFinish, handler.ActiveToolCount(), hasSentContent, sessionID[:8])
			}

			// #1: Detect stuck subagents. When active tools are running but no
			// new events have arrived for >= 5 minutes, log a warning and mark
			// the first detection time. This helps diagnose hung subagents
			// (task tools) that never complete on the opencode server side.
			if isAsyncMode && hasActiveTools && timeSinceLastEvent > 5*time.Minute {
				if toolStuckSince.IsZero() {
					toolStuckSince = time.Now()
					log.Printf("opencode: ⚠️ STUCK_TOOLS session=%s activeTools=%d noEvent=%v — tools may be stuck (subagent hung?)",
						sessionID[:8], handler.ActiveToolCount(), timeSinceLastEvent)
				}
			} else {
				// Reset when tools complete or events resume.
				toolStuckSince = time.Time{}
				toolStuckExtendCount = 0
			}

			// 如果已发送内容且超过阈值无新事件，认为可能完成
			// 阈值可通过 OPENCODE_STREAM_IDLE_TIMEOUT_HASSENT_SECONDS 调整（默认30s）
			// ⚠️ 同样需要检查活跃 tool：有 tool 运行时不应因 idle 超时退出
			// ⚠️ 在宣告完成前必须先做 busy probe：模型在 prefill / extended-thinking
			// 阶段会安静 1-2 分钟但 hasActiveTools=false，如果直接退出会导致后续
			// message.part.delta 在没有 session handler 时被全局兜底丢弃，用户只看到
			// 部分输出（wechat 这条路径尤其明显，因为发送速度受限频影响更慢）。
			if isAsyncMode && hasSentContent && !hasActiveTools && timeSinceLastEvent > streamIdleTimeoutHasContent {
				if streamBusyProbeEnabled && time.Since(lastBusyProbeAt) > 30*time.Second {
					lastBusyProbeAt = time.Now()
					probeCtx, probeCancel := context.WithTimeout(context.Background(), 5*time.Second)
					busy, probeErr := c.probeSessionStillBusy(probeCtx, sessionID)
					probeCancel()
					if probeErr != nil {
						log.Printf("opencode: ⚠️ has-content busy probe failed for session %s: %v (extending one round)", sessionID[:8], probeErr)
						consecutiveNotBusy = 0
						busyProbeExtendAt = time.Now()
						idleCheckCount++
						continue
					}
					if busy {
						consecutiveNotBusy = 0
						busyProbeExtendAt = time.Now()
						log.Printf("opencode: ⏳ has-content idle %v (threshold=%v) but session %s still busy, extending wait",
							timeSinceLastEvent, streamIdleTimeoutHasContent, sessionID[:8])
						idleCheckCount++
						continue
					}
					consecutiveNotBusy++
					if consecutiveNotBusy < 2 {
						log.Printf("opencode: ⏳ has-content idle %v, probe %d not-busy (need 2), extending wait for session %s",
							timeSinceLastEvent, consecutiveNotBusy, sessionID[:8])
						busyProbeExtendAt = time.Now()
						idleCheckCount++
						continue
					}
					log.Printf("opencode: ⏱️ has-content timeout confirmed (idle=%v, %d consecutive not-busy probes) for session %s",
						timeSinceLastEvent, consecutiveNotBusy, sessionID[:8])
				}
				log.Printf("opencode: ⏱️ streaming idle for %v (has sent content, no active tools, threshold=%v), treating as completed for session %s",
					timeSinceLastEvent, streamIdleTimeoutHasContent, sessionID[:8])
				c.recordMemAsync(payload, handler.GetLastContent())
				return c.finalizeAsyncStreamingResponse(payload, sessionID, handler, callback, asyncResponse), nil
			}

			// #3: Cap stuck-tool extends. If tools have been stuck for >= 5 min
			// and we've already extended maxToolStuckExtends times, surface an
			// error instead of continuing to extend forever.
			if isAsyncMode && hasActiveTools && !toolStuckSince.IsZero() && time.Since(toolStuckSince) > 5*time.Minute {
				toolStuckExtendCount++
				if toolStuckExtendCount >= maxToolStuckExtends {
					log.Printf("opencode: decision=tool_stuck session=%s thread=%s activeTools=%d stuckSince=%v extends=%d — forcing completion",
						sessionID[:8], payload.ThreadID, handler.ActiveToolCount(), time.Since(toolStuckSince), toolStuckExtendCount)
					if eventCallback != nil {
						_ = eventCallback(StreamEvent{
							Kind:      StreamEventInfo,
							SessionID: sessionID,
							Content:   "⚠️ 子任务可能已卡住，请发送 /new 开始新会话或 /status 查看详情",
							RawType:   "tool_stuck_notice",
						})
					}
					c.recordMemAsync(payload, handler.GetLastContent())
					return c.finalizeAsyncStreamingResponse(payload, sessionID, handler, callback, asyncResponse), nil
				}
			}

			// 如果超过阈值无任何事件（即使没发送内容），认为完成。
			// 阈值可通过 OPENCODE_STREAM_IDLE_TIMEOUT_SECONDS 调整（默认600s）。
			// 在宣告超时前，先探测会话是否仍在运行 tool（upstream 在大 prefill 阶段
			// 可能 60-120s 无事件但并未卡死），避免把正常长任务误判为 stuck 并触发
			// handoff 导致会话历史被丢弃。
			// 要求连续 2 次 not-busy 探测才真正宣告超时，避免单次误判；期间给用户
			// 发一条"仍在处理中"的状态提示，避免体感失联。
			if isAsyncMode && timeSinceLastEvent > streamIdleTimeoutNoContent {
				if streamBusyProbeEnabled && time.Since(lastBusyProbeAt) > 30*time.Second {
					lastBusyProbeAt = time.Now()
					probeCtx, probeCancel := context.WithTimeout(context.Background(), 5*time.Second)
					busy, probeErr := c.probeSessionStillBusy(probeCtx, sessionID)
					probeCancel()
					if probeErr != nil {
						// 探测失败本身不是"stuck"证据；保守地延长一轮，交给下一次
						// 探测确认，而不是直接判死。
						log.Printf("opencode: ⚠️ busy probe failed for session %s: %v (extending one round)", sessionID[:8], probeErr)
						consecutiveNotBusy = 0
						busyProbeExtendAt = time.Now()
						idleCheckCount++
						continue
					}
					if busy {
						switch c.recoverSilentModelHang(payload, sessionID, handler, callback, eventCallback) {
						case silentHangRetryDispatched:
							asyncResponse.Deferred = true
							return asyncResponse, nil
						case silentHangStopped:
							asyncResponse.Reply = silentHangStoppedNotice
							return asyncResponse, nil
						}
						consecutiveNotBusy = 0
						busyProbeExtendAt = time.Now()
						log.Printf("opencode: ⏳ streaming idle %v (threshold=%v) but session %s shows activity, extending wait",
							timeSinceLastEvent, streamIdleTimeoutNoContent, sessionID[:8])
						if !thinkingNoticeSent && eventCallback != nil {
							if cbErr := eventCallback(StreamEvent{
								Kind:      StreamEventInfo,
								SessionID: sessionID,
								Content:   "⏳ 模型仍在处理中，无需操作，请稍候…",
								RawType:   "thinking_notice",
							}); cbErr != nil {
								log.Printf("opencode: thinking-notice event callback error: %v", cbErr)
							}
							thinkingNoticeSent = true
						}
						idleCheckCount++
						continue
					}
					consecutiveNotBusy++
					if consecutiveNotBusy < 2 {
						log.Printf("opencode: ⏳ streaming idle %v (threshold=%v), probe %d not-busy (need 2), extending wait for session %s",
							timeSinceLastEvent, streamIdleTimeoutNoContent, consecutiveNotBusy, sessionID[:8])
						busyProbeExtendAt = time.Now()
						idleCheckCount++
						continue
					}
					log.Printf("opencode: ⏱️ streaming timeout confirmed (idle=%v, %d consecutive not-busy probes) for session %s",
						timeSinceLastEvent, consecutiveNotBusy, sessionID[:8])
				}
				log.Printf("opencode: decision=idle_timeout session=%s thread=%s sinceLastEvent=%v hasSent=%t notBusyStreak=%d threshold=%v",
					sessionID[:8], payload.ThreadID, timeSinceLastEvent, hasSentContent, consecutiveNotBusy, streamIdleTimeoutNoContent)
				// Idle 超时确认：server 侧 session 可能卡住（如压缩 LLM 挂起）。
				// 调用 AbortSession 中止 server 侧 prompt loop，防止后续消息复用
				// 同一 session 时被旧任务阻塞。Abort 失败不影响本地清理。
				abortCtx, abortCancel := context.WithTimeout(context.Background(), 10*time.Second)
				if abortErr := c.AbortSession(abortCtx, sessionID); abortErr != nil {
					log.Printf("opencode: ⚠️ abort after idle timeout failed for session %s: %v (continuing with local cleanup)", sessionID[:8], abortErr)
				} else {
					log.Printf("opencode: ✅ aborted session %s after idle timeout", sessionID[:8])
				}
				abortCancel()
				c.recordMemAsync(payload, handler.GetLastContent())
				return c.finalizeAsyncStreamingResponse(payload, sessionID, handler, callback, asyncResponse), nil
			}

			idleCheckCount++
		}
	}
}

// recordMemAsync fires a goroutine to record a conversation turn in the memory store.
// It is a no-op when no store is configured. Also fires the skill-candidate
// long-session hook so skillgen can decide whether to mine a candidate.
func (c *Client) recordMemAsync(payload MessagePayload, reply string) {
	if strings.TrimSpace(reply) == "" {
		return
	}
	if c.conversationRecorder == nil && c.memStore != nil {
		ms := c.memStore
		// Resolve sessionID for this thread so we can fetch its per-session directory.
		var sid string
		if payload.ThreadID != "" {
			if v, ok := c.sessions.Load(payload.ThreadID); ok {
				sid, _ = v.(string)
			}
		}
		ch, uid, req, rep := payload.Channel, payload.UserID, payload.Content, reply
		go func() { ms.RecordConversation(ch, uid, req, rep, c.sessionDirectory(sid)) }()
	}
	// Resolve sessionID from the thread mapping (best-effort; skip if absent).
	if payload.ThreadID != "" {
		if v, ok := c.sessions.Load(payload.ThreadID); ok {
			if sid, ok2 := v.(string); ok2 && sid != "" {
				c.maybeFireLongSessionHook(payload, sid)
			}
		}
	}
}

// maybeFireLongSessionHook dispatches a SkillTriggerLongSession event when the
// session has accumulated enough turns to plausibly be a reusable procedure.
// The hook implementation is expected to handle gating (daily caps, idle check,
// dedup) — we only fire the signal.
func (c *Client) maybeFireLongSessionHook(payload MessagePayload, sessionID string) {
	hook := c.skillCandidateHook
	if hook == nil {
		return
	}
	// Prevent self-trigger loops: skillgen drafting sessions must not re-trigger
	// long-session skill mining.
	if payload.Channel == "skillgen" || strings.HasPrefix(payload.ThreadID, "skillgen-draft-") {
		return
	}
	turns := 0
	if v, ok := c.messageCount.Load(sessionID); ok {
		if n, ok2 := v.(int); ok2 {
			turns = n
		}
	}
	toolCalls := 0
	if v, ok := c.toolCallCount.Load(sessionID); ok {
		if n, ok2 := v.(int); ok2 {
			toolCalls = n
		}
	}
	hook.OnSkillCandidate(SkillCandidateEvent{
		Trigger:       SkillTriggerLongSession,
		ThreadID:      payload.ThreadID,
		SessionID:     sessionID,
		Adapter:       payload.Channel,
		UserID:        payload.UserID,
		LastUserMsg:   strings.TrimSpace(payload.Content),
		TurnCount:     turns,
		ToolCallCount: toolCalls,
	})
}

// IncrementToolCall increments the completed tool-call counter for the given
// session. Called by StreamingSessionHandler when a tool part transitions to
// the "completed" state.
func (c *Client) IncrementToolCall(sessionID string) {
	if sessionID == "" {
		return
	}
	for {
		v, _ := c.toolCallCount.LoadOrStore(sessionID, 0)
		n := v.(int)
		if c.toolCallCount.CompareAndSwap(sessionID, n, n+1) {
			return
		}
	}
}

// handoffStore returns the HandoffStore capability of the attached memStore if
// it implements the interface, or nil.
func (c *Client) handoffStore() HandoffStore {
	if c.memStore == nil {
		return nil
	}
	hs, _ := c.memStore.(HandoffStore)
	return hs
}

// maybeInjectHandoff checks for a pending session handoff for payload.ThreadID
// and, if one exists, mutates payload in place to:
//   - clear SessionID (forces a fresh session downstream)
//   - remove the thread→session mapping (same reason)
//   - prepend a handoff preamble + auto-resent prior-turn user message to the
//     current content so the new session picks up where the stuck one left off
//
// Safe no-op when no handoff exists or handoff storage is unavailable.
func (c *Client) maybeInjectHandoff(payload *MessagePayload) {
	if payload == nil || payload.ThreadID == "" {
		return
	}
	hs := c.handoffStore()
	if hs == nil {
		return
	}
	// If an async handoff save is in flight for this thread, wait up to 2s for
	// it to land so the summary is actually available. Worst case we fall back
	// to a fresh session with no preamble — still correct, just less helpful.
	if ch, ok := c.pendingHandoffs.Load(payload.ThreadID); ok {
		if done, ok2 := ch.(chan struct{}); ok2 {
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				log.Printf("opencode: handoff inject: async save for thread %s still pending after 2s, proceeding", payload.ThreadID)
			}
		}
	}
	summary, lastUserMsg, ok := hs.LoadPendingHandoff(payload.ThreadID)
	if !ok {
		return
	}
	log.Printf("opencode: handoff injection for thread %s (summary %d chars, prev %d chars)",
		payload.ThreadID, len(summary), len(lastUserMsg))
	c.sessions.Delete(payload.ThreadID)
	payload.SessionID = ""
	payload.Content = hs.BuildHandoffPreamble(summary, lastUserMsg, payload.Content)
	hs.MarkHandoffConsumed(payload.ThreadID)
}

// maybeInjectKnowledge prepends the bounded durable-knowledge block to the
// first message of a session.
//
// It runs only at session start, which is what the plan asks for ("load only a
// small scoped knowledge index at session start"). Injecting on every turn
// would spend the same prompt bytes on every request to tell the model
// something it already read, so the condition is deliberately narrow: no
// session is resolved yet for this thread, and the payload does not name one.
//
// It must run after maybeInjectHandoff, because a handoff clears SessionID to
// force a fresh session — and a fresh session is exactly when the index is
// wanted. Running before would skip the injection on the one turn that needs it.
//
// Safe no-op when no index store is attached, when the scope has no facts, or
// when the message is itself a background drafting prompt.
func (c *Client) maybeInjectKnowledge(payload *MessagePayload) {
	if payload == nil || c.knowledgeIndex == nil {
		return
	}
	// Background drafting sessions must never receive the user's knowledge
	// block: it would be injected into a prompt whose reply is parsed as
	// structured output, and it would leak facts into a session the user never
	// sees.
	if payload.Channel == "skillgen" || payload.Channel == "knowledge" {
		return
	}
	if strings.HasPrefix(payload.ThreadID, "skillgen-draft-") || strings.HasPrefix(payload.ThreadID, "knowledge-draft-") {
		return
	}
	// Session start only: an explicit SessionID means the caller already has a
	// conversation going, and a cached thread mapping means the same.
	if strings.TrimSpace(payload.SessionID) != "" {
		return
	}
	if payload.ThreadID != "" {
		if _, ok := c.sessions.Load(payload.ThreadID); ok {
			return
		}
	}
	block := c.knowledgeIndex.LoadKnowledgeIndex(payload.Channel, payload.UserID, c.directory)
	if strings.TrimSpace(block) == "" {
		return
	}
	log.Printf("opencode: knowledge index injection for thread %s (%d bytes)", payload.ThreadID, len(block))
	payload.Content = block + "\n" + payload.Content
}

// SaveHandoffAndReset is the manual equivalent of triggerSessionHandoff. It is
// called when the user explicitly runs /new and wants to carry the current
// session context into the next session.
//
// It synchronously fetches the session's message history, builds a compressed
// summary, saves a pending handoff record, and resets the thread→session
// mapping. The next SendMessage on the same thread will automatically inject
// the summary as a preamble via maybeInjectHandoff.
//
// Returns (summaryCaptured bool, err). summaryCaptured is true when at least
// one turn was saved; false when the session had no messages or handoff storage
// is unavailable (the session is still reset in both cases).
func (c *Client) SaveHandoffAndReset(ctx context.Context, threadID, adapter, userID, sessionID string) (bool, error) {
	// Always reset the mapping so the next message creates a fresh session.
	if threadID != "" {
		c.sessions.Delete(threadID)
	}

	hs := c.handoffStore()
	if hs == nil || threadID == "" || sessionID == "" {
		return false, nil
	}

	var roles []string
	var contents []string
	if messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{}); err == nil && messages != nil {
		for _, msg := range *messages {
			var role string
			switch msg.Info.Role {
			case opencode.MessageRoleUser:
				role = "user"
			case opencode.MessageRoleAssistant:
				role = "assistant"
			default:
				continue
			}
			text := extractTextFromSessionParts(msg.Parts)
			if strings.TrimSpace(text) == "" {
				continue
			}
			roles = append(roles, role)
			contents = append(contents, text)
		}
	} else if err != nil {
		log.Printf("opencode: SaveHandoffAndReset: fetch messages failed for session %s: %v", sessionID[:min(8, len(sessionID))], err)
		return false, err
	}

	if len(roles) == 0 {
		return false, nil
	}

	summary := hs.BuildHandoffSummary(roles, contents)
	// No "unanswered last message" when the user manually requests /new.
	if err := hs.SaveSessionHandoff(threadID, adapter, userID, sessionID, summary, ""); err != nil {
		log.Printf("opencode: SaveHandoffAndReset: save failed (thread=%s): %v", threadID, err)
		return false, err
	}
	log.Printf("opencode: manual handoff saved for thread %s (session %s, summary %d chars, turns=%d)",
		threadID, sessionID[:min(8, len(sessionID))], len(summary), len(roles))
	return true, nil
}

// triggerSessionHandoff compresses the stuck session and persists a handoff
// record so the next turn on the same thread auto-resumes in a fresh session.
// Returns a user-facing notice string (empty if handoff is unsupported/fails).
//
// The synchronous path only performs fast operations: it resets the
// thread→session mapping and registers a pending-handoff channel. The heavy
// work (fetching the full message history via the SDK, building the summary,
// persisting the handoff record) is enqueued on the async queue so the
// response to the current request is not blocked for up to 10 seconds. When
// no async queue is attached we fall back to doing it inline, preserving prior
// behavior.
func (c *Client) triggerSessionHandoff(payload MessagePayload, sessionID string) string {
	hs := c.handoffStore()
	if hs == nil {
		log.Printf("opencode: handoff unavailable (no HandoffStore), session %s will just reset", sessionID[:min(8, len(sessionID))])
		if payload.ThreadID != "" {
			c.sessions.Delete(payload.ThreadID)
		}
		return "⚠️ 当前会话调度异常（服务端 known issue），已重置会话。请重新发送你的消息。"
	}
	if payload.ThreadID == "" {
		return "⚠️ 当前会话调度异常（服务端 known issue），已重置会话。请重新发送你的消息。"
	}

	// Reset thread→session mapping synchronously so the next SendMessage creates
	// a fresh session regardless of whether the async save succeeds.
	c.sessions.Delete(payload.ThreadID)

	// Register a pending-handoff channel so maybeInjectHandoff on the next turn
	// waits briefly for the summary to land before giving up.
	done := make(chan struct{})
	c.pendingHandoffs.Store(payload.ThreadID, done)

	save := func(ctx context.Context) error {
		defer func() {
			c.pendingHandoffs.Delete(payload.ThreadID)
			close(done)
		}()

		var roles []string
		var contents []string
		if messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{}); err == nil && messages != nil {
			for _, msg := range *messages {
				var role string
				switch msg.Info.Role {
				case opencode.MessageRoleUser:
					role = "user"
				case opencode.MessageRoleAssistant:
					role = "assistant"
				default:
					continue
				}
				text := extractTextFromSessionParts(msg.Parts)
				if strings.TrimSpace(text) == "" {
					continue
				}
				roles = append(roles, role)
				contents = append(contents, text)
			}
		} else if err != nil {
			log.Printf("opencode: handoff: fetch messages failed for session %s: %v", sessionID[:min(8, len(sessionID))], err)
		}

		summary := hs.BuildHandoffSummary(roles, contents)
		// Sanitize lastUserMsg so a second-generation handoff does not re-embed
		// the previous preamble / recall block into the next preamble.
		lastUserMsg := hs.SanitizeUserContent(payload.Content)
		if err := hs.SaveSessionHandoff(payload.ThreadID, payload.Channel, payload.UserID, sessionID, summary, lastUserMsg); err != nil {
			log.Printf("opencode: handoff save failed (thread=%s session=%s): %v", payload.ThreadID, sessionID[:min(8, len(sessionID))], err)
			return err
		}
		log.Printf("opencode: handoff saved for thread %s (old session %s, summary %d chars, lastUserMsg %d chars, turns=%d)",
			payload.ThreadID, sessionID[:min(8, len(sessionID))], len(summary), len(lastUserMsg), len(roles))

		// Fire skill-candidate hook so skillgen can mine the stuck session for a
		// reusable procedure. Hook implementation must be quick or internally async.
		if hook := c.skillCandidateHook; hook != nil {
			toolCalls := 0
			if v, ok := c.toolCallCount.Load(sessionID); ok {
				if n, ok2 := v.(int); ok2 {
					toolCalls = n
				}
			}
			hook.OnSkillCandidate(SkillCandidateEvent{
				Trigger:       SkillTriggerHandoff,
				ThreadID:      payload.ThreadID,
				SessionID:     sessionID,
				Adapter:       payload.Channel,
				UserID:        payload.UserID,
				LastUserMsg:   lastUserMsg,
				TurnCount:     len(roles),
				ToolCallCount: toolCalls,
			})
		}

		// Fire the knowledge hook on the same boundary. A handoff is the point
		// at which a unit of work is finished, which is exactly when durable
		// facts are worth extracting — and it is a boundary, not a per-message
		// event, so extraction cannot run on every turn.
		if hook := c.knowledgeCandidateHook; hook != nil {
			toolCalls := 0
			if v, ok := c.toolCallCount.Load(sessionID); ok {
				if n, ok2 := v.(int); ok2 {
					toolCalls = n
				}
			}
			hook.OnKnowledgeCandidate(KnowledgeCandidateEvent{
				Trigger:       KnowledgeTriggerHandoff,
				ThreadID:      payload.ThreadID,
				SessionID:     sessionID,
				Adapter:       payload.Channel,
				UserID:        payload.UserID,
				TurnCount:     len(roles),
				ToolCallCount: toolCalls,
			})
		}
		return nil
	}

	if c.asyncQueue != nil {
		if !c.asyncQueue.Enqueue(asyncwork.JobFunc{
			Label: "handoff-save:" + payload.ThreadID,
			Fn:    save,
		}) {
			// Queue full: do it inline as a last resort so we never lose the handoff.
			log.Printf("opencode: async queue full, falling back to inline handoff save for thread %s", payload.ThreadID)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = save(ctx)
			cancel()
		}
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = save(ctx)
		cancel()
	}

	return "⚠️ 当前会话调度异常（opencode 服务端 known issue #21173），本轮未产生回复。\n\n" +
		"已保存本次会话摘要，下一条消息会自动开启新会话并带上上下文，你可以继续。"
}

type silentHangRecovery uint8

const (
	silentHangNotRecovered silentHangRecovery = iota
	silentHangRetryDispatched
	silentHangStopped
)

const silentHangStoppedNotice = "⚠️ 本轮模型未产生任何输出，且近期已多次自动重建会话，已暂停自动重建以避免死循环。请稍后重新发送你的消息。"

// recoverSilentModelHang recovers only the narrow failure mode where an async
// prompt was accepted but the model never produced an assistant message,
// retry, question, or tool event. Long-running tools intentionally do not
// qualify. The replacement turn uses the default healthy model selection and
// receives a handoff containing the interrupted request.
func (c *Client) recoverSilentModelHang(payload MessagePayload, sessionID string, handler *StreamingSessionHandler, callback StreamCallback, eventCallback StreamEventCallback) silentHangRecovery {
	if handler == nil || !handler.IsSilentModelHangCandidate() || strings.TrimSpace(payload.ThreadID) == "" {
		return silentHangNotRecovered
	}

	checkCtx, checkCancel := context.WithTimeout(context.Background(), 5*time.Second)
	messages, err := c.sdk.Session.Messages(checkCtx, sessionID, opencode.SessionMessagesParams{})
	checkCancel()
	if err != nil || messages == nil || !hasNoAssistantAfterLastUser(*messages) {
		if err != nil {
			log.Printf("opencode: silent-hang verification failed for session %s: %v", sessionID[:min(8, len(sessionID))], err)
		}
		return silentHangNotRecovered
	}

	// Recovery circuit breaker. A silent hang tends to repeat: the retry
	// re-sends the same (usually already over-long) prompt into a fresh session
	// and can hang again, so without a bound this path rebuilds sessions
	// forever, spamming the user with "已重建会话" notices and burning upstream
	// capacity. After handoffBreakerMaxInWindow recoveries inside
	// handoffBreakerWindow we stop rebuilding and ask the user to retry
	// deliberately. This mirrors the breaker already applied by
	// finalizeAsyncStreamingResponse — the silent-hang path used to bypass it.
	if tripped, recent := c.recordHandoffAttempt(payload.ThreadID); tripped {
		abortCtx, abortCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if abortErr := c.AbortSession(abortCtx, sessionID); abortErr != nil {
			log.Printf("opencode: silent-hang breaker could not abort session %s: %v", sessionID[:min(8, len(sessionID))], abortErr)
			abortCancel()
			return silentHangNotRecovered
		}
		abortCancel()
		handler.CompleteForRecovery()
		log.Printf("opencode: decision=silent_model_hang_suppressed session=%s thread=%s recent_recoveries=%d — auto-recovery paused",
			sessionID[:min(8, len(sessionID))], payload.ThreadID, recent)
		if callback != nil {
			if err := callback(silentHangStoppedNotice); err != nil {
				log.Printf("opencode: silent-hang stopped notice failed session=%s: %v", sessionID, err)
			}
		}
		return silentHangStopped
	}

	abortCtx, abortCancel := context.WithTimeout(context.Background(), 10*time.Second)
	abortErr := c.AbortSession(abortCtx, sessionID)
	abortCancel()
	if abortErr != nil {
		log.Printf("opencode: silent-hang recovery could not abort session %s: %v", sessionID[:min(8, len(sessionID))], abortErr)
		return silentHangNotRecovered
	}
	handler.CompleteForRecovery()

	if handler.lastModelUsed != nil && c.breaker != nil {
		c.breaker.RecordFailure(handler.lastModelUsed.ProviderID.Value, handler.lastModelUsed.ModelID.Value, "silent async model hang")
	}
	log.Printf("opencode: decision=silent_model_hang session=%s thread=%s model=%s; aborting and retrying in a new session",
		sessionID[:min(8, len(sessionID))], payload.ThreadID, safeModelID(handler.lastModelUsed))

	// The old override is session-scoped. Let the fresh session select a healthy
	// default/alternate model rather than repeating the model that never started.
	c.modelOverride.Delete(sessionID)
	payload.Model = ""
	payload.SessionID = ""
	// Strip any handoff preamble that a previous recovery already injected into
	// this payload before re-dispatching it. Otherwise each cycle wraps the
	// previous preamble in a new one and the prompt grows without bound (the
	// nested 【会话接续】 recursion), which is itself the most common trigger for
	// the next silent hang.
	if hs := c.handoffStore(); hs != nil {
		if inner := strings.TrimSpace(hs.SanitizeUserContent(payload.Content)); inner != "" {
			payload.Content = inner
		}
	}
	c.triggerSessionHandoff(payload, sessionID)
	if callback != nil {
		// Informational only: the recovery itself continues in the background,
		// so this must not enter the critical permission/question path (that is
		// what turned a recovery loop into a queue-blocking flood of hundreds of
		// never-delivered notices).
		_ = callback(WaitHintSignalPrefix + "⏳ 检测到模型未进入生成或工具执行阶段，已重建会话并继续原任务。")
	}

	go func() {
		retryCtx, retryCancel := context.WithTimeout(context.Background(), c.timeout)
		defer retryCancel()
		if _, retryErr := c.SendMessageStreamingWithEvents(retryCtx, payload, callback, eventCallback); retryErr != nil {
			log.Printf("opencode: silent-hang retry failed for thread %s: %v", payload.ThreadID, retryErr)
			if callback != nil {
				_ = callback(QuestionSignalPrefix + fmt.Sprintf("⚠️ 新会话继续任务失败：%v", retryErr))
			}
		}
	}()
	return silentHangRetryDispatched
}

func hasNoAssistantAfterLastUser(messages []opencode.SessionMessagesResponse) bool {
	lastUser := -1
	for index, message := range messages {
		if message.Info.Role == opencode.MessageRoleUser {
			lastUser = index
		}
	}
	for _, message := range messages[lastUser+1:] {
		if message.Info.Role == opencode.MessageRoleAssistant {
			return false
		}
	}
	return lastUser >= 0
}

func (c *Client) finalizeAsyncStreamingResponse(payload MessagePayload, sessionID string, handler *StreamingSessionHandler, callback StreamCallback, response Response) Response {
	// Ensure handler is properly cleaned up on all exit paths.
	// Without this, the handler stays registered after the ticker returns,
	// keeps processing SSE events, and its callback closure references an
	// expired ctxToken — causing dozens of "send reply failed" errors.
	if handler != nil {
		handler.mu.Lock()
		if !handler.completed {
			handler.completed = true
			handler.stopWaitingTimer()
		}
		handler.mu.Unlock()
		// 通过 sync.Once 保证幂等：即使 session.idle 已经触发过 onComplete，
		// 这里再调一次也是安全的 no-op。
		handler.fireOnComplete()
		if handler.FallbackRetryDispatched() {
			// The fallback turn owns delivery from this point. Do not classify the
			// old failed session and send a second, conflicting provider error.
			response.Deferred = true
			return response
		}
	}

	if strings.TrimSpace(response.Reply) != "" {
		return response
	}
	if handler != nil && (handler.HasSentContent() || strings.TrimSpace(handler.GetLastContent()) != "") {
		return response
	}

	fallbackCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	reply, messageID, fresh, err := c.fetchFreshAssistantReplyMode(fallbackCtx, sessionID, payload.ResultOnly)
	if err == nil && fresh && strings.TrimSpace(reply) != "" {
		if callback != nil {
			if cbErr := callback(reply); cbErr != nil {
				log.Printf("opencode: async fallback callback failed for session %s: %v", sessionID[:min(8, len(sessionID))], cbErr)
			}
		}
		response.Reply = reply
		if response.MessageID == "" {
			response.MessageID = messageID
		}
		if response.Trace == "" {
			response.Trace = sessionID
		}
		log.Printf("opencode: finalize decision=deliver_fresh session=%s reply_len=%d", sessionID[:min(8, len(sessionID))], len(reply))
		return response
	}

	// Classify what went wrong before deciding whether to handoff.
	classifyCtx, classifyCancel := context.WithTimeout(context.Background(), 5*time.Second)
	kind, providerErr, classifyErr := c.classifyStuckSession(classifyCtx, sessionID)
	classifyCancel()

	shortSID := sessionID[:min(8, len(sessionID))]
	if err != nil {
		log.Printf("opencode: finalize fallback fetch failed session=%s err=%v classify_kind=%d classify_err=%v",
			shortSID, err, kind, classifyErr)
	} else {
		log.Printf("opencode: finalize no_fresh_reply session=%s classify_kind=%d classify_err=%v provider_err=%q",
			shortSID, kind, classifyErr, providerErr)
	}

	// Provider/API error: do NOT handoff (the session is fine, the upstream
	// model API returned an error). Surface a specific error message to the
	// user so they know it's a provider/model problem, not a chat-side bug.
	if kind == stuckKindProviderError {
		notice := "⚠️ 上游模型接口返回错误，本轮未产生回复。"
		if providerErr != "" {
			notice += "\n\n" + providerErr
		}
		notice += "\n\n会话上下文已保留，请稍后重试。"
		if callback != nil {
			if cbErr := callback(notice); cbErr != nil {
				log.Printf("opencode: provider-error notice callback failed session=%s: %v", shortSID, cbErr)
			}
		}
		response.Reply = notice
		if response.Trace == "" {
			response.Trace = sessionID
		}
		log.Printf("opencode: finalize decision=provider_error session=%s thread=%s", shortSID, payload.ThreadID)
		return response
	}

	// Handoff circuit breaker: if this thread has already triggered multiple
	// handoffs recently, stop clearing its session and surface a persistent-
	// fault notice instead.
	if tripped, recent := c.recordHandoffAttempt(payload.ThreadID); tripped {
		notice := "⚠️ opencode 服务端连续异常（近 10 分钟内已多次触发会话调度异常），暂停自动重建会话以避免上下文丢失。\n\n请稍后再试，或联系管理员检查上游服务。"
		if callback != nil {
			if cbErr := callback(notice); cbErr != nil {
				log.Printf("opencode: breaker notice callback failed session=%s: %v", shortSID, cbErr)
			}
		}
		response.Reply = notice
		if response.Trace == "" {
			response.Trace = sessionID
		}
		log.Printf("opencode: finalize decision=handoff_breaker_tripped session=%s thread=%s recent=%d",
			shortSID, payload.ThreadID, recent)
		return response
	}

	// Real scheduler-stuck (sst/opencode#21173) OR inconclusive-no-error —
	// compress the session and save a handoff record so the next turn on this
	// thread auto-resumes in a fresh session.
	log.Printf("opencode: finalize decision=handoff session=%s thread=%s kind=%d", shortSID, payload.ThreadID, kind)
	notice := c.triggerSessionHandoff(payload, sessionID)
	if notice != "" && callback != nil {
		if cbErr := callback(notice); cbErr != nil {
			log.Printf("opencode: handoff notice callback failed session=%s: %v", shortSID, cbErr)
		}
	}
	if notice != "" {
		response.Reply = notice
		if response.Trace == "" {
			response.Trace = sessionID
		}
	}
	return response
}

// fetchFreshAssistantReply retrieves the latest assistant message from a session
// ONLY if it was produced AFTER the most recent user message — i.e., it is a
// response to the current turn, not a replay of a previous turn.
//
// Returns (reply, messageID, fresh, err). When fresh is false, the session is
// in a scheduler-stuck state: the user prompt was accepted but no new assistant
// step ran. Callers must NOT deliver a stale reply in that case (doing so was
// the "asking anything returns the same old answer" bug observed against the
// upstream opencode server bug sst/opencode#21173).
func (c *Client) fetchFreshAssistantReply(ctx context.Context, sessionID string) (string, string, bool, error) {
	return c.fetchFreshAssistantReplyMode(ctx, sessionID, false)
}

func (c *Client) fetchFreshAssistantReplyMode(ctx context.Context, sessionID string, resultOnly bool) (string, string, bool, error) {
	var lastErr error

	for attempt := 0; attempt < 3; attempt++ {
		messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{})
		if err != nil {
			lastErr = err
		} else if messages != nil {
			// Find the index of the last user message.
			lastUserIdx := -1
			for i, msg := range *messages {
				if msg.Info.Role == opencode.MessageRoleUser {
					lastUserIdx = i
				}
			}
			// A fresh assistant reply must come AFTER the last user message.
			for i := len(*messages) - 1; i > lastUserIdx; i-- {
				msg := (*messages)[i]
				if msg.Info.Role != opencode.MessageRoleAssistant {
					continue
				}
				text := ""
				hasTool := false
				if resultOnly {
					var parts []string
					for _, part := range msg.Parts {
						switch string(part.Type) {
						case "tool":
							hasTool = true
						case "step-finish":
							hasTool = hasTool || part.Reason == "tool-calls"
						case "text":
							parts = append(parts, part.Text)
						}
					}
					if hasTool {
						return "", "", false, nil
					}
					text = strings.Join(parts, "\n\n")
					if strings.TrimSpace(text) == "" {
						return "", "", false, nil
					}
				} else {
					text = extractTextFromSessionParts(msg.Parts)
				}
				if strings.TrimSpace(text) == "" {
					continue
				}
				return text, msg.Info.ID, true, nil
			}
			// No fresh assistant reply — session stuck (known opencode bug).
			return "", "", false, nil
		}

		if attempt < 2 {
			select {
			case <-time.After(800 * time.Millisecond):
			case <-ctx.Done():
				return "", "", false, ctx.Err()
			}
		}
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("assistant reply unavailable for session %s", sessionID)
	}
	return "", "", false, lastErr
}

// fetchLatestAssistantReply returns the very last assistant message in the
// session regardless of freshness. Use this ONLY for flows where a fresh
// response is guaranteed by the session lifetime (e.g. one-shot shell sessions).
// For user chat turns, use fetchFreshAssistantReply instead.
func (c *Client) fetchLatestAssistantReply(ctx context.Context, sessionID string) (string, string, error) {
	var lastErr error

	for attempt := 0; attempt < 3; attempt++ {
		messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{})
		if err != nil {
			lastErr = err
		} else if messages != nil {
			for i := len(*messages) - 1; i >= 0; i-- {
				msg := (*messages)[i]
				if msg.Info.Role != opencode.MessageRoleAssistant {
					continue
				}

				text := extractTextFromSessionParts(msg.Parts)
				if strings.TrimSpace(text) == "" {
					continue
				}
				return text, msg.Info.ID, nil
			}
			lastErr = fmt.Errorf("assistant message not found in session %s", sessionID)
		}

		if attempt < 2 {
			select {
			case <-time.After(800 * time.Millisecond):
			case <-ctx.Done():
				return "", "", ctx.Err()
			}
		}
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("assistant reply unavailable for session %s", sessionID)
	}
	return "", "", lastErr
}

// sessionProbeSnapshot captures a lightweight "activity fingerprint" for a
// session at one probe point: total message count in the session, id of the
// most recent assistant message after the last user turn, and the byte length
// of its extracted text. Comparing consecutive snapshots lets probeSessionStillBusy
// treat "growing text" or "new assistant step" as liveness, not just running tools.
type sessionProbeSnapshot struct {
	sig string
	at  time.Time
}

// stuckSessionKind classifies what finalizeAsyncStreamingResponse observes when
// a streaming turn appears idle and no fresh reply is visible. It drives the
// choice between triggering a handoff (real scheduler-stuck), surfacing a
// provider error to the user, or treating the situation as still-in-progress.
type stuckSessionKind int

const (
	stuckKindUnknown       stuckSessionKind = iota // classification failed (SDK error, etc.)
	stuckKindNoAssistant                           // no assistant message at all after last user — real #21173 stuck
	stuckKindProviderError                         // assistant message exists with Error.Name set — upstream provider failed
	stuckKindNoFreshNoErr                          // assistant exists but no fresh reply and no error — treat like stuck
)

// handoffBreakerWindow is the sliding window used by the handoff circuit breaker.
// If a thread accrues ≥handoffBreakerMaxInWindow handoffs within this window,
// further handoffs are short-circuited with a different user-facing notice.
const (
	handoffBreakerWindow      = 10 * time.Minute
	handoffBreakerMaxInWindow = 2
)

// classifyStuckSession inspects the session's message history to distinguish
// between "true scheduler-stuck" (handoff warranted), "provider/API error"
// (surface error, do NOT handoff), and "inconclusive".
//
// providerError gives a short human-readable summary of the upstream error
// (error name + optional message) when kind == stuckKindProviderError.
func (c *Client) classifyStuckSession(ctx context.Context, sessionID string) (kind stuckSessionKind, providerError string, err error) {
	messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{})
	if err != nil {
		return stuckKindUnknown, "", err
	}
	if messages == nil {
		return stuckKindNoAssistant, "", nil
	}
	lastUserIdx := -1
	for i, msg := range *messages {
		if msg.Info.Role == opencode.MessageRoleUser {
			lastUserIdx = i
		}
	}
	sawAssistant := false
	for i := len(*messages) - 1; i > lastUserIdx; i-- {
		msg := (*messages)[i]
		if msg.Info.Role != opencode.MessageRoleAssistant {
			continue
		}
		sawAssistant = true
		if u, ok := msg.Info.AsUnion().(opencode.AssistantMessage); ok {
			if name := string(u.Error.Name); name != "" {
				summary := name
				// Try to extract the embedded message if provider returned one.
				if raw := u.Error.JSON.RawJSON(); raw != "" {
					var probe struct {
						Data struct {
							Message string `json:"message"`
						} `json:"data"`
					}
					if jerr := json.Unmarshal([]byte(raw), &probe); jerr == nil {
						if m := strings.TrimSpace(probe.Data.Message); m != "" {
							if len(m) > 200 {
								m = m[:200] + "…"
							}
							summary = name + ": " + m
						}
					}
				}
				return stuckKindProviderError, summary, nil
			}
		}
		// Retry parts: opencode keeps retrying transient upstream failures
		// (model unavailable / rate-limited / no available channel). These do
		// not set AssistantMessage.Error.Name, so detect them via parts of
		// type "retry" and surface the upstream message instead of handing off.
		if summary, ok := retryPartSummary(msg.Parts); ok {
			return stuckKindProviderError, summary, nil
		}
	}
	if !sawAssistant {
		return stuckKindNoAssistant, "", nil
	}
	return stuckKindNoFreshNoErr, "", nil
}

// retryPartSummary scans message parts for an upstream retry part
// (PartRetryPart, type=="retry") and returns a human-readable summary of the
// highest-attempt retry seen. ok is false when no retry part is present.
func retryPartSummary(parts []opencode.Part) (summary string, ok bool) {
	bestAttempt := -1
	bestMsg := ""
	for _, part := range parts {
		if rp, isRetry := part.AsUnion().(opencode.PartRetryPart); isRetry {
			attempt := int(rp.Attempt)
			if attempt < bestAttempt {
				continue
			}
			bestAttempt = attempt
			bestMsg = strings.TrimSpace(rp.Error.Data.Message)
			if bestMsg == "" {
				bestMsg = strings.TrimSpace(string(rp.Error.Name))
			}
		}
	}
	if bestAttempt < 0 {
		return "", false
	}
	s := fmt.Sprintf("上游模型重试 %d 次仍失败", bestAttempt)
	if bestMsg != "" {
		if len(bestMsg) > 200 {
			bestMsg = bestMsg[:200] + "…"
		}
		s += ": " + bestMsg
	}
	return s, true
}

// recordHandoffAttempt appends 'now' to the thread's handoff history, drops
// entries older than handoffBreakerWindow, and reports whether the breaker
// should trip (i.e. ≥handoffBreakerMaxInWindow in the window *including* the
// just-recorded attempt).
func (c *Client) recordHandoffAttempt(threadID string) (tripped bool, recentCount int) {
	if threadID == "" {
		return false, 0
	}
	now := time.Now()
	cutoff := now.Add(-handoffBreakerWindow)
	var history []time.Time
	if v, ok := c.recentHandoffs.Load(threadID); ok {
		if h, ok2 := v.([]time.Time); ok2 {
			history = h
		}
	}
	filtered := history[:0:0]
	for _, t := range history {
		if t.After(cutoff) {
			filtered = append(filtered, t)
		}
	}
	filtered = append(filtered, now)
	c.recentHandoffs.Store(threadID, filtered)
	return len(filtered) >= handoffBreakerMaxInWindow, len(filtered)
}

// probeSessionStillBusy returns true when the session shows signs of liveness
// since the previous probe. Liveness is any of:
//   - at least one ToolPart in pending/running state after the last user turn
//   - message count / last assistant message id / last assistant text length
//     changed since the previous snapshot (covers pure-thinking reasoning
//     models and provider-only text streaming with no tool calls)
//   - first probe for this session (no baseline yet): treated as busy so the
//     idle branch always requires at least two probes before declaring stuck.
//
// This is used by the streaming ticker to distinguish genuine scheduler-stuck
// sessions from sessions that are merely in a long prefill / thinking gap.
func (c *Client) probeSessionStillBusy(ctx context.Context, sessionID string) (bool, error) {
	messages, err := c.sdk.Session.Messages(ctx, sessionID, opencode.SessionMessagesParams{})
	if err != nil {
		return false, err
	}
	if messages == nil {
		return false, nil
	}
	lastUserIdx := -1
	for i, msg := range *messages {
		if msg.Info.Role == opencode.MessageRoleUser {
			lastUserIdx = i
		}
	}
	runningTool := false
	lastAssistantID := ""
	lastAssistantTextLen := 0
	maxRetry := -1
	for i := len(*messages) - 1; i > lastUserIdx; i-- {
		msg := (*messages)[i]
		if msg.Info.Role != opencode.MessageRoleAssistant {
			continue
		}
		if lastAssistantID == "" {
			lastAssistantID = msg.Info.ID
			lastAssistantTextLen = len(extractTextFromSessionParts(msg.Parts))
		}
		for _, part := range msg.Parts {
			if tp, ok := part.AsUnion().(opencode.ToolPart); ok {
				switch strings.ToLower(string(tp.State.Status)) {
				case "pending", "running":
					runningTool = true
				}
			}
			if rp, ok := part.AsUnion().(opencode.PartRetryPart); ok {
				if a := int(rp.Attempt); a > maxRetry {
					maxRetry = a
				}
			}
		}
	}

	// Upstream is stuck retrying: each retry adds a new part so the activity
	// signature keeps changing, which would otherwise read as "busy" forever.
	// Once retries reach the limit and no tool is actively running, report
	// not-busy so the idle path can classify it as a provider error (and the
	// streaming handler's retry handler can surface it) instead of extending.
	if maxRetry >= maxRetryAttempts && !runningTool {
		return false, nil
	}

	sig := fmt.Sprintf("%d|%s|%d", len(*messages), lastAssistantID, lastAssistantTextLen)
	prev, hadPrev := c.probeSnapshots.Load(sessionID)
	c.probeSnapshots.Store(sessionID, sessionProbeSnapshot{sig: sig, at: time.Now()})

	if runningTool {
		return true, nil
	}
	if !hadPrev {
		// No baseline yet; be conservative so a single idle timeout never triggers
		// handoff on its own.
		return true, nil
	}
	if snap, ok := prev.(sessionProbeSnapshot); ok && snap.sig != sig {
		return true, nil
	}
	return false, nil
}

func extractTextFromSessionParts(parts []opencode.Part) string {
	if len(parts) == 0 {
		return ""
	}

	textParts := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts)*2)
	appendUnique := func(text string) {
		text = strings.TrimSpace(text)
		if text == "" {
			return
		}
		if _, exists := seen[text]; exists {
			return
		}
		seen[text] = struct{}{}
		textParts = append(textParts, text)
	}
	for _, part := range parts {
		appendUnique(part.Text)

		appendUnique(extractTextFromPartState(part.State))

		switch p := part.AsUnion().(type) {
		case opencode.TextPart:
			appendUnique(p.Text)
		case opencode.ToolPart:
			appendUnique(p.State.Output)
			appendUnique(p.State.Error)
		}
	}

	return strings.TrimSpace(strings.Join(textParts, "\n"))
}

func extractTextFromPartState(state interface{}) string {
	if state == nil {
		return ""
	}

	collectFromMap := func(m map[string]interface{}) string {
		keys := []string{"output", "stdout", "stderr", "result", "error", "text", "content", "message"}
		chunks := make([]string, 0, len(keys))
		for _, k := range keys {
			if v, ok := m[k]; ok {
				switch typed := v.(type) {
				case string:
					if strings.TrimSpace(typed) != "" {
						chunks = append(chunks, strings.TrimSpace(typed))
					}
				case []interface{}:
					for _, item := range typed {
						if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
							chunks = append(chunks, strings.TrimSpace(s))
						}
					}
				}
			}
		}
		return strings.TrimSpace(strings.Join(chunks, "\n"))
	}

	switch typed := state.(type) {
	case opencode.ToolPartState:
		chunks := make([]string, 0, 2)
		if strings.TrimSpace(typed.Output) != "" {
			chunks = append(chunks, strings.TrimSpace(typed.Output))
		}
		if strings.TrimSpace(typed.Error) != "" {
			chunks = append(chunks, strings.TrimSpace(typed.Error))
		}
		if len(chunks) > 0 {
			return strings.Join(chunks, "\n")
		}
		if raw := strings.TrimSpace(typed.JSON.RawJSON()); raw != "" {
			var m map[string]interface{}
			if err := json.Unmarshal([]byte(raw), &m); err == nil {
				return collectFromMap(m)
			}
		}
	case map[string]interface{}:
		return collectFromMap(typed)
	case string:
		return strings.TrimSpace(typed)
	}

	return ""
}

// estimateTokens 估算文本的token数量
// 简单实现：中文字符按1.5倍计算，英文单词按1个token计算
func estimateTokens(text string) int {
	if text == "" {
		return 0
	}

	runes := []rune(text)
	tokens := 0
	inWord := false

	for _, r := range runes {
		// 中文字符（CJK统一表意文字）
		if r >= 0x4E00 && r <= 0x9FFF {
			tokens += 2 // 中文字符通常占用更多token
		} else if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			// 英文字母和数字，按单词计数
			if !inWord {
				tokens++
				inWord = true
			}
		} else {
			inWord = false
			// 标点符号等
			if r != ' ' && r != '\t' && r != '\n' {
				tokens++
			}
		}
	}

	// 添加一些开销（系统提示词、格式化等）
	return int(float64(tokens) * 1.3)
}

// getMaxContextLength 获取session的最大上下文长度
func (c *Client) getMaxContextLength(sessionID string) int {
	// 1. 优先从 capabilityCache 查找，capabilityCache 直接来自 opencode 配置文件，最准确
	c.providerCacheMu.RLock()
	capMap := c.capabilityCache
	defaultModel := c.defaultModelHint
	c.providerCacheMu.RUnlock()

	if len(capMap) > 0 {
		// 优先使用 session 的 model override
		if override, ok := c.getSessionModelOverride(sessionID); ok {
			pid := strings.ToLower(strings.TrimSpace(override.ProviderID.Value))
			mid := strings.ToLower(strings.TrimSpace(override.ModelID.Value))
			if pid != "" && mid != "" {
				if cap, ok := capMap[pid+"/"+mid]; ok && cap.ContextLength > 0 {
					return cap.ContextLength
				}
			}
		}
		// 回落到默认模型
		if defaultModel != nil {
			pid := strings.ToLower(strings.TrimSpace(defaultModel.ProviderID.Value))
			mid := strings.ToLower(strings.TrimSpace(defaultModel.ModelID.Value))
			if pid != "" && mid != "" {
				if cap, ok := capMap[pid+"/"+mid]; ok && cap.ContextLength > 0 {
					return cap.ContextLength
				}
			}
		}
	}

	// 2. 从 modelConfig 缓存中获取（作为后备，值来自 capabilityCache 查询结果）
	if cfg, ok := c.modelConfig.Load(sessionID); ok {
		modelCfg := cfg.(*ModelConfig)
		if modelCfg.ContextLength > 0 {
			return modelCfg.ContextLength
		}
	}

	// 3. 返回保守默认值
	return DefaultMaxTokens
}

// fetchAndCacheModelConfig 获取并缓存session的模型配置
func (c *Client) fetchAndCacheModelConfig(ctx context.Context, sessionID string) {
	// 从 capabilityCache 查找该 session 对应模型的真实上下文长度。
	// 这比 guessContextLengthFromSession 准确，因为 capabilityCache 直接来自 opencode 配置文件。
	ctxLen := 0

	c.providerCacheMu.RLock()
	capMap := c.capabilityCache
	defaultModel := c.defaultModelHint
	c.providerCacheMu.RUnlock()

	if len(capMap) > 0 {
		if override, ok := c.getSessionModelOverride(sessionID); ok {
			pid := strings.ToLower(strings.TrimSpace(override.ProviderID.Value))
			mid := strings.ToLower(strings.TrimSpace(override.ModelID.Value))
			if pid != "" && mid != "" {
				if cap, ok := capMap[pid+"/"+mid]; ok && cap.ContextLength > 0 {
					ctxLen = cap.ContextLength
				}
			}
		}
		if ctxLen == 0 && defaultModel != nil {
			pid := strings.ToLower(strings.TrimSpace(defaultModel.ProviderID.Value))
			mid := strings.ToLower(strings.TrimSpace(defaultModel.ModelID.Value))
			if pid != "" && mid != "" {
				if cap, ok := capMap[pid+"/"+mid]; ok && cap.ContextLength > 0 {
					ctxLen = cap.ContextLength
				}
			}
		}
	}

	config := &ModelConfig{
		LastUpdated:   time.Now(),
		ContextLength: ctxLen, // 0 = 未知，getMaxContextLength 会继续查 capabilityCache
	}

	c.modelConfig.Store(sessionID, config)
	if ctxLen > 0 {
		log.Printf("opencode: cached model config for session %s, context length: %d (from provider catalog)",
			sessionID[:8], config.ContextLength)
	} else {
		log.Printf("opencode: cached model config for session %s, context length unknown (will use provider catalog fallback)",
			sessionID[:8])
	}
}

// GetTokenCount 获取指定session的token使用量
func (c *Client) GetTokenCount(sessionID string) int {
	tokens, ok := c.tokenCount.Load(sessionID)
	if !ok {
		return 0
	}
	return tokens.(int)
}

// UpdateTokenCount 以 step-finish 事件的真实 inputTokens 覆盖当前session的token计数。
// inputTokens 是本轮请求实际使用的输入上下文大小，由 API 返回，比字符估算准确得多。
func (c *Client) UpdateTokenCount(sessionID string, inputTokens int) {
	if sessionID == "" || inputTokens <= 0 {
		return
	}
	c.tokenCount.Store(sessionID, inputTokens)
	log.Printf("opencode: 📊 token count updated from step-finish: session=%s, inputTokens=%d",
		sessionID[:min(8, len(sessionID))], inputTokens)
}

// GetContextUsage 获取session的上下文使用率
func (c *Client) GetContextUsage(sessionID string) float64 {
	tokens := c.GetTokenCount(sessionID)
	maxTokens := c.getMaxContextLength(sessionID)
	if maxTokens == 0 {
		return 0
	}
	return float64(tokens) / float64(maxTokens)
}

// ========== 重试机制 ==========

// isRetryableError 判断错误是否可以重试
func (c *Client) isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	errStr := err.Error()
	for _, keyword := range c.retryConfig.RetryableErrors {
		if strings.Contains(strings.ToLower(errStr), strings.ToLower(keyword)) {
			return true
		}
	}
	return false
}

// calculateBackoff 计算指数退避延迟
func (c *Client) calculateBackoff(attempt int) time.Duration {
	delay := c.retryConfig.InitialDelay * time.Duration(1<<uint(attempt))
	if delay > c.retryConfig.MaxDelay {
		delay = c.retryConfig.MaxDelay
	}
	// 添加随机抖动防止惊群效应
	jitter := time.Duration(rand.Int63n(int64(delay / 4)))
	return delay + jitter
}

// sendPromptOnce 发送一次 prompt，不做内层重试，且超时由调用方 ctx 决定。
// cron 任务由调度器统一重试；内层再重试会让同一会话被连续占用，且每次尝试
// 都独占 c.timeout（默认 20 分钟），叠加后远超任务超时，导致后续 tick 全部
// 撞上 busy。
func (c *Client) sendPromptOnce(ctx context.Context, sessionID string, parts []opencode.SessionPromptParamsPartUnion, modelOverride *opencode.SessionPromptParamsModel, sourceMessageID ...string) (*opencode.SessionPromptResponse, error) {
	params := opencode.SessionPromptParams{Parts: opencode.F(parts)}
	if len(sourceMessageID) > 0 {
		params.MessageID = opencode.F(sourceMessageID[0])
	}
	if modelOverride != nil {
		params.Model = opencode.F(*modelOverride)
	}
	return c.sdk.Session.Prompt(ctx, sessionID, params, option.WithMaxRetries(0))
}

// sendPromptWithRetry 带重试的发送消息
func (c *Client) sendPromptWithRetry(ctx context.Context, sessionID string, parts []opencode.SessionPromptParamsPartUnion, modelOverride *opencode.SessionPromptParamsModel, sourceMessageID ...string) (*opencode.SessionPromptResponse, error) {
	if len(sourceMessageID) > 0 {
		params := opencode.SessionPromptParams{Parts: opencode.F(parts), MessageID: opencode.F(sourceMessageID[0])}
		if modelOverride != nil {
			params.Model = opencode.F(*modelOverride)
		}
		promptCtx, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		return c.sdk.Session.Prompt(promptCtx, sessionID, params, option.WithMaxRetries(0))
	}
	var lastErr error

	for attempt := 0; attempt <= c.retryConfig.MaxRetries; attempt++ {
		if attempt > 0 {
			delay := c.calculateBackoff(attempt - 1)
			log.Printf("opencode: retry attempt %d/%d for session %s after %v delay",
				attempt, c.retryConfig.MaxRetries, sessionID[:8], delay)

			// 等待重试延迟，不检查外部context（它可能已超时）
			time.Sleep(delay)
		}

		// 为每次尝试创建独立的context，避免前一次超时影响下一次
		attemptCtx, cancel := context.WithTimeout(context.Background(), c.timeout)

		params := opencode.SessionPromptParams{
			Parts: opencode.F(parts),
		}
		if modelOverride != nil {
			params.Model = opencode.F(*modelOverride)
		}

		result, err := c.sdk.Session.Prompt(attemptCtx, sessionID, params)
		cancel()

		if err == nil {
			// 记录响应详情
			if result != nil {
				log.Printf("opencode: received response for session %s - parts: %d, message_id: %s",
					sessionID[:8], len(result.Parts), result.Info.ID)
				// 检查响应是否为空
				if len(result.Parts) == 0 {
					log.Printf("opencode: WARNING - empty response parts for session %s", sessionID[:8])
				}
			} else {
				log.Printf("opencode: WARNING - nil result for session %s", sessionID[:8])
			}
			if attempt > 0 {
				log.Printf("opencode: retry succeeded on attempt %d for session %s", attempt, sessionID[:8])
			}
			// Record success so the circuit breaker can close/recover for this model.
			if c.breaker != nil && modelOverride != nil {
				c.breaker.RecordSuccess(modelOverride.ProviderID.Value, modelOverride.ModelID.Value)
			}
			return result, nil
		}

		lastErr = err

		// 判断是否可重试
		if !c.isRetryableError(err) {
			log.Printf("opencode: non-retryable error for session %s: %v", sessionID[:8], err)
			return nil, err
		}

		log.Printf("opencode: retryable error on attempt %d for session %s: %v", attempt, sessionID[:8], err)

		// 如果是最后一次尝试前，给出特别提示
		if attempt == c.retryConfig.MaxRetries {
			log.Printf("opencode: FINAL retry attempt failed for session %s. Task may require user interaction in OpenCode UI.", sessionID[:8])
		}
	}

	return nil, fmt.Errorf("%w: %v", ErrMaxRetriesExceeded, lastErr)
}

// sendPromptAsync 调用 OpenCode 的 prompt_async 接口，立即返回，由事件流提供结果
func (c *Client) sendPromptAsync(ctx context.Context, sessionID string, parts []opencode.SessionPromptParamsPartUnion, modelOverride *opencode.SessionPromptParamsModel, sourceMessageID ...string) error {
	if c.endpoint == "" {
		return fmt.Errorf("opencode: prompt_async unavailable: missing endpoint")
	}

	params := opencode.SessionPromptParams{
		Parts: opencode.F(parts),
	}
	if len(sourceMessageID) > 0 {
		params.MessageID = opencode.F(sourceMessageID[0])
	}
	if modelOverride != nil {
		params.Model = opencode.F(*modelOverride)
	}
	if c.directory != "" {
		params.Directory = opencode.F(c.directory)
	}

	body, err := json.Marshal(params)
	if err != nil {
		return fmt.Errorf("opencode: prompt_async marshal: %w", err)
	}

	promptURL, err := url.JoinPath(c.endpoint, "session", sessionID, "prompt_async")
	if err != nil {
		promptURL = fmt.Sprintf("%s/session/%s/prompt_async", strings.TrimRight(c.endpoint, "/"), sessionID)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, promptURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("opencode: prompt_async request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("opencode: prompt_async do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusAccepted {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("opencode: prompt_async unexpected status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	log.Printf("opencode: prompt_async accepted for session %s (status=%d)", sessionID[:8], resp.StatusCode)
	return nil
}

// ========== 请求去重 ==========

// generateRequestHash 生成请求的唯一hash
// 注意：流式(Streaming=true)和非流式请求产生不同的 hash，防止压缩重试被误判为重复。
func generateRequestHash(payload MessagePayload) string {
	streaming := "0"
	if payload.Streaming {
		streaming = "1"
	}
	data := fmt.Sprintf("%s|%s|%s|%s|%s", payload.Channel, payload.UserID, payload.ThreadID, payload.Content, streaming)
	if payload.capture != nil {
		data = payload.capture.ID + "|" + streaming
	}
	hash := sha256.Sum256([]byte(data))
	return hex.EncodeToString(hash[:16]) // 使用前16字节
}

// checkAndMarkRequest 检查请求是否重复，如果不重复则标记为处理中
func (c *Client) checkAndMarkRequest(hash string) (*RequestRecord, bool) {
	now := time.Now()

	// 检查是否存在
	if val, ok := c.requestCache.Load(hash); ok {
		record := val.(*RequestRecord)
		// 检查是否在时间窗口内
		if now.Sub(record.Timestamp) < RequestDeduplicationWindow {
			if record.InFlight {
				// 正在处理中，返回重复（真正的重复请求）
				log.Printf("opencode: duplicate request detected (in-flight), age: %v", now.Sub(record.Timestamp))
				return record, true
			}
			// 已完成的请求，不认为是重复（允许用户再次发送相同消息）
			// 只返回缓存的响应以加快响应速度
			log.Printf("opencode: returning cached response (request completed %v ago)", now.Sub(record.Timestamp))
			return record, true
		}
		// 超出时间窗口，可以重新处理
	}

	// 标记为处理中
	record := &RequestRecord{
		Hash:      hash,
		Timestamp: now,
		InFlight:  true,
	}
	c.requestCache.Store(hash, record)
	return record, false
}

// completeRequest 完成请求并缓存结果
func (c *Client) completeRequest(hash string, response Response) {
	if val, ok := c.requestCache.Load(hash); ok {
		record := val.(*RequestRecord)
		record.Response = response
		record.InFlight = false
		record.Timestamp = time.Now() // 更新时间戳
		c.requestCache.Store(hash, record)
	}
}

// failRequest 标记请求失败
func (c *Client) failRequest(hash string) {
	c.requestCache.Delete(hash)
}

// StorePendingQuestion stores a question for later answering
func (c *Client) StorePendingQuestion(q *Question) {
	c.pendingQuestionsMu.Lock()
	defer c.pendingQuestionsMu.Unlock()
	c.pendingQuestions.Store(q.ID, q)
	c.pendingQuestionsRevision++
}

// GetPendingQuestion retrieves a pending question
func (c *Client) GetPendingQuestion(questionID string) (*Question, bool) {
	val, ok := c.pendingQuestions.Load(questionID)
	if !ok {
		return nil, false
	}
	return val.(*Question), true
}

// GetLatestPendingPermission 获取指定 session 最近的待处理权限请求
// 如果 sessionID 为空，返回任意最近的权限请求
func (c *Client) GetLatestPendingPermission(sessionID string) (*Question, bool) {
	var latest *Question
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		// 只返回权限请求（以 per_ 开头）
		if !strings.HasPrefix(q.ID, "per_") {
			return true
		}
		// 如果指定了 sessionID，只返回该 session 的
		if sessionID != "" && q.SessionID != sessionID {
			return true
		}
		// 找最近创建的
		if latest == nil || q.CreatedAt.After(latest.CreatedAt) {
			latest = q
		}
		return true
	})
	if latest != nil {
		return latest, true
	}
	return nil, false
}

// GetLatestPendingQuestion 获取指定 session 最近的待处理问题（非权限请求）
// 如果 sessionID 为空，返回任意最近的问题
func (c *Client) GetLatestPendingQuestion(sessionID string) (*Question, bool) {
	var latest *Question
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		// 排除权限请求（以 per_ 开头）
		if strings.HasPrefix(q.ID, "per_") {
			return true
		}
		// 如果指定了 sessionID，只返回该 session 的
		if sessionID != "" && q.SessionID != sessionID {
			return true
		}
		// 找最近创建的
		if latest == nil || q.CreatedAt.After(latest.CreatedAt) {
			latest = q
		}
		return true
	})
	if latest != nil {
		return latest, true
	}
	return nil, false
}

// CountPendingPermissions returns how many pending permissions exist for a session.
func (c *Client) CountPendingPermissions(sessionID string) int {
	count := 0
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		if strings.HasPrefix(q.ID, "per_") && q.SessionID == sessionID {
			count++
		}
		return true
	})
	return count
}

// GetAllPendingPermissionIDs returns all pending permission IDs for a session.
func (c *Client) GetAllPendingPermissionIDs(sessionID string) []string {
	var ids []string
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		if strings.HasPrefix(q.ID, "per_") && q.SessionID == sessionID {
			ids = append(ids, q.ID)
		}
		return true
	})
	return ids
}

// HasPendingPermissions returns true if there is at least one pending permission
// for the given session.
func (c *Client) HasPendingPermissions(sessionID string) bool {
	found := false
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		if strings.HasPrefix(q.ID, "per_") && q.SessionID == sessionID {
			found = true
			return false // stop iteration
		}
		return true
	})
	return found
}

// GetOldestPendingPermission returns the earliest-created pending permission
// for a session (FIFO order). Used by WeChat's sequential permission flow.
func (c *Client) GetOldestPendingPermission(sessionID string) (*Question, bool) {
	var oldest *Question
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		if !strings.HasPrefix(q.ID, "per_") {
			return true
		}
		if sessionID != "" && q.SessionID != sessionID {
			return true
		}
		if oldest == nil || q.CreatedAt.Before(oldest.CreatedAt) {
			oldest = q
		}
		return true
	})
	if oldest != nil {
		return oldest, true
	}
	return nil, false
}

// GetOldestPendingQuestion returns the earliest-created pending question
// (non-permission) for a session (FIFO order). Used by WeChat's sequential
// question flow.
func (c *Client) GetOldestPendingQuestion(sessionID string) (*Question, bool) {
	var oldest *Question
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		if strings.HasPrefix(q.ID, "per_") {
			return true
		}
		if sessionID != "" && q.SessionID != sessionID {
			return true
		}
		if oldest == nil || q.CreatedAt.Before(oldest.CreatedAt) {
			oldest = q
		}
		return true
	})
	if oldest != nil {
		return oldest, true
	}
	return nil, false
}

// GetOldestPendingPrompt returns the earliest-created pending permission OR
// question for a session (FIFO order, unified). Used by WeChat's blocking
// prompt flow to determine if any prompt is blocking the session.
func (c *Client) GetOldestPendingPrompt(sessionID string) (*Question, bool) {
	var oldest *Question
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		if sessionID != "" && q.SessionID != sessionID {
			return true
		}
		if oldest == nil || q.CreatedAt.Before(oldest.CreatedAt) {
			oldest = q
		}
		return true
	})
	if oldest != nil {
		return oldest, true
	}
	return nil, false
}

// CountPendingPrompts returns the total number of pending permissions AND
// questions for a session.
func (c *Client) CountPendingPrompts(sessionID string) int {
	count := 0
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		q := value.(*Question)
		if q.SessionID == sessionID {
			count++
		}
		return true
	})
	return count
}

// ClearPendingQuestionsForSession 删除某个 session 的所有待回答 prompt。
// 会话被 abort 后服务端不会再回复这些 prompt；客户端若继续保留，后续的
// pending-question guard 会一直认为会话在等用户输入，从而跳过所有 idle 检查。
func (c *Client) ClearPendingQuestionsForSession(sessionID string) int {
	if sessionID == "" {
		return 0
	}
	var ids []string
	c.pendingQuestions.Range(func(key, value interface{}) bool {
		if q, ok := value.(*Question); ok && q.SessionID == sessionID {
			ids = append(ids, q.ID)
		}
		return true
	})
	if len(ids) == 0 {
		return 0
	}
	c.pendingQuestionsMu.Lock()
	for _, id := range ids {
		c.pendingQuestions.Delete(id)
	}
	c.pendingQuestionsRevision++
	c.pendingQuestionsMu.Unlock()
	return len(ids)
}

// DeletePendingQuestion removes a pending question
func (c *Client) DeletePendingQuestion(questionID string) {
	c.pendingQuestionsMu.Lock()
	defer c.pendingQuestionsMu.Unlock()
	c.pendingQuestions.Delete(questionID)
	c.pendingQuestionsRevision++
}

// AnswerQuestion submits an answer to a pending question or permission request
func (c *Client) AnswerQuestion(ctx context.Context, questionID string, answer string) error {
	q, ok := c.GetPendingQuestion(questionID)
	if !ok {
		return fmt.Errorf("question not found: %s", questionID)
	}

	if c.endpoint == "" {
		return fmt.Errorf("opencode: answer question unavailable: missing endpoint")
	}

	// 判断是权限请求还是普通问题
	if strings.HasPrefix(questionID, "per_") {
		return c.answerPermission(ctx, q, answer)
	}

	return c.answerNormalQuestion(ctx, q, answer)
}

// RespondToPermission answers a permission request using the canonical English response.
// response must be one of: "once" (allow this time), "reject" (deny), "always" (always allow).
// This bypasses all Chinese text parsing — adapters should resolve their own locale first.
func (c *Client) RespondToPermission(ctx context.Context, permissionID, response string) error {
	switch response {
	case "once", "reject", "always":
	default:
		return fmt.Errorf("invalid permission response %q: must be once/reject/always", response)
	}

	q, ok := c.GetPendingQuestion(permissionID)
	if !ok {
		return fmt.Errorf("permission not found: %s", permissionID)
	}

	directory := q.Directory
	if directory == "" {
		directory = c.directory
	}

	log.Printf("opencode: RespondToPermission - ID=%s, sessionID=%s, response=%s, directory=%s",
		q.ID, q.SessionID, response, directory)

	// HTTP API first (more reliable than SDK)
	if err := c.answerPermissionViaHTTP(ctx, q, response); err != nil {
		// 404 means the permission was already auto-cleaned by the server
		// (e.g. an "always" answer for one permission cascades to clear
		// other permissions for the same directory). Delete the stale
		// local entry and treat it as success.
		if strings.Contains(err.Error(), "404") || strings.Contains(err.Error(), "PermissionNotFoundError") {
			log.Printf("opencode: permission %s already resolved on server (404), cleaning local cache", permissionID)
			c.DeletePendingQuestion(permissionID)
			return nil
		}
		log.Printf("opencode: HTTP permission API failed: %v, falling back to SDK", err)

		var responseParam opencode.SessionPermissionRespondParamsResponse
		switch response {
		case "always":
			responseParam = opencode.SessionPermissionRespondParamsResponseAlways
		case "reject":
			responseParam = opencode.SessionPermissionRespondParamsResponseReject
		default:
			responseParam = opencode.SessionPermissionRespondParamsResponseOnce
		}
		result, sdkErr := c.sdk.Session.Permissions.Respond(ctx, q.SessionID, permissionID,
			opencode.SessionPermissionRespondParams{
				Response:  opencode.F(responseParam),
				Directory: opencode.F(directory),
			})
		if sdkErr != nil {
			return fmt.Errorf("permission respond failed (HTTP: %v, SDK: %w)", err, sdkErr)
		}
		if result != nil {
			log.Printf("opencode: SDK permission respond succeeded, result=%v", *result)
		}
	}

	c.DeletePendingQuestion(permissionID)
	log.Printf("opencode: permission %s answered (%s) for session %s", permissionID, response, q.SessionID[:8])
	return nil
}

// answerPermission 回答权限请求（内部用，by AnswerQuestion path）
func (c *Client) answerPermission(ctx context.Context, q *Question, answer string) error {
	_, responseStr, ok := parsePermissionAnswer(answer)
	if !ok {
		return fmt.Errorf("invalid permission answer (use allow/reject/always), raw=%q bytes=% X", answer, []byte(answer))
	}
	log.Printf("opencode: answerPermission via parsePermissionAnswer - ID=%s, responseStr=%s", q.ID, responseStr)
	return c.RespondToPermission(ctx, q.ID, responseStr)
}

func parsePermissionAnswer(answer string) (opencode.SessionPermissionRespondParamsResponse, string, bool) {
	if strings.Contains(answer, "始终允许") {
		return opencode.SessionPermissionRespondParamsResponseAlways, "always", true
	}
	if strings.Contains(answer, "拒绝") || strings.Contains(answer, "不同意") {
		return opencode.SessionPermissionRespondParamsResponseReject, "reject", true
	}
	if strings.Contains(answer, "允许") || strings.Contains(answer, "同意") || strings.Contains(answer, "确认") {
		return opencode.SessionPermissionRespondParamsResponseOnce, "once", true
	}

	normalized := normalizePermissionAnswer(answer)
	if normalized == "" {
		log.Printf("opencode: permission answer parse failed: empty normalized answer, raw=%q, bytes=% X", answer, []byte(answer))
		return "", "", false
	}

	allowTokens := []string{"1", "allow", "yes", "允许", "同意", "确认", "ok", "okay", "y", "可以", "行", "鍏佽", "鍚屾剰", "纭", "鍙互"}
	rejectTokens := []string{"2", "deny", "no", "拒绝", "不同意", "取消", "n", "鎷掔粷", "涓嶅悓鎰", "鍙栨秷"}
	alwaysTokens := []string{"3", "always", "始终允许", "始终", "一直允许", "总是允许", "濮嬬粓鍏佽", "濮嬬粓", "涓€鐩村厑璁", "鎬绘槸鍏佽"}

	if containsAnyToken(normalized, alwaysTokens) {
		return opencode.SessionPermissionRespondParamsResponseAlways, "always", true
	}
	if containsAnyToken(normalized, rejectTokens) {
		return opencode.SessionPermissionRespondParamsResponseReject, "reject", true
	}
	if containsAnyToken(normalized, allowTokens) {
		return opencode.SessionPermissionRespondParamsResponseOnce, "once", true
	}

	// 兜底：先判定否定，再判定允许，避免“不允许”被误判为允许。
	if strings.Contains(normalized, "不允许") || strings.Contains(normalized, "拒绝") || strings.Contains(normalized, "不同意") || strings.Contains(normalized, "涓嶅厑璁") || strings.Contains(normalized, "鎷掔粷") {
		return opencode.SessionPermissionRespondParamsResponseReject, "reject", true
	}
	if strings.Contains(normalized, "始终") || strings.Contains(normalized, "always") || strings.Contains(normalized, "濮嬬粓") {
		return opencode.SessionPermissionRespondParamsResponseAlways, "always", true
	}
	if strings.Contains(normalized, "允许") || strings.Contains(normalized, "同意") || strings.Contains(normalized, "确认") || strings.Contains(normalized, "鍏佽") || strings.Contains(normalized, "鍚屾剰") {
		return opencode.SessionPermissionRespondParamsResponseOnce, "once", true
	}

	log.Printf("opencode: permission answer parse failed: raw=%q normalized=%q bytes=% X", answer, normalized, []byte(answer))

	return "", "", false
}

func normalizePermissionAnswer(answer string) string {
	answerLower := strings.TrimSpace(strings.ToLower(answer))
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || unicode.IsPunct(r) || unicode.IsSymbol(r) || unicode.IsControl(r) {
			return -1
		}
		switch r {
		case ' ', '\t', '\n', '\r', '，', ',', '。', '.', '！', '!', '？', '?', '：', ':', ';', '；', '（', '）', '(', ')', '“', '”', '"', '\'', '、':
			return -1
		case '\u200b', '\u200c', '\u200d', '\ufeff':
			return -1
		default:
			return r
		}
	}, answerLower)
}

func containsAnyToken(text string, tokens []string) bool {
	for _, token := range tokens {
		t := normalizePermissionAnswer(token)
		if t != "" && strings.Contains(text, t) {
			return true
		}
	}
	return false
}

// answerPermissionViaHTTP 直接调用 HTTP API（与 Python 版本一致）
func (c *Client) answerPermissionViaHTTP(ctx context.Context, q *Question, response string) error {
	if c.endpoint == "" {
		return fmt.Errorf("opencode: answer permission via HTTP unavailable: missing endpoint")
	}

	// 构造 URL：POST /session/{sessionID}/permissions/{permissionID}
	permissionURL := fmt.Sprintf("%s/session/%s/permissions/%s", c.endpoint, q.SessionID, q.ID)

	payload := map[string]interface{}{
		"response": response,
	}
	// 使用 Question 中保存的 directory，如果为空则使用 client 的默认 directory
	directory := q.Directory
	if directory == "" {
		directory = c.directory
	}
	// ⚠️ 注意：只在 payload 中发送 directory，不要在 query string 中重复
	if directory != "" {
		payload["directory"] = directory
	}

	log.Printf("opencode: HTTP permission API - URL=%s, payload=%+v", permissionURL, payload)

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("opencode: permission HTTP marshal: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, permissionURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("opencode: permission HTTP request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	// 不在 query string 中发送 directory，Python 也没有这样做

	log.Printf("opencode: HTTP permission request - URL=%s, method=POST, body=%s",
		req.URL.String(), string(body))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("opencode: permission HTTP do: %w", err)
	}
	defer resp.Body.Close()

	log.Printf("opencode: HTTP permission response - status=%d", resp.StatusCode)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("opencode: permission HTTP unexpected status %d: %s",
			resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	c.DeletePendingQuestion(q.ID)
	log.Printf("opencode: answered permission %s for session %s via HTTP API", q.ID, q.SessionID[:8])
	return nil
}

// answerNormalQuestion 回答普通问题
// API 端点: POST /question/:requestID/reply with body {"answers": [[答案1], [答案2], ...]}
// answers 是一个二维数组：每个子数组对应一个 question 的答案（多选可以有多个元素）
//
// 答案格式支持:
// - 简单格式: "1" - 为第一个问题选择选项1
// - 多问题格式: "1;2,3;1" - 用分号分隔不同问题的答案，用逗号分隔多选答案
// - 标签格式: "纯HTML页面;API接口请求;GPU利用率,显存使用情况"
func (c *Client) answerNormalQuestion(ctx context.Context, q *Question, answer string) error {
	// 根据问题 ID 类型选择不同的回答方式
	// que_xxx: 使用 /question/:id/reply 端点
	// 其他: 使用 /session/:id/message/:messageID/answer 端点

	var answerURL string
	var payload map[string]interface{}

	if strings.HasPrefix(q.ID, "que_") {
		// 新版问题格式，使用 /question/:id/reply 端点
		answerURL = fmt.Sprintf("%s/question/%s/reply", c.endpoint, q.ID)

		// 解析答案
		var allAnswers [][]string

		// 检查是否使用分号分隔多个问题的答案
		if strings.Contains(answer, ";") {
			// 多问题格式: "1;2,3;1"
			questionAnswers := strings.Split(answer, ";")
			for idx, qa := range questionAnswers {
				var answerItems []string
				if strings.Contains(qa, ",") {
					// 多选答案
					for _, item := range strings.Split(qa, ",") {
						if trimmed := strings.TrimSpace(item); trimmed != "" {
							answerItems = append(answerItems, c.resolveAnswerOption(q, idx, trimmed))
						}
					}
				} else {
					// 单选答案
					if trimmed := strings.TrimSpace(qa); trimmed != "" {
						answerItems = []string{c.resolveAnswerOption(q, idx, trimmed)}
					}
				}
				if len(answerItems) > 0 {
					allAnswers = append(allAnswers, answerItems)
				}
			}
		} else if strings.Contains(answer, ",") {
			// 单问题多选格式: "选项1,选项2"
			var answerItems []string
			for _, item := range strings.Split(answer, ",") {
				if trimmed := strings.TrimSpace(item); trimmed != "" {
					answerItems = append(answerItems, c.resolveAnswerOption(q, 0, trimmed))
				}
			}
			allAnswers = [][]string{answerItems}
		} else {
			// 单问题单选格式: "1" 或 "选项1"
			resolved := c.resolveAnswerOption(q, 0, strings.TrimSpace(answer))
			allAnswers = [][]string{{resolved}}
		}

		payload = map[string]interface{}{
			"answers": allAnswers,
		}
		log.Printf("opencode: answering question %s via /question/reply endpoint, answers=%v", q.ID, allAnswers)
	} else {
		// 旧版格式，使用 /session/:id/message/:messageID/answer 端点
		answerURL = fmt.Sprintf("%s/session/%s/message/%s/answer", c.endpoint, q.SessionID, q.MessageID)
		payload = map[string]interface{}{
			"answer": answer,
		}
		log.Printf("opencode: answering question %s via /session/message/answer endpoint", q.ID)
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("opencode: answer marshal: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, answerURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("opencode: answer request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("opencode: answer do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("opencode: answer unexpected status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	c.DeletePendingQuestion(q.ID)
	log.Printf("opencode: answered question %s for session %s", q.ID, q.SessionID[:8])
	return nil
}

// resolveAnswerOption 将用户输入的答案（可能是数字索引）解析为实际选项标签
// questionIndex: 第几个子问题 (0-based)
// input: 用户输入，可能是 "1" 或 "纯HTML页面" 等
func (c *Client) resolveAnswerOption(q *Question, questionIndex int, input string) string {
	input = strings.TrimSpace(input)
	if input == "" {
		return ""
	}

	log.Printf("opencode: resolveAnswerOption - qID: %s, questionIndex: %d, input: '%s', hasQuestions: %d, hasSimpleOptions: %d",
		q.ID, questionIndex, input, len(q.Questions), len(q.Options))

	// 优先使用新版 Questions 数组
	if len(q.Questions) > 0 {
		if questionIndex >= len(q.Questions) {
			log.Printf("opencode: questionIndex %d out of range (has %d questions), returning original input", questionIndex, len(q.Questions))
			return input
		}

		qi := q.Questions[questionIndex]

		// 尝试将输入解析为数字
		if idx, err := strconv.Atoi(input); err == nil {
			// 数字索引是 1-based
			if idx >= 1 && idx <= len(qi.Options) {
				result := qi.Options[idx-1].Label
				log.Printf("opencode: converted number %d -> '%s'", idx, result)
				return result
			} else {
				log.Printf("opencode: number %d out of range (1-%d)", idx, len(qi.Options))
			}
		}

		// 如果不是有效的数字，检查是否是有效的选项标签
		for _, opt := range qi.Options {
			if strings.EqualFold(opt.Label, input) {
				log.Printf("opencode: matched option label '%s'", opt.Label)
				return opt.Label
			}
		}
	}

	// 回退到简化 Options 数组（旧格式兼容）
	if len(q.Options) > 0 {
		// 如果 questionIndex 为 0，尝试使用简化选项
		if questionIndex == 0 {
			if idx, err := strconv.Atoi(input); err == nil {
				if idx >= 1 && idx <= len(q.Options) {
					result := q.Options[idx-1]
					log.Printf("opencode: converted number %d -> '%s' (simple options)", idx, result)
					return result
				}
			}
			for _, opt := range q.Options {
				if strings.EqualFold(opt, input) {
					log.Printf("opencode: matched simple option '%s'", opt)
					return opt
				}
			}
		}
	}

	// 无法解析，返回原始输入
	log.Printf("opencode: could not resolve input '%s', returning original", input)
	return input
}

// cleanupRequestCache 定期清理过期的请求缓存
func (c *Client) cleanupRequestCache() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		now := time.Now()
		c.requestCache.Range(func(key, value interface{}) bool {
			record := value.(*RequestRecord)
			if now.Sub(record.Timestamp) > RequestDeduplicationWindow {
				c.requestCache.Delete(key)
			}
			return true
		})
	}
}

// ========== Skill提示 ==========

// refreshSkillCache 刷新可用skill缓存
func (c *Client) refreshSkillCache(ctx context.Context) {
	agents, err := c.ListAgents(ctx)
	if err != nil {
		log.Printf("opencode: failed to refresh skill cache: %v", err)
		return
	}

	c.skillCacheMu.Lock()
	defer c.skillCacheMu.Unlock()

	c.skillHintCache = make([]string, 0, len(agents))
	for _, agent := range agents {
		hint := agent.Name
		if agent.Description != "" {
			hint = fmt.Sprintf("%s (%s)", agent.Name, agent.Description)
		}
		c.skillHintCache = append(c.skillHintCache, hint)
	}

	log.Printf("opencode: refreshed skill cache with %d skills", len(c.skillHintCache))
}

// getSkillHint 获取skill提示文本
func (c *Client) getSkillHint() string {
	c.skillCacheMu.RLock()
	defer c.skillCacheMu.RUnlock()

	if len(c.skillHintCache) == 0 {
		return ""
	}

	var sb strings.Builder
	sb.WriteString("\n\n[可用技能提示] 如果需要，你可以使用以下技能：")
	for _, skill := range c.skillHintCache {
		sb.WriteString("\n- ")
		sb.WriteString(skill)
	}
	sb.WriteString("\n请在需要时主动调用这些技能。")

	return sb.String()
}

// enhanceContentWithSkillHint 在消息内容中添加skill提示
func (c *Client) enhanceContentWithSkillHint(content string, sessionID string) string {
	enhanced := content

	if c.devCoreEnabled {
		msgCount := c.GetMessageCount(sessionID)
		if msgCount == 0 {
			if profile := strings.TrimSpace(c.GetDevCorePrompt()); profile != "" {
				enhanced = "[DEV_CORE_PROFILE]\n" + profile + "\n[/DEV_CORE_PROFILE]\n\n[USER_INPUT]\n" + content
			}
		}
	}

	if !c.enableSkillHint {
		return enhanced
	}

	// 检查是否需要刷新缓存
	c.skillCacheMu.RLock()
	needRefresh := len(c.skillHintCache) == 0
	c.skillCacheMu.RUnlock()

	if needRefresh {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c.refreshSkillCache(ctx)
		cancel()
	}

	hint := c.getSkillHint()
	if hint == "" {
		return enhanced
	}

	// 只在session的前几条消息添加提示，避免冗余
	msgCount := c.GetMessageCount(sessionID)
	if msgCount > 3 {
		return enhanced
	}

	return enhanced + hint
}

// RefreshSkills 手动刷新skill缓存
func (c *Client) RefreshSkills(ctx context.Context) error {
	c.refreshSkillCache(ctx)
	return nil
}

// SetSkillHintEnabled 设置是否启用skill提示
func (c *Client) SetSkillHintEnabled(enabled bool) {
	c.enableSkillHint = enabled
}
