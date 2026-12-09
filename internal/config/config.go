package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/user/opencode-gateway/internal/adapters/dingtalk"
	"github.com/user/opencode-gateway/internal/adapters/feishu"
	"github.com/user/opencode-gateway/internal/adapters/wechat"
	"github.com/user/opencode-gateway/internal/adapters/wecom"
)

// Config captures all runtime configuration knobs for the gateway.
type Config struct {
	HTTPEnabled            bool
	ServerAddr             string
	ReadTimeout            time.Duration
	WriteTimeout           time.Duration
	ShutdownGrace          time.Duration
	OpenCodeEndpoint       string
	OpenCodeAPIKey         string
	OpenCodeDirectory      string
	OpenCodeDevCoreEnabled bool
	OpenCodeDevCorePrompt  string
	OpenCodeManageServe    bool
	OpenCodeServeCommand   string
	OpenCodeServeArgs      []string
	ProxyHubWSURL          string
	ProxyKeyFile           string
	ProxyLocalAddr         string
	ProxyReconnect         time.Duration
	// MemStorePath is deprecated: read Memory.StorePath instead. It is kept
	// populated so existing callers keep compiling, but it is a copy and
	// changing it has no effect.
	MemStorePath string
	// MemoryCaptureMode is deprecated: read Memory.CaptureMode instead.
	MemoryCaptureMode string
	// Memory is the validated v2 archive configuration.
	Memory   MemoryConfig
	WeCom    wecom.Config
	WeChat   wechat.Config
	FeiShu   feishu.Config
	DingTalk dingtalk.Config

	// Skill autogen (Hermes-style): mine reusable SKILL.md drafts from
	// completed or stuck sessions, idle-gated so it never interferes with
	// active Q&A. Disabled by default.
	SkillAutogen SkillAutogenConfig

	// RetryQueue: offline retry for messages that timed out (context deadline
	// exceeded with zero accumulated reply). Disabled by default.
	RetryQueue RetryQueueConfig

	// CircuitBreaker: per provider/model failure tracking. When a provider
	// fails with a provider-level error (e.g. "No available client"), the
	// breaker opens and selectModelOverride skips it until a half-open probe
	// succeeds. Enabled by default.
	CircuitBreaker CircuitBreakerConfig

	// CronNotifications delays completed scheduled-task results during a
	// configured quiet period. Pending results are persisted under cron/.
	CronNotifications CronNotificationConfig
}

// CronNotificationConfig is the env-driven quiet-hours configuration for
// scheduled-task results.
type CronNotificationConfig struct {
	QuietHoursEnabled bool
	QuietHoursStart   string
	QuietHoursEnd     string
	Timezone          string
}

// CircuitBreakerConfig is the env-driven sub-config for the opencode client
// per-model circuit breaker.
type CircuitBreakerConfig struct {
	// Enabled: set OPENCODE_CIRCUIT_BREAKER_ENABLED=false to disable (default true).
	Enabled bool
	// FailureThreshold: consecutive provider-level failures before opening (default 2).
	FailureThreshold int
	// Cooldown: initial open duration before a half-open probe (default 60s).
	Cooldown time.Duration
	// MaxCooldown: cap for exponential backoff on repeated probe failures (default 30m).
	MaxCooldown time.Duration
	// TripKeywords: comma-separated error substrings that trip the breaker.
	// Empty means all session.error events trip. Default covers common
	// provider-outage messages.
	TripKeywords []string
}

// SkillAutogenConfig is the env-driven sub-config for internal/skillgen.
type SkillAutogenConfig struct {
	Enabled                bool
	DraftModel             string
	AlternateModels        []string
	Epsilon                float64
	ModelSelfSelect        bool
	MaxPerDay              int
	MaxDraftAttemptsPerDay int
	OnHandoff              bool
	OnLongSession          bool
	LongSessionMinTurns    int
	CandidateDir           string
	InstallDir             string
	ApprovalRequired       bool
	MinConfidence          float64
	MinToolCalls           int
	QueueCapacity          int
	ReferenceSkillPath     string
	// PerModelTimeout is the drafting timeout budget for EACH model in the
	// fallback chain (default 8m). Shared budgets left later models with
	// only the leftover time, guaranteeing their failure.
	PerModelTimeout time.Duration
	// MaxConsecutiveFails: consecutive draft failures before a model is
	// temporarily demoted out of rotation (default 2).
	MaxConsecutiveFails int
	// Cooldown: how long a demoted model stays out of rotation (default 30m).
	Cooldown time.Duration
}

// RetryQueueConfig is the env-driven sub-config for internal/retryworker.
type RetryQueueConfig struct {
	// Enabled: set RETRY_QUEUE_ENABLED=true to activate.
	Enabled bool
	// CronExpr: when to auto-run the retry worker (default "0 22 * * *").
	CronExpr string
	// MaxRetries: per-message retry limit before marking permanently failed (default 3).
	MaxRetries int
	// BatchSize: messages per run (default 20).
	BatchSize int
}

// MemoryConfig is the validated configuration for the v2 memory archive.
//
// Only settings that change observable behaviour are exposed. The plan's
// MEMORY_SEMANTIC_ENABLED and MEMORY_CONVERSATION_RETENTION_DAYS are
// deliberately absent: semantic retrieval and retention classes are not
// implemented, so a setting for them would be a knob that does nothing. Add
// them with the feature, not before it.
type MemoryConfig struct {
	// Enabled gates capture and recall. False leaves the archive untouched.
	Enabled bool
	// StorePath is the SQLite archive path. Empty resolves to
	// <OpenCodeDirectory>/mem/memory.db.
	StorePath string
	// CaptureMode is "legacy" (no v2 capture) or "strict" (durable v2 capture).
	CaptureMode string
	// ScopeMode is "disabled" or "single_owner". It documents the deployment
	// assumption the MCP recall tools already enforce; the gateway only
	// validates it.
	ScopeMode string
	// KnowledgeEnabled turns on automatic fact extraction at session
	// boundaries. It requires capture to be enabled, because extraction reads
	// the archive that capture writes. The explicit /remember command works
	// regardless: a user asking for a fact to be stored is not the same feature
	// as the gateway deciding to extract one.
	KnowledgeEnabled bool

	// Writer tuning. These bound the capture queue and the commit batch.
	QueueMaxItems int
	QueueMaxBytes int
	BatchMaxItems int
	BatchMaxBytes int
	BatchMaxDelay time.Duration
	CommitTimeout time.Duration
}

// MemoryCaptureEnabled reports whether v2 capture should be opened.
func (m MemoryConfig) MemoryCaptureEnabled() bool {
	return m.Enabled && m.CaptureMode == "strict"
}

// validateMemory normalises and checks the memory settings. It rejects values
// that would make the writer fail at runtime rather than at startup, because a
// capture queue that cannot be created is a durability failure, not a warning.
func validateMemory(m MemoryConfig) (MemoryConfig, error) {
	m.CaptureMode = strings.ToLower(strings.TrimSpace(m.CaptureMode))
	switch m.CaptureMode {
	case "":
		m.CaptureMode = "legacy"
	case "legacy", "strict":
	default:
		return m, fmt.Errorf("MEMORY_CAPTURE_MODE must be legacy or strict, got %q", m.CaptureMode)
	}

	m.ScopeMode = strings.ToLower(strings.TrimSpace(m.ScopeMode))
	switch m.ScopeMode {
	case "":
		m.ScopeMode = "disabled"
	case "disabled", "single_owner":
	default:
		return m, fmt.Errorf("MEMORY_SCOPE_MODE must be disabled or single_owner, got %q", m.ScopeMode)
	}

	limits := []struct {
		name  string
		value int
	}{
		{"MEMORY_QUEUE_MAX_ITEMS", m.QueueMaxItems},
		{"MEMORY_QUEUE_MAX_BYTES", m.QueueMaxBytes},
		{"MEMORY_BATCH_MAX_ITEMS", m.BatchMaxItems},
		{"MEMORY_BATCH_MAX_BYTES", m.BatchMaxBytes},
	}
	for _, limit := range limits {
		if limit.value < 0 {
			return m, fmt.Errorf("%s cannot be negative, got %d", limit.name, limit.value)
		}
	}
	if m.BatchMaxDelay < 0 {
		return m, fmt.Errorf("MEMORY_BATCH_MAX_DELAY_MS cannot be negative, got %s", m.BatchMaxDelay)
	}
	if m.CommitTimeout < 0 {
		return m, fmt.Errorf("MEMORY_COMMIT_TIMEOUT_MS cannot be negative, got %s", m.CommitTimeout)
	}
	// A batch larger than the queue can never be filled, so the writer would
	// wait for a batch that cannot exist. Reject it instead of silently
	// clamping, because the operator asked for something impossible.
	if m.QueueMaxItems > 0 && m.BatchMaxItems > m.QueueMaxItems {
		return m, fmt.Errorf("MEMORY_BATCH_MAX_ITEMS (%d) cannot exceed MEMORY_QUEUE_MAX_ITEMS (%d)", m.BatchMaxItems, m.QueueMaxItems)
	}
	if m.QueueMaxBytes > 0 && m.BatchMaxBytes > m.QueueMaxBytes {
		return m, fmt.Errorf("MEMORY_BATCH_MAX_BYTES (%d) cannot exceed MEMORY_QUEUE_MAX_BYTES (%d)", m.BatchMaxBytes, m.QueueMaxBytes)
	}
	// Knowledge extraction reads the archive that capture writes, so enabling it
	// without capture would produce a service that can never find evidence. That
	// is a configuration error, not a silent no-op: the operator asked for a
	// feature whose input does not exist.
	if m.KnowledgeEnabled && !m.MemoryCaptureEnabled() {
		return m, fmt.Errorf("MEMORY_KNOWLEDGE_ENABLED requires MEMORY_ENABLED=true and MEMORY_CAPTURE_MODE=strict")
	}
	return m, nil
}

// Load reads configuration from environment variables with sensible defaults.
func Load() (Config, error) {
	cfg := Config{
		HTTPEnabled:            getBool("HTTP_ENABLED", false),
		ServerAddr:             getEnv("SERVER_ADDR", ":8080"),
		ReadTimeout:            getDuration("SERVER_READ_TIMEOUT", 30*time.Second),   // 增加读取超时
		WriteTimeout:           getDuration("SERVER_WRITE_TIMEOUT", 300*time.Second), // 增加到5分钟，AI响应可能很慢
		ShutdownGrace:          getDuration("SERVER_SHUTDOWN_GRACE", 30*time.Second),
		OpenCodeEndpoint:       getEnv("OPENCODE_ENDPOINT", "http://localhost:4096"),
		OpenCodeAPIKey:         getOpenCodeAPIKey(),
		OpenCodeDirectory:      getEnv("OPENCODE_DIRECTORY", "."),
		OpenCodeDevCoreEnabled: getBool("OPENCODE_DEV_CORE_ENABLED", false),
		OpenCodeDevCorePrompt:  strings.TrimSpace(os.Getenv("OPENCODE_DEV_CORE_PROMPT")),
		OpenCodeManageServe:    getBool("OPENCODE_MANAGE_SERVE", true),
		OpenCodeServeCommand:   strings.TrimSpace(getEnv("OPENCODE_SERVE_COMMAND", "opencode")),
		OpenCodeServeArgs:      splitServeArgs(getEnv("OPENCODE_SERVE_ARGS", "serve")),
		ProxyHubWSURL:          strings.TrimSpace(os.Getenv("PROXY_HUB_WS_URL")),
		ProxyKeyFile:           getEnv("PROXY_KEY_FILE", ".opencode-gateway-proxy.json"),
		ProxyLocalAddr:         getEnv("PROXY_LOCAL_OPENCODE_ADDR", "127.0.0.1:4096"),
		ProxyReconnect:         getDuration("PROXY_RECONNECT_DELAY", 180*time.Second),
		MemStorePath:           getEnv("MEMORY_STORE_PATH", ""),
		MemoryCaptureMode:      getEnv("MEMORY_CAPTURE_MODE", "legacy"),
		Memory: MemoryConfig{
			Enabled:          getBool("MEMORY_ENABLED", true),
			StorePath:        getEnv("MEMORY_STORE_PATH", ""),
			CaptureMode:      getEnv("MEMORY_CAPTURE_MODE", "legacy"),
			ScopeMode:        getEnv("MEMORY_SCOPE_MODE", "disabled"),
			KnowledgeEnabled: getBool("MEMORY_KNOWLEDGE_ENABLED", false),
			QueueMaxItems:    getInt("MEMORY_QUEUE_MAX_ITEMS", 1024),
			QueueMaxBytes:    getInt("MEMORY_QUEUE_MAX_BYTES", 16*1024*1024),
			BatchMaxItems:    getInt("MEMORY_BATCH_MAX_ITEMS", 64),
			BatchMaxBytes:    getInt("MEMORY_BATCH_MAX_BYTES", 256*1024),
			BatchMaxDelay:    getMilliseconds("MEMORY_BATCH_MAX_DELAY_MS", 10*time.Millisecond),
			CommitTimeout:    getMilliseconds("MEMORY_COMMIT_TIMEOUT_MS", 2*time.Second),
		},
		WeCom: wecom.Config{
			Token:          os.Getenv("WECOM_TOKEN"),
			EncodingAESKey: os.Getenv("WECOM_AES_KEY"),
			CorpID:         os.Getenv("WECOM_CORP_ID"),
			CorpSecret:     os.Getenv("WECOM_CORP_SECRET"),
			AgentID:        os.Getenv("WECOM_AGENT_ID"),
		},
		WeChat: wechat.Config{
			BotToken:   os.Getenv("WECHAT_BOT_TOKEN"),
			BaseURL:    getEnv("WECHAT_BASE_URL", "https://ilinkai.weixin.qq.com"),
			AccountID:  os.Getenv("WECHAT_ACCOUNT_ID"),
			StateDir:   os.Getenv("WECHAT_STATE_DIR"),
			CDNBaseURL: getEnv("WECHAT_CDN_BASE_URL", "https://ilinkai.weixin.qq.com"),
		},
		FeiShu: feishu.Config{
			AppID:             os.Getenv("FEISHU_APP_ID"),
			AppSecret:         os.Getenv("FEISHU_APP_SECRET"),
			VerificationToken: os.Getenv("FEISHU_VERIFICATION_TOKEN"),
			EncryptKey:        os.Getenv("FEISHU_ENCRYPT_KEY"),
			UseWebSocket:      getBool("FEISHU_USE_WEBSOCKET", true), // 默认启用WebSocket模式
			AliyunNLSAkID:     os.Getenv("ALIYUN_NLS_AKID"),
			AliyunNLSAkKey:    os.Getenv("ALIYUN_NLS_AKKEY"),
			AliyunNLSAppKey:   os.Getenv("ALIYUN_NLS_APPKEY"),
		},
		DingTalk: dingtalk.Config{
			// Stream mode (preferred)
			ClientID:     os.Getenv("DINGTALK_CLIENT_ID"),
			ClientSecret: os.Getenv("DINGTALK_CLIENT_SECRET"),
			UseStream:    true, // 启用Stream模式
			// Webhook mode (legacy)
			AppKey:            os.Getenv("DINGTALK_APP_KEY"),
			AppSecret:         os.Getenv("DINGTALK_APP_SECRET"),
			VerificationToken: os.Getenv("DINGTALK_VERIFICATION_TOKEN"),
			EncryptKey:        os.Getenv("DINGTALK_ENCRYPT_KEY"),
			SigningSecret:     os.Getenv("DINGTALK_SIGNING_SECRET"),
			UserWhitelist:     nil,
			OwnerUserID:       strings.TrimSpace(os.Getenv("DINGTALK_OWNER_USERID")),
			NonOwnerPlanMode:  getBool("DINGTALK_NON_OWNER_PLAN_MODE", false),
			// 阿里云 NLS 语音识别（可选）
			AliyunNLSAkID:   os.Getenv("ALIYUN_NLS_AKID"),
			AliyunNLSAkKey:  os.Getenv("ALIYUN_NLS_AKKEY"),
			AliyunNLSAppKey: os.Getenv("ALIYUN_NLS_APPKEY"),
		},
		SkillAutogen: SkillAutogenConfig{
			Enabled:                getBool("SKILLGEN_ENABLED", false),
			DraftModel:             strings.TrimSpace(os.Getenv("SKILLGEN_DRAFT_MODEL")),
			AlternateModels:        splitAndTrim(os.Getenv("SKILLGEN_ALTERNATE_MODELS")),
			Epsilon:                getFloat("SKILLGEN_EPSILON", 0.15),
			ModelSelfSelect:        getBool("SKILLGEN_MODEL_SELF_SELECT", true),
			MaxPerDay:              getInt("SKILLGEN_MAX_PER_DAY", 5),
			MaxDraftAttemptsPerDay: getInt("SKILLGEN_MAX_DRAFT_ATTEMPTS_PER_DAY", 10),
			OnHandoff:              getBool("SKILLGEN_ON_HANDOFF", true),
			OnLongSession:          getBool("SKILLGEN_ON_LONG_SESSION", true),
			LongSessionMinTurns:    getInt("SKILLGEN_LONG_SESSION_MIN_TURNS", 8),
			MinToolCalls:           getInt("SKILLGEN_MIN_TOOL_CALLS", 3),
			CandidateDir:           getEnv("SKILLGEN_CANDIDATE_DIR", "skills-candidates"),
			InstallDir:             getEnv("SKILLGEN_INSTALL_DIR", "skills"),
			ApprovalRequired:       getBool("SKILLGEN_APPROVAL_REQUIRED", true),
			MinConfidence:          getFloat("SKILLGEN_MIN_CONFIDENCE", 0.4),
			QueueCapacity:          getInt("SKILLGEN_QUEUE_CAPACITY", 128),
			ReferenceSkillPath:     getEnv("SKILLGEN_REFERENCE_SKILL", "skills/skill-creator/SKILL.md"),
			PerModelTimeout:        getDuration("SKILLGEN_PER_MODEL_TIMEOUT", 8*time.Minute),
			MaxConsecutiveFails:    getInt("SKILLGEN_MAX_CONSECUTIVE_FAILS", 2),
			Cooldown:               getDuration("SKILLGEN_MODEL_COOLDOWN", 30*time.Minute),
		},
		RetryQueue: RetryQueueConfig{
			Enabled:    getBool("RETRY_QUEUE_ENABLED", false),
			CronExpr:   getEnv("RETRY_QUEUE_CRON", "0 22 * * *"),
			MaxRetries: getInt("RETRY_QUEUE_MAX_RETRIES", 3),
			BatchSize:  getInt("RETRY_QUEUE_BATCH_SIZE", 20),
		},
		CircuitBreaker: CircuitBreakerConfig{
			Enabled:          getBool("OPENCODE_CIRCUIT_BREAKER_ENABLED", true),
			FailureThreshold: getInt("OPENCODE_CB_FAILURE_THRESHOLD", 2),
			Cooldown:         getDuration("OPENCODE_CB_COOLDOWN_SECONDS", 60*time.Second),
			MaxCooldown:      getDuration("OPENCODE_CB_MAX_COOLDOWN_SECONDS", 30*time.Minute),
			TripKeywords: splitAndTrim(getEnv("OPENCODE_CB_TRIP_KEYWORDS",
				"No available client,No available channel,Insufficient Balance,provider unavailable,Access denied,Arrearage,Model not found")),
		},
		CronNotifications: CronNotificationConfig{
			QuietHoursEnabled: getBool("CRON_NOTIFY_QUIET_HOURS_ENABLED", false),
			QuietHoursStart:   getEnv("CRON_NOTIFY_QUIET_HOURS_START", "22:00"),
			QuietHoursEnd:     getEnv("CRON_NOTIFY_QUIET_HOURS_END", "08:00"),
			Timezone:          getEnv("CRON_NOTIFY_TIMEZONE", "Asia/Shanghai"),
		},
	}

	if cfg.OpenCodeEndpoint == "" {
		return cfg, fmt.Errorf("missing OPENCODE_ENDPOINT")
	}

	memory, err := validateMemory(cfg.Memory)
	if err != nil {
		return cfg, err
	}
	cfg.Memory = memory
	// Keep the deprecated flat fields in sync so callers that still read them
	// observe the validated values rather than the raw environment.
	cfg.MemStorePath = memory.StorePath
	cfg.MemoryCaptureMode = memory.CaptureMode

	if cfg.DingTalk.OwnerUserID != "" {
		cfg.DingTalk.UserWhitelist = []string{cfg.DingTalk.OwnerUserID}
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func getOpenCodeAPIKey() string {
	if val := strings.TrimSpace(os.Getenv("OPENCODE_API_KEY")); val != "" {
		return val
	}
	return strings.TrimSpace(os.Getenv("OPENCODE_SERVER_PASSWORD"))
}

func getDuration(key string, fallback time.Duration) time.Duration {
	if raw := os.Getenv(key); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			return d
		}
		if seconds, err := strconv.Atoi(raw); err == nil {
			return time.Duration(seconds) * time.Second
		}
	}
	return fallback
}

func getBool(key string, fallback bool) bool {
	if raw := os.Getenv(key); raw != "" {
		if val, err := strconv.ParseBool(raw); err == nil {
			return val
		}
	}
	return fallback
}

// getMilliseconds parses a setting whose name ends in _MS. A bare number is
// milliseconds, not seconds: getDuration would read "10" as ten seconds, which
// would turn a 10 ms batch delay into a 10 s one. A value carrying an explicit
// unit ("250ms", "1s") is honoured as written.
//
// A negative value is returned as parsed rather than replaced by the fallback,
// so validateMemory can reject it by name. Silently substituting the default
// would make a typo look like a working configuration.
func getMilliseconds(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	if ms, err := strconv.Atoi(raw); err == nil {
		return time.Duration(ms) * time.Millisecond
	}
	if d, err := time.ParseDuration(raw); err == nil {
		return d
	}
	return fallback
}

func getInt(key string, fallback int) int {
	if raw := os.Getenv(key); raw != "" {
		if v, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
			return v
		}
	}
	return fallback
}

func getFloat(key string, fallback float64) float64 {
	if raw := os.Getenv(key); raw != "" {
		if v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64); err == nil {
			return v
		}
	}
	return fallback
}

func splitAndTrim(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		v := strings.TrimSpace(p)
		if v != "" {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func splitServeArgs(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return []string{"serve"}
	}
	return strings.Fields(raw)
}
