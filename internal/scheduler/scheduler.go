package scheduler

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/user/opencode-gateway/internal/opencode"
)

// TaskSchedulerConfig 任务调度器配置
type TaskSchedulerConfig struct {
	MaxConcurrentTasks int           // 最大并发任务数
	MaxQueueSize       int           // 最大队列长度
	SessionPoolSize    int           // Session池大小
	TaskTimeout        time.Duration // 任务超时时间
	CleanupInterval    time.Duration // 清理间隔
	// CronBusyWaitTimeout 是 cron 任务提交前等待服务端会话回到 idle 的最长时间。
	CronBusyWaitTimeout time.Duration
	// RetryBackoffBase 是重试退避的基准时长（第 n 次重试等待 base*3^(n-1)，上限 2 分钟）。
	RetryBackoffBase time.Duration
	// RetryIdleWaitTimeout 是重试前 abort 后等待会话回到 idle 的最长时间。
	RetryIdleWaitTimeout time.Duration
	// CronNotifications 控制定时任务结果通知。免打扰期间的结果会持久化，
	// 等窗口结束后再通过原 adapter 投递。
	CronNotifications CronNotificationConfig
}

// DefaultTaskSchedulerConfig 默认配置
func DefaultTaskSchedulerConfig() TaskSchedulerConfig {
	return TaskSchedulerConfig{
		MaxConcurrentTasks:   10,
		MaxQueueSize:         1000,
		SessionPoolSize:      20,
		TaskTimeout:          30 * time.Minute,
		CleanupInterval:      1 * time.Hour,
		CronBusyWaitTimeout:  2 * time.Minute,
		RetryBackoffBase:     5 * time.Second,
		RetryIdleWaitTimeout: 30 * time.Second,
		CronNotifications: CronNotificationConfig{
			Start:    "22:00",
			End:      "08:00",
			Timezone: "Asia/Shanghai",
		},
	}
}

// maxRetryBackoff 是重试退避的上限。
const maxRetryBackoff = 2 * time.Minute

// CronSessionInfo 存储定时任务session的相关信息
type CronSessionInfo struct {
	SessionID   string
	AdapterType string
	TaskID      string
	Metadata    map[string]interface{}
	CreatedAt   time.Time
}

// TaskScheduler 任务调度器
type TaskScheduler struct {
	cfg            TaskSchedulerConfig
	opencodeClient *opencode.Client
	taskQueue      chan *Task
	submitMu       sync.RWMutex
	stopped        bool
	activeTasks    map[string]*Task
	activeTasksMu  sync.RWMutex
	taskHistory    []*Task // 任务历史（最近的N个）
	taskHistoryMu  sync.RWMutex
	maxHistorySize int
	callbacks      map[string][]TaskCallback // taskID -> callbacks
	callbacksMu    sync.RWMutex
	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	adapters       map[string]AdapterSender // adapterType -> sender
	adaptersMu     sync.RWMutex
	cronSessions   sync.Map // map[sessionID]*CronSessionInfo 定时任务session映射
	notifications  *notificationDispatcher
	notifyInitErr  error
}

// AdapterSender 定义adapter发送消息的接口
type AdapterSender interface {
	SendMessage(ctx context.Context, channel, userID, content string) error
}

// SessionRegistrar 是可选接口，adapter可实现此接口以支持
// 定时任务的session注册，使事件能正确路由到adapter
type SessionRegistrar interface {
	RegisterCronSession(sessionID string, metadata map[string]interface{})
}

// NewTaskScheduler 创建任务调度器
func NewTaskScheduler(client *opencode.Client, cfg TaskSchedulerConfig) *TaskScheduler {
	ctx, cancel := context.WithCancel(context.Background())
	notifications, notifyInitErr := newNotificationDispatcher(cfg.CronNotifications)

	return &TaskScheduler{
		cfg:            cfg,
		opencodeClient: client,
		taskQueue:      make(chan *Task, cfg.MaxQueueSize),
		activeTasks:    make(map[string]*Task),
		taskHistory:    make([]*Task, 0, 100),
		maxHistorySize: 100,
		callbacks:      make(map[string][]TaskCallback),
		adapters:       make(map[string]AdapterSender),
		ctx:            ctx,
		cancel:         cancel,
		notifications:  notifications,
		notifyInitErr:  notifyInitErr,
	}
}

// RegisterAdapter 注册adapter
func (s *TaskScheduler) RegisterAdapter(adapterType string, sender AdapterSender) {
	s.adaptersMu.Lock()
	defer s.adaptersMu.Unlock()
	s.adapters[adapterType] = sender
	log.Printf("scheduler: registered adapter '%s'", adapterType)
}

// Start 启动任务调度器
func (s *TaskScheduler) Start() error {
	if s.notifyInitErr != nil {
		return fmt.Errorf("configure cron notifications: %w", s.notifyInitErr)
	}
	if err := s.notifications.load(); err != nil {
		return fmt.Errorf("load pending cron notifications: %w", err)
	}

	log.Printf("scheduler: starting task scheduler (max concurrent: %d, queue size: %d)",
		s.cfg.MaxConcurrentTasks, s.cfg.MaxQueueSize)

	// 启动工作协程池
	for i := 0; i < s.cfg.MaxConcurrentTasks; i++ {
		s.wg.Add(1)
		go s.worker(i)
	}

	// 启动清理协程
	s.wg.Add(1)
	go s.cleanupWorker()

	// 启动定时任务结果通知队列。
	s.wg.Add(1)
	go s.notificationWorker()

	log.Println("scheduler: task scheduler started")
	return nil
}

// Stop 停止任务调度器
func (s *TaskScheduler) Stop() error {
	log.Println("scheduler: stopping task scheduler...")
	s.cancel()
	s.submitMu.Lock()
	s.stopped = true
	s.submitMu.Unlock()
	s.wg.Wait()
	for {
		select {
		case task := <-s.taskQueue:
			task.Status = TaskStatusCanceled
			task.Error = s.ctx.Err().Error()
			task.Result = ""
			s.finishTask(task)
			s.addToHistory(task)
		default:
			log.Println("scheduler: task scheduler stopped")
			return nil
		}
	}
}

// SubmitTask 提交任务
func (s *TaskScheduler) SubmitTask(task *Task) error {
	s.submitMu.RLock()
	defer s.submitMu.RUnlock()
	if s.stopped {
		return fmt.Errorf("scheduler stopped: %w", context.Canceled)
	}
	select {
	case <-s.ctx.Done():
		return fmt.Errorf("scheduler stopped: %w", s.ctx.Err())
	case s.taskQueue <- task:
		log.Printf("scheduler: task %s submitted (type: %s, priority: %d)", task.ID, task.Type, task.Priority)
		return nil
	case <-time.After(5 * time.Second):
		return fmt.Errorf("task queue full, submission timeout")
	}
}

// RegisterCallback 注册任务完成回调
func (s *TaskScheduler) RegisterCallback(taskID string, callback TaskCallback) {
	s.callbacksMu.Lock()
	defer s.callbacksMu.Unlock()
	s.callbacks[taskID] = append(s.callbacks[taskID], callback)
}

// worker 工作协程
func (s *TaskScheduler) worker(id int) {
	defer s.wg.Done()
	log.Printf("scheduler: worker %d started", id)

	for {
		select {
		case <-s.ctx.Done():
			return
		case task := <-s.taskQueue:
			s.executeTask(id, task)
		}
	}
}

// executeTask 执行任务
func (s *TaskScheduler) executeTask(workerID int, task *Task) {
	// 标记任务为活跃
	s.activeTasksMu.Lock()
	s.activeTasks[task.ID] = task
	s.activeTasksMu.Unlock()

	defer func() {
		// 移除活跃任务
		s.activeTasksMu.Lock()
		delete(s.activeTasks, task.ID)
		s.activeTasksMu.Unlock()

		// 添加到历史
		s.addToHistory(task)
	}()

	// 更新任务状态
	now := time.Now()
	task.Status = TaskStatusRunning
	task.StartedAt = &now

	log.Printf("scheduler: worker %d executing task %s (type: %s)", workerID, task.ID, task.Type)

	// cron 任务的 Timeout 是"整轮执行"的预算（含所有重试）。否则 4 次尝试
	// 各拿一份超时，总耗时远超调度周期，下一轮 tick 必然撞上 inFlight 被跳过。
	budgetCtx := s.ctx
	if task.Type == TaskTypeCron && task.Timeout > 0 {
		var budgetCancel context.CancelFunc
		budgetCtx, budgetCancel = context.WithTimeout(s.ctx, task.Timeout)
		defer budgetCancel()
	}

	for {
		timeout := s.cfg.TaskTimeout
		if task.Timeout > 0 {
			timeout = task.Timeout
		}
		ctx, cancel := context.WithTimeout(budgetCtx, timeout)
		var result *TaskResult
		err := ctx.Err()
		if err == nil {
			switch task.Type {
			case TaskTypeMessage, TaskTypeAgent, TaskTypeCron:
				result, err = s.executeMessageTask(ctx, task)
			case TaskTypeScript:
				result, err = s.executeScriptTask(ctx, task)
			case TaskTypeMonitoring:
				result, err = s.executeMonitoringTask(ctx, task)
			default:
				err = fmt.Errorf("unknown task type: %s", task.Type)
			}
		}
		cancel()
		if result != nil && result.SessionID != "" {
			task.SessionID = result.SessionID
		}
		task.Result = ""
		if err == nil {
			task.Status = TaskStatusCompleted
			task.Error = ""
			if result != nil {
				task.Result = result.Result
			}
			break
		}
		task.Error = err.Error()
		log.Printf("scheduler: task %s failed: %v", task.ID, err)
		if s.ctx.Err() != nil {
			task.Status = TaskStatusCanceled
			break
		}
		if budgetCtx.Err() != nil {
			// 整轮预算已耗尽，再重试只会立刻拿到已过期的 context。
			task.Status = TaskStatusFailed
			log.Printf("scheduler: task %s exhausted its %v run budget, not retrying", task.ID, task.Timeout)
			s.releaseSessionOnTerminalFailure(task)
			break
		}
		if !task.CanRetry() {
			task.Status = TaskStatusFailed
			// 终态失败同样要释放服务端会话，否则下一轮 cron tick 会撞上 busy。
			s.releaseSessionOnTerminalFailure(task)
			break
		}
		// 重试前先释放服务端会话：超时/失败时客户端 context 已结束，但服务端
		// 可能仍在跑（或卡在等待用户确认），不 abort 会让后续重试全部撞上 busy。
		s.releaseSessionBeforeRetry(task)
		task.IncrementRetry()
		delay := s.retryBackoff(task.RetryCount)
		log.Printf("scheduler: retrying task %s (attempt %d/%d) after %v", task.ID, task.RetryCount, task.MaxRetries, delay)
		select {
		case <-s.ctx.Done():
			task.Status = TaskStatusCanceled
		case <-budgetCtx.Done():
			if s.ctx.Err() != nil {
				task.Status = TaskStatusCanceled
			} else {
				task.Status = TaskStatusFailed
				log.Printf("scheduler: task %s exhausted its %v run budget while backing off", task.ID, task.Timeout)
				s.releaseSessionOnTerminalFailure(task)
			}
		case <-time.After(delay):
		}
		if task.Status == TaskStatusCanceled || task.Status == TaskStatusFailed {
			break
		}
	}
	s.finishTask(task)
}

// retryBackoff 返回第 n 次重试前的等待时间（默认 5s / 15s / 45s，上限 2 分钟）。
func (s *TaskScheduler) retryBackoff(retryCount int) time.Duration {
	base := s.cfg.RetryBackoffBase
	if base <= 0 {
		base = 5 * time.Second
	}
	if retryCount < 1 {
		retryCount = 1
	}
	delay := base
	for i := 1; i < retryCount; i++ {
		delay *= 3
		if delay >= maxRetryBackoff {
			return maxRetryBackoff
		}
	}
	return delay
}

// releaseSessionBeforeRetry 在重试前 abort 服务端会话并等待其回到 idle。
// 仅对绑定了 session 的 cron 任务生效；其他任务类型保持原有行为。
func (s *TaskScheduler) releaseSessionBeforeRetry(task *Task) {
	if task.Type != TaskTypeCron || task.SessionID == "" || s.opencodeClient == nil {
		return
	}
	shortID := task.SessionID[:min(8, len(task.SessionID))]
	abortCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := s.opencodeClient.AbortSession(abortCtx, task.SessionID); err != nil {
		log.Printf("scheduler: abort session %s before retry of task %s failed: %v", shortID, task.ID, err)
	} else {
		log.Printf("scheduler: aborted session %s before retry of task %s", shortID, task.ID)
	}
	cancel()
	// abort 之后服务端不会再回复这些 prompt；不清掉的话，后续的
	// pending-question guard 会一直认为会话在等用户输入。
	if n := s.opencodeClient.ClearPendingQuestionsForSession(task.SessionID); n > 0 {
		log.Printf("scheduler: cleared %d pending prompt(s) for session %s", n, shortID)
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), s.retryIdleWaitTimeout())
	defer waitCancel()
	if !s.waitSessionIdle(waitCtx, task.SessionID, s.retryIdleWaitTimeout()) {
		log.Printf("scheduler: session %s still busy after abort, retry of task %s may be refused", shortID, task.ID)
	}
}

// releaseSessionOnTerminalFailure 在任务终态失败时释放服务端会话。
// 与重试前的释放不同，这里不等待 idle（任务已经结束，没有后续尝试需要它），
// 只做 abort + 清理 pending prompt，避免下一轮 cron tick 撞上 busy。
func (s *TaskScheduler) releaseSessionOnTerminalFailure(task *Task) {
	if task.Type != TaskTypeCron || task.SessionID == "" || s.opencodeClient == nil {
		return
	}
	shortID := task.SessionID[:min(8, len(task.SessionID))]
	abortCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := s.opencodeClient.AbortSession(abortCtx, task.SessionID); err != nil {
		log.Printf("scheduler: abort session %s after terminal failure of task %s failed: %v", shortID, task.ID, err)
	} else {
		log.Printf("scheduler: aborted session %s after terminal failure of task %s", shortID, task.ID)
	}
	cancel()
	if n := s.opencodeClient.ClearPendingQuestionsForSession(task.SessionID); n > 0 {
		log.Printf("scheduler: cleared %d pending prompt(s) for session %s", n, shortID)
	}
}

// retryIdleWaitTimeout 返回重试前等待会话 idle 的超时。
func (s *TaskScheduler) retryIdleWaitTimeout() time.Duration {
	if s.cfg.RetryIdleWaitTimeout > 0 {
		return s.cfg.RetryIdleWaitTimeout
	}
	return 30 * time.Second
}

// cronBusyWaitTimeout 返回 cron 任务等待会话 idle 的超时。
func (s *TaskScheduler) cronBusyWaitTimeout() time.Duration {
	if s.cfg.CronBusyWaitTimeout > 0 {
		return s.cfg.CronBusyWaitTimeout
	}
	return 2 * time.Minute
}

// waitSessionIdle 轮询服务端会话状态直到 idle 或超时。
func (s *TaskScheduler) waitSessionIdle(ctx context.Context, sessionID string, timeout time.Duration) bool {
	if s.opencodeClient == nil {
		return true
	}
	poll := 500 * time.Millisecond
	if timeout > 0 && timeout < 4*poll {
		poll = timeout / 4
		if poll < 10*time.Millisecond {
			poll = 10 * time.Millisecond
		}
	}
	deadline := time.Now().Add(timeout)
	for {
		if !s.opencodeClient.IsServerSideBusy(ctx, sessionID) {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(poll):
		}
	}
}

func (s *TaskScheduler) finishTask(task *Task) {
	completedAt := time.Now()
	task.CompletedAt = &completedAt
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s.invokeCallbacks(ctx, &TaskResult{
		TaskID: task.ID, Status: task.Status, Result: task.Result, Error: task.Error,
		SessionID: task.SessionID, UserID: task.UserID, CompletedAt: completedAt,
	})
	shouldSend := (task.Result != "" || task.Error != "") && task.Channel != ""
	if !shouldSend && task.AdapterType == "feishu" {
		_, hasReceiveID := task.Metadata["receive_id"]
		shouldSend = hasReceiveID
	}
	if !shouldSend && task.AdapterType == "dingtalk" {
		_, hasWebhook := task.Metadata["session_webhook"]
		shouldSend = hasWebhook
	}

	if shouldSend && task.ShouldNotify != nil && !task.ShouldNotify(task.Status) {
		log.Printf("scheduler: suppressing duplicate notification for task %s (status: %s)", task.ID, task.Status)
		shouldSend = false
	}

	if shouldSend {
		if task.Type == TaskTypeCron && s.notifications.shouldDelay(completedAt) {
			delivery, ok := s.buildResultDelivery(task)
			if !ok {
				return
			}
			if err := s.notifications.enqueue(task.ID, delivery, completedAt); err != nil {
				log.Printf("scheduler: failed to queue cron notification for task %s: %v", task.ID, err)
			} else {
				log.Printf("scheduler: cron notification for task %s deferred until %s",
					task.ID, s.notifications.nextAllowedAt(completedAt).Format(time.RFC3339))
			}
			return
		}
		s.sendResultToAdapter(ctx, task)
	}
}

// executeMessageTask 执行消息任务
func (s *TaskScheduler) executeMessageTask(ctx context.Context, task *Task) (*TaskResult, error) {
	if s.opencodeClient == nil {
		return nil, fmt.Errorf("opencode client is not configured")
	}
	payload := opencode.MessagePayload{
		Channel:           task.AdapterType,
		UserID:            task.UserID,
		ThreadID:          task.ThreadID,
		SessionID:         task.SessionID,
		Content:           task.Content,
		Agent:             task.Agent,
		Metadata:          convertMetadata(task.Metadata),
		OnSessionResolved: task.OnSessionResolved,
	}
	if task.Type == TaskTypeCron {
		if task.OnSessionResolved == nil {
			return nil, fmt.Errorf("cron session binding hook is required")
		}
		sessionID, err := s.opencodeClient.ResolveOrCreateSession(ctx, payload)
		if sessionID != "" {
			task.SessionID = sessionID
			payload.SessionID = sessionID
		}
		if err != nil {
			return nil, err
		}
		status, err := s.opencodeClient.GetSessionStatus(ctx)
		if err != nil {
			return nil, fmt.Errorf("check cron session status: %w", err)
		}
		if state := status[sessionID].Type; state != "" && state != "idle" {
			// 上一轮可能仍在服务端运行（例如客户端已超时但服务端未 abort）。
			// 先等它回到 idle，而不是立刻失败——立刻失败会让重试也全部撞上 busy。
			log.Printf("scheduler: cron session %s is %s, waiting for idle before task %s",
				sessionID[:min(8, len(sessionID))], state, task.ID)
			if !s.waitSessionIdle(ctx, sessionID, s.cronBusyWaitTimeout()) {
				return nil, fmt.Errorf("cron session %s is %s; refusing overlapping prompt", sessionID, state)
			}
			log.Printf("scheduler: cron session %s became idle, proceeding with task %s",
				sessionID[:min(8, len(sessionID))], task.ID)
		}
	}
	response, err := s.opencodeClient.SendMessage(ctx, payload)

	if err != nil {
		return nil, fmt.Errorf("send message to opencode: %w", err)
	}

	return &TaskResult{
		TaskID:      task.ID,
		Status:      TaskStatusCompleted,
		Result:      response.Reply,
		SessionID:   response.SessionID,
		CompletedAt: time.Now(),
		UserID:      task.UserID,
	}, nil
}

// executeScriptTask 执行脚本任务
func (s *TaskScheduler) executeScriptTask(ctx context.Context, task *Task) (*TaskResult, error) {
	if task.ScriptPath == "" {
		return nil, fmt.Errorf("script path is required")
	}

	// 创建或获取session
	sessionID := task.SessionID
	if sessionID == "" {
		response, err := s.opencodeClient.SendMessage(ctx, opencode.MessagePayload{
			Channel:  task.AdapterType,
			UserID:   task.UserID,
			ThreadID: task.ThreadID,
			Content:  "Initialize session for script execution",
			// Bootstrap prompt: it only materializes an upstream session for
			// shell execution and is not a user request, so it must never
			// become an archived conversation turn.
			Internal: true,
		})
		if err != nil {
			return nil, fmt.Errorf("create session: %w", err)
		}
		sessionID = response.SessionID
	}

	// 执行脚本
	result, err := s.opencodeClient.ExecuteShell(ctx, sessionID, task.ScriptPath)
	if err != nil {
		return nil, fmt.Errorf("execute script: %w", err)
	}

	resultStr := fmt.Sprintf("Script executed: %s", result.ID)
	if task.Content != "" {
		resultStr = fmt.Sprintf("%s\n%s", resultStr, task.Content)
	}

	return &TaskResult{
		TaskID:      task.ID,
		Status:      TaskStatusCompleted,
		Result:      resultStr,
		SessionID:   sessionID,
		CompletedAt: time.Now(),
	}, nil
}

// executeMonitoringTask 执行监控任务
func (s *TaskScheduler) executeMonitoringTask(ctx context.Context, task *Task) (*TaskResult, error) {
	// 监控任务通常是通过智能体来实现的
	// 例如：搜索社交平台内容，检测新内容等
	response, err := s.opencodeClient.SendMessage(ctx, opencode.MessagePayload{
		Channel:  task.AdapterType,
		UserID:   task.UserID,
		ThreadID: task.ThreadID,
		Content:  task.Content,
		Agent:    task.Agent,
		Metadata: convertMetadata(task.Metadata),
	})

	if err != nil {
		return nil, fmt.Errorf("execute monitoring task: %w", err)
	}

	return &TaskResult{
		TaskID:      task.ID,
		Status:      TaskStatusCompleted,
		Result:      response.Reply,
		SessionID:   response.SessionID,
		CompletedAt: time.Now(),
		UserID:      task.UserID,
	}, nil
}

// buildResultDelivery 把任务结果转换为可持久化的 adapter 投递计划。
func (s *TaskScheduler) buildResultDelivery(task *Task) (resultDelivery, bool) {
	// 格式化消息：添加任务标识和结果
	var message string
	if task.Type == TaskTypeCron {
		// 定时任务，添加任务ID和名称标识
		taskName := "未命名任务"
		if name, ok := task.Metadata["name"].(string); ok && name != "" {
			taskName = name
		}
		status, body := "完成", task.Result
		if task.Status != TaskStatusCompleted {
			status, body = "失败", task.Error
			if task.Status == TaskStatusCanceled {
				status = "取消"
			}
		}
		completedAt := time.Now()
		if task.CompletedAt != nil {
			completedAt = *task.CompletedAt
		}
		message = fmt.Sprintf("🔔 定时任务执行%s\n\n📋 任务: %s\n🆔 任务ID: %s\n⏰ 完成时间: %s\n\n📝 执行结果:\n%s",
			status,
			taskName,
			task.ID,
			completedAt.Format("2006-01-02 15:04:05"),
			body,
		)
	} else {
		// 普通任务，直接发送结果
		message = task.Result
		if task.Error != "" {
			message = "任务执行失败: " + task.Error
		}
	}

	var channel, userID string

	switch task.AdapterType {
	case "feishu":
		receiveID, hasRecvID := task.Metadata["receive_id"].(string)
		receiveIDType, hasRecvType := task.Metadata["receive_id_type"].(string)

		if !hasRecvID || receiveID == "" {
			log.Printf("scheduler: feishu - no receive_id in metadata, cannot send result")
			return resultDelivery{}, false
		}

		userID = receiveID
		if hasRecvType && receiveIDType != "" {
			channel = receiveIDType
		} else {
			channel = "open_id"
		}

		recvLabel := receiveID
		if len(recvLabel) > 8 {
			recvLabel = recvLabel[:8]
		}
		log.Printf("scheduler: feishu sending to receive_id=%s type=%s", recvLabel, channel)

	case "dingtalk":
		if webhook, ok := task.Metadata["session_webhook"].(string); ok && webhook != "" {
			channel = webhook
			userID = ""
			log.Printf("scheduler: dingtalk using session_webhook")
		} else {
			log.Printf("scheduler: dingtalk - no session_webhook in metadata, using fallback channel=%s", task.Channel)
			channel = task.Channel
			userID = task.UserID
		}

	default:
		log.Printf("scheduler: adapter '%s' - using default channel=%s userID=%s", task.AdapterType, task.Channel, task.UserID[:min(12, len(task.UserID))])
		channel = task.Channel
		userID = task.UserID
	}

	if channel == "" {
		log.Printf("scheduler: adapter '%s' - no channel configured, skipping result send", task.AdapterType)
		return resultDelivery{}, false
	}

	return resultDelivery{
		AdapterType: task.AdapterType,
		Channel:     channel,
		UserID:      userID,
		Message:     message,
	}, true
}

func (s *TaskScheduler) sendDelivery(ctx context.Context, delivery resultDelivery) error {
	s.adaptersMu.RLock()
	sender, ok := s.adapters[delivery.AdapterType]
	s.adaptersMu.RUnlock()
	if !ok {
		return fmt.Errorf("adapter %q not registered", delivery.AdapterType)
	}

	err := sender.SendMessage(ctx, delivery.Channel, delivery.UserID, delivery.Message)
	if err != nil {
		return fmt.Errorf("send via adapter %q: %w", delivery.AdapterType, err)
	}
	return nil
}

// sendResultToAdapter 立即发送结果到 adapter。
func (s *TaskScheduler) sendResultToAdapter(ctx context.Context, task *Task) {
	delivery, ok := s.buildResultDelivery(task)
	if !ok {
		return
	}
	if err := s.sendDelivery(ctx, delivery); err != nil {
		log.Printf("scheduler: failed to send result to adapter '%s': %v", task.AdapterType, err)
		return
	}
	log.Printf("scheduler: result sent to adapter '%s' for task %s (channel: %s)",
		task.AdapterType, task.ID, delivery.Channel[:min(20, len(delivery.Channel))])
}

// invokeCallbacks 调用任务回调
func (s *TaskScheduler) invokeCallbacks(ctx context.Context, result *TaskResult) {
	s.callbacksMu.Lock()
	callbacks := s.callbacks[result.TaskID]
	delete(s.callbacks, result.TaskID)
	s.callbacksMu.Unlock()

	for _, callback := range callbacks {
		if err := callback(ctx, result); err != nil {
			log.Printf("scheduler: callback error for task %s: %v", result.TaskID, err)
		}
	}

}

// addToHistory 添加到历史
func (s *TaskScheduler) addToHistory(task *Task) {
	s.taskHistoryMu.Lock()
	defer s.taskHistoryMu.Unlock()

	s.taskHistory = append(s.taskHistory, task)
	if len(s.taskHistory) > s.maxHistorySize {
		s.taskHistory = s.taskHistory[1:]
	}
}

// cleanupWorker 清理工作协程
func (s *TaskScheduler) cleanupWorker() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.cleanup()
		}
	}
}

// cleanup 清理过期数据
func (s *TaskScheduler) cleanup() {
	now := time.Now()
	cutoff := now.Add(-24 * time.Hour)

	s.taskHistoryMu.Lock()
	defer s.taskHistoryMu.Unlock()

	// 清理24小时前的历史记录
	newHistory := make([]*Task, 0, len(s.taskHistory))
	for _, task := range s.taskHistory {
		if task.CreatedAt.After(cutoff) {
			newHistory = append(newHistory, task)
		}
	}
	s.taskHistory = newHistory

	// 清理过期的定时任务session映射
	s.CleanupCronSessions(24 * time.Hour)

	log.Printf("scheduler: cleaned up old task history, remaining: %d", len(s.taskHistory))
}

// GetTask 获取任务信息
func (s *TaskScheduler) GetTask(taskID string) (*Task, error) {
	// 先查活跃任务
	s.activeTasksMu.RLock()
	if task, ok := s.activeTasks[taskID]; ok {
		s.activeTasksMu.RUnlock()
		return task, nil
	}
	s.activeTasksMu.RUnlock()

	// 再查历史
	s.taskHistoryMu.RLock()
	defer s.taskHistoryMu.RUnlock()
	for _, task := range s.taskHistory {
		if task.ID == taskID {
			return task, nil
		}
	}

	return nil, fmt.Errorf("task not found: %s", taskID)
}

// ListActiveTasks 列出活跃任务
func (s *TaskScheduler) ListActiveTasks() []*Task {
	s.activeTasksMu.RLock()
	defer s.activeTasksMu.RUnlock()

	tasks := make([]*Task, 0, len(s.activeTasks))
	for _, task := range s.activeTasks {
		tasks = append(tasks, task)
	}
	return tasks
}

// ListTaskHistory 列出任务历史
func (s *TaskScheduler) ListTaskHistory(limit int) []*Task {
	s.taskHistoryMu.RLock()
	defer s.taskHistoryMu.RUnlock()

	if limit <= 0 || limit > len(s.taskHistory) {
		limit = len(s.taskHistory)
	}

	// 返回最近的N个
	start := len(s.taskHistory) - limit
	tasks := make([]*Task, limit)
	copy(tasks, s.taskHistory[start:])
	return tasks
}

// GetStats 获取统计信息
func (s *TaskScheduler) GetStats() map[string]interface{} {
	s.activeTasksMu.RLock()
	activeCount := len(s.activeTasks)
	s.activeTasksMu.RUnlock()

	s.taskHistoryMu.RLock()
	historyCount := len(s.taskHistory)
	s.taskHistoryMu.RUnlock()

	queuedCount := len(s.taskQueue)

	return map[string]interface{}{
		"active_tasks":        activeCount,
		"queued_tasks":        queuedCount,
		"history_count":       historyCount,
		"max_concurrent":      s.cfg.MaxConcurrentTasks,
		"max_queue_size":      s.cfg.MaxQueueSize,
		"registered_adapters": len(s.adapters),
	}
}

// registerCronSession 注册定时任务session到adapter
func (s *TaskScheduler) registerCronSession(task *Task, sessionID string) {
	// 存储session -> adapter映射
	s.cronSessions.Store(sessionID, &CronSessionInfo{
		SessionID:   sessionID,
		AdapterType: task.AdapterType,
		TaskID:      task.ID,
		Metadata:    task.Metadata,
		CreatedAt:   time.Now(),
	})

	// 如果adapter实现了SessionRegistrar接口，注册session
	s.adaptersMu.RLock()
	sender, ok := s.adapters[task.AdapterType]
	s.adaptersMu.RUnlock()

	if ok {
		if registrar, implements := sender.(SessionRegistrar); implements {
			registrar.RegisterCronSession(sessionID, task.Metadata)
			log.Printf("scheduler: registered cron session %s with adapter '%s'",
				sessionID[:min(8, len(sessionID))], task.AdapterType)
		} else {
			log.Printf("scheduler: adapter '%s' does not implement SessionRegistrar, cron session %s not registered",
				task.AdapterType, sessionID[:min(8, len(sessionID))])
		}
	}
}

// GetCronSessionInfo 获取定时任务session信息（供主事件处理器查询）
func (s *TaskScheduler) GetCronSessionInfo(sessionID string) (*CronSessionInfo, bool) {
	if val, ok := s.cronSessions.Load(sessionID); ok {
		return val.(*CronSessionInfo), true
	}
	return nil, false
}

// IsCronSession 判断是否为定时任务session
func (s *TaskScheduler) IsCronSession(sessionID string) bool {
	_, ok := s.cronSessions.Load(sessionID)
	return ok
}

// CronNotificationQuietAt reports whether cron-origin event delivery should be
// suppressed at now. The final task result is queued by finishTask instead.
func (s *TaskScheduler) CronNotificationQuietAt(now time.Time) bool {
	return s.notifications.shouldDelay(now)
}

// CleanupCronSessions 清理过期的定时任务session映射
func (s *TaskScheduler) CleanupCronSessions(maxAge time.Duration) {
	now := time.Now()
	s.cronSessions.Range(func(key, value interface{}) bool {
		info := value.(*CronSessionInfo)
		if now.Sub(info.CreatedAt) > maxAge {
			s.cronSessions.Delete(key)
		}
		return true
	})
}

// convertMetadata 转换metadata格式
func convertMetadata(metadata map[string]interface{}) map[string]string {
	result := make(map[string]string)
	for k, v := range metadata {
		result[k] = fmt.Sprintf("%v", v)
	}
	return result
}
