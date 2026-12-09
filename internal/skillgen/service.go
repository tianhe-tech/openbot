// Package skillgen implements Hermes-style automatic skill generation: after a
// completed conversation (long session or post-handoff), it mines the
// exchange for a reusable procedure and drafts a SKILL.md — always off the
// hot path, idle-gated so it never interferes with active user Q&A.
//
// High level:
//
//	opencode.Client fires SkillCandidateEvent
//	                        │
//	     ┌──────────────────┴──────────────────┐
//	     │ skillgen.Service.OnSkillCandidate() │   (non-blocking, enqueue)
//	     └──────────────────┬──────────────────┘
//	                        │
//	         asyncwork.Queue job (single goroutine)
//	                        │
//	     ┌──────────────────┴──────────────────┐
//	     │ 1. dedup + daily cap                │
//	     │ 2. pick model (epsilon-greedy)      │
//	     │ 3. drafter.Draft → SKILL.md text    │
//	     │    (dedicated session, no idle-wait) │
//	     │ 4. write draft + persist candidate  │
//	     │ 5. install if auto-approved         │
//	     │ 6. notifier.Notify → adapter        │
//	     └─────────────────────────────────────┘
//
// Review happens via slash commands intercepted in opencode.Client.SendMessage
// (see commands.go): /skill-list /skill-view /skill-approve /skill-reject.
package skillgen

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/user/opencode-gateway/internal/asyncwork"
	"github.com/user/opencode-gateway/internal/memstore"
	"github.com/user/opencode-gateway/internal/opencode"
)

// Config controls skill-autogen behavior. Zero values mean "disabled" / safe default.
type Config struct {
	Enabled bool
	// DraftModel is the preferred model id (e.g. "anthropic/claude-sonnet-4-5"),
	// ignored when AlternateModels list is non-empty and ModelSelfSelect is true.
	DraftModel string
	// AlternateModels is a pool from which the Service may explore via
	// epsilon-greedy when ModelSelfSelect is on.
	AlternateModels []string
	// Epsilon in [0, 1]: random-explore probability for model selection.
	Epsilon float64
	// ModelSelfSelect: if false, always use DraftModel.
	ModelSelfSelect bool
	// MaxPerDay caps total candidates created in any rolling 24h window. 0 = disabled.
	MaxPerDay int
	MaxDraftAttemptsPerDay int
	// OnHandoff enables mining from stuck-session handoffs.
	OnHandoff bool
	// OnLongSession enables mining from long successful sessions.
	OnLongSession bool
	// LongSessionMinTurns gates the long-session trigger.
	LongSessionMinTurns int
	// MinToolCalls gates the long-session trigger: the session must have
	// completed at least this many tool calls before it is worth mining.
	// This is more reliable than LongSessionMinTurns because a single-turn
	// PDF→Excel task with 5 tool calls is valuable, while a 10-message
	// pure-chat thread is not. 0 disables; default 3.
	MinToolCalls int
	// CandidateDir is where SKILL.md drafts are written for review.
	// Defaults to "skills-candidates" under CWD.
	CandidateDir string
	// InstallDir is where approved skills are moved to.
	// Defaults to "skills" under CWD.
	InstallDir         string
	ReferenceSkillPath string
	ResolveRecipient   func(adapter string) (userID string, ok bool)
	// ApprovalRequired: if false, drafts are auto-approved and installed directly.
	ApprovalRequired bool
	// MinConfidence gates drafts below this heuristic score (0..1). 0 accepts all.
	MinConfidence float64
	// PerModelTimeout is the drafting timeout budget for EACH model in the
	// fallback chain. 0 defaults to 8m. Each child budget is still bounded by
	// the remaining total job budget.
	PerModelTimeout time.Duration
	// MaxConsecutiveFails: after this many consecutive draft failures
	// (timeout / send error / unparseable reply) a model is temporarily
	// demoted — skipped in pickModel for Cooldown duration. 0 defaults to 2.
	MaxConsecutiveFails int
	// Cooldown is how long a demoted model stays out of rotation. 0 defaults to 30m.
	Cooldown time.Duration
}

// DefaultConfig returns a conservative, disabled-by-default config.
func DefaultConfig() Config {
	return Config{
		Enabled:             false,
		DraftModel:          "",
		Epsilon:             0.15,
		ModelSelfSelect:     true,
		MaxPerDay:           5,
		MaxDraftAttemptsPerDay: 10,
		OnHandoff:           true,
		OnLongSession:       true,
		LongSessionMinTurns: 0, // disabled in favour of MinToolCalls
		MinToolCalls:        3, // >=3 completed tool calls required
		CandidateDir:        "skills-candidates",
		InstallDir:          "skills",
		ApprovalRequired:    true,
		MinConfidence:       0.4,
		PerModelTimeout:     8 * time.Minute,
		MaxConsecutiveFails: 2,
		Cooldown:            30 * time.Minute,
	}
}

// Drafter generates a SKILL.md draft from a captured conversation.
type Drafter interface {
	Draft(ctx context.Context, in DraftInput) (DraftOutput, error)
}

// DraftInput is the evidence a Drafter works with.
type DraftInput struct {
	Trigger  string
	Adapter  string
	UserID   string
	ThreadID string
	// Conversation is a chronological list of {role, text} turns.
	Conversation []Turn
	// ModelID selected by the Service (may be "" when Drafter decides).
	ModelID string
	// ExistingSkillTitles is the list of already-installed skill directory names
	// (read from InstallDir before calling Draft). The drafter uses this to
	// decide whether to PATCH an existing skill rather than create a duplicate.
	ExistingSkillTitles []string
}

// Turn is one role-tagged utterance.
type Turn struct {
	Role string // "user" or "assistant"
	Text string
}

// DraftOutput is what a Drafter produces.
type DraftOutput struct {
	Title       string  // short slug, used for directory name (kebab-case)
	SkillMD     string  // full SKILL.md content including frontmatter
	Score       float64 // self-confidence [0, 1]
	ModelID     string  // model actually used
	Action      string  // "create" or "patch"
	PatchTarget string  // slug of the existing skill to update (when Action=="patch")
}

// Notifier pushes a notification back to the originating adapter that a
// skill candidate is awaiting review.
type Notifier interface {
	NotifyCandidate(adapter, userID, candidateID, title string, approvalRequired bool) error
	NotifyFailure(adapter, userID, stage, reason string) error
}

// Service orchestrates candidate mining on a background queue.
type Service struct {
	cfg      Config
	store    *memstore.Store
	client   *opencode.Client
	queue    *asyncwork.Queue
	drafter  Drafter
	notifier Notifier
	// Reservations are shared by both triggers for the lifetime of the process.
	minedSessions sync.Map // map[sessionID]struct{}

	// modelFails tracks consecutive draft failures per model so a persistently
	// broken model can be temporarily demoted out of rotation. Guarded by mu.
	mu             sync.Mutex
	modelFails     map[string]int       // modelID → consecutive failures
	demotedAt      map[string]time.Time // modelID → when it was demoted
	failureNotices map[[2]string][]time.Time
	draftAttempts []time.Time
}

// NewService wires dependencies. queue and drafter MUST be non-nil when cfg.Enabled is true.
func NewService(cfg Config, store *memstore.Store, client *opencode.Client, queue *asyncwork.Queue, drafter Drafter, notifier Notifier) *Service {
	if cfg.CandidateDir == "" {
		cfg.CandidateDir = "skills-candidates"
	}
	if cfg.InstallDir == "" {
		cfg.InstallDir = "skills"
	}
	if cfg.PerModelTimeout <= 0 {
		cfg.PerModelTimeout = 8 * time.Minute
	}
	if cfg.MaxConsecutiveFails <= 0 {
		cfg.MaxConsecutiveFails = 2
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 30 * time.Minute
	}
	return &Service{
		cfg:            cfg,
		store:          store,
		client:         client,
		queue:          queue,
		drafter:        drafter,
		notifier:       notifier,
		modelFails:     map[string]int{},
		demotedAt:      map[string]time.Time{},
		failureNotices: map[[2]string][]time.Time{},
	}
}

// Config returns the effective config (used by command handlers to branch on settings).
func (s *Service) Config() Config {
	if s == nil {
		return Config{}
	}
	return s.cfg
}

// OnSkillCandidate is the opencode.SkillCandidateHook entry point.
// Never blocks: it validates, dedups, and enqueues the mining job.
func (s *Service) OnSkillCandidate(event opencode.SkillCandidateEvent) {
	if s == nil || !s.cfg.Enabled || s.queue == nil || s.drafter == nil {
		return
	}
	event.Adapter = strings.TrimSpace(event.Adapter)
	event.UserID = strings.TrimSpace(event.UserID)
	// Never mine candidates from skillgen's own drafting sessions.
	if event.Adapter == "skillgen" || strings.HasPrefix(event.ThreadID, "skillgen-draft-") ||
		strings.HasPrefix(event.ThreadID, opencode.CronThreadPrefix) {
		return
	}
	if strings.TrimSpace(event.Adapter) == "" {
		log.Printf("skillgen: skipping undeliverable event thread=%s: missing adapter", event.ThreadID)
		return
	}
	if strings.TrimSpace(event.UserID) == "" && s.cfg.ResolveRecipient != nil {
		if userID, ok := s.cfg.ResolveRecipient(event.Adapter); ok {
			event.UserID = strings.TrimSpace(userID)
		}
	}
	if strings.TrimSpace(event.UserID) == "" {
		log.Printf("skillgen: skipping undeliverable event adapter=%s thread=%s: no unique recipient", event.Adapter, event.ThreadID)
		return
	}
	// Per-trigger gating.
	switch event.Trigger {
	case opencode.SkillTriggerHandoff:
		if !s.cfg.OnHandoff {
			return
		}
	case opencode.SkillTriggerLongSession:
		if !s.cfg.OnLongSession {
			return
		}
		// MinToolCalls gate (primary): session must have completed enough tool calls
		// to represent a real procedural task, not just Q&A or file browsing.
		if s.cfg.MinToolCalls > 0 && event.ToolCallCount < s.cfg.MinToolCalls {
			return
		}
		// LongSessionMinTurns gate (secondary, backward-compat): only applied when
		// MinToolCalls is disabled (0) and caller still relies on turn count.
		if s.cfg.MinToolCalls == 0 && s.cfg.LongSessionMinTurns > 0 && event.TurnCount < s.cfg.LongSessionMinTurns {
			return
		}
	default:
		return
	}
	// Daily cap: check cheaply before we enqueue.
	if s.cfg.MaxPerDay > 0 && s.store != nil {
		n, err := s.store.CountSkillCandidatesSince(time.Now().Add(-24 * time.Hour))
		if err != nil {
			log.Printf("skillgen: daily cap lookup failed adapter=%s user=%s thread=%s: %v; pipeline will validate persistence", event.Adapter, event.UserID, event.ThreadID, err)
		} else if n >= s.cfg.MaxPerDay {
			log.Printf("skillgen: daily cap reached (%d), skipping %s for thread %s", n, event.Trigger, event.ThreadID)
			return
		}
	}

	if event.SessionID == "" {
		return
	}
	if _, reserved := s.minedSessions.LoadOrStore(event.SessionID, struct{}{}); reserved {
		return
	}

	ev := event // capture
	if !s.queue.Enqueue(asyncwork.JobFunc{
		Label: fmt.Sprintf("skillgen:%s:%s", ev.Trigger, ev.ThreadID),
		Fn: func(ctx context.Context) error {
			return s.run(ctx, ev)
		},
		Dur: s.jobBudget(),
	}) {
		s.minedSessions.Delete(event.SessionID)
		log.Printf("skillgen: enqueue failed adapter=%s user=%s thread=%s", ev.Adapter, ev.UserID, ev.ThreadID)
		go func() {
			if err := s.notifyFailure(ev, "queue"); err != nil {
				log.Printf("skillgen: queue failure notification failed: %v", err)
			}
		}()
	}
}

func (s *Service) reserveDraftAttempt(now time.Time) bool {
	limit := s.cfg.MaxDraftAttemptsPerDay
	if limit <= 0 {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := now.Add(-24 * time.Hour)
	kept := s.draftAttempts[:0]
	for _, at := range s.draftAttempts {
		if at.After(cutoff) {
			kept = append(kept, at)
		}
	}
	s.draftAttempts = kept
	if len(kept) >= limit {
		return false
	}
	s.draftAttempts = append(kept, now)
	return true
}

// run is the full mining pipeline: fetch turns → draft → persist → install → notify.
func (s *Service) run(ctx context.Context, ev opencode.SkillCandidateEvent) (runErr error) {
	stage := "fetch"
	defer func() {
		if runErr != nil {
			log.Printf("skillgen: pipeline failed stage=%s adapter=%s user=%s thread=%s session=%s error=%v",
				stage, ev.Adapter, ev.UserID, ev.ThreadID, ev.SessionID, runErr)
			if err := s.notifyFailure(ev, stage); err != nil {
				log.Printf("skillgen: failure notification failed stage=%s adapter=%s user=%s error=%v", stage, ev.Adapter, ev.UserID, err)
				runErr = errors.Join(runErr, err)
			}
		}
	}()
	if ev.Adapter == "" || ev.UserID == "" {
		return fmt.Errorf("skillgen: invalid recipient snapshot")
	}
	if err := ctx.Err(); err != nil {
		stage = "budget"
		return err
	}
	// Drafter uses a dedicated session (thread "skillgen-draft-<threadID>"),
	// so it does not interfere with the user's active Q&A. No idle-wait needed.
	log.Printf("skillgen: pipeline start — trigger=%s thread=%s session=%s adapter=%s user=%s",
		ev.Trigger, ev.ThreadID, ev.SessionID, ev.Adapter, ev.UserID)

	// 1. Fetch conversation turns.
	turns, err := s.fetchTurns(ctx, ev.SessionID)
	if err != nil || len(turns) == 0 {
		if err != nil {
			log.Printf("skillgen: STEP1 fetch turns failed for %s: %v", ev.SessionID, err)
		} else {
			log.Printf("skillgen: STEP1 fetch turns returned 0 turns for %s (nothing to mine)", ev.SessionID)
		}
		return err
	}
	log.Printf("skillgen: STEP1 fetched %d turns from session %s", len(turns), ev.SessionID)

	// 2. Pick model.
	model := s.pickModel()
	log.Printf("skillgen: STEP2 picked model=%q (selfSelect=%t draftModel=%s alternates=%v)", model, s.cfg.ModelSelfSelect, s.cfg.DraftModel, s.cfg.AlternateModels)

	// Build the fallback chain: start with the picked model, then all other
	// models from the pool that haven't been tried yet.
	fallbackModels := s.buildFallbackChain(model)
	if len(fallbackModels) == 0 {
		fallbackModels = []string{""}
	}

	// 3. Read existing installed skills from disk (zero LLM cost) so the drafter
	// can decide to PATCH an existing skill instead of creating a duplicate.
	var existingSkills []string
	if s.cfg.InstallDir != "" {
		if entries, err := os.ReadDir(s.cfg.InstallDir); err == nil {
			for _, e := range entries {
				if e.IsDir() {
					existingSkills = append(existingSkills, e.Name())
				}
			}
			log.Printf("skillgen: STEP3 read %d existing skills from %s", len(existingSkills), s.cfg.InstallDir)
		} else {
			log.Printf("skillgen: STEP3 read existing skills failed from %s: %v (proceeding without patch context)", s.cfg.InstallDir, err)
		}
	}

	// 4. Draft — try the picked model first, then fall back to alternates
	// if the send fails (e.g. model unavailable, 500 from server).
	// Each model gets a fresh child timeout, bounded by the remaining total budget.
	var out DraftOutput
	var draftErr error
	triedModels := map[string]bool{}
	stage = "draft"

	for _, tryModel := range fallbackModels {
		if err := ctx.Err(); err != nil {
			stage = "budget"
			return err
		}
		if triedModels[tryModel] {
			continue
		}
		triedModels[tryModel] = true
		if !s.reserveDraftAttempt(time.Now()) {
			log.Printf("skillgen: draft attempt cap reached (%d), session=%s", s.cfg.MaxDraftAttemptsPerDay, ev.SessionID)
			return nil
		}
		if s.store != nil && tryModel != "" {
			_ = s.store.RecordModelAttempt(tryModel)
		}
		// context.WithTimeout clamps the child deadline to the parent's, so a
		// multi-model chain can never outlive the job budget. jobBudget() sizes
		// the parent so every model in the chain still gets a full attempt.
		modelBudget := s.cfg.PerModelTimeout
		if dl, ok := ctx.Deadline(); ok {
			if remaining := time.Until(dl); remaining < modelBudget {
				modelBudget = remaining
			}
		}
		log.Printf("skillgen: STEP4 drafting (model=%s, timeout=%v)...", tryModel, modelBudget)
		draftCtx, draftCancel := context.WithTimeout(ctx, s.cfg.PerModelTimeout)
		out, draftErr = s.drafter.Draft(draftCtx, DraftInput{
			Trigger:             string(ev.Trigger),
			Adapter:             ev.Adapter,
			UserID:              ev.UserID,
			ThreadID:            ev.ThreadID,
			Conversation:        turns,
			ModelID:             tryModel,
			ExistingSkillTitles: existingSkills,
		})
		if draftErr == nil {
			draftErr = draftCtx.Err()
		}
		draftCancel()
		if draftErr == nil {
			s.recordDraftSuccess(tryModel)
			break
		}
		s.recordDraftFailure(tryModel)
		log.Printf("skillgen: STEP4 draft failed (model=%s thread=%s): %v", tryModel, ev.ThreadID, draftErr)
		var uncertain *opencode.RemoteStopUnconfirmedError
		if errors.As(draftErr, &uncertain) {
			stage = "stop_unconfirmed"
			break
		}
		// If there are more models to try, continue; otherwise give up.
		if len(fallbackModels) > 1 {
			log.Printf("skillgen: STEP4 falling back to next model...")
		}
	}
	if draftErr != nil {
		if ctx.Err() != nil && stage != "stop_unconfirmed" {
			stage = "budget"
		}
		return draftErr
	}
	log.Printf("skillgen: STEP4 draft completed (title=%s score=%.2f action=%s)", out.Title, out.Score, out.Action)
	if strings.TrimSpace(out.SkillMD) == "" || strings.TrimSpace(out.Title) == "" {
		log.Printf("skillgen: STEP4 drafter returned empty output for thread %s (title=%q skillMD_len=%d)", ev.ThreadID, out.Title, len(out.SkillMD))
		return nil
	}
	if s.cfg.MinConfidence > 0 && out.Score < s.cfg.MinConfidence {
		log.Printf("skillgen: STEP4 draft score %.2f < minConfidence %.2f, dropping (title=%s)", out.Score, s.cfg.MinConfidence, out.Title)
		return nil
	}

	// 5. Prepare candidate row.
	status := memstore.SkillStatusPendingReview
	if !s.cfg.ApprovalRequired {
		status = memstore.SkillStatusDraft
	}
	c := memstore.SkillCandidate{
		ID:        memstore.NewSkillCandidateID(),
		Trigger:   string(ev.Trigger),
		Adapter:   ev.Adapter,
		UserID:    ev.UserID,
		ThreadID:  ev.ThreadID,
		SessionID: ev.SessionID,
		Status:    status,
		Score:     out.Score,
		ModelID:   out.ModelID,
		Title:     out.Title,
		SkillMD:   out.SkillMD,
	}

	// 6. Stage and persist the draft before any automatic installation.
	targetDir := s.cfg.CandidateDir
	stage = "draft_file"
	log.Printf("skillgen: STEP5 writing skill file — targetDir=%s title=%s action=%s", targetDir, out.Title, out.Action)
	path, werr := writeSkillFile(targetDir, out.Title, out.SkillMD)
	if werr != nil {
		log.Printf("skillgen: STEP5 write skill file failed: %v", werr)
		return werr
	} else {
		c.DraftPath = path
		log.Printf("skillgen: STEP5 skill file written to %s", path)
	}

	stage = "storage"
	if s.store == nil {
		return fmt.Errorf("skillgen: candidate store unavailable")
	}
	if err := s.store.SaveSkillCandidate(c); err != nil {
		return err
	}
	if !s.cfg.ApprovalRequired {
		stage = "install"
		path, err := moveSkillFile(&c, s.cfg.InstallDir)
		if err != nil {
			return err
		}
		c.DraftPath, c.Status = path, memstore.SkillStatusApproved
		stage = "storage"
		if err := s.store.SaveSkillCandidate(c); err != nil {
			return err
		}
	}

	// When auto-approving, record a positive outcome so model stats accumulate.
	if !s.cfg.ApprovalRequired && s.store != nil && out.ModelID != "" {
		_ = s.store.RecordModelOutcome(out.ModelID, true, out.Score)
	}

	// 7. Notify.
	stage = "notify"
	if s.notifier != nil {
		log.Printf("skillgen: STEP6 notifying user (adapter=%s user=%s candidate=%s)", ev.Adapter, ev.UserID, c.ID)
		if err := s.notifier.NotifyCandidate(ev.Adapter, ev.UserID, c.ID, c.Title, s.cfg.ApprovalRequired); err != nil {
			return fmt.Errorf("skillgen: candidate notification: %w", err)
		}
	} else {
		return fmt.Errorf("skillgen: candidate notifier unavailable")
	}

	log.Printf("skillgen: ✅ pipeline done — candidate %s created (title=%q status=%s score=%.2f model=%s path=%s)",
		c.ID, c.Title, c.Status, c.Score, c.ModelID, c.DraftPath)
	return nil
}

func (s *Service) notifyFailure(ev opencode.SkillCandidateEvent, stage string) error {
	if ev.Adapter == "" || ev.UserID == "" || s.notifier == nil {
		return fmt.Errorf("skillgen: cannot deliver failure notification adapter=%q user=%q", ev.Adapter, ev.UserID)
	}
	now := time.Now()
	s.mu.Lock()
	if s.failureNotices == nil {
		s.failureNotices = make(map[[2]string][]time.Time)
	}
	for recipient, times := range s.failureNotices {
		valid := times[:0]
		for _, at := range times {
			if now.Sub(at) < 24*time.Hour {
				valid = append(valid, at)
			}
		}
		if len(valid) == 0 {
			delete(s.failureNotices, recipient)
		} else {
			s.failureNotices[recipient] = valid
		}
	}
	key := [2]string{ev.Adapter, ev.UserID}
	if len(s.failureNotices[key]) >= 3 {
		s.mu.Unlock()
		log.Printf("skillgen: failure notification rate limited adapter=%s user=%s stage=%s", ev.Adapter, ev.UserID, stage)
		return nil
	}
	s.failureNotices[key] = append(s.failureNotices[key], now)
	s.mu.Unlock()
	reason := "技能草稿生成未能完成，请稍后重试。"
	switch stage {
	case "budget":
		reason = "本次技能生成的时间预算已耗尽。"
	case "stop_unconfirmed":
		reason = "远端草稿任务尚未确认停止，已暂停切换模型，请检查网关日志。"
	case "draft_file", "storage":
		reason = "技能草稿保存失败，未发送可审批或已安装通知。"
	case "install":
		reason = "技能安装失败，请检查安装目录和网关日志。"
	case "notify":
		reason = "候选已经保存，但通知发送失败，可用 /skill-list 查看。"
	case "queue":
		reason = "技能生成队列暂时不可用，本次未开始生成。"
	}
	return s.notifier.NotifyFailure(ev.Adapter, ev.UserID, stage, reason)
}

// fetchTurns retrieves the session message history via the opencode client.
// Uses the already-exposed client helper (added below via export).
func (s *Service) fetchTurns(ctx context.Context, sessionID string) ([]Turn, error) {
	if s.client == nil || sessionID == "" {
		return nil, fmt.Errorf("skillgen: conversation lookup requires a client and session ID")
	}
	raw, err := s.client.FetchSessionTurns(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	turns := make([]Turn, 0, len(raw))
	for _, t := range raw {
		turns = append(turns, Turn{Role: t.Role, Text: t.Text})
	}
	return turns, nil
}

// pickModel selects a model using memstore's epsilon-greedy helper when
// ModelSelfSelect is on and stats are available; falls back to DraftModel.
// Models that are currently demoted (too many consecutive failures) are
// skipped so a broken model never blocks drafting.
func (s *Service) pickModel() string {
	if !s.cfg.ModelSelfSelect || s.store == nil {
		if s.isDemoted(s.cfg.DraftModel) {
			// DraftModel is demoted: pick the first healthy alternate.
			for _, m := range s.cfg.AlternateModels {
				if !s.isDemoted(m) {
					return m
				}
			}
			return s.cfg.DraftModel // all demoted; try anyway
		}
		return s.cfg.DraftModel
	}
	picked := s.store.PickSkillGenModel(s.cfg.AlternateModels, s.cfg.DraftModel, s.cfg.Epsilon)
	if !s.isDemoted(picked) {
		return picked
	}
	// Picked model is demoted: fall back to the first healthy model in the pool.
	log.Printf("skillgen: picked model %s is demoted (consecutive fails), selecting healthy alternate", picked)
	for _, m := range s.buildFallbackChain(picked) {
		if m == picked {
			continue
		}
		if !s.isDemoted(m) {
			return m
		}
	}
	return picked // all demoted; try anyway rather than give up
}

// isDemoted reports whether the model is currently serving a demotion
// cooldown after too many consecutive draft failures.
func (s *Service) isDemoted(modelID string) bool {
	if modelID == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.demotedAt[modelID]
	if !ok {
		return false
	}
	if time.Since(at) >= s.cfg.Cooldown {
		// Cooldown served: restore the model to rotation.
		delete(s.demotedAt, modelID)
		delete(s.modelFails, modelID)
		log.Printf("skillgen: model %s demotion cooldown served, restored to rotation", modelID)
		return false
	}
	return true
}

// recordDraftFailure registers a draft failure for the model. After
// MaxConsecutiveFails consecutive failures the model is demoted for
// Cooldown so it stops being picked first.
func (s *Service) recordDraftFailure(modelID string) {
	if modelID == "" {
		return
	}
	// Also record a negative outcome so epsilon-greedy learns to avoid it.
	if s.store != nil {
		_ = s.store.RecordModelOutcome(modelID, false, 0)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.modelFails[modelID]++
	if s.modelFails[modelID] >= s.cfg.MaxConsecutiveFails {
		if _, already := s.demotedAt[modelID]; !already {
			s.demotedAt[modelID] = time.Now()
			log.Printf("skillgen: ⚠️ model %s demoted for %v after %d consecutive draft failures",
				modelID, s.cfg.Cooldown, s.modelFails[modelID])
		}
	}
}

// recordDraftSuccess clears the consecutive-failure counter for the model
// and promotes it to the front of the pool (persisted via a positive
// outcome) so future pipelines prefer a model that actually works.
func (s *Service) recordDraftSuccess(modelID string) {
	if modelID == "" {
		return
	}
	s.mu.Lock()
	delete(s.modelFails, modelID)
	delete(s.demotedAt, modelID)
	s.mu.Unlock()
}

// buildFallbackChain returns an ordered list of models to try for drafting.
// The first element is the picked model; subsequent elements are the other
// models from the pool (DraftModel + AlternateModels), deduplicated. This
// allows the pipeline to fall back to an alternate model when the primary
// pick fails (e.g. model unavailable, 500 error).
func (s *Service) buildFallbackChain(picked string) []string {
	seen := map[string]bool{}
	chain := []string{}
	add := func(m string) {
		m = strings.TrimSpace(m)
		if m == "" || seen[m] {
			return
		}
		seen[m] = true
		chain = append(chain, m)
	}
	add(picked)
	add(s.cfg.DraftModel)
	for _, m := range s.cfg.AlternateModels {
		add(m)
	}
	return chain
}

// jobBudget is the total time the async job is allowed to run. It must cover a
// full fallback chain (each model gets PerModelTimeout) plus fetch/persist/
// notify overhead; otherwise the job context expires mid-chain and the last
// model is always truncated.
func (s *Service) jobBudget() time.Duration {
	models := len(s.buildFallbackChain(s.cfg.DraftModel))
	if models < 1 {
		models = 1
	}
	budget := s.cfg.PerModelTimeout*time.Duration(models) + 2*time.Minute
	if budget < 10*time.Minute {
		budget = 10 * time.Minute
	}
	return budget
}

// writeSkillFile writes SKILL.md under <root>/<slug>/SKILL.md and returns the path.
func writeSkillFile(root, title, content string) (string, error) {
	slug := slugify(title)
	if slug == "" {
		return "", fmt.Errorf("skillgen: empty title")
	}
	dir := filepath.Join(root, slug)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "SKILL.md")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return "", err
	}
	return path, nil
}

// slugify converts a title to a kebab-case directory name. Titles are often
// Chinese (the drafter prompt asks for Chinese content), which yields no ASCII
// alphanumerics at all — in that case we fall back to a stable hash-based slug
// so the candidate still gets a deterministic, filesystem-safe directory.
func slugify(s string) string {
	original := strings.TrimSpace(s)
	s = strings.ToLower(original)
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			prevDash = false
		case r == ' ', r == '-', r == '_':
			if !prevDash && b.Len() > 0 {
				b.WriteByte('-')
				prevDash = true
			}
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		if original == "" {
			return ""
		}
		h := fnv.New32a()
		_, _ = h.Write([]byte(original))
		return fmt.Sprintf("skill-%08x", h.Sum32())
	}
	if len(out) > 60 {
		out = out[:60]
	}
	return out
}
