package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/user/opencode-gateway/internal/opencode"
)

// TestCronNotificationE2E runs the real scheduler worker against a local
// OpenCode HTTP stand-in, then restarts the scheduler with the persisted queue.
// It verifies the same delivery boundary as the gateway without contacting an
// external chat provider.
func TestCronNotificationE2E(t *testing.T) {
	var prompts atomic.Int32
	var sessions atomic.Int32
	var sessionsMu sync.Mutex
	sessionTitles := make(map[string]string)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/session/status":
			_, _ = w.Write([]byte(`{}`))
		case r.URL.Path == "/session" && r.Method == http.MethodPost:
			var body struct {
				Title string `json:"title"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			id := fmt.Sprintf("ses_e2e_%d", sessions.Add(1))
			sessionsMu.Lock()
			sessionTitles[id] = body.Title
			sessionsMu.Unlock()
			_, _ = fmt.Fprintf(w, `{"id":"%s","title":%q}`, id, body.Title)
		case r.URL.Path == "/session":
			_, _ = w.Write([]byte(`[]`))
		case strings.HasSuffix(r.URL.Path, "/abort") && r.Method == http.MethodPost:
			_, _ = w.Write([]byte(`true`))
		case strings.HasSuffix(r.URL.Path, "/message") && r.Method == http.MethodPost:
			prompts.Add(1)
			_, _ = w.Write([]byte(`{"info":{"id":"msg_e2e","role":"assistant"},"parts":[{"type":"text","text":"night result"}]}`))
		case strings.HasPrefix(r.URL.Path, "/session/") && r.Method == http.MethodGet:
			id := strings.TrimPrefix(r.URL.Path, "/session/")
			sessionsMu.Lock()
			title, ok := sessionTitles[id]
			sessionsMu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{}`))
				return
			}
			_, _ = fmt.Fprintf(w, `{"id":"%s","title":%q}`, id, title)
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(server.Close)

	storagePath := filepath.Join(t.TempDir(), "cron_notifications.json")
	now := time.Now()
	quietCfg := DefaultTaskSchedulerConfig()
	quietCfg.CronNotifications = CronNotificationConfig{
		Enabled:     true,
		Start:       now.Add(-time.Minute).Format(notificationClockLayout),
		End:         now.Add(10 * time.Minute).Format(notificationClockLayout),
		Timezone:    "Asia/Shanghai",
		StoragePath: storagePath,
	}

	first := NewTaskScheduler(opencode.NewClient(server.URL, ""), quietCfg)
	sender := &e2eRecordingSender{}
	first.RegisterAdapter("wechat", sender)
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	firstStopped := false
	t.Cleanup(func() {
		if !firstStopped {
			_ = first.Stop()
		}
	})

	for i := 1; i <= 2; i++ {
		task := &Task{
			ID:          fmt.Sprintf("night-run-%d", i),
			Type:        TaskTypeCron,
			Status:      TaskStatusPending,
			AdapterType: "wechat",
			UserID:      "alice",
			Channel:     "chat-alice",
			ThreadID:    fmt.Sprintf("%snight-%d", opencode.CronThreadPrefix, i),
			Content:     "check status",
			MaxRetries:  1,
			Timeout:     5 * time.Second,
			OnSessionResolved: func(context.Context, string) error {
				return nil
			},
		}
		if err := first.SubmitTask(task); err != nil {
			t.Fatal(err)
		}
	}

	waitFor(t, 5*time.Second, func() bool {
		records, err := readPendingNotifications(storagePath)
		return err == nil && len(records) == 2
	})
	if got := len(sender.Messages()); got != 0 {
		t.Fatalf("quiet-hours E2E sent %d immediate messages", got)
	}
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}
	firstStopped = true

	// Simulate the clock reaching the end of quiet hours. The restarted
	// scheduler must load the two records from disk and deliver them as one
	// message for the same recipient.
	records, err := readPendingNotifications(storagePath)
	if err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Minute)
	for _, record := range records {
		record.NextAttemptAt = past
	}
	writePendingNotifications(t, storagePath, records)

	restartCfg := DefaultTaskSchedulerConfig()
	restartCfg.CronNotifications = CronNotificationConfig{
		Enabled:     false,
		Start:       "23:00",
		End:         "08:00",
		Timezone:    "Asia/Shanghai",
		StoragePath: storagePath,
	}
	restarted := NewTaskScheduler(opencode.NewClient(server.URL, ""), restartCfg)
	restarted.RegisterAdapter("wechat", sender)
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	restartedStopped := false
	t.Cleanup(func() {
		if !restartedStopped {
			_ = restarted.Stop()
		}
	})

	waitFor(t, 5*time.Second, func() bool { return len(sender.Messages()) == 1 })
	messages := sender.Messages()
	if !strings.Contains(messages[0], "night-run-1") || !strings.Contains(messages[0], "night-run-2") {
		t.Fatalf("restart delivery did not merge both results: %s", messages[0])
	}
	if !strings.Contains(messages[0], "night result") || prompts.Load() != 2 {
		t.Fatalf("E2E did not exercise two completed prompts: messages=%v prompts=%d", messages, prompts.Load())
	}
	if err := restarted.Stop(); err != nil {
		t.Fatal(err)
	}
	restartedStopped = true
}

type e2eRecordingSender struct {
	mu       sync.Mutex
	messages []string
}

func (s *e2eRecordingSender) SendMessage(_ context.Context, _, _ string, content string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, content)
	return nil
}

func (s *e2eRecordingSender) Messages() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.messages...)
}

func readPendingNotifications(path string) ([]*pendingCronNotification, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var records []*pendingCronNotification
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}
	return records, nil
}

func writePendingNotifications(t *testing.T, path string, records []*pendingCronNotification) {
	t.Helper()
	data, err := json.Marshal(records)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, timeout time.Duration, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}
