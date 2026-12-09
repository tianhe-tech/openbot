package wechat

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/user/opencode-gateway/internal/adapters/base"
	"github.com/user/opencode-gateway/internal/opencode"
)

func TestPromptCommandsRespectChatBinding(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/session" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		_, _ = w.Write([]byte(`true`))
	}))
	defer server.Close()
	client := opencode.NewClient(server.URL, "")
	h := &Handler{client: client, adapter: base.NewBidirectionalAdapter("wechat", nil)}
	h.adapter.MapUserToSession("alice", "ses_one")
	client.BindSessionToThread("chat_one", "ses_one")
	client.StorePendingQuestion(&opencode.Question{ID: "que_one", SessionID: "ses_one"})
	client.StorePendingQuestion(&opencode.Question{ID: "per_one", SessionID: "ses_one", IsPermission: true})

	for _, tc := range []struct{ chat, command, want string }{
		{"chat_two", "/skip", "没有可跳过"},
		{"chat_two", "/abort", "没有活跃会话"},
		{"chat_one", "/answer 不确定", "请明确回复"},
		{"chat_one", "/skip", "已提交跳过"},
		{"chat_one", "停止", "已发送中止"},
	} {
		reply, handled := h.tryCommand(context.Background(), "alice", tc.chat, tc.command, nil)
		if !handled || !strings.Contains(reply, tc.want) {
			t.Fatalf("%s in %s returned %q, handled=%v", tc.command, tc.chat, reply, handled)
		}
	}
	mu.Lock()
	got := strings.Join(calls, ", ")
	mu.Unlock()
	if got != "POST /question/que_one/reject, POST /session/ses_one/abort" {
		t.Fatalf("unexpected requests: %s", got)
	}
}

func TestNewWechatContextResendsOnlyPendingPermission(t *testing.T) {
	for _, pending := range []bool{true, false} {
		name := "already answered"
		if pending {
			name = "still pending"
		}
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/permission" && pending {
					_, _ = w.Write([]byte(`[{"id":"per_current","sessionID":"ses_current","permission":"external_directory","patterns":["/tmp/*"]}]`))
					return
				}
				_, _ = w.Write([]byte(`[]`))
			}))
			defer server.Close()
			queue, err := newOutboundTextQueue(filepath.Join(t.TempDir(), "outbound.db"), time.Hour, 1600, func(*queuedOutboundText) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			defer queue.Stop()
			if err := queue.EnqueueText("alice", "ses_current", "expired", "question", "old body", true); err != nil {
				t.Fatal(err)
			}
			if err := queue.classifyStartup(); err != nil {
				t.Fatal(err)
			}
			client := opencode.NewClient(server.URL, "")
			client.StorePendingQuestion(&opencode.Question{ID: "per_current", SessionID: "ses_current", IsPermission: true})
			h := &Handler{client: client, outbound: queue}
			blocked, err := h.resendPendingPrompt(context.Background(), "alice", "ses_current", "fresh-token")
			if err != nil || blocked != pending {
				t.Fatalf("unexpected gate result blocked=%t err=%v", blocked, err)
			}
			stats, err := queue.snapshotStats()
			if err != nil || (stats.Pending == 1) != pending || stats.Parked != 1 {
				t.Fatalf("unexpected queue state %+v, err=%v", stats, err)
			}
			if pending {
				var body, token string
				if err := queue.db.QueryRow(`SELECT content, context_token FROM wechat_outbound_queue WHERE parked = 0`).Scan(&body, &token); err != nil {
					t.Fatal(err)
				}
				if token != "fresh-token" || !strings.Contains(body, "/tmp/*") {
					t.Fatalf("permission did not use current content and context: %q, %q", body, token)
				}
			}
		})
	}
}

func TestParkedPromptRefreshDisplaysOnlyActualPendingRequest(t *testing.T) {
	for _, response := range []string{
		`[{"id":"que_new","sessionID":"ses_old","questions":[{"question":"Current question B","options":[{"label":"Continue"}]}]}]`,
		`[]`,
		`null`,
		`transferred`,
	} {
		t.Run(response, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/session" {
					owner := "alice"
					if response == "transferred" {
						owner = "bob"
					}
					_, _ = w.Write([]byte(`[{"id":"ses_old","title":"[wechat:` + owner + `] main"}]`))
					return
				}
				if r.URL.Path == "/question" {
					if response == "transferred" {
						t.Error("attempted to refresh another recipient's current prompts")
					}
					_, _ = w.Write([]byte(response))
					return
				}
				_, _ = w.Write([]byte(`[]`))
			}))
			defer server.Close()
			var sent []queuedOutboundText
			queue, err := newOutboundTextQueue(filepath.Join(t.TempDir(), "outbound.db"), time.Second, 1600,
				func(item *queuedOutboundText) error { sent = append(sent, *item); return nil })
			if err != nil {
				t.Fatal(err)
			}
			defer queue.Stop()
			queue.setMinGap(0)
			if err := queue.EnqueueText("alice", "ses_old", "token", "question", "Old question A", true); err != nil {
				t.Fatal(err)
			}
			if err := queue.classifyStartup(); err != nil {
				t.Fatal(err)
			}
			client := opencode.NewClient(server.URL, "")
			client.StorePendingQuestion(&opencode.Question{ID: "que_old", SessionID: "ses_old"})
			handler := &Handler{outbound: queue, client: client, adapter: base.NewBidirectionalAdapter("wechat", nil)}
			handler.adapter.MapUserToSession("alice", "ses_current")
			count, err := handler.refreshParkedPrompts(context.Background(), "alice", "")
			if response == "null" {
				if err == nil || count != 0 {
					t.Fatalf("unverifiable state accepted: count=%d err=%v", count, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if did, err := queue.dispatchOne(); err != nil || did != (count > 0) {
				t.Fatalf("unexpected dispatch did=%v count=%d err=%v", did, count, err)
			}
			if strings.Contains(response, "que_new") {
				if len(sent) != 1 || !strings.Contains(sent[0].Content, "Current question B") ||
					!strings.Contains(sent[0].Content, "/switch ses_old") || strings.Contains(sent[0].Content, "Old question A") {
					t.Fatalf("old wording replayed or new prompt not shown: %+v", sent)
				}
				if _, ok := client.GetPendingQuestion("que_old"); ok {
					t.Fatal("quick replies would still answer the obsolete request")
				}
			} else if len(sent) != 0 {
				t.Fatalf("obsolete prompt replayed: %+v", sent)
			}
			if current, _ := handler.adapter.GetSessionForUser("alice"); current != "ses_current" {
				t.Fatal("prompt recovery replaced the current chat")
			}
			recovery, err := queue.RecoverParked("alice", "")
			if err != nil || recovery.Recovered != 0 || recovery.SkippedPrompts != 1 {
				t.Fatalf("old question became explicitly recoverable: %+v err=%v", recovery, err)
			}
		})
	}
}
