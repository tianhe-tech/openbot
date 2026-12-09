package dingtalk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/user/opencode-gateway/internal/adapters/base"
	"github.com/user/opencode-gateway/internal/opencode"
)

func TestPromptControlRespectsConversation(t *testing.T) {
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
	h := &Handler{client: client, adapter: base.NewBidirectionalAdapter("dingtalk", nil)}
	h.adapter.MapUserToSession("alice", "ses_one")
	client.BindSessionToThread("chat_one", "ses_one")
	client.StorePendingQuestion(&opencode.Question{ID: "que_one", SessionID: "ses_one"})

	for _, tc := range []struct{ chat, command, want string }{
		{"chat_two", "/skip", "没有可跳过"},
		{"chat_two", "停止", "未找到活动的会话"},
		{"chat_one", "/skip", "已提交跳过"},
		{"chat_one", "停止", "已发送中止"},
	} {
		reply, handled := h.handlePromptControl(context.Background(), "alice", tc.chat, tc.command)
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
