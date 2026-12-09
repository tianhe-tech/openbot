package scheduler

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCronQuietHoursWrapMidnight(t *testing.T) {
	location, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	dispatcher, err := newNotificationDispatcher(CronNotificationConfig{
		Enabled:     true,
		Start:       "23:00",
		End:         "08:00",
		Timezone:    "Asia/Shanghai",
		StoragePath: filepath.Join(t.TempDir(), "notifications.json"),
	})
	if err != nil {
		t.Fatal(err)
	}

	night := time.Date(2026, 12, 7, 2, 10, 0, 0, location)
	next := dispatcher.nextAllowedAt(night)
	expected := time.Date(2026, 12, 7, 8, 0, 0, 0, location)
	if !next.Equal(expected) {
		t.Fatalf("next allowed = %s, want %s", next, expected)
	}
	if !dispatcher.isQuietAt(time.Date(2026, 12, 7, 23, 0, 0, 0, location)) {
		t.Fatal("quiet hours should include the start boundary")
	}
	if dispatcher.isQuietAt(time.Date(2026, 12, 7, 8, 0, 0, 0, location)) {
		t.Fatal("quiet hours should exclude the end boundary")
	}
	day := time.Date(2026, 12, 7, 15, 0, 0, 0, location)
	if got := dispatcher.nextAllowedAt(day); !got.Equal(day) {
		t.Fatalf("daytime delivery was delayed to %s", got)
	}
}

func TestCronQuietHoursDefaultStartIs2200(t *testing.T) {
	location, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	dispatcher, err := newNotificationDispatcher(CronNotificationConfig{
		Enabled:     true,
		Timezone:    "Asia/Shanghai",
		StoragePath: filepath.Join(t.TempDir(), "notifications.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if dispatcher.isQuietAt(time.Date(2026, 12, 9, 21, 59, 0, 0, location)) {
		t.Fatal("default quiet hours should begin at 22:00")
	}
	if !dispatcher.isQuietAt(time.Date(2026, 12, 9, 22, 0, 0, 0, location)) {
		t.Fatal("default quiet hours should include 22:00")
	}
}

func TestCronNotificationQueuePersistsAndGroupsByRecipient(t *testing.T) {
	location, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "notifications.json")
	cfg := CronNotificationConfig{
		Enabled:     true,
		Start:       "23:00",
		End:         "08:00",
		Timezone:    "Asia/Shanghai",
		StoragePath: path,
	}
	dispatcher, err := newNotificationDispatcher(cfg)
	if err != nil {
		t.Fatal(err)
	}

	night := time.Date(2026, 12, 7, 2, 10, 0, 0, location)
	for _, id := range []string{"task-run-1", "task-run-2"} {
		if err := dispatcher.enqueue(id, resultDelivery{
			AdapterType: "wechat",
			Channel:     "chat-alice",
			UserID:      "alice",
			Message:     "result " + id,
		}, night); err != nil {
			t.Fatal(err)
		}
	}

	restarted, err := newNotificationDispatcher(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.load(); err != nil {
		t.Fatal(err)
	}

	var delivered []resultDelivery
	send := func(_ context.Context, delivery resultDelivery) error {
		delivered = append(delivered, delivery)
		return nil
	}
	due := time.Date(2026, 12, 7, 8, 0, 0, 0, location)
	if err := restarted.deliverDue(context.Background(), due, send); err != nil {
		t.Fatal(err)
	}
	if len(delivered) != 1 {
		t.Fatalf("delivered calls = %d, want one grouped call", len(delivered))
	}
	if delivered[0].Channel != "chat-alice" || delivered[0].UserID != "alice" {
		t.Fatalf("unexpected delivery target: %+v", delivered[0])
	}
	if !strings.Contains(delivered[0].Message, "task-run-1") || !strings.Contains(delivered[0].Message, "task-run-2") {
		t.Fatalf("grouped notification lost a result: %s", delivered[0].Message)
	}
	if wait, pending := restarted.waitDuration(due); pending {
		t.Fatalf("queue still has a pending notification (wait=%s)", wait)
	}
}

func TestFinishTaskDefersCronResultDuringQuietHours(t *testing.T) {
	cfg := DefaultTaskSchedulerConfig()
	location, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().In(location)
	cfg.CronNotifications = CronNotificationConfig{
		Enabled:     true,
		Start:       now.Add(-5 * time.Minute).Format(notificationClockLayout),
		End:         now.Add(5 * time.Minute).Format(notificationClockLayout),
		Timezone:    "Asia/Shanghai",
		StoragePath: filepath.Join(t.TempDir(), "notifications.json"),
	}
	worker := NewTaskScheduler(nil, cfg)
	sender := &cronRecordingSender{}
	worker.RegisterAdapter("wechat", sender)

	worker.finishTask(&Task{
		ID:          "task-run-1",
		Type:        TaskTypeCron,
		Status:      TaskStatusCompleted,
		AdapterType: "wechat",
		UserID:      "alice",
		Channel:     "chat-alice",
		Result:      "night result",
	})
	if len(sender.messages) != 0 {
		t.Fatalf("quiet-hours result was sent immediately: %v", sender.messages)
	}
	if wait, pending := worker.notifications.waitDuration(time.Now()); !pending || wait <= 0 {
		t.Fatalf("quiet-hours result was not queued (wait=%s pending=%t)", wait, pending)
	}
}
