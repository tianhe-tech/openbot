package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	notificationRetryBase    = 30 * time.Second
	notificationRetryMax     = time.Hour
	notificationMaxAttempts  = 24
	notificationSendTimeout  = 30 * time.Second
	notificationClockLayout  = "15:04"
	notificationDefaultStart = "22:00"
	notificationDefaultEnd   = "08:00"
	notificationDefaultTZ    = "Asia/Shanghai"
)

// CronNotificationConfig controls delayed delivery of scheduled-task results.
type CronNotificationConfig struct {
	Enabled     bool
	Start       string
	End         string
	Timezone    string
	StoragePath string
}

// resultDelivery is the adapter-specific route and body of one task result.
type resultDelivery struct {
	AdapterType string `json:"adapter_type"`
	Channel     string `json:"channel"`
	UserID      string `json:"user_id"`
	Message     string `json:"message"`
}

type pendingCronNotification struct {
	ID            string         `json:"id"`
	Delivery      resultDelivery `json:"delivery"`
	CreatedAt     time.Time      `json:"created_at"`
	NextAttemptAt time.Time      `json:"next_attempt_at"`
	Attempts      int            `json:"attempts"`
}

type notificationDispatcher struct {
	enabled     bool
	startMinute int
	endMinute   int
	location    *time.Location
	storagePath string
	wake        chan struct{}

	mu      sync.Mutex
	pending map[string]*pendingCronNotification
}

func newNotificationDispatcher(cfg CronNotificationConfig) (*notificationDispatcher, error) {
	timezone := strings.TrimSpace(cfg.Timezone)
	if timezone == "" {
		timezone = notificationDefaultTZ
	}
	location, err := time.LoadLocation(timezone)
	if err != nil {
		return nil, fmt.Errorf("load timezone %q: %w", timezone, err)
	}

	start := strings.TrimSpace(cfg.Start)
	if start == "" {
		start = notificationDefaultStart
	}
	end := strings.TrimSpace(cfg.End)
	if end == "" {
		end = notificationDefaultEnd
	}
	startMinute, err := parseNotificationClock(start)
	if err != nil {
		return nil, fmt.Errorf("CRON_NOTIFY_QUIET_HOURS_START: %w", err)
	}
	endMinute, err := parseNotificationClock(end)
	if err != nil {
		return nil, fmt.Errorf("CRON_NOTIFY_QUIET_HOURS_END: %w", err)
	}
	if startMinute == endMinute {
		return nil, fmt.Errorf("quiet-hours start and end must differ")
	}
	if cfg.Enabled && strings.TrimSpace(cfg.StoragePath) == "" {
		return nil, fmt.Errorf("quiet hours require a notification storage path")
	}

	dispatcher := &notificationDispatcher{
		enabled:     cfg.Enabled,
		startMinute: startMinute,
		endMinute:   endMinute,
		location:    location,
		storagePath: strings.TrimSpace(cfg.StoragePath),
		wake:        make(chan struct{}, 1),
		pending:     make(map[string]*pendingCronNotification),
	}
	if dispatcher.storagePath != "" {
		if err := os.MkdirAll(filepath.Dir(dispatcher.storagePath), 0o755); err != nil {
			return nil, fmt.Errorf("create notification storage directory: %w", err)
		}
	}
	return dispatcher, nil
}

func parseNotificationClock(value string) (int, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("expected HH:MM, got %q", value)
	}
	hour, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || hour < 0 || hour > 23 {
		return 0, fmt.Errorf("invalid hour in %q", value)
	}
	minute, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil || minute < 0 || minute > 59 {
		return 0, fmt.Errorf("invalid minute in %q", value)
	}
	return hour*60 + minute, nil
}

func (d *notificationDispatcher) shouldDelay(now time.Time) bool {
	return d != nil && d.enabled && d.isQuietAt(now)
}

func (d *notificationDispatcher) isQuietAt(now time.Time) bool {
	if d == nil || !d.enabled {
		return false
	}
	local := now.In(d.location)
	minute := local.Hour()*60 + local.Minute()
	if d.startMinute < d.endMinute {
		return minute >= d.startMinute && minute < d.endMinute
	}
	return minute >= d.startMinute || minute < d.endMinute
}

// nextAllowedAt returns now when delivery is allowed, otherwise the next
// occurrence of the quiet-hours end clock in the configured timezone.
func (d *notificationDispatcher) nextAllowedAt(now time.Time) time.Time {
	if !d.shouldDelay(now) {
		return now
	}
	local := now.In(d.location)
	endHour := d.endMinute / 60
	endMinute := d.endMinute % 60
	next := time.Date(local.Year(), local.Month(), local.Day(),
		endHour, endMinute, 0, 0, d.location)
	if !next.After(now) {
		next = next.AddDate(0, 0, 1)
	}
	return next
}

func (d *notificationDispatcher) enqueue(id string, delivery resultDelivery, now time.Time) error {
	if d == nil || !d.enabled {
		return nil
	}
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("notification id is required")
	}
	if d.storagePath == "" {
		return fmt.Errorf("notification storage path is not configured")
	}

	nextAttemptAt := d.nextAllowedAt(now)
	d.mu.Lock()
	if _, exists := d.pending[id]; exists {
		d.mu.Unlock()
		return nil
	}
	d.pending[id] = &pendingCronNotification{
		ID:            id,
		Delivery:      delivery,
		CreatedAt:     now,
		NextAttemptAt: nextAttemptAt,
	}
	err := d.saveLocked()
	d.mu.Unlock()
	if err != nil {
		// Keep the queued result in memory so this process can still deliver it
		// even if the filesystem is temporarily unavailable.
		d.signal()
		return err
	}
	d.signal()
	return nil
}

func (d *notificationDispatcher) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *notificationDispatcher) load() error {
	if d == nil || d.storagePath == "" {
		return nil
	}
	data, err := os.ReadFile(d.storagePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read notification queue: %w", err)
	}
	if strings.TrimSpace(string(data)) == "" {
		return nil
	}

	var records []*pendingCronNotification
	if err := json.Unmarshal(data, &records); err != nil {
		return fmt.Errorf("decode notification queue: %w", err)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	for _, record := range records {
		if record == nil || strings.TrimSpace(record.ID) == "" {
			continue
		}
		d.pending[record.ID] = record
	}
	changed := d.normalizeDueLocked(time.Now())
	if len(records) == 0 {
		return nil
	}
	if changed {
		if err := d.saveLocked(); err != nil {
			return err
		}
	}
	log.Printf("scheduler: loaded %d pending cron notification(s) from %s", len(d.pending), d.storagePath)
	return nil
}

func (d *notificationDispatcher) normalizeDueLocked(now time.Time) bool {
	if !d.isQuietAt(now) {
		return false
	}
	changed := false
	next := d.nextAllowedAt(now)
	for _, record := range d.pending {
		if !record.NextAttemptAt.After(now) {
			record.NextAttemptAt = next
			changed = true
		}
	}
	return changed
}

func (d *notificationDispatcher) waitDuration(now time.Time) (time.Duration, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.pending) == 0 {
		return 0, false
	}
	var next time.Time
	for _, record := range d.pending {
		if next.IsZero() || record.NextAttemptAt.Before(next) {
			next = record.NextAttemptAt
		}
	}
	wait := next.Sub(now)
	if wait < 0 {
		wait = 0
	}
	return wait, true
}

func (d *notificationDispatcher) deliverDue(
	ctx context.Context,
	now time.Time,
	send func(context.Context, resultDelivery) error,
) error {
	d.mu.Lock()
	changed := d.normalizeDueLocked(now)
	due := make([]*pendingCronNotification, 0)
	for _, record := range d.pending {
		if !record.NextAttemptAt.After(now) {
			due = append(due, record)
		}
	}
	if changed {
		if err := d.saveLocked(); err != nil {
			d.mu.Unlock()
			return err
		}
	}
	d.mu.Unlock()
	if len(due) == 0 {
		return nil
	}

	sort.Slice(due, func(i, j int) bool {
		if due[i].CreatedAt.Equal(due[j].CreatedAt) {
			return due[i].ID < due[j].ID
		}
		return due[i].CreatedAt.Before(due[j].CreatedAt)
	})

	type group struct {
		delivery resultDelivery
		records  []*pendingCronNotification
	}
	groups := make(map[string]*group)
	for _, record := range due {
		key := record.Delivery.AdapterType + "\x00" + record.Delivery.Channel + "\x00" + record.Delivery.UserID
		if groups[key] == nil {
			groups[key] = &group{delivery: record.Delivery}
		}
		groups[key].records = append(groups[key].records, record)
	}

	groupKeys := make([]string, 0, len(groups))
	for key := range groups {
		groupKeys = append(groupKeys, key)
	}
	sort.Strings(groupKeys)

	for _, key := range groupKeys {
		current := groups[key]
		delivery := current.delivery
		delivery.Message = combineNotificationMessages(current.records)

		sendCtx, cancel := context.WithTimeout(ctx, notificationSendTimeout)
		err := send(sendCtx, delivery)
		cancel()

		d.mu.Lock()
		for _, record := range current.records {
			currentRecord, exists := d.pending[record.ID]
			if !exists {
				continue
			}
			if err == nil {
				delete(d.pending, currentRecord.ID)
				continue
			}
			currentRecord.Attempts++
			if currentRecord.Attempts >= notificationMaxAttempts {
				log.Printf("scheduler: dropping cron notification %s after %d delivery attempts: %v",
					currentRecord.ID, currentRecord.Attempts, err)
				delete(d.pending, currentRecord.ID)
				continue
			}
			retryAt := now.Add(notificationRetryDelay(currentRecord.Attempts))
			currentRecord.NextAttemptAt = d.nextAllowedAt(retryAt)
		}
		saveErr := d.saveLocked()
		d.mu.Unlock()
		if err != nil {
			log.Printf("scheduler: deferred cron notification delivery via %s failed: %v",
				delivery.AdapterType, err)
		}
		if saveErr != nil {
			return saveErr
		}
	}
	return nil
}

func notificationRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := notificationRetryBase
	for i := 1; i < attempt && delay < notificationRetryMax; i++ {
		delay *= 2
	}
	if delay > notificationRetryMax {
		return notificationRetryMax
	}
	return delay
}

func combineNotificationMessages(records []*pendingCronNotification) string {
	if len(records) == 1 {
		return records[0].Delivery.Message
	}
	var builder strings.Builder
	fmt.Fprintf(&builder, "🌙 定时任务通知汇总（%d 项）\n", len(records))
	for i, record := range records {
		fmt.Fprintf(&builder, "\n--- %d ---\n%s\n", i+1, record.Delivery.Message)
	}
	return strings.TrimSpace(builder.String())
}

func (d *notificationDispatcher) saveLocked() error {
	if d.storagePath == "" {
		return nil
	}
	records := make([]*pendingCronNotification, 0, len(d.pending))
	for _, record := range d.pending {
		records = append(records, record)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].NextAttemptAt.Equal(records[j].NextAttemptAt) {
			return records[i].ID < records[j].ID
		}
		return records[i].NextAttemptAt.Before(records[j].NextAttemptAt)
	})
	data, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return fmt.Errorf("encode notification queue: %w", err)
	}

	tmpPath := d.storagePath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return fmt.Errorf("write notification queue: %w", err)
	}
	err = os.Rename(tmpPath, d.storagePath)
	for attempt := 0; err != nil && runtime.GOOS == "windows" && os.IsPermission(err) && attempt < 4; attempt++ {
		time.Sleep(time.Duration(1<<attempt) * 10 * time.Millisecond)
		err = os.Rename(tmpPath, d.storagePath)
	}
	if err != nil {
		return fmt.Errorf("replace notification queue: %w", err)
	}
	return nil
}

func (s *TaskScheduler) notificationWorker() {
	defer s.wg.Done()
	for {
		if s.ctx.Err() != nil {
			return
		}
		deliveryErr := s.notifications.deliverDue(s.ctx, time.Now(), s.sendDelivery)
		if deliveryErr != nil {
			log.Printf("scheduler: cron notification worker: %v", deliveryErr)
		}
		wait, hasPending := s.notifications.waitDuration(time.Now())
		if deliveryErr != nil && hasPending && wait < time.Second {
			// A failed persistence write can leave a due record in place. Do not
			// spin on the same filesystem error; retry the queue write shortly.
			wait = time.Second
		}
		if !hasPending {
			select {
			case <-s.ctx.Done():
				return
			case <-s.notifications.wake:
				continue
			}
		}

		timer := time.NewTimer(wait)
		select {
		case <-s.ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-s.notifications.wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}
