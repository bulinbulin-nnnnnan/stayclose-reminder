package reminderworker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/config"
	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/mailer"
	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/model"
	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/queue"
	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/schedule"
)

type Worker struct {
	cfg   *config.Config
	db    *gorm.DB
	queue *queue.Queue
}

func New(cfg *config.Config, db *gorm.DB, q *queue.Queue) *Worker {
	return &Worker{cfg: cfg, db: db, queue: q}
}

func (w *Worker) Run(ctx context.Context) error {
	log.Printf("[reminder] worker 已启动 poll=%s batch=%d lease=%s",
		w.cfg.ReminderPollInterval, w.cfg.ReminderBatchSize, w.cfg.ReminderLeaseTimeout)

	if _, err := w.queue.ReapExpired(ctx, time.Now(), 200); err != nil {
		log.Printf("[reminder] 启动时恢复 processing 任务失败: %v", err)
	}
	if err := w.Reconcile(ctx); err != nil {
		log.Printf("[reminder] 启动时从数据库恢复任务失败: %v", err)
	}

	pollInterval := w.cfg.ReminderPollInterval
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}
	claimTicker := time.NewTicker(pollInterval)
	reapTicker := time.NewTicker(time.Minute)
	defer claimTicker.Stop()
	defer reapTicker.Stop()

	var reconcileC <-chan time.Time
	if w.cfg.ReminderReconcileInterval > 0 {
		reconcileTicker := time.NewTicker(w.cfg.ReminderReconcileInterval)
		defer reconcileTicker.Stop()
		reconcileC = reconcileTicker.C
	}

	for {
		select {
		case <-ctx.Done():
			log.Println("[reminder] worker 正在退出")
			return nil
		case <-reapTicker.C:
			if count, err := w.queue.ReapExpired(ctx, time.Now(), 200); err != nil {
				log.Printf("[reminder] 回收 processing 任务失败: %v", err)
			} else if count > 0 {
				log.Printf("[reminder] 已回收 %d 个超时 processing 任务", count)
			}
		case <-reconcileC:
			if err := w.Reconcile(ctx); err != nil {
				log.Printf("[reminder] 周期恢复延迟队列失败: %v", err)
			}
		case <-claimTicker.C:
			w.poll(ctx)
		}
	}
}

// Reconcile 把 reminder 数据库中的排程重新写回 Redis，覆盖 Redis 丢失或写入失败的情况。
func (w *Worker) Reconcile(ctx context.Context) error {
	var jobs []model.Job
	if err := w.db.WithContext(ctx).Find(&jobs).Error; err != nil {
		return err
	}

	restored := 0
	for _, job := range jobs {
		if job.Payload == "" {
			continue
		}
		if err := w.queue.Restore(ctx, job.Payload, job.NotifyAt); err != nil {
			log.Printf("[reminder] 恢复任务失败 dedupe=%s: %v", job.Dedupe, err)
			continue
		}
		restored++
	}
	log.Printf("[reminder] 启动同步完成 jobs=%d restored=%d", len(jobs), restored)
	return nil
}

func (w *Worker) poll(ctx context.Context) {
	limit := w.cfg.ReminderBatchSize
	if limit <= 0 {
		limit = 20
	}
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		tasks, err := w.queue.Claim(ctx, time.Now(), limit, w.cfg.ReminderLeaseTimeout)
		if err != nil {
			log.Printf("[reminder] 领取任务失败: %v", err)
			return
		}
		if len(tasks) == 0 {
			return
		}

		for _, task := range tasks {
			w.processTask(ctx, task)
		}
		if len(tasks) < limit {
			return
		}
	}
}

func (w *Worker) processTask(ctx context.Context, task queue.ClaimedTask) {
	if err := w.handleTask(ctx, task); err == nil {
		return
	} else {
		log.Printf("[reminder] 处理任务失败 task=%s attempt=%d: %v", task.TaskID, task.Attempts+1, err)
		maxAttempts := w.cfg.ReminderMaxAttempts
		if maxAttempts < 1 {
			maxAttempts = 1
		}
		nextAttempts := task.Attempts + 1
		if nextAttempts >= maxAttempts {
			task.Attempts = nextAttempts
			if deadErr := w.queue.MoveToDead(ctx, task, err.Error()); deadErr != nil {
				log.Printf("[reminder] 写入死信失败 task=%s: %v", task.TaskID, deadErr)
			}
			w.logDelivery(ctx, task.Task, "dead", err.Error())
			w.enqueueNextAfterFailure(ctx, task)
			return
		}

		backoff := w.backoff(task.Attempts)
		if requeueErr := w.queue.Requeue(ctx, task, backoff, err.Error()); requeueErr != nil {
			log.Printf("[reminder] 重试入队失败 task=%s: %v", task.TaskID, requeueErr)
		}
	}
}

func (w *Worker) handleTask(ctx context.Context, task queue.ClaimedTask) error {
	// 只认 reminder 自己数据库里的最新排程：被取消或已被新版本替换的任务直接丢弃。
	var job model.Job
	err := w.db.WithContext(ctx).Where("dedupe = ?", task.Dedupe).First(&job).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return w.queue.Ack(ctx, task)
		}
		return err
	}
	if job.Version != task.Version {
		log.Printf("[reminder] 任务版本已过期，丢弃 task=%s task_version=%d current=%d",
			task.TaskID, task.Version, job.Version)
		return w.queue.Ack(ctx, task)
	}

	occurrence, err := time.ParseInLocation("2006-01-02", task.OccurDate, time.Local)
	if err != nil {
		log.Printf("[reminder] 任务日期解析失败，丢弃 task=%s: %v", task.TaskID, err)
		return w.queue.Ack(ctx, task)
	}

	now := time.Now()
	sent, err := w.queue.IsSent(ctx, task.Dedupe)
	if err != nil {
		return err
	}
	if sent {
		if err := w.enqueueNext(ctx, task, occurrence, now); err != nil {
			return err
		}
		return w.queue.Ack(ctx, task)
	}

	locked, err := w.queue.TryLock(ctx, task.Dedupe, queue.DefaultLockTTL)
	if err != nil {
		return err
	}
	if !locked {
		return w.queue.Ack(ctx, task)
	}
	defer w.queue.ReleaseLock(ctx, task.Dedupe)

	if w.cfg.ReminderLateGrace > 0 && now.Sub(time.Unix(task.NotifyAt, 0)) > w.cfg.ReminderLateGrace {
		log.Printf("[reminder] 任务已超过补发宽限，跳过发送 task=%s notify_at=%d", task.TaskID, task.NotifyAt)
		if err := w.queue.MarkSent(ctx, task.Dedupe, queue.DefaultSentTTL); err != nil {
			return err
		}
		w.logDelivery(ctx, task.Task, "skipped", "超过补发宽限")
		if err := w.enqueueNext(ctx, task, occurrence, now); err != nil {
			return err
		}
		return w.queue.Ack(ctx, task)
	}

	email := strings.TrimSpace(task.Email)
	if email == "" {
		log.Printf("[reminder] 用户未绑定邮箱，仅在小程序内查看 user=%d task=%s", task.UserID, task.TaskID)
		if err := w.queue.MarkSent(ctx, task.Dedupe, queue.DefaultSentTTL); err != nil {
			return err
		}
		w.logDelivery(ctx, task.Task, "skipped", "用户未绑定邮箱")
		if err := w.enqueueNext(ctx, task, occurrence, now); err != nil {
			return err
		}
		return w.queue.Ack(ctx, task)
	}

	if err := w.sendEmail(task, occurrence); err != nil {
		return err
	}

	if err := w.queue.MarkSent(ctx, task.Dedupe, queue.DefaultSentTTL); err != nil {
		return err
	}
	w.logDelivery(ctx, task.Task, "sent", "")
	if err := w.enqueueNext(ctx, task, occurrence, now); err != nil {
		return err
	}
	return w.queue.Ack(ctx, task)
}

// enqueueNext 依据任务自带规则计算下一期，替换数据库索引并写入 Redis。
func (w *Worker) enqueueNext(ctx context.Context, task queue.ClaimedTask, currentOccurrence, now time.Time) error {
	relation := relationFromTask(task.Task)

	var next *queue.Task
	switch task.Type {
	case "birthday":
		next = schedule.NextBirthdayTask(relation, &currentOccurrence, now)
	case "event":
		if task.Event == nil {
			next = nil
		} else {
			next = schedule.NextEventTask(relation, eventFromTask(*task.Event), &currentOccurrence, now)
		}
	}

	return w.replaceJob(ctx, task.Dedupe, next)
}

// replaceJob 删除当前任务索引，写入下一期任务（如果有）。
func (w *Worker) replaceJob(ctx context.Context, oldDedupe string, next *queue.Task) error {
	var payload string
	if next != nil {
		encoded, err := queue.Encode(*next)
		if err != nil {
			return fmt.Errorf("序列化下一期任务失败: %w", err)
		}
		payload = encoded
	}

	if err := w.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("dedupe = ?", oldDedupe).Delete(&model.Job{}).Error; err != nil {
			return err
		}
		if next == nil {
			return nil
		}
		return tx.Create(&model.Job{
			Dedupe:     next.Dedupe,
			TaskID:     next.TaskID,
			UserID:     next.UserID,
			RelationID: next.RelationID,
			EventID:    next.EventID,
			Type:       next.Type,
			Payload:    payload,
			Version:    next.Version,
			NotifyAt:   next.NotifyAt,
		}).Error
	}); err != nil {
		return fmt.Errorf("更新下一期任务索引失败: %w", err)
	}

	if next != nil {
		if err := w.queue.Enqueue(ctx, *next); err != nil {
			return fmt.Errorf("写入下一期延迟任务失败: %w", err)
		}
	}
	return nil
}

func (w *Worker) enqueueNextAfterFailure(ctx context.Context, task queue.ClaimedTask) {
	var job model.Job
	if err := w.db.WithContext(ctx).Where("dedupe = ?", task.Dedupe).First(&job).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return
		}
		log.Printf("[reminder] 死信后读取任务索引失败 task=%s: %v", task.TaskID, err)
		return
	}

	currentOccurrence, parseErr := time.ParseInLocation("2006-01-02", task.OccurDate, time.Local)
	if parseErr != nil {
		return
	}
	if nextErr := w.enqueueNext(ctx, task, currentOccurrence, time.Now()); nextErr != nil {
		log.Printf("[reminder] 死信后补写下一次任务失败 task=%s: %v", task.TaskID, nextErr)
	}
}

func (w *Worker) sendEmail(task queue.ClaimedTask, occurrence time.Time) error {
	title := "生日"
	if task.Type == "event" && task.Event != nil {
		title = task.Event.Title
	}

	now := time.Now()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.Local)
	daysLeft := int(occurrence.Sub(today).Hours() / 24)
	relative := "今天"
	switch {
	case daysLeft == 1:
		relative = "明天"
	case daysLeft > 1:
		relative = fmt.Sprintf("%d 天后", daysLeft)
	case daysLeft < 0:
		relative = fmt.Sprintf("%d 天前", -daysLeft)
	}

	dateText := fmt.Sprintf("%d月%d日", occurrence.Month(), occurrence.Day())
	advanceDays := task.BirthdayAdvanceDays
	remindTime := task.BirthdayRemindTime
	if task.Type == "event" && task.Event != nil {
		advanceDays = task.Event.AdvanceDays
		remindTime = task.Event.RemindTime
	}

	subject := fmt.Sprintf("StayClose 提醒 · %s%s", task.RelationName, title)
	body := fmt.Sprintf(
		"你好，\r\n\r\n这是 StayClose 的提醒：\r\n\r\n%s · %s\r\n日期：%s（%s，%s）\r\n通知时间：%s\r\n提前提醒：%d 天\r\n",
		task.RelationName,
		title,
		dateText,
		weekdayCN(occurrence),
		relative,
		remindTime,
		advanceDays,
	)
	if strings.TrimSpace(task.Likes) != "" {
		body += fmt.Sprintf("\r\n喜好：%s\r\n", task.Likes)
	}
	body += "\r\n你可以打开 StayClose 小程序查看和维护这段关系。\r\n"

	if w.cfg.SMTPHost == "" || w.cfg.SMTPFrom == "" {
		if w.cfg.AppEnv == "prod" {
			return errors.New("SMTP 未配置，无法发送邮件提醒")
		}
		log.Printf("[dev] 邮件提醒（SMTP 未配置，仅打印）to=%s subject=%s\n%s", task.Email, subject, body)
		return nil
	}

	if err := mailer.Send(
		w.cfg.SMTPHost,
		w.cfg.SMTPPort,
		w.cfg.SMTPUser,
		w.cfg.SMTPPass,
		w.cfg.SMTPFrom,
		task.Email,
		subject,
		body,
	); err != nil {
		return fmt.Errorf("发送提醒邮件失败: %w", err)
	}
	log.Printf("[reminder] 已发送邮件提醒 to=%s task=%s", task.Email, task.TaskID)
	return nil
}

func (w *Worker) logDelivery(ctx context.Context, task queue.Task, statusName, errText string) {
	entry := model.DeliveryLog{
		Dedupe:     task.Dedupe,
		TaskID:     task.TaskID,
		UserID:     task.UserID,
		RelationID: task.RelationID,
		EventID:    task.EventID,
		Status:     statusName,
		Error:      errText,
	}
	if err := w.db.WithContext(ctx).Create(&entry).Error; err != nil {
		log.Printf("[reminder] 写投递日志失败 task=%s: %v", task.TaskID, err)
	}
}

func relationFromTask(task queue.Task) schedule.Relation {
	birthday, birthdayOK := parseTaskDate(task.Birthday)
	return schedule.Relation{
		UserID:              task.UserID,
		ID:                  task.RelationID,
		Name:                task.RelationName,
		Email:               task.Email,
		Likes:               task.Likes,
		Birthday:            birthday,
		BirthdayOK:          birthdayOK,
		BirthdayRemind:      task.Type == "birthday" || birthdayOK,
		BirthdayAdvanceDays: task.BirthdayAdvanceDays,
		BirthdayRemindTime:  task.BirthdayRemindTime,
		Version:             task.Version,
		Timezone:            task.Timezone,
	}
}

func eventFromTask(spec queue.EventSpec) schedule.Event {
	eventDate, eventDateOK := parseTaskDate(spec.EventDate)
	return schedule.Event{
		ID:          spec.ID,
		Title:       spec.Title,
		Recurrence:  spec.Recurrence,
		EventDate:   eventDate,
		EventDateOK: eventDateOK,
		Weekday:     spec.Weekday,
		DayOfMonth:  spec.DayOfMonth,
		Remind:      true,
		Enabled:     true,
		RemindTime:  spec.RemindTime,
		AdvanceDays: spec.AdvanceDays,
	}
}

func parseTaskDate(value string) (time.Time, bool) {
	if value == "" {
		return time.Time{}, false
	}
	parsed, err := time.ParseInLocation("2006-01-02", value, time.Local)
	if err != nil {
		return time.Time{}, false
	}
	return parsed, true
}

func (w *Worker) backoff(attempts int) time.Duration {
	base := w.cfg.ReminderBackoffBase
	if base <= 0 {
		base = time.Minute
	}
	if attempts > 6 {
		attempts = 6
	}
	delay := base * time.Duration(1<<attempts)
	if delay > time.Hour {
		delay = time.Hour
	}
	return delay
}

func weekdayCN(value time.Time) string {
	names := [...]string{"周日", "周一", "周二", "周三", "周四", "周五", "周六"}
	return names[value.Weekday()]
}
