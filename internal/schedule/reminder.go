package schedule

import (
	"fmt"
	"time"

	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/queue"
)

// Event 是 reminder 侧使用的事项规则快照，由 gRPC 请求携带。
type Event struct {
	ID          uint64
	Title       string
	Recurrence  string
	EventDate   time.Time
	EventDateOK bool
	Weekday     *int
	DayOfMonth  *int
	Remind      bool
	Enabled     bool
	RemindTime  string
	AdvanceDays int
}

// Relation 是 reminder 侧使用的关系规则快照，由 gRPC 请求携带。
type Relation struct {
	UserID              uint64
	ID                  uint64
	Name                string
	Email               string
	Likes               string
	Birthday            time.Time
	BirthdayOK          bool
	BirthdayRemind      bool
	BirthdayAdvanceDays int
	BirthdayRemindTime  string
	Version             int64
	Timezone            string
	Events              []Event
}

// BuildRelationTasks 计算一段关系当前所有提醒的下一次邮件触发任务。
func BuildRelationTasks(relation Relation, now time.Time) []queue.Task {
	tasks := make([]queue.Task, 0, 1+len(relation.Events))

	if task := NextBirthdayTask(relation, nil, now); task != nil {
		tasks = append(tasks, *task)
	}
	for _, event := range relation.Events {
		if task := NextEventTask(relation, event, nil, now); task != nil {
			tasks = append(tasks, *task)
		}
	}
	return tasks
}

// NextBirthdayTask 计算生日提醒的下一次触发任务；afterOccurrence 用于链式调度。
func NextBirthdayTask(relation Relation, afterOccurrence *time.Time, now time.Time) *queue.Task {
	if !relation.BirthdayOK || !relation.BirthdayRemind {
		return nil
	}
	loc := location(relation.Timezone)

	start := midnight(now, loc)
	occurrence, notifyAt, ok := nextYearlyNotification(
		relation.Birthday,
		start,
		afterOccurrence,
		now,
		relation.BirthdayAdvanceDays,
		relation.BirthdayRemindTime,
		loc,
	)
	if !ok {
		return nil
	}

	task := newTask(relation, nil, "birthday", 0, occurrence, notifyAt)
	return &task
}

// NextEventTask 计算自定义事项的下一次触发任务；afterOccurrence 用于链式调度。
func NextEventTask(relation Relation, event Event, afterOccurrence *time.Time, now time.Time) *queue.Task {
	if !event.Enabled || !event.Remind {
		return nil
	}
	loc := location(relation.Timezone)

	start := midnight(now, loc)
	var occurrence, notifyAt time.Time
	var ok bool

	switch event.Recurrence {
	case "yearly":
		if !event.EventDateOK {
			return nil
		}
		occurrence, notifyAt, ok = nextYearlyNotification(
			event.EventDate, start, afterOccurrence, now, event.AdvanceDays, event.RemindTime, loc,
		)
	case "monthly":
		if event.DayOfMonth == nil {
			return nil
		}
		occurrence, notifyAt, ok = nextMonthlyNotification(
			*event.DayOfMonth, start, afterOccurrence, now, event.AdvanceDays, event.RemindTime, loc,
		)
	case "weekly":
		if event.Weekday == nil {
			return nil
		}
		occurrence, notifyAt, ok = nextWeeklyNotification(
			*event.Weekday, start, afterOccurrence, now, event.AdvanceDays, event.RemindTime, loc,
		)
	case "none":
		if !event.EventDateOK {
			return nil
		}
		occurrence, notifyAt, ok = nextOnceNotification(
			event.EventDate, start, afterOccurrence, now, event.AdvanceDays, event.RemindTime, loc,
		)
	}
	if !ok {
		return nil
	}

	task := newTask(relation, &event, "event", event.ID, occurrence, notifyAt)
	return &task
}

func newTask(relation Relation, event *Event, typeName string, eventID uint64, occurrence, notifyAt time.Time) queue.Task {
	date := occurrence.Format("2006-01-02")
	task := queue.Task{
		TaskID:     fmt.Sprintf("%s-%d-%d-%s", typeName, relation.ID, eventID, occurrence.Format("20060102")),
		Dedupe:     fmt.Sprintf("%s:%d:%d:%s", typeName, relation.ID, eventID, date),
		Type:       typeName,
		UserID:     relation.UserID,
		RelationID: relation.ID,
		EventID:    eventID,
		OccurDate:  date,
		NotifyAt:   notifyAt.Unix(),
		Version:    relation.Version,

		Email:               relation.Email,
		RelationName:        relation.Name,
		Likes:               relation.Likes,
		Timezone:            relation.Timezone,
		Birthday:            formatDate(relation.Birthday, relation.BirthdayOK),
		BirthdayAdvanceDays: relation.BirthdayAdvanceDays,
		BirthdayRemindTime:  relation.BirthdayRemindTime,
	}

	if event != nil {
		task.Event = &queue.EventSpec{
			ID:          event.ID,
			Title:       event.Title,
			Recurrence:  event.Recurrence,
			EventDate:   formatDate(event.EventDate, event.EventDateOK),
			Weekday:     event.Weekday,
			DayOfMonth:  event.DayOfMonth,
			RemindTime:  event.RemindTime,
			AdvanceDays: event.AdvanceDays,
		}
	}

	return task
}

func formatDate(value time.Time, valid bool) string {
	if !valid || value.IsZero() {
		return ""
	}
	return value.Format("2006-01-02")
}

func location(timezone string) *time.Location {
	if timezone != "" {
		if loc, err := time.LoadLocation(timezone); err == nil {
			return loc
		}
	}
	return time.Local
}

func nextYearlyNotification(base, start time.Time, after *time.Time, now time.Time, advanceDays int, remindTime string, loc *time.Location) (time.Time, time.Time, bool) {
	endYear := start.Year() + 6
	for year := start.Year(); year <= endYear; year++ {
		occurrence := clampedDate(year, base.Month(), base.Day(), loc)
		if occurrence.Before(start) || (after != nil && !occurrence.After(*after)) {
			continue
		}
		notifyAt := notificationTime(occurrence, advanceDays, remindTime, loc)
		if notifyAt.After(now) {
			return occurrence, notifyAt, true
		}
	}
	return time.Time{}, time.Time{}, false
}

func nextMonthlyNotification(day int, start time.Time, after *time.Time, now time.Time, advanceDays int, remindTime string, loc *time.Location) (time.Time, time.Time, bool) {
	if day < 1 {
		day = 1
	}
	if day > 31 {
		day = 31
	}

	cursor := time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, loc)
	for index := 0; index < 72; index++ {
		occurrence := clampedDate(cursor.Year(), cursor.Month(), day, loc)
		if !occurrence.Before(start) && (after == nil || occurrence.After(*after)) {
			notifyAt := notificationTime(occurrence, advanceDays, remindTime, loc)
			if notifyAt.After(now) {
				return occurrence, notifyAt, true
			}
		}
		cursor = cursor.AddDate(0, 1, 0)
	}
	return time.Time{}, time.Time{}, false
}

func nextWeeklyNotification(weekday int, start time.Time, after *time.Time, now time.Time, advanceDays int, remindTime string, loc *time.Location) (time.Time, time.Time, bool) {
	if weekday < 0 || weekday > 6 {
		return time.Time{}, time.Time{}, false
	}

	delta := (weekday - int(start.Weekday()) + 7) % 7
	occurrence := start.AddDate(0, 0, delta)
	for index := 0; index < 260; index++ {
		if after == nil || occurrence.After(*after) {
			notifyAt := notificationTime(occurrence, advanceDays, remindTime, loc)
			if notifyAt.After(now) {
				return occurrence, notifyAt, true
			}
		}
		occurrence = occurrence.AddDate(0, 0, 7)
	}
	return time.Time{}, time.Time{}, false
}

func nextOnceNotification(date, start time.Time, after *time.Time, now time.Time, advanceDays int, remindTime string, loc *time.Location) (time.Time, time.Time, bool) {
	occurrence := midnight(date, loc)
	if occurrence.Before(start) || (after != nil && !occurrence.After(*after)) {
		return time.Time{}, time.Time{}, false
	}
	notifyAt := notificationTime(occurrence, advanceDays, remindTime, loc)
	if !notifyAt.After(now) {
		return time.Time{}, time.Time{}, false
	}
	return occurrence, notifyAt, true
}

func notificationTime(occurrence time.Time, advanceDays int, remindTime string, loc *time.Location) time.Time {
	if advanceDays < 0 {
		advanceDays = 0
	}
	hour := 9
	minute := 0
	if parsed, err := time.Parse("15:04", remindTime); err == nil {
		hour = parsed.Hour()
		minute = parsed.Minute()
	}
	return time.Date(
		occurrence.Year(), occurrence.Month(), occurrence.Day(),
		hour, minute, 0, 0, loc,
	).AddDate(0, 0, -advanceDays)
}

func clampedDate(year int, month time.Month, day int, loc *time.Location) time.Time {
	lastDay := time.Date(year, month+1, 0, 0, 0, 0, 0, loc).Day()
	if day > lastDay {
		day = lastDay
	}
	if day < 1 {
		day = 1
	}
	return time.Date(year, month, day, 0, 0, 0, 0, loc)
}

func midnight(value time.Time, loc *time.Location) time.Time {
	return time.Date(value.Year(), value.Month(), value.Day(), 0, 0, 0, 0, loc)
}
