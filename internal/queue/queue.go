package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	DelayKey      = "reminder:delay"
	ProcessingKey = "reminder:processing"
	DeadKey       = "reminder:dead"
	SentKeyPrefix = "reminder:sent:"
	LockKeyPrefix = "reminder:lock:"

	DefaultSentTTL  = 40 * 24 * time.Hour
	DefaultLockTTL  = 2 * time.Minute
	DefaultLeaseTTL = 5 * time.Minute
)

// EventSpec 是任务里携带的事项规则，用于发信与链式计算下一期。
type EventSpec struct {
	ID          uint64 `json:"event_id"`
	Title       string `json:"title"`
	Recurrence  string `json:"recurrence"`
	EventDate   string `json:"event_date,omitempty"`
	Weekday     *int   `json:"weekday,omitempty"`
	DayOfMonth  *int   `json:"day_of_month,omitempty"`
	RemindTime  string `json:"remind_time"`
	AdvanceDays int    `json:"advance_days"`
}

// Task 是 Redis ZSet 中的任务载荷，包含发信和计算下一期所需的全部数据。
type Task struct {
	TaskID     string `json:"task_id"`
	Dedupe     string `json:"dedupe"`
	Type       string `json:"type"`
	UserID     uint64 `json:"user_id"`
	RelationID uint64 `json:"relation_id"`
	EventID    uint64 `json:"event_id,omitempty"`
	OccurDate  string `json:"occur_date"`
	NotifyAt   int64  `json:"notify_at"`
	Version    int64  `json:"version"`
	Attempts   int    `json:"attempts,omitempty"`
	LastError  string `json:"last_error,omitempty"`

	Email               string     `json:"email,omitempty"`
	RelationName        string     `json:"relation_name"`
	Likes               string     `json:"likes,omitempty"`
	Timezone            string     `json:"timezone"`
	Birthday            string     `json:"birthday,omitempty"`
	BirthdayAdvanceDays int        `json:"birthday_advance_days,omitempty"`
	BirthdayRemindTime  string     `json:"birthday_remind_time,omitempty"`
	Event               *EventSpec `json:"event,omitempty"`
}

// ClaimedTask 是已经通过 Lua 原子领取的任务，Member 保留它在 ZSet 中的 JSON 原文。
type ClaimedTask struct {
	Task
	Member string `json:"-"`
}

type Queue struct {
	rdb *redis.Client
}

func New(rdb *redis.Client) *Queue {
	return &Queue{rdb: rdb}
}

var claimScript = redis.NewScript(`
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #due == 0 then
  return {}
end
local leaseScore = tonumber(ARGV[3])
for _, member in ipairs(due) do
  redis.call('ZREM', KEYS[1], member)
  redis.call('ZADD', KEYS[2], leaseScore, member)
end
return due
`)

var reapScript = redis.NewScript(`
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #expired == 0 then
  return {}
end
local retryScore = tonumber(ARGV[3])
for _, member in ipairs(expired) do
  redis.call('ZREM', KEYS[1], member)
  redis.call('ZADD', KEYS[2], retryScore, member)
end
return expired
`)

var requeueScript = redis.NewScript(`
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[3])
return 1
`)

var deadScript = redis.NewScript(`
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[3])
return 1
`)

// Enqueue 写入下一期任务。
func (q *Queue) Enqueue(ctx context.Context, task Task) error {
	member, err := Encode(task)
	if err != nil {
		return err
	}
	return q.rdb.ZAdd(ctx, DelayKey, redis.Z{
		Score:  float64(task.NotifyAt),
		Member: member,
	}).Err()
}

// Remove 按成员原文删除延迟队列中的任务（排程替换/取消时使用）。
func (q *Queue) Remove(ctx context.Context, members []string) error {
	if len(members) == 0 {
		return nil
	}
	args := make([]interface{}, len(members))
	for index, member := range members {
		args[index] = member
	}
	return q.rdb.ZRem(ctx, DelayKey, args...).Err()
}

// Restore 把数据库中的任务原文重新写回 ZSet，用于 Redis 丢失或写入失败后的恢复。
func (q *Queue) Restore(ctx context.Context, member string, notifyAt int64) error {
	return q.rdb.ZAdd(ctx, DelayKey, redis.Z{
		Score:  float64(notifyAt),
		Member: member,
	}).Err()
}

// Encode 返回任务在 ZSet 中的 JSON 原文。
func Encode(task Task) (string, error) {
	payload, err := json.Marshal(task)
	if err != nil {
		return "", err
	}
	return string(payload), nil
}

func (q *Queue) Claim(ctx context.Context, now time.Time, limit int, lease time.Duration) ([]ClaimedTask, error) {
	if limit <= 0 {
		limit = 20
	}
	if lease <= 0 {
		lease = DefaultLeaseTTL
	}

	members, err := claimScript.Run(
		ctx,
		q.rdb,
		[]string{DelayKey, ProcessingKey},
		now.Unix(),
		limit,
		now.Add(lease).Unix(),
	).StringSlice()
	if err != nil {
		return nil, err
	}

	tasks := make([]ClaimedTask, 0, len(members))
	for _, member := range members {
		var task Task
		if err := json.Unmarshal([]byte(member), &task); err != nil {
			log.Printf("[queue] 任务 JSON 解析失败，移入死信: %v", err)
			_ = q.rdb.ZRem(ctx, ProcessingKey, member).Err()
			_ = q.rdb.ZAdd(ctx, DeadKey, redis.Z{
				Score:  float64(now.Unix()),
				Member: member,
			}).Err()
			continue
		}
		tasks = append(tasks, ClaimedTask{Task: task, Member: member})
	}
	return tasks, nil
}

func (q *Queue) Ack(ctx context.Context, task ClaimedTask) error {
	if task.Member == "" {
		return fmt.Errorf("task member is empty")
	}
	return q.rdb.ZRem(ctx, ProcessingKey, task.Member).Err()
}

func (q *Queue) Requeue(ctx context.Context, task ClaimedTask, delay time.Duration, lastErr string) error {
	if task.Member == "" {
		return fmt.Errorf("task member is empty")
	}
	oldMember := task.Member
	payload := task.Task
	payload.Attempts++
	payload.LastError = lastErr
	member, err := Encode(payload)
	if err != nil {
		return err
	}

	score := time.Now().Add(delay).Unix()
	return requeueScript.Run(
		ctx,
		q.rdb,
		[]string{ProcessingKey, DelayKey},
		oldMember,
		score,
		member,
	).Err()
}

func (q *Queue) MoveToDead(ctx context.Context, task ClaimedTask, lastErr string) error {
	if task.Member == "" {
		return fmt.Errorf("task member is empty")
	}
	payload := task.Task
	payload.LastError = lastErr
	member, err := Encode(payload)
	if err != nil {
		return err
	}
	return deadScript.Run(
		ctx,
		q.rdb,
		[]string{ProcessingKey, DeadKey},
		task.Member,
		time.Now().Unix(),
		member,
	).Err()
}

func (q *Queue) ReapExpired(ctx context.Context, now time.Time, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	members, err := reapScript.Run(
		ctx,
		q.rdb,
		[]string{ProcessingKey, DelayKey},
		now.Unix(),
		limit,
		now.Unix(),
	).StringSlice()
	if err != nil {
		return 0, err
	}
	return len(members), nil
}

func (q *Queue) IsSent(ctx context.Context, dedupe string) (bool, error) {
	count, err := q.rdb.Exists(ctx, SentKeyPrefix+dedupe).Result()
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func (q *Queue) MarkSent(ctx context.Context, dedupe string, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = DefaultSentTTL
	}
	return q.rdb.Set(ctx, SentKeyPrefix+dedupe, "1", ttl).Err()
}

func (q *Queue) TryLock(ctx context.Context, dedupe string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = DefaultLockTTL
	}
	return q.rdb.SetNX(ctx, LockKeyPrefix+dedupe, "1", ttl).Result()
}

func (q *Queue) ReleaseLock(ctx context.Context, dedupe string) {
	if err := q.rdb.Del(ctx, LockKeyPrefix+dedupe).Err(); err != nil {
		log.Printf("[queue] 释放提醒锁失败 dedupe=%s: %v", dedupe, err)
	}
}
